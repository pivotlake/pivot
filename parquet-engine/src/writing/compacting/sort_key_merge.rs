//! Merges a compaction's input files by their sort keys, a step at a time.
//!
//! Every input file is sorted. Each file has a *current* row group: its
//! first row group that still has rows to merge. Only current row groups
//! are loaded, so at most one row group of keys per file is in memory.
//!
//! # A step
//!
//! A step merges the loaded keys that are safe to merge: no key that is
//! not loaded yet can sort before them.
//!
//! Take each file's last loaded key. The smallest of them is the *current
//! max sort key*: the largest key this step merges. Every loaded key at or
//! before it is safe, because a file's later keys sort after its last
//! loaded key.
//!
//! ```text
//!   loaded keys of file 0:   1  4  6 │ 9
//!   loaded keys of file 1:   2  3  7 │        the current max sort key is 7
//!
//!   the step merges:         1  2  3  4  6  7
//! ```
//!
//! Each file's keys up to that key are one sorted run. The step is a k-way
//! merge of those runs. [`KWayMergePlan`] splits it into tasks that
//! workers run at the same time.
//!
//! The file that gave the current max sort key has no loaded key left
//! after the step, so every step finishes at least one row group.
//!
//! # Which row groups are loaded
//!
//! A current row group that is not loaded must not hold a key before the
//! current max sort key. Its footer says where it starts: the smallest
//! value of the first sort column. Before each step:
//!
//! - If keys are loaded, load every current row group that may start at
//!   or before the current max sort key.
//! - If no key is loaded, take the current row group that starts first.
//!   Load every current row group that may start at or before its end.
//!   That is the row group itself and the ones that overlap it.
//!
//! ```text
//!   file A:  row group 0 = 1..10    row group 1 = 11..20
//!   file B:  row group 0 = 15..18
//!
//!   1. A's row group 0 starts first. B's starts after it ends, so A's
//!      is loaded and merged alone.
//!   2. A's row group 1 starts first. B's overlaps it, so both are
//!      loaded and merged up to 18.
//! ```
//!
//! The footer only decides what is loaded. The merge compares decoded
//! keys, so an imprecise footer bound can load a row group early but
//! cannot put a row out of order.
//!
//! A row group may start anywhere if its footer has no bound for the first
//! sort column, or if that column has NULLs in it. NULLs sort first, and
//! the footer's smallest value does not count them.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::UInt32Type;
use arrow_array::{ArrayRef, RecordBatch, Scalar};
use arrow_schema::ArrowError;
use dispatch::{
    ChannelInputSender, KWayMergePlan, MergeRun, OrderBy, Projection, RowComparer, Topology,
};

use super::input_file::InputFile;
use super::sort_key_merge_executor::MergedSortKeys;
use crate::reading::record_batch_metadata::{global_row_group, row_index};
use crate::types::metadata::{QueryRowGroupMetadata, RowSelection};
use crate::{ParquetTable, op_err};

/// One piece of work of a step, for any worker to do.
pub(super) enum SortKeyMergeJob {
    /// A step whose keys were already in order. Nothing is left to merge.
    Merged(MergedSortKeys),
    /// One key range of a step's merge.
    Task {
        /// The number of the step. Steps are numbered from 0.
        step: usize,
        task: dispatch::KWayMergeTask,
    },
}

/// The merge of a compaction's input files by their sort keys (see the
/// [module](self)).
pub(super) struct SortKeyMerge {
    table: Arc<ParquetTable>,
    /// The table's files.
    files: Vec<InputFile>,
    /// For each table row group, the number of its file in `files`.
    file_of_row_group: Vec<usize>,
    /// The sort columns, in sort order: what every request asks the scan
    /// to read.
    sort_columns: Arc<Projection>,
    /// The table column that is the first sort column. Its footer bounds
    /// say where a row group starts and ends.
    first_sort_column: usize,
    /// Sends the scan a request for the sort columns of one row group.
    requests: ChannelInputSender<QueryRowGroupMetadata>,
    /// The sort order: every sort column, ascending, NULLs first. The sort
    /// columns are the first columns of a batch of keys.
    order_by: Arc<[OrderBy]>,
    /// The workers that run a step's tasks.
    topology: Topology,
    /// The number the next step gets.
    next_step: usize,
    /// The largest key the next step merges: the smallest of the files'
    /// last loaded keys, as a one-row batch. `None` while no file has a
    /// loaded key.
    current_max_sort_key: Option<RecordBatch>,
}

impl SortKeyMerge {
    /// Start merging `files`, the files of `table`, by the table columns
    /// `sort_columns`. The scan decodes those columns in that order.
    ///
    /// Asks, through `requests`, for the row groups the first step needs.
    /// If the table has no rows, closes the requests.
    pub(super) fn start(
        table: Arc<ParquetTable>,
        files: Vec<InputFile>,
        sort_columns: &[usize],
        requests: ChannelInputSender<QueryRowGroupMetadata>,
        topology: Topology,
    ) -> Result<Self, ArrowError> {
        let mut file_of_row_group = vec![0; table.row_groups().len()];
        for (file, input) in files.iter().enumerate() {
            for row_group in input.list_table_indexes() {
                file_of_row_group[row_group] = file;
            }
        }
        let mut merge = Self {
            table,
            files,
            file_of_row_group,
            sort_columns: Arc::new(Projection::columns(sort_columns.iter().copied())),
            first_sort_column: *sort_columns
                .first()
                .expect("a merge by sort keys has a sort column"),
            requests,
            order_by: (0..sort_columns.len())
                .map(|column| OrderBy::new(column, false, true))
                .collect(),
            topology,
            next_step: 0,
            current_max_sort_key: None,
        };
        merge.load_row_groups_the_next_step_needs()?;
        Ok(merge)
    }

    /// Store a batch of sort keys that the scan decoded.
    ///
    /// After the sort columns the batch has two columns from the scan:
    /// each row's row group and its position in that row group. They stay
    /// on the batch through the merge, so every merged row still says
    /// where it is from.
    pub(super) fn store_arrived_keys(&mut self, batch: RecordBatch) -> Result<(), ArrowError> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let row_groups = global_row_group(&batch);
        let row_group = row_groups
            .values()
            .as_primitive::<UInt32Type>()
            .value(row_groups.get_start_physical_index()) as usize;
        let first_row = row_index(&batch).value(0);
        let file = self.file_of_row_group[row_group];
        self.files[file].store_arrived_keys(first_row, batch);
        // The batch may have been the last of its row group, whose last
        // key can be the new current max sort key.
        if !self.files[file].is_loading() {
            self.update_current_max_sort_key()?;
        }
        Ok(())
    }

    /// Plan the next step and return its jobs.
    ///
    /// Returns `None` if a row group the step needs has not arrived yet,
    /// or if every row is merged.
    ///
    /// Also asks for the row groups the step after this one needs.
    pub(super) fn plan_next_step(&mut self) -> dispatch::UnaryResult<Option<Vec<SortKeyMergeJob>>> {
        if self.files.iter().any(InputFile::is_loading) {
            return Ok(None);
        }
        if self.load_row_groups_the_next_step_needs()? {
            return Ok(None);
        }
        let Some(max_sort_key) = self.current_max_sort_key.take() else {
            return Ok(None);
        };
        let mut runs = Vec::new();
        for file in self.files.iter_mut().filter(|file| file.has_loaded_keys()) {
            let keys = file.take_keys_through(&self.order_by, &max_sort_key)?;
            // Every run is labelled node 0. The tasks go to a queue that
            // the workers of every node take from.
            runs.push(MergeRun::new(keys, 0));
        }
        self.update_current_max_sort_key()?;
        let step = self.next_step;
        self.next_step += 1;
        let plan = KWayMergePlan::try_new(
            self.order_by.clone(),
            runs,
            self.topology.node_count,
            self.topology.total_workers(),
        )?;
        let jobs = match plan {
            KWayMergePlan::Empty => {
                return Err(op_err(std::io::Error::other(
                    "a step of the sort key merge had no key to merge",
                )));
            }
            KWayMergePlan::Identity(output) => {
                vec![SortKeyMergeJob::Merged(MergedSortKeys { step, output })]
            }
            KWayMergePlan::Parallel(tasks) => tasks
                .into_iter()
                .map(|task| SortKeyMergeJob::Task { step, task })
                .collect(),
        };
        self.load_row_groups_the_next_step_needs()?;
        Ok(Some(jobs))
    }

    /// Set the current max sort key to the smallest of the files' last
    /// loaded keys, or to `None` if no file has a loaded key.
    ///
    /// Called when the loaded keys change: a row group finishes loading,
    /// or a step takes keys.
    fn update_current_max_sort_key(&mut self) -> Result<(), ArrowError> {
        let files_with_keys = self.files.iter().filter(|file| file.has_loaded_keys());
        let mut smallest: Option<RecordBatch> = None;
        for last_key in files_with_keys.map(InputFile::slice_last_loaded_key) {
            let is_smaller = match &smallest {
                Some(smallest) => {
                    let comparer = RowComparer::try_new(
                        &self.order_by,
                        std::slice::from_ref(&last_key),
                        std::slice::from_ref(smallest),
                    )?;
                    comparer.compare((0, 0), (0, 0)) == std::cmp::Ordering::Less
                }
                None => true,
            };
            if is_smaller {
                smallest = Some(last_key);
            }
        }
        self.current_max_sort_key = smallest;
        Ok(())
    }

    /// Ask the scan for the row groups the next step needs (see "Which
    /// row groups are loaded" in the [module](self)). Returns whether it
    /// asked for any.
    ///
    /// If nothing is loaded and nothing is left to load, every row is
    /// merged. It then closes the requests, which lets the scan end.
    fn load_row_groups_the_next_step_needs(&mut self) -> Result<bool, ArrowError> {
        // A row group is needed if it may start at or before this value of
        // the first sort column.
        let load_through = match &self.current_max_sort_key {
            Some(max_sort_key) => Some(Scalar::new(max_sort_key.column(0).clone())),
            None => self.find_end_of_first_row_group()?,
        };
        let mut has_asked_for_row_group = false;
        for file in &mut self.files {
            if !file.can_load_next_row_group() {
                continue;
            }
            // Without a value to compare with, every row group may be
            // needed.
            let is_needed = match &load_through {
                Some(key) => file.next_row_group_starts_before(self.first_sort_column, key)?,
                None => true,
            };
            if !is_needed {
                continue;
            }
            let row_group = file.start_loading_next_row_group();
            let request = QueryRowGroupMetadata::new(
                &self.table,
                row_group,
                RowSelection::All,
                self.sort_columns.clone(),
            );
            // The queue has room for one request per file, and a file has
            // at most one row group asked for at a time.
            if self.requests.try_send(request).is_err() {
                panic!("the request queue has room for one row group per file");
            }
            has_asked_for_row_group = true;
        }
        let is_every_row_merged = self
            .files
            .iter()
            .all(|file| !file.has_loaded_keys() && !file.is_loading());
        if is_every_row_merged {
            self.requests.close();
        }
        Ok(has_asked_for_row_group)
    }

    /// The footer end of the next row group that starts first, among the
    /// files whose next row group can be loaded. The end is the largest
    /// value of the first sort column.
    ///
    /// Returns `None` if no file has a row group to load, or if that row
    /// group's footer has no end.
    fn find_end_of_first_row_group(&self) -> Result<Option<Scalar<ArrayRef>>, ArrowError> {
        let mut loadable_files = self
            .files
            .iter()
            .filter(|file| file.can_load_next_row_group());
        let Some(mut first) = loadable_files.next() else {
            return Ok(None);
        };
        for file in loadable_files {
            if file.starts_before_other_file(first, self.first_sort_column)? {
                first = file;
            }
        }
        Ok(first.find_next_row_group_end(self.first_sort_column))
    }
}
