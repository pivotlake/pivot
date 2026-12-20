//! Merges a compaction's input files by their sort keys, in key order.
//!
//! Every input file is sorted. Each file has a *current* row group: its
//! first row group that still has rows to merge. The scan reads ahead in
//! each active file. Only the current group participates in the merge,
//! even if later groups finish decoding first. Once the planner has
//! admitted a group to the merge, its keys are *loaded* as they arrive, in
//! row order: a loaded key is one the planner can merge. A group's keys are
//! decoded only a little ahead of the ones the merge has taken, so a file
//! usually has part of its current group loaded.
//!
//! # Which keys can be merged
//!
//! We can emit a key once we know that no unread key sorts before it.
//!
//! Take each file's last loaded key. The smallest of them is the *current
//! max sort key*: the largest key we can emit. Every loaded key at or
//! before it is safe, because a file's later keys sort after its last
//! loaded key.
//!
//! ```text
//!   loaded keys of file 0:   1  4  6 │ 9
//!   loaded keys of file 1:   2  3  7 │        the current max sort key is 7
//!
//!   merged keys:             1  2  3  4  6  7
//! ```
//!
//! Each file's keys up to that key are one sorted run. We plan a k-way
//! merge of those runs. [`KWayMergePlan`] splits it into tasks that
//! workers run at the same time.
//!
//! The file that gave the current max sort key has no loaded key left
//! after the merge. The next merge waits for that file's next keys, unless
//! the file is at its end or its next row group starts later.
//!
//! # Which row groups enter the merge
//!
//! A current row group that is not admitted must not hold a key before the
//! current max sort key. Its footer says where it starts: the smallest
//! value of the first sort column. Before planning a merge:
//!
//! - If keys are loaded, admit every current row group that may start at
//!   or before the current max sort key.
//! - If no key is loaded, take the current row group that starts first.
//!   Admit every current row group that may start at or before its end.
//!   That is the row group itself and the ones that overlap it.
//!
//! A merge is planned only once every admitted row group that is not at
//! its end has a loaded key: its next key may sort before any other.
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
//! The footer only decides what enters the merge. The merge compares decoded
//! keys, so an imprecise footer bound can load a row group early but
//! cannot put a row out of order.
//!
//! A row group may start anywhere if its footer has no bound for the first
//! sort column, or if that column has NULLs in it. NULLs sort first, and
//! the footer's smallest value does not count them.
//!
//! # How much one merge takes
//!
//! Any key at or before the current max sort key can bound a merge. A merge
//! of every loaded key up to it can be most of a row group from every file,
//! and its merged keys are all in memory until they are encoded. So the
//! planner merges about [`OUTPUT_ROW_GROUPS_PER_MERGE`] output row groups at a
//! time: it takes as the bound the smallest, over the files, of the last
//! key of each file's first few loaded batches.
//!
//! # How far ahead the merge runs
//!
//! Merging is much faster than encoding, and merged keys take many times
//! the memory of encoded ones. So the planner stops planning while the
//! merged keys are more than [`OUTPUT_ROW_GROUPS_MERGED_AHEAD_OF_ENCODING`]
//! output row groups ahead of the ones whose sort columns are encoded, and
//! goes on when the encoders catch up.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::types::UInt32Type;
use arrow_array::{ArrayRef, RecordBatch, Scalar};
use arrow_schema::ArrowError;
use dispatch::{
    Built, BuiltUnary, ChannelInputSender, KWayMergePlan, MergeRun, OperatorBuildContext,
    OperatorIO, OrderBy, Projection, RowComparer, Sender, Topology, Unary, UnaryFactory,
    WorkStatus,
};

use super::input_file::{InputFile, KeyDecodeLimit};
use crate::reading::record_batch_metadata::{global_row_group, row_index};
use crate::types::metadata::{DecodeLimit, QueryRowGroupMetadata, RowSelection};
use crate::{ParquetTable, op_err};

/// Row groups of sort keys kept requested or loaded over all the files,
/// where that gives a file more than [`MIN_SORT_KEY_GROUPS_PER_FILE`]. The
/// store takes tens of milliseconds to answer a read, so the merge of a few
/// files goes only as fast as the row groups asked for ahead of it, and the
/// other columns are fetched no sooner than their rows are merged.
const SORT_KEY_GROUPS_OVER_ALL_FILES: usize = 40;

/// The current group and one successor, which every active file keeps
/// however many files there are.
const MIN_SORT_KEY_GROUPS_PER_FILE: usize = 2;

/// About how many output row groups one merge produces.
const OUTPUT_ROW_GROUPS_PER_MERGE: usize = 8;

/// How many output row groups of merged keys may wait for their sort
/// columns to be encoded before the planner stops planning merges. One
/// merge can still take the keys further than this.
const OUTPUT_ROW_GROUPS_MERGED_AHEAD_OF_ENCODING: usize = 16;

/// How far the keys of one row group may be decoded: none until the groups
/// before it in its file are loaded, and then a little ahead of the keys
/// the merge takes.
struct KeyGroupDecodeLimit {
    /// The group's position among its file's nonempty groups.
    position_in_file: usize,
    /// How far the file's keys may be decoded, moved on by the planner.
    file_limit: Arc<KeyDecodeLimit>,
}

impl DecodeLimit for KeyGroupDecodeLimit {
    fn find_end_of_rows_to_decode_from(&self, first_row: u32) -> Option<u32> {
        self.file_limit
            .find_end_of_rows_to_decode_from(self.position_in_file, first_row)
    }
}

/// All tasks in a merge share the output position of its first row.
pub(super) enum SortKeyMergeJob {
    AlreadySorted {
        first_row: u64,
        output: dispatch::MergedOutput,
    },
    Task {
        first_row: u64,
        task: dispatch::KWayMergeTask,
    },
}

/// The merge of a compaction's input files by their sort keys (see the
/// [module](self)).
pub(super) struct SortKeyMergePlanner {
    table: Arc<ParquetTable>,
    /// The table's files.
    files: Vec<InputFile>,
    /// For each table row group, the number of its file in `files`.
    file_index_by_row_group: Vec<usize>,
    /// The sort columns, in sort order: what every request asks the scan
    /// to read.
    sort_columns: Arc<Projection>,
    /// Shared nullability for keys gathered from files with different schemas.
    key_schema: arrow_schema::SchemaRef,
    /// Sends the scan a request for the sort columns of one row group.
    sort_key_requests: ChannelInputSender<QueryRowGroupMetadata>,
    /// The sort order: every sort column, ascending, NULLs first. The sort
    /// columns are the first columns of a batch of keys.
    order_by: Arc<[OrderBy]>,
    /// How many row groups each file keeps requested or loaded.
    key_groups_per_file: usize,
    /// The workers that run parallel merge tasks.
    topology: Topology,
    /// First output row of the next merge, independent of worker completion order.
    next_output_row: u64,
    /// The largest key we can emit: the smallest of the files'
    /// last loaded keys, as a one-row batch. `None` while no file has a
    /// loaded key.
    current_max_sort_key: Option<RecordBatch>,
    /// Rows in a full output row group.
    output_row_group_rows: usize,
    /// How many sort columns of output row groups have been encoded, counted
    /// by the column assembler.
    sort_columns_encoded: Arc<AtomicUsize>,
    /// Whether planning stopped for the encoders to catch up.
    is_waiting_for_encoding: bool,
}

impl SortKeyMergePlanner {
    /// How many row groups of sort keys each of `file_count` files keeps
    /// requested or loaded: its current one and the ones after it.
    pub(super) fn count_key_groups_per_file(file_count: usize) -> usize {
        (SORT_KEY_GROUPS_OVER_ALL_FILES / file_count.max(1)).max(MIN_SORT_KEY_GROUPS_PER_FILE)
    }

    /// Start merging `files`, the files of `table`, by the table columns
    /// `sort_columns`. The scan decodes those columns in that order.
    ///
    /// Asks, through `sort_key_requests`, for the row groups needed to start merging.
    /// If the table has no rows, closes the requests.
    pub(super) fn start(
        table: Arc<ParquetTable>,
        files: Vec<InputFile>,
        file_index_by_row_group: Vec<usize>,
        sort_columns: &[usize],
        key_schema: arrow_schema::SchemaRef,
        sort_key_requests: ChannelInputSender<QueryRowGroupMetadata>,
        topology: Topology,
        output_row_group_rows: usize,
        sort_columns_encoded: Arc<AtomicUsize>,
    ) -> dispatch::UnaryResult<Self> {
        let mut merge = Self {
            table,
            key_groups_per_file: Self::count_key_groups_per_file(files.len()),
            files,
            file_index_by_row_group,
            key_schema,
            sort_columns: Arc::new(Projection::columns(sort_columns.iter().copied())),
            sort_key_requests,
            order_by: (0..sort_columns.len())
                .map(|column| OrderBy::new(column, false, true))
                .collect(),
            topology,
            next_output_row: 0,
            current_max_sort_key: None,
            output_row_group_rows,
            sort_columns_encoded,
            is_waiting_for_encoding: false,
        };
        merge.request_overlapping_row_groups()?;
        Ok(merge)
    }

    /// Return true when the batch holds the next keys of a file the merge
    /// may be waiting for.
    ///
    /// After the sort columns the batch has two columns from the scan:
    /// each row's row group and its position in that row group. They stay
    /// on the batch through the merge, so every merged row still says
    /// where it is from.
    fn store_arrived_keys(&mut self, batch: RecordBatch) -> bool {
        if batch.num_rows() == 0 {
            return false;
        }
        let row_groups = global_row_group(&batch);
        let row_group = row_groups
            .values()
            .as_primitive::<UInt32Type>()
            .value(row_groups.get_start_physical_index()) as usize;
        let first_row = row_index(&batch).value(0);
        let file = self.file_index_by_row_group[row_group];
        self.files[file].store_arrived_keys(row_group, first_row, batch)
    }

    /// Plan merges until more input is needed or the merged keys are too far
    /// ahead of the encoders. Returns whether any merge was planned.
    fn plan_merges(
        &mut self,
        sender: &mut dyn Sender<SortKeyMergeJob>,
    ) -> dispatch::UnaryResult<bool> {
        let mut planned_a_merge = false;
        loop {
            self.is_waiting_for_encoding = self.is_far_ahead_of_encoding();
            if self.is_waiting_for_encoding {
                break;
            }
            let Some(jobs) = self.plan_next_merge()? else {
                break;
            };
            for job in jobs {
                sender.send(job)?;
            }
            planned_a_merge = true;
        }
        if planned_a_merge {
            // A file that has few keys left lets its next group be decoded,
            // and the worker holding that group's pages may be asleep.
            dispatch::waker::waker_set().notify_all();
        }
        Ok(planned_a_merge)
    }

    /// Whether the merged keys are further ahead of the ones whose sort
    /// columns are encoded than they may be.
    fn is_far_ahead_of_encoding(&self) -> bool {
        let merged_groups = self.next_output_row as usize / self.output_row_group_rows;
        let encoded_groups =
            self.sort_columns_encoded.load(Ordering::Relaxed) / self.order_by.len();
        merged_groups > encoded_groups + OUTPUT_ROW_GROUPS_MERGED_AHEAD_OF_ENCODING
    }

    /// Merge all keys through the current upper bound and request more input.
    /// Returns None while waiting for input or when all files are exhausted.
    fn plan_next_merge(&mut self) -> dispatch::UnaryResult<Option<Vec<SortKeyMergeJob>>> {
        if self.request_overlapping_row_groups()? {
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
        let first_row = self.next_output_row;
        self.next_output_row += runs.iter().map(|run| run.row_count() as u64).sum::<u64>();
        let plan = KWayMergePlan::try_new(
            self.order_by.clone(),
            runs,
            self.topology.node_count,
            self.topology.total_workers(),
        )?;
        let jobs = match plan {
            KWayMergePlan::Empty => {
                return Err(op_err(std::io::Error::other(
                    "expected at least one key in the merge",
                )));
            }
            KWayMergePlan::Identity(output) => {
                vec![SortKeyMergeJob::AlreadySorted { first_row, output }]
            }
            KWayMergePlan::Parallel(tasks) => tasks
                .into_iter()
                .map(|task| SortKeyMergeJob::Task { first_row, task })
                .collect(),
        };
        Ok(Some(jobs))
    }

    /// Set the current max sort key to the bound of the next merge: the
    /// smallest, over the files, of the last key of the file's first few
    /// loaded batches (see the [module](self)), or `None` if no file has a
    /// loaded key.
    ///
    /// Called when the loaded keys change: a row group finishes loading,
    /// or the planner consumes a sorted prefix.
    fn update_current_max_sort_key(&mut self) -> Result<(), ArrowError> {
        let files_with_keys = self.files.iter().filter(|file| file.has_loaded_keys());
        let rows_per_merge = OUTPUT_ROW_GROUPS_PER_MERGE * self.output_row_group_rows;
        let batches_per_file = (rows_per_merge
            / (files_with_keys.clone().count().max(1) * dispatch::RECORD_BATCH_SIZE))
            .max(1);
        let mut smallest_last_loaded_key: Option<RecordBatch> = None;
        for last_key in
            files_with_keys.map(|file| file.slice_last_key_of_first_batches(batches_per_file))
        {
            let is_smaller = match &smallest_last_loaded_key {
                Some(smallest_last_loaded_key) => {
                    let comparer = RowComparer::try_new(
                        &self.order_by,
                        std::slice::from_ref(&last_key),
                        std::slice::from_ref(smallest_last_loaded_key),
                    )?;
                    comparer.compare((0, 0), (0, 0)) == std::cmp::Ordering::Less
                }
                None => true,
            };
            if is_smaller {
                smallest_last_loaded_key = Some(last_key);
            }
        }
        self.current_max_sort_key = smallest_last_loaded_key;
        Ok(())
    }

    /// Prepare the overlapping groups for the next merge and prefetch their
    /// successors. Return true while any required group is missing keys.
    ///
    /// If nothing is loaded and nothing is left to load, every row is
    /// merged. It then closes the requests, which lets the scan end.
    fn request_overlapping_row_groups(&mut self) -> dispatch::UnaryResult<bool> {
        // A row group is needed if it may start at or before this value of
        // the first sort column.
        let first_sort_column = self.key_schema.field(0).name();
        let upper_bound_for_loading = match &self.current_max_sort_key {
            Some(max_sort_key) => Some(Scalar::new(max_sort_key.column(0).clone())),
            None => self.find_end_of_first_row_group(first_sort_column)?,
        };
        let mut waiting_for_keys = false;
        let mut loaded_keys = false;
        let request = |file: &mut InputFile| -> dispatch::UnaryResult<()> {
            let (row_group, position_in_file) = file.request_next_group();
            let mut request = QueryRowGroupMetadata::new(
                &self.table,
                row_group,
                RowSelection::All,
                super::input_projection(&self.table, row_group, &self.sort_columns)?,
            );
            request.limit_decoding(Arc::new(KeyGroupDecodeLimit {
                position_in_file,
                file_limit: file.share_key_decode_limit(),
            }));
            self.sort_key_requests.try_send(request)?;
            Ok(())
        };

        // Ask every overlapping file for its required keys before reading ahead.
        for file in &mut self.files {
            // A group that is admitted goes on loading as its keys arrive.
            if file.load_arrived_keys() {
                loaded_keys = true;
            }
            if !file.needs_keys() {
                continue;
            }
            if !file.is_loading_a_group() {
                if let Some(key) = &upper_bound_for_loading
                    && !file.next_row_group_starts_before(first_sort_column, key)?
                {
                    continue;
                }
                if file.groups_in_flight() == 0 {
                    request(file)?;
                }
                file.admit_next_group();
                if file.load_arrived_keys() {
                    loaded_keys = true;
                }
            }
            if file.needs_keys() {
                waiting_for_keys = true;
            }
        }

        // Files with no keys in flight have not reached the merge yet or are done.
        for file in &mut self.files {
            while (1..self.key_groups_per_file).contains(&file.groups_in_flight())
                && file.can_prefetch()
            {
                request(file)?;
            }
        }
        if loaded_keys {
            self.update_current_max_sort_key()?;
            // The keys of the groups after the ones loaded may be decoded
            // now, and the workers holding them may be asleep.
            dispatch::waker::waker_set().notify_all();
        }
        if !waiting_for_keys && self.current_max_sort_key.is_none() {
            self.sort_key_requests.close();
        }
        Ok(waiting_for_keys)
    }

    /// The footer end of the next row group that starts first, among the
    /// files whose next row group can be loaded. The end is the largest
    /// value of the first sort column.
    ///
    /// Returns `None` if no file has a row group to load, or if that row
    /// group's footer has no end.
    fn find_end_of_first_row_group(
        &self,
        first_sort_column: &str,
    ) -> Result<Option<Scalar<ArrayRef>>, ArrowError> {
        let mut loadable_files = self.files.iter().filter(|file| file.needs_keys());
        let Some(mut first) = loadable_files.next() else {
            return Ok(None);
        };
        for file in loadable_files {
            if file.starts_before_other_file(first, first_sort_column)? {
                first = file;
            }
        }
        Ok(first.find_next_row_group_end(first_sort_column))
    }
}

impl UnaryFactory<RecordBatch, SortKeyMergeJob> for SortKeyMergePlanner {
    type Unary = Self;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self> {
        Built::new(self)
    }
}

impl Unary<RecordBatch, SortKeyMergeJob> for SortKeyMergePlanner {
    /// Store the keys, then plan merges until we need more input.
    fn consume(
        &mut self,
        keys: RecordBatch,
        sender: &mut dyn Sender<SortKeyMergeJob>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        // The merge uses one schema for every output batch, including
        // batches that mix required keys and NULLs from an optional key.
        let keys = keys.with_schema(self.key_schema.clone())?;
        if !self.store_arrived_keys(keys) {
            return Ok(());
        }
        self.plan_merges(sender)?;
        Ok(())
    }

    /// Planning stopped for the encoders, and they have caught up.
    fn can_resume_waiting_work(&self) -> bool {
        self.is_waiting_for_encoding && !self.is_far_ahead_of_encoding()
    }

    /// Go on planning once the encoders have caught up with the merged keys.
    fn run(
        &mut self,
        sender: &mut dyn Sender<SortKeyMergeJob>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<WorkStatus> {
        if self.is_waiting_for_encoding && self.plan_merges(sender)? {
            return Ok(WorkStatus::Ran);
        }
        Ok(WorkStatus::Pending)
    }
}
