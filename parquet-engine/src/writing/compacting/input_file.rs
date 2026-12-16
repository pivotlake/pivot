//! One input file of a compaction and its sort keys that are in memory.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering as AtomicOrdering};

use arrow_array::{ArrayRef, RecordBatch, Scalar};
use arrow_schema::ArrowError;
use dispatch::{OrderBy, RowComparer};
use planner::expression::CompareType;

use crate::ParquetTable;
use crate::row_group_stats::bounds_eliminate;
use crate::types::metadata::RowGroupMetadata;

/// How many batches of keys, over all the files, may be decoded and not yet
/// merged. Decoded keys take many times the memory of the pages they come
/// from, and every file that overlaps the merge has some, so a file decodes
/// only its share of this ahead of what the merge has taken from it.
const KEY_BATCHES_DECODED_AHEAD_OVER_ALL_FILES: usize = 64;

/// The most and the fewest batches of keys one file decodes ahead of the
/// merge, however many files there are. A file's keys are let through half
/// of what it decodes ahead at a time, so the merge gets runs of at least a
/// batch from it.
const MOST_KEY_BATCHES_A_FILE_DECODES_AHEAD: usize = 8;
const FEWEST_KEY_BATCHES_A_FILE_DECODES_AHEAD: usize = 2;

/// How far a file's keys may be decoded. Shared with the reads of the
/// file's row groups, whose decoding it holds back.
pub(super) struct KeyDecodeWindow {
    /// The position, among the file's nonempty row groups, of the row group
    /// whose keys are being loaded. The ones before it are loaded.
    current_group: AtomicUsize,
    /// How many of that row group's rows, from its first, may be decoded.
    decodable_rows: AtomicU32,
}

impl KeyDecodeWindow {
    /// Where the rows that may be decoded now, from `first_row` of the row
    /// group at `position_in_file` on, end. `None` while that row has to
    /// wait.
    pub(super) fn find_end_of_rows_to_decode_from(
        &self,
        position_in_file: usize,
        first_row: u32,
    ) -> Option<u32> {
        let current_group = self.current_group.load(AtomicOrdering::Acquire);
        if position_in_file != current_group {
            return (position_in_file < current_group).then_some(u32::MAX);
        }
        let decodable_rows = self.decodable_rows.load(AtomicOrdering::Acquire);
        (first_row < decodable_rows).then_some(decodable_rows)
    }
}

/// One row group of an input file.
struct InputRowGroup {
    /// The row group's index in the table's row groups. The scan is asked
    /// for a row group by this index, and tags the keys it decodes with
    /// it.
    table_row_group_index: usize,
    metadata: Arc<RowGroupMetadata>,
    /// Whether the planner has admitted the row group to the merge. Its
    /// keys are then loaded as they arrive.
    is_admitted: bool,
    /// The first row whose keys are not loaded yet.
    next_row_to_load: u32,
    /// Decoded batches that are not loaded yet, keyed by their first row
    /// within this input group.
    batches: BTreeMap<u32, RecordBatch>,
}

/// Only one row group per file participates in the merge at a time.
pub(super) struct InputFile {
    /// Nonempty groups in file order, excluding groups whose keys are all loaded.
    row_groups: VecDeque<InputRowGroup>,
    /// How many groups at the front have been requested, including completed reads.
    requested_groups: usize,
    /// The loaded keys that are not merged yet, in file order.
    unmerged_sort_key_batches: Vec<RecordBatch>,
    /// How many rows those batches have.
    unmerged_rows: usize,
    /// How many groups have had all their keys loaded.
    loaded_groups: usize,
    /// How far the keys of the group being loaded may be decoded. The groups
    /// requested further ahead wait as they were read, which takes a small
    /// part of the memory of their decoded keys.
    key_decode_window: Arc<KeyDecodeWindow>,
    /// How many of the file's keys may be decoded and not yet merged: its
    /// share of what all the files may have, in whole pairs of batches.
    key_rows_decoded_ahead: usize,
}

impl InputFile {
    /// The files of `table`, in the order the table first lists them.
    /// The second vector maps each table row group to its file index.
    ///
    /// Row groups are of the same file if they have the same file
    /// location. Inside a file they are ordered by their index in it.
    pub(super) fn list_files_of(table: &ParquetTable) -> (Vec<InputFile>, Vec<usize>) {
        let mut files: Vec<InputFile> = Vec::new();
        let mut file_index_by_row_group = Vec::with_capacity(table.row_groups().len());
        let mut file_of_location: HashMap<String, usize> = HashMap::new();
        for (table_row_group_index, metadata) in table.row_groups().iter().enumerate() {
            let file_index = *file_of_location
                .entry(metadata.open_file.location())
                .or_insert_with(|| {
                    files.push(InputFile {
                        row_groups: VecDeque::new(),
                        requested_groups: 0,
                        unmerged_sort_key_batches: Vec::new(),
                        unmerged_rows: 0,
                        loaded_groups: 0,
                        key_decode_window: Arc::new(KeyDecodeWindow {
                            current_group: AtomicUsize::new(0),
                            decodable_rows: AtomicU32::new(0),
                        }),
                        key_rows_decoded_ahead: 0,
                    });
                    files.len() - 1
                });
            file_index_by_row_group.push(file_index);
            if metadata.num_rows == 0 {
                continue;
            }
            files[file_index].row_groups.push_back(InputRowGroup {
                is_admitted: false,
                next_row_to_load: 0,
                batches: BTreeMap::new(),
                table_row_group_index,
                metadata: metadata.clone(),
            });
        }
        let key_batches_decoded_ahead =
            (KEY_BATCHES_DECODED_AHEAD_OVER_ALL_FILES / files.len().max(1)).clamp(
                FEWEST_KEY_BATCHES_A_FILE_DECODES_AHEAD,
                MOST_KEY_BATCHES_A_FILE_DECODES_AHEAD,
            ) / 2
                * 2;
        for file in &mut files {
            file.row_groups
                .make_contiguous()
                .sort_by_key(|row_group| row_group.metadata.file_row_group_idx);
            file.key_rows_decoded_ahead = key_batches_decoded_ahead * dispatch::RECORD_BATCH_SIZE;
            file.key_decode_window
                .decodable_rows
                .store(file.key_rows_decoded_ahead as u32, AtomicOrdering::Release);
        }
        (files, file_index_by_row_group)
    }

    /// Whether the file has rows left and no loaded key to merge: a group
    /// being loaded is waiting for its next keys, or the next group still
    /// needs its turn in the merge.
    pub(super) fn needs_keys(&self) -> bool {
        !self.row_groups.is_empty() && !self.has_loaded_keys()
    }

    /// Whether the planner has admitted the file's current group to the
    /// merge and not all of its keys are loaded yet.
    pub(super) fn is_loading_a_group(&self) -> bool {
        self.row_groups
            .front()
            .is_some_and(|group| group.is_admitted)
    }

    /// Admit the file's next group to the merge: its keys are loaded as
    /// they arrive from now on.
    pub(super) fn admit_next_group(&mut self) {
        self.row_groups[0].is_admitted = true;
    }

    /// Parquet bounds omit NaNs, but the merge includes them in its total
    /// order. Neither end of a floating-point range can rule out overlap.
    fn sort_key_statistics(
        &self,
        name: &str,
    ) -> Option<crate::types::metadata::ColumnStatistics<'_>> {
        let group = &self.row_groups[0].metadata;
        let (column, field) = group.schema.fields().find(name)?;
        if field.data_type().is_floating() {
            return None;
        }
        group.column_statistics(column)
    }

    /// Where the next row group starts: the footer's smallest value of
    /// table column `column`.
    ///
    /// Returns `None` if the row group may start anywhere: the footer has
    /// no such value, or does not say the column is free of NULLs. NULLs
    /// sort first, and the footer's smallest value does not count them.
    fn find_next_row_group_start(&self, column: &str) -> Option<Scalar<ArrayRef>> {
        let statistics = self.sort_key_statistics(column)?;
        match statistics.null_count {
            Some(0) => statistics.min(),
            _ => None,
        }
    }

    /// Whether the next row group can start at or before `key`, a value of
    /// table column `column`. It is `false` only if the row group certainly
    /// starts after `key`.
    pub(super) fn next_row_group_starts_before(
        &self,
        column: &str,
        key: &Scalar<ArrayRef>,
    ) -> Result<bool, ArrowError> {
        let Some(start) = self.find_next_row_group_start(column) else {
            return Ok(true);
        };
        // `bounds_eliminate` takes both ends of a range. Only the start
        // matters for "at or before", so it is passed as both.
        let starts_after = bounds_eliminate(&start, &start, CompareType::LessEqual, key)?;
        Ok(!starts_after)
    }

    /// Whether the next row group starts before the next row group of
    /// `other`, by table column `column`. A row group that may start
    /// anywhere counts as starting before one with a known start.
    pub(super) fn starts_before_other_file(
        &self,
        other: &InputFile,
        column: &str,
    ) -> Result<bool, ArrowError> {
        let start = self.find_next_row_group_start(column);
        let other_start = other.find_next_row_group_start(column);
        match (start, other_start) {
            (Some(start), Some(other_start)) => {
                Ok(arrow_ord::cmp::lt(&start, &other_start)?.value(0))
            }
            (None, Some(_)) => Ok(true),
            (_, None) => Ok(false),
        }
    }

    /// Where the next row group ends: the footer's largest value of table
    /// column `column`. `None` if the footer has none.
    pub(super) fn find_next_row_group_end(&self, column: &str) -> Option<Scalar<ArrayRef>> {
        let statistics = self.sort_key_statistics(column)?;
        statistics.max()
    }

    /// Count requested groups until the planner has consumed their last key.
    /// A group whose keys are all loaded has left the queue, but keeps its
    /// slot while any of them is unmerged, unless the group after it is
    /// being loaded and takes the slot over.
    pub(super) fn groups_in_flight(&self) -> usize {
        self.requested_groups + usize::from(self.has_loaded_keys() && !self.is_loading_a_group())
    }

    pub(super) fn can_prefetch(&self) -> bool {
        self.requested_groups < self.row_groups.len()
    }

    /// Reserve the next unread group in file order. Returns its table index
    /// and its position among the file's nonempty groups.
    pub(super) fn request_next_group(&mut self) -> (usize, usize) {
        let group = &self.row_groups[self.requested_groups];
        let position_in_file = self.loaded_groups + self.requested_groups;
        self.requested_groups += 1;
        (group.table_row_group_index, position_in_file)
    }

    /// How far this file's keys may be decoded (see `key_decode_window`).
    pub(super) fn share_key_decode_window(&self) -> Arc<KeyDecodeWindow> {
        self.key_decode_window.clone()
    }

    /// Keep keys that arrived. Returns whether they can unblock a merge:
    /// they are the next keys of the file's front group, and the file has
    /// no loaded key left. A file that still has loaded keys is not what
    /// the planner is waiting for.
    pub(super) fn store_arrived_keys(
        &mut self,
        row_group: usize,
        first_row: u32,
        keys: RecordBatch,
    ) -> bool {
        let is_front_group = self.row_groups[0].table_row_group_index == row_group;
        let group = self
            .row_groups
            .iter_mut()
            .take(self.requested_groups)
            .find(|group| group.table_row_group_index == row_group)
            .expect("sort keys belong to a requested group");
        let is_next_to_load = first_row == group.next_row_to_load;
        group.batches.insert(first_row, keys);
        is_front_group && is_next_to_load && self.unmerged_sort_key_batches.is_empty()
    }

    /// Load the keys of the admitted group that have arrived, as far as they
    /// follow the loaded ones without a gap. The group leaves the queue with
    /// its last key. Returns whether any key was loaded.
    pub(super) fn load_arrived_keys(&mut self) -> bool {
        let Some(group) = self
            .row_groups
            .front_mut()
            .filter(|group| group.is_admitted)
        else {
            return false;
        };
        let mut loaded_any = false;
        while let Some(keys) = group.batches.remove(&group.next_row_to_load) {
            group.next_row_to_load += keys.num_rows() as u32;
            self.unmerged_rows += keys.num_rows();
            self.unmerged_sort_key_batches.push(keys);
            loaded_any = true;
        }
        if group.next_row_to_load as i64 == group.metadata.num_rows {
            self.row_groups.pop_front();
            self.requested_groups -= 1;
            self.loaded_groups += 1;
            // The rows are reset before the group they count in changes, so
            // a reader never pairs the next group with the rows of this one.
            self.key_decode_window
                .decodable_rows
                .store(0, AtomicOrdering::Release);
            self.key_decode_window
                .current_group
                .store(self.loaded_groups, AtomicOrdering::Release);
        }
        self.let_more_keys_be_decoded();
        loaded_any
    }

    /// Let the keys of the group being loaded be decoded as far ahead of the
    /// unmerged ones as a file's keys may be.
    fn let_more_keys_be_decoded(&self) {
        let loaded_rows = self
            .row_groups
            .front()
            .map_or(0, |group| group.next_row_to_load as usize);
        let rows_let_through_together = self.key_rows_decoded_ahead / 2;
        let decodable_rows = (loaded_rows + self.key_rows_decoded_ahead)
            .saturating_sub(self.unmerged_rows)
            / rows_let_through_together
            * rows_let_through_together;
        let previous = self
            .key_decode_window
            .decodable_rows
            .fetch_max(decodable_rows as u32, AtomicOrdering::AcqRel);
        if previous < decodable_rows as u32 {
            dispatch::waker::HeldWork::note_release();
        }
    }

    /// The last key of the first `batch_count` batches of keys in memory, or
    /// of all of them if there are fewer, as a one-row batch.
    pub(super) fn slice_last_key_of_first_batches(&self, batch_count: usize) -> RecordBatch {
        let last_batch_index = batch_count.min(self.unmerged_sort_key_batches.len()) - 1;
        let last_batch = &self.unmerged_sort_key_batches[last_batch_index];
        last_batch.slice(last_batch.num_rows() - 1, 1)
    }

    /// Whether the file has keys in memory that are not merged yet.
    pub(super) fn has_loaded_keys(&self) -> bool {
        !self.unmerged_sort_key_batches.is_empty()
    }

    /// Remove and return the loaded keys that sort at or before
    /// `max_sort_key`, which is a one-row batch. The file is sorted, so
    /// these are its first loaded keys.
    pub(super) fn take_keys_through(
        &mut self,
        order_by: &[OrderBy],
        max_sort_key: &RecordBatch,
    ) -> Result<Vec<RecordBatch>, ArrowError> {
        let comparer = RowComparer::try_new(
            order_by,
            &self.unmerged_sort_key_batches,
            std::slice::from_ref(max_sort_key),
        )?;
        let whole_batches = self
            .unmerged_sort_key_batches
            .iter()
            .enumerate()
            .take_while(|(batch, keys)| {
                let last_row = (*batch, keys.num_rows() - 1);
                comparer.compare(last_row, (0, 0)) != Ordering::Greater
            })
            .count();
        // Binary search in the next batch for its first row after the key.
        let mut rows_of_next_batch = 0;
        if let Some(keys) = self.unmerged_sort_key_batches.get(whole_batches) {
            let mut rows_end = keys.num_rows();
            while rows_of_next_batch < rows_end {
                let middle = rows_of_next_batch + (rows_end - rows_of_next_batch) / 2;
                match comparer.compare((whole_batches, middle), (0, 0)) {
                    Ordering::Greater => rows_end = middle,
                    _ => rows_of_next_batch = middle + 1,
                }
            }
        }

        let mut taken_keys: Vec<RecordBatch> = self
            .unmerged_sort_key_batches
            .drain(..whole_batches)
            .collect();
        if rows_of_next_batch > 0 {
            let keys = &mut self.unmerged_sort_key_batches[0];
            taken_keys.push(keys.slice(0, rows_of_next_batch));
            *keys = keys.slice(rows_of_next_batch, keys.num_rows() - rows_of_next_batch);
        }
        self.unmerged_rows -= taken_keys.iter().map(RecordBatch::num_rows).sum::<usize>();
        self.let_more_keys_be_decoded();
        Ok(taken_keys)
    }
}
