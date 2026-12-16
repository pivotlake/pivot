//! One input file of a compaction and its sort keys that are in memory.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use arrow_array::{ArrayRef, RecordBatch, Scalar};
use arrow_schema::ArrowError;
use dispatch::{OrderBy, RowComparer};
use planner::expression::CompareType;

use crate::ParquetTable;
use crate::row_group_stats::bounds_eliminate;
use crate::types::metadata::RowGroupMetadata;

/// The next row group's keys are decoded once this few batches of the
/// current group's keys are left to merge, so they are there when the
/// current ones run out and not long before.
const KEY_BATCHES_LEFT_WHEN_NEXT_GROUP_IS_DECODED: usize = 8;

/// One row group of an input file.
struct InputRowGroup {
    /// The row group's index in the table's row groups. The scan is asked
    /// for a row group by this index, and tags the keys it decodes with
    /// it.
    table_row_group_index: usize,
    metadata: Arc<RowGroupMetadata>,
    /// Rows still needed before this group's keys are complete.
    remaining_rows: usize,
    /// Decoded batches keyed by their first row within this input group.
    batches: BTreeMap<u32, RecordBatch>,
}

/// Only one row group per file participates in the merge at a time.
pub(super) struct InputFile {
    /// Nonempty groups in file order, excluding groups already admitted to the merge.
    row_groups: VecDeque<InputRowGroup>,
    /// How many groups at the front have been requested, including completed reads.
    requested_groups: usize,
    /// The keys in memory that are not merged yet, in file order.
    unmerged_sort_key_batches: Vec<RecordBatch>,
    /// How many groups have been admitted to the merge.
    loaded_groups: usize,
    /// How many of the file's nonempty groups, from the first, may have
    /// their keys decoded: the ones admitted to the merge and, once few of
    /// their keys are left, the one after them. The groups requested further
    /// ahead wait as they were read, which takes a small part of the memory
    /// of their decoded keys.
    decodable_groups: Arc<AtomicUsize>,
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
                        loaded_groups: 0,
                        decodable_groups: Arc::new(AtomicUsize::new(1)),
                    });
                    files.len() - 1
                });
            file_index_by_row_group.push(file_index);
            if metadata.num_rows == 0 {
                continue;
            }
            files[file_index].row_groups.push_back(InputRowGroup {
                remaining_rows: metadata.num_rows as usize,
                batches: BTreeMap::new(),
                table_row_group_index,
                metadata: metadata.clone(),
            });
        }
        for file in &mut files {
            file.row_groups
                .make_contiguous()
                .sort_by_key(|row_group| row_group.metadata.file_row_group_idx);
        }
        (files, file_index_by_row_group)
    }

    /// A prefetched group still needs its turn in the merge.
    pub(super) fn needs_keys(&self) -> bool {
        !self.row_groups.is_empty() && !self.has_loaded_keys()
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
    /// Loading a group moves it out of the queue but does not free its slot.
    pub(super) fn groups_in_flight(&self) -> usize {
        self.requested_groups + usize::from(self.has_loaded_keys())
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

    /// The count of this file's groups whose keys may be decoded (see
    /// `decodable_groups`).
    pub(super) fn share_decodable_groups(&self) -> Arc<AtomicUsize> {
        self.decodable_groups.clone()
    }

    /// A later group may finish first. Only completion of the front group
    /// can unblock a merge, so tell the planner when that happens.
    pub(super) fn store_arrived_keys(
        &mut self,
        row_group: usize,
        first_row: u32,
        keys: RecordBatch,
    ) -> bool {
        let is_next = self.row_groups[0].table_row_group_index == row_group;
        let group = self
            .row_groups
            .iter_mut()
            .take(self.requested_groups)
            .find(|group| group.table_row_group_index == row_group)
            .expect("sort keys belong to a requested group");
        group.remaining_rows -= keys.num_rows();
        group.batches.insert(first_row, keys);
        is_next && group.remaining_rows == 0
    }

    /// Admit only the next complete group, leaving later groups buffered.
    pub(super) fn load_next_group(&mut self) -> bool {
        let Some(group) = self
            .row_groups
            .pop_front_if(|group| group.remaining_rows == 0)
        else {
            return false;
        };
        self.requested_groups -= 1;
        self.loaded_groups += 1;
        self.unmerged_sort_key_batches
            .extend(group.batches.into_values());
        self.let_next_group_be_decoded_when_few_keys_are_left();
        true
    }

    fn let_next_group_be_decoded_when_few_keys_are_left(&self) {
        if self.unmerged_sort_key_batches.len() <= KEY_BATCHES_LEFT_WHEN_NEXT_GROUP_IS_DECODED {
            let previous = self
                .decodable_groups
                .swap(self.loaded_groups + 1, std::sync::atomic::Ordering::Relaxed);
            if previous != self.loaded_groups + 1 {
                crate::types::metadata::note_decode_gate_opened();
            }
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
        self.let_next_group_be_decoded_when_few_keys_are_left();
        Ok(taken_keys)
    }
}
