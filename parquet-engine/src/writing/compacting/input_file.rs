//! One input file of a compaction and its sort keys that are in memory.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, Scalar};
use arrow_schema::ArrowError;
use dispatch::{OrderBy, RowComparer};
use planner::expression::CompareType;

use crate::ParquetTable;
use crate::row_group_stats::bounds_eliminate;
use crate::types::metadata::RowGroupMetadata;

/// One row group of an input file.
struct InputRowGroup {
    /// The row group's index in the table's row groups. The scan is asked
    /// for a row group by this index, and tags the keys it decodes with
    /// it.
    table_index: usize,
    metadata: Arc<RowGroupMetadata>,
}

/// One input file. Its sort keys are loaded one row group at a time, in
/// file order.
pub(super) struct InputFile {
    /// The file's row groups, in file order.
    row_groups: Vec<InputRowGroup>,
    /// The index, in `row_groups`, of the next row group to ask for. It
    /// always has rows, or is past the last row group.
    next_row_group: usize,
    /// Rows still to arrive of the row group being loaded. 0 when no row
    /// group is being loaded.
    rows_to_arrive: usize,
    /// The key batches that have arrived of the row group being loaded,
    /// by their first row. Batches arrive in any order.
    arriving_keys: BTreeMap<u32, RecordBatch>,
    /// The keys in memory that are not merged yet, in file order.
    loaded_keys: Vec<RecordBatch>,
}

impl InputFile {
    /// The files of `table`, in the order the table first lists them.
    /// Nothing is loaded yet.
    ///
    /// Row groups are of the same file if they have the same file
    /// location. Inside a file they are ordered by their index in it.
    pub(super) fn list_files_of(table: &ParquetTable) -> Vec<InputFile> {
        let mut files: Vec<InputFile> = Vec::new();
        let mut file_of_location: HashMap<String, usize> = HashMap::new();
        for (table_index, metadata) in table.row_groups().iter().enumerate() {
            let file = *file_of_location
                .entry(metadata.open_file.location())
                .or_insert(files.len());
            if file == files.len() {
                files.push(InputFile {
                    row_groups: Vec::new(),
                    next_row_group: 0,
                    rows_to_arrive: 0,
                    arriving_keys: BTreeMap::new(),
                    loaded_keys: Vec::new(),
                });
            }
            files[file].row_groups.push(InputRowGroup {
                table_index,
                metadata: metadata.clone(),
            });
        }
        for file in &mut files {
            file.row_groups
                .sort_by_key(|row_group| row_group.metadata.file_row_group_idx);
            file.skip_row_groups_without_rows();
        }
        files
    }

    /// The table indexes of all the file's row groups.
    pub(super) fn list_table_indexes(&self) -> impl Iterator<Item = usize> {
        self.row_groups
            .iter()
            .map(|row_group| row_group.table_index)
    }

    /// Move `next_row_group` past row groups with no rows. A scan returns
    /// nothing for them.
    fn skip_row_groups_without_rows(&mut self) {
        while self
            .row_groups
            .get(self.next_row_group)
            .is_some_and(|row_group| row_group.metadata.num_rows == 0)
        {
            self.next_row_group += 1;
        }
    }

    /// Whether the next row group can be asked for: the file has one
    /// left, and has no keys in memory or on their way.
    pub(super) fn can_load_next_row_group(&self) -> bool {
        self.next_row_group < self.row_groups.len() && !self.is_loading() && !self.has_loaded_keys()
    }

    /// Where the next row group starts: the footer's smallest value of
    /// table column `column`.
    ///
    /// Returns `None` if the row group may start anywhere: the footer has
    /// no such value, or does not say the column is free of NULLs. NULLs
    /// sort first, and the footer's smallest value does not count them.
    fn find_next_row_group_start(&self, column: usize) -> Option<Scalar<ArrayRef>> {
        let statistics = self.row_groups[self.next_row_group]
            .metadata
            .column_statistics(column)?;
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
        column: usize,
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
        column: usize,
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
    pub(super) fn find_next_row_group_end(&self, column: usize) -> Option<Scalar<ArrayRef>> {
        let statistics = self.row_groups[self.next_row_group]
            .metadata
            .column_statistics(column)?;
        statistics.max()
    }

    /// Record that the next row group is being asked for. Returns its
    /// table index, which the request names it by.
    pub(super) fn start_loading_next_row_group(&mut self) -> usize {
        let row_group = &self.row_groups[self.next_row_group];
        let table_index = row_group.table_index;
        self.rows_to_arrive = row_group.metadata.num_rows as usize;
        self.next_row_group += 1;
        self.skip_row_groups_without_rows();
        table_index
    }

    /// Store a batch of keys of the row group being loaded. `first_row` is
    /// the batch's first row within the row group. Once every row has
    /// arrived, the row group's keys count as loaded.
    pub(super) fn store_arrived_keys(&mut self, first_row: u32, keys: RecordBatch) {
        self.rows_to_arrive -= keys.num_rows();
        self.arriving_keys.insert(first_row, keys);
        if self.rows_to_arrive == 0 {
            let arrived_keys = std::mem::take(&mut self.arriving_keys);
            self.loaded_keys.extend(arrived_keys.into_values());
        }
    }

    /// Whether a row group was asked for and has not fully arrived.
    pub(super) fn is_loading(&self) -> bool {
        self.rows_to_arrive > 0
    }

    /// Whether the file has keys in memory that are not merged yet.
    pub(super) fn has_loaded_keys(&self) -> bool {
        !self.loaded_keys.is_empty()
    }

    /// The last key in memory, as a one-row batch.
    pub(super) fn slice_last_loaded_key(&self) -> RecordBatch {
        let last_batch = self
            .loaded_keys
            .last()
            .expect("only called for a file that has loaded keys");
        last_batch.slice(last_batch.num_rows() - 1, 1)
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
            &self.loaded_keys,
            std::slice::from_ref(max_sort_key),
        )?;
        let whole_batches = self
            .loaded_keys
            .iter()
            .enumerate()
            .take_while(|(batch, keys)| {
                let last_row = (*batch, keys.num_rows() - 1);
                comparer.compare(last_row, (0, 0)) != Ordering::Greater
            })
            .count();
        // Binary search in the next batch for its first row after the key.
        let mut rows_of_next_batch = 0;
        if let Some(keys) = self.loaded_keys.get(whole_batches) {
            let mut rows_end = keys.num_rows();
            while rows_of_next_batch < rows_end {
                let middle = rows_of_next_batch + (rows_end - rows_of_next_batch) / 2;
                match comparer.compare((whole_batches, middle), (0, 0)) {
                    Ordering::Greater => rows_end = middle,
                    _ => rows_of_next_batch = middle + 1,
                }
            }
        }

        let mut taken_keys: Vec<RecordBatch> = self.loaded_keys.drain(..whole_batches).collect();
        if rows_of_next_batch > 0 {
            let keys = &mut self.loaded_keys[0];
            taken_keys.push(keys.slice(0, rows_of_next_batch));
            *keys = keys.slice(rows_of_next_batch, keys.num_rows() - rows_of_next_batch);
        }
        Ok(taken_keys)
    }
}
