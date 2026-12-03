//! The operator that cuts the merged sort keys into output row groups.

use std::collections::BTreeMap;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt32Type;
use dispatch::{
    Built, BuiltUnary, MergedOutput, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryFactory,
};

use super::sort_key_merge_executor::MergedSortKeys;
use crate::reading::record_batch_metadata::{global_row_group, row_index};

/// Consecutive output rows that are consecutive rows of one input row
/// group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InputRun {
    /// The input row group's index in the table's row groups.
    pub row_group: u32,
    /// The position, in that row group, of the run's first row.
    pub first_row: u32,
    /// How many rows the run has.
    pub rows: u32,
}

/// One output row group.
#[derive(Debug)]
pub struct SortKeysRowGroup {
    /// The number of the row group. Output row groups are numbered from 0.
    pub row_group: usize,
    /// The row group's sort columns, in sort order. Rows are in output
    /// order.
    pub sort_keys: Vec<RecordBatch>,
    /// Which input rows the row group's rows are, in output order.
    pub runs: Vec<InputRun>,
}

/// Puts the steps of the merge back in order and cuts their rows into
/// output row groups of a fixed size. The last row group has the rows
/// left over.
///
/// Every worker has a cutter, but all steps are sent to one worker. Only
/// that worker's cutter does any work.
pub(super) struct SortKeysRowGroupCutter {
    /// Rows per output row group.
    row_group_rows: usize,
    /// How many sort columns a merged batch starts with. After them come
    /// the scan's two columns that say where each row is from.
    sort_column_count: usize,
    /// Steps that arrived before an earlier step, by step number.
    steps_ahead: BTreeMap<usize, MergedOutput>,
    /// The number of the next step to cut.
    next_step: usize,
    /// The row group being filled.
    open_row_group: SortKeysRowGroup,
    /// How many rows the row group being filled has so far.
    open_row_group_rows: usize,
}

impl SortKeysRowGroupCutter {
    /// A cutter that makes row groups of `row_group_rows` rows from merged
    /// batches with `sort_column_count` sort columns.
    pub(super) fn new(row_group_rows: usize, sort_column_count: usize) -> Self {
        Self {
            row_group_rows,
            sort_column_count,
            steps_ahead: BTreeMap::new(),
            next_step: 0,
            open_row_group: SortKeysRowGroup {
                row_group: 0,
                sort_keys: Vec::new(),
                runs: Vec::new(),
            },
            open_row_group_rows: 0,
        }
    }

    /// Add the rows of `merged` to the row group being filled. Sends each
    /// row group on as soon as it is full.
    fn append_merged_rows(
        &mut self,
        merged: &RecordBatch,
        sender: &mut dyn Sender<SortKeysRowGroup>,
    ) -> dispatch::UnaryResult<()> {
        let sort_columns: Vec<usize> = (0..self.sort_column_count).collect();
        // The row group column holds one value per run of equal row
        // groups. Find the value of every row.
        let row_groups = global_row_group(merged);
        let rows: Vec<u32> = (0..merged.num_rows() as u32).collect();
        let row_group_values = row_groups.values().as_primitive::<UInt32Type>();
        let value_of_row = row_groups.get_physical_indices(&rows)?;
        let row_group_of_row: Vec<u32> = value_of_row
            .into_iter()
            .map(|value| row_group_values.value(value))
            .collect();
        let positions = row_index(merged).values();

        let mut first_row = 0;
        while first_row < merged.num_rows() {
            let room = self.row_group_rows - self.open_row_group_rows;
            let rows = room.min(merged.num_rows() - first_row);
            let sort_keys = merged.slice(first_row, rows).project(&sort_columns)?;
            self.open_row_group.sort_keys.push(sort_keys);
            let rows_to_add = first_row..first_row + rows;
            let row_groups_to_add = &row_group_of_row[rows_to_add.clone()];
            let positions_to_add = &positions[rows_to_add];
            for (&row_group, &position) in row_groups_to_add.iter().zip(positions_to_add) {
                match self.open_row_group.runs.last_mut() {
                    Some(run)
                        if run.row_group == row_group && run.first_row + run.rows == position =>
                    {
                        run.rows += 1
                    }
                    _ => self.open_row_group.runs.push(InputRun {
                        row_group,
                        first_row: position,
                        rows: 1,
                    }),
                }
            }
            self.open_row_group_rows += rows;
            first_row += rows;
            if self.open_row_group_rows == self.row_group_rows {
                self.send_open_row_group(sender)?;
            }
        }
        Ok(())
    }

    /// Send the row group being filled on and start a new one.
    fn send_open_row_group(
        &mut self,
        sender: &mut dyn Sender<SortKeysRowGroup>,
    ) -> dispatch::UnaryResult<()> {
        let next_row_group = SortKeysRowGroup {
            row_group: self.open_row_group.row_group + 1,
            sort_keys: Vec::new(),
            runs: Vec::new(),
        };
        sender.send(std::mem::replace(&mut self.open_row_group, next_row_group))?;
        self.open_row_group_rows = 0;
        Ok(())
    }
}

impl UnaryFactory<MergedSortKeys, SortKeysRowGroup> for SortKeysRowGroupCutter {
    type Unary = Self;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self> {
        Built::new(self)
    }
}

impl Unary<MergedSortKeys, SortKeysRowGroup> for SortKeysRowGroupCutter {
    /// Store the step, then cut every step that is next in order.
    fn consume(
        &mut self,
        merged: MergedSortKeys,
        sender: &mut dyn Sender<SortKeysRowGroup>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        self.steps_ahead.insert(merged.step, merged.output);
        while let Some(output) = self.steps_ahead.remove(&self.next_step) {
            for batch in output.batches() {
                self.append_merged_rows(batch.batch(), sender)?;
            }
            self.next_step += 1;
        }
        Ok(())
    }

    /// Send the last row group, which is not full.
    fn finish(&mut self, sender: &mut dyn Sender<SortKeysRowGroup>) -> dispatch::UnaryResult<bool> {
        if self.open_row_group_rows > 0 {
            self.send_open_row_group(sender)?;
        }
        Ok(true)
    }
}
