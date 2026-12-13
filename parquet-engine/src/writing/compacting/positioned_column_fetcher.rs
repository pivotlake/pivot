//! The operator that passes the merged rows on in output order and asks
//! for the pages of the columns outside the sort key.
//!
//! The merged rows arrive in output order. Each says which input row it
//! is: an input row group and a position in it. The output row groups are
//! written a fixed number at a time, one column after another, so the
//! merged rows are counted off in sets of that many output row groups.
//!
//! Every input file is sorted and the merge takes its rows in order. So
//! the rows of one input row group that fall in one set are one range of
//! positions. For each set, each column outside the sort key is asked for
//! once per input row group: those rows, and the pages that hold them.
//!
//! A column is asked for only while few enough columns are asked for and
//! not yet written out (see [`FlushedColumns`]).

use std::collections::{BTreeMap, VecDeque};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt32Type;
use dispatch::{
    Built, BuiltUnary, ChannelInputSender, MergedOutput, OperatorBuildContext, OperatorIO, Sender,
    Unary, UnaryFactory, WorkStatus,
};

use super::column_pages_request::ColumnPagesRequest;
use super::flushed_columns::FlushedColumns;
use super::sort_key_merge_executor::MergedSortKeys;
use crate::ParquetTable;
use crate::reading::record_batch_metadata::{global_row_group, row_index};

/// How many output row groups are written together, one column after
/// another.
const OUTPUT_ROW_GROUPS_WRITTEN_TOGETHER: usize = 16;

/// How many columns may be asked for and not yet written out.
pub(super) const COLUMNS_REQUESTED_AT_ONCE: usize = 5;

/// Rows that follow each other in the output.
#[derive(Debug)]
pub struct MergedRows {
    /// The place of the first of these rows in the output. The first output
    /// row is row 0.
    pub first_row: u64,
    /// The rows: the sort columns, then the scan's two columns that say
    /// which input row each row is, which are the input row group's index
    /// in the table and the row's position in it.
    pub rows: RecordBatch,
}

/// The rows of each input row group, by table index, that fall in the
/// output row groups written together.
type RowsOfInputRowGroups = BTreeMap<usize, Range<u32>>;

/// Receives the steps of the merge. It passes their rows on in output
/// order, each batch with its place in the output. It counts them off in
/// sets of output row groups written together, and asks for the other
/// columns of each set (see the [module](self)).
///
/// It runs on one worker, so that one fetcher sees every step.
pub(super) struct PositionedColumnFetcher {
    table: Arc<ParquetTable>,
    /// The columns outside the sort key, in schema order.
    other_columns: Vec<usize>,
    /// How many rows the output row groups written together have.
    rows_written_together: usize,
    /// Steps of the merge that arrived before an earlier step, by step
    /// number.
    steps_ahead: BTreeMap<usize, MergedOutput>,
    /// The number of the next step to pass on.
    next_step: usize,
    /// How many merged rows have been passed on.
    passed_row_count: u64,
    /// The rows of the set that merged rows are being counted into.
    arriving_rows: RowsOfInputRowGroups,
    /// How many merged rows that set has so far.
    arriving_row_count: usize,
    /// The sets that are complete and have columns not asked for yet,
    /// oldest first.
    rows_to_request: VecDeque<RowsOfInputRowGroups>,
    /// Which of `other_columns` is the next to ask for, for the oldest of
    /// `rows_to_request`.
    next_column: usize,
    /// How many columns have been asked for since the compaction started,
    /// counted the way [`FlushedColumns`] counts.
    requested_column_count: usize,
    flushed_columns: Arc<FlushedColumns>,
    requests: ChannelInputSender<ColumnPagesRequest>,
}

impl PositionedColumnFetcher {
    /// A fetcher of the columns of `table` that are not in `sort_columns`,
    /// for output row groups of `output_row_group_rows` rows. Its requests
    /// go to `requests`.
    pub(super) fn new(
        table: Arc<ParquetTable>,
        sort_columns: &[usize],
        output_row_group_rows: usize,
        flushed_columns: Arc<FlushedColumns>,
        requests: ChannelInputSender<ColumnPagesRequest>,
    ) -> Self {
        let other_columns = (0..table.schema().fields().len())
            .filter(|column| !sort_columns.contains(column))
            .collect();
        Self {
            table,
            other_columns,
            rows_written_together: OUTPUT_ROW_GROUPS_WRITTEN_TOGETHER * output_row_group_rows,
            steps_ahead: BTreeMap::new(),
            next_step: 0,
            passed_row_count: 0,
            arriving_rows: BTreeMap::new(),
            arriving_row_count: 0,
            rows_to_request: VecDeque::new(),
            next_column: 0,
            requested_column_count: 0,
            flushed_columns,
            requests,
        }
    }

    /// Stores one step of the merge. Returns the merged rows that are now
    /// next in output order, after counting them.
    fn store_merged_step(
        &mut self,
        step: usize,
        output: MergedOutput,
    ) -> dispatch::UnaryResult<Vec<MergedRows>> {
        self.steps_ahead.insert(step, output);
        let mut merged_rows = Vec::new();
        while let Some(output) = self.steps_ahead.remove(&self.next_step) {
            for batch in output.batches() {
                let rows = batch.batch().clone();
                self.count_merged_rows(&rows)?;
                let first_row = self.passed_row_count;
                self.passed_row_count += rows.num_rows() as u64;
                merged_rows.push(MergedRows { first_row, rows });
            }
            self.next_step += 1;
        }
        Ok(merged_rows)
    }

    /// Counts the rows of `merged` into the set being filled, and starts a
    /// new set each time one is full.
    fn count_merged_rows(&mut self, merged: &RecordBatch) -> dispatch::UnaryResult<()> {
        // The row group column holds one value per run of equal row
        // groups. Find the value of every row.
        let row_groups = global_row_group(merged);
        let rows: Vec<u32> = (0..merged.num_rows() as u32).collect();
        let row_group_values = row_groups.values().as_primitive::<UInt32Type>();
        let value_of_row = row_groups.get_physical_indices(&rows)?;
        let row_group_of_row: Vec<usize> = value_of_row
            .into_iter()
            .map(|value| row_group_values.value(value) as usize)
            .collect();
        let positions = row_index(merged).values();

        let mut first_row = 0;
        while first_row < merged.num_rows() {
            let room = self.rows_written_together - self.arriving_row_count;
            let rows_end = first_row + room.min(merged.num_rows() - first_row);
            // Consecutive rows of one input row group have consecutive
            // positions, so each such run widens that row group's range
            // once.
            let mut run_start = first_row;
            while run_start < rows_end {
                let row_group = row_group_of_row[run_start];
                let run_len = row_group_of_row[run_start..rows_end]
                    .iter()
                    .take_while(|&&other| other == row_group)
                    .count();
                let run_end = positions[run_start + run_len - 1] + 1;
                self.arriving_rows
                    .entry(row_group)
                    .and_modify(|rows| rows.end = run_end)
                    .or_insert(positions[run_start]..run_end);
                run_start += run_len;
            }
            self.arriving_row_count += rows_end - first_row;
            first_row = rows_end;
            if self.arriving_row_count == self.rows_written_together {
                self.finish_arriving_rows();
            }
        }
        Ok(())
    }

    /// Closes the set being filled, so that its columns can be asked for,
    /// and starts a new one. A table with no column outside the sort key
    /// has nothing to ask for.
    fn finish_arriving_rows(&mut self) {
        let rows = std::mem::take(&mut self.arriving_rows);
        self.arriving_row_count = 0;
        if !rows.is_empty() && !self.other_columns.is_empty() {
            self.rows_to_request.push_back(rows);
        }
    }

    /// Asks for columns of the complete sets, oldest set first, for as long
    /// as fewer than [`COLUMNS_REQUESTED_AT_ONCE`] columns are asked for
    /// and not yet written out. Returns whether it asked for anything.
    fn request_columns(&mut self) -> bool {
        let mut has_requested = false;
        while let Some(rows_of_row_groups) = self.rows_to_request.front() {
            let unflushed_column_count = self.requested_column_count - self.flushed_columns.count();
            if unflushed_column_count == COLUMNS_REQUESTED_AT_ONCE {
                break;
            }
            let column = self.other_columns[self.next_column];
            for (&row_group, rows) in rows_of_row_groups {
                let request = ColumnPagesRequest::new(&self.table, row_group, column, rows.clone());
                if self.requests.try_send(request).is_err() {
                    panic!("the request queue has room for every request of the columns asked for");
                }
            }
            has_requested = true;
            self.requested_column_count += 1;
            self.next_column += 1;
            if self.next_column == self.other_columns.len() {
                self.rows_to_request.pop_front();
                self.next_column = 0;
            }
        }
        has_requested
    }
}

impl UnaryFactory<MergedSortKeys, MergedRows> for PositionedColumnFetcher {
    type Unary = Self;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self> {
        Built::new(self)
    }
}

impl Unary<MergedSortKeys, MergedRows> for PositionedColumnFetcher {
    /// Store the step, pass on every batch that is next in order, then ask
    /// for the columns that can now be asked for.
    fn consume(
        &mut self,
        merged: MergedSortKeys,
        sender: &mut dyn Sender<MergedRows>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        for merged_rows in self.store_merged_step(merged.step, merged.output)? {
            sender.send(merged_rows)?;
        }
        self.request_columns();
        Ok(())
    }

    /// Ask for the columns that can now be asked for. A column being
    /// written out makes room for the next.
    fn run(
        &mut self,
        _sender: &mut dyn Sender<MergedRows>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<WorkStatus> {
        match self.request_columns() {
            true => Ok(WorkStatus::Ran),
            false => Ok(WorkStatus::Pending),
        }
    }

    /// Close the last set of rows, which is not full. Done once every
    /// column of every set has been asked for, and then the request queue
    /// is told that no more requests will come.
    fn finish(&mut self, _sender: &mut dyn Sender<MergedRows>) -> dispatch::UnaryResult<bool> {
        self.finish_arriving_rows();
        self.request_columns();
        if !self.rows_to_request.is_empty() {
            return Ok(false);
        }
        self.requests.close();
        Ok(true)
    }
}
