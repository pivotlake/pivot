//! [`FetchingFilterState`]: what one worker's `FetchedRowGroupGate` and
//! `FetchingFilter` share.

use super::plan::FetchingFilterPlan;
use crate::RowGroupBuffer;
use crate::reading::record_batch_metadata::{
    global_row_group_column, row_index, row_position_column,
};
use crate::types::metadata::{QueryRowGroupMetadata, RowSelection};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{FieldRef, Schema};
use dispatch::arrays::concat_chunks;
use dispatch::memory::SlabAllocator;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// A row group gets a later read only when fewer than this fraction of its
/// rows are expected to pass the conditions checked so far.
///
/// Below this fraction, a second read that brings the other columns for
/// the passing rows only is cheaper than reading every column at once.
/// Above it, the second read would decode nearly as much as the first one
/// could have, so the first read brings everything.
const MAX_PASS_FRACTION_FOR_A_LATER_READ: f64 = 0.25;

/// A [`PassCount`] halves its counters once it has counted this many rows.
/// Recent row groups then weigh more than old ones.
const ROWS_COUNTED_BEFORE_HALVING: u64 = 1 << 22;

/// One worker's state in a scan with a `FetchingFilter`.
///
/// It holds what the worker has learned about the conditions, and the
/// row groups the worker has started and not finished. Two operators of
/// the worker use it:
///
/// - The `FetchedRowGroupGate` leaves each row group the worker takes
///   here, and gets its first read.
/// - The `FetchingFilter` records which rows of each read passed, ends
///   each read, and gets the row group's next read.
pub(super) struct FetchingFilterState {
    plan: Arc<FetchingFilterPlan>,
    /// One counter for each condition group: how many of the rows this
    /// worker checked against the group passed it.
    ///
    /// The counters belong to the worker, not to a row group. A new row
    /// group is therefore read the way the previous ones turned out.
    pub(super) pass_counts: Vec<PassCount>,
    /// The read under way for each row group this worker has started and
    /// not finished. The key is the row group's index in the table.
    ///
    /// An entry is created when the worker takes the fetched row group,
    /// and replaced when a read ends and the row group needs another.
    pub(super) reads: HashMap<usize, ReadInProgress>,
    /// The row groups as they were fetched: the bytes of every column, for
    /// every row. The key is the row group's index in the table.
    ///
    /// Each read of a row group takes its columns and pages from here, so
    /// only the first read waits for storage. An entry is held from the
    /// row group's first read until its last read starts. A row group
    /// whose first read is its last has none.
    fetched_row_groups: HashMap<usize, RowGroupBuffer>,
    /// The filter columns read so far, for the rows that passed every read
    /// that has ended. The key is the row group's index in the table.
    ///
    /// An entry is created when a row group's first read ends, and
    /// replaced when each later read ends. A row group in its first read
    /// has none.
    ///
    /// An entry holds the rows in several batches: one for each decoded
    /// batch of the last read that had passing rows. The batches are in
    /// ascending order of row position, and so are the rows in each.
    ///
    /// A batch holds the first columns in the plan's read order, as far as
    /// the reads have got. After them comes a last column with the
    /// position of each row in the row group ([`row_index`] reads it).
    ///
    /// Only columns that a condition reads are ever held here. The columns
    /// no condition reads come with a row group's last read, whose rows
    /// are emitted.
    filter_columns_of_passing_rows: HashMap<usize, Vec<RecordBatch>>,
    /// How many row groups of the scan are unfinished, over all workers.
    /// The scan's indexers do not finish while it is above 0, because an
    /// unfinished row group may send them another read.
    ///
    /// `start_first_read` adds 1 when a worker takes a row group.
    /// `end_read` subtracts 1 when the row group is finished.
    unfinished_row_groups: Arc<AtomicUsize>,
}

impl FetchingFilterState {
    pub(super) fn new(
        plan: Arc<FetchingFilterPlan>,
        unfinished_row_groups: Arc<AtomicUsize>,
    ) -> Self {
        Self {
            pass_counts: plan
                .condition_groups
                .iter()
                .map(|_| PassCount::default())
                .collect(),
            plan,
            reads: HashMap::new(),
            fetched_row_groups: HashMap::new(),
            filter_columns_of_passing_rows: HashMap::new(),
            unfinished_row_groups,
        }
    }

    /// Takes a row group this worker's `FetchedRowGroupGate` received,
    /// and returns its first read: the columns the first condition groups
    /// need, for every row.
    ///
    /// This plans the first read and counts the row group as unfinished.
    /// The row group is kept for its later reads, unless the first read is
    /// also the last.
    pub(super) fn start_first_read(&mut self, fetched: RowGroupBuffer) -> RowGroupBuffer {
        let row_group_index = fetched.metadata.index();
        let planned = self.plan_read(row_group_index, 0);
        let first_read = fetched.select_read(planned.metadata.clone());
        if !planned.is_last {
            self.fetched_row_groups.insert(row_group_index, fetched);
        }
        self.reads.insert(row_group_index, planned);
        self.unfinished_row_groups.fetch_add(1, Ordering::AcqRel);
        first_read
    }

    /// Plans one read of the row group at `row_group_index`: which columns
    /// it brings, for which rows, and which conditions the rows are
    /// checked against.
    ///
    /// `first_condition_group` is the first condition group the earlier
    /// reads did not check.
    ///
    /// The read takes condition groups in order. It stops once fewer than
    /// [`MAX_PASS_FRACTION_FOR_A_LATER_READ`] of the rows are expected to
    /// pass, going by this worker's `pass_counts`. It brings the columns
    /// those groups need, which are the next columns in the plan's read
    /// order.
    ///
    /// If the expected fraction never drops that low, the read brings
    /// every column that is left. That makes it the row group's last read.
    fn plan_read(&self, row_group_index: usize, first_condition_group: usize) -> ReadInProgress {
        let groups = &self.plan.condition_groups;
        let mut end_group = first_condition_group;
        let mut expected_pass_fraction = 1.0;
        while end_group < groups.len()
            && expected_pass_fraction >= MAX_PASS_FRACTION_FOR_A_LATER_READ
        {
            expected_pass_fraction *= self.pass_counts[end_group].estimate_pass_fraction();
            end_group += 1;
        }
        // The read is the last when a later read is not expected to pay
        // off, or when it leaves no column for a later read to bring.
        let column_count = self.plan.columns_in_read_order.column_indices.len();
        let end_column_of_groups = groups[end_group - 1].columns.end;
        let is_last = expected_pass_fraction >= MAX_PASS_FRACTION_FOR_A_LATER_READ
            || end_column_of_groups == column_count;
        let end_column = if is_last {
            column_count
        } else {
            end_column_of_groups
        };

        // A first read reads every row of the row group, starting from the
        // first column in read order. A later read reads the rows that
        // passed the earlier reads, starting from the column after the
        // filter columns those reads brought.
        let table = &self.plan.table;
        let filter_columns = self.filter_columns_of_passing_rows.get(&row_group_index);
        let first_column = filter_columns.map_or(0, |batches| row_position_column(&batches[0]));
        let (selection, row_count) = match filter_columns {
            None => {
                let row_count = table.row_groups[row_group_index].num_rows;
                (RowSelection::All, row_count as usize)
            }
            Some(batches) => {
                let row_positions = batches
                    .iter()
                    .flat_map(|batch| row_index(batch).values().iter().copied());
                let row_positions: Arc<[u32]> = row_positions.collect();
                let row_count = row_positions.len();
                (RowSelection::Indices(row_positions), row_count)
            }
        };
        let columns: Vec<usize> = (first_column..end_column).collect();
        let projection = self.plan.columns_in_read_order.select_outputs(&columns);
        ReadInProgress {
            metadata: QueryRowGroupMetadata::new(
                table,
                row_group_index,
                selection,
                Arc::new(projection),
            ),
            condition_groups: first_condition_group..end_group,
            is_last,
            rows_awaited: row_count,
            passing_rows: Vec::new(),
        }
    }

    /// Puts the columns of `batch` after the filter columns the earlier
    /// reads brought for the same rows. `batch` is one decoded batch of
    /// the read under way for the row group at `row_group_index`.
    ///
    /// The result is laid out like `filter_columns_of_passing_rows`: the
    /// first columns in the plan's read order, up to the last one this
    /// read brings, and then the row position column.
    ///
    /// `batch` holds the columns this read brings, then the row group
    /// column, then a last column that tells which rows it holds. In a
    /// first read, that is the position of each row in the row group. In a
    /// later read, it is the index of each row among the rows of the row
    /// group's `filter_columns_of_passing_rows`, and the rows of one batch
    /// are consecutive there.
    pub(super) fn stitch_to_filter_columns(
        &self,
        row_group_index: usize,
        batch: &RecordBatch,
        allocator: &mut SlabAllocator,
    ) -> RecordBatch {
        let mut fields: Vec<FieldRef> = Vec::new();
        let mut columns: Vec<ArrayRef> = Vec::new();
        // The filter columns of the same rows as `batch`.
        let filter_columns = self.filter_columns_of_passing_rows.get(&row_group_index);
        let filter_columns = filter_columns.map(|batches| {
            let first_row = row_index(batch).value(0) as usize;
            Self::collect_consecutive_rows(batches, first_row, batch.num_rows(), allocator)
        });
        if let Some(filter_columns) = &filter_columns {
            let column_count = row_position_column(filter_columns);
            fields.extend_from_slice(&filter_columns.schema_ref().fields()[..column_count]);
            columns.extend_from_slice(&filter_columns.columns()[..column_count]);
        }
        let column_count = global_row_group_column(batch);
        fields.extend_from_slice(&batch.schema_ref().fields()[..column_count]);
        columns.extend_from_slice(&batch.columns()[..column_count]);
        // The positions in the row group. In a later read, the filter
        // columns hold them.
        let rows_with_positions = filter_columns.as_ref().unwrap_or(batch);
        let position_column = row_position_column(rows_with_positions);
        fields.push(rows_with_positions.schema_ref().fields()[position_column].clone());
        columns.push(rows_with_positions.column(position_column).clone());
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .expect("each column comes with its own field")
    }

    /// Ends the read under way for the row group at `row_group_index`.
    /// The `FetchingFilter` calls this once every batch of the read has
    /// been checked.
    ///
    /// Returns the row group's next read, if it needs one. It does when
    /// the read was not its last and some row passed. This then keeps the
    /// filter columns of the rows that passed and plans the next read:
    /// more columns, for those rows only, taken from the row group as it
    /// was fetched. The caller sends the read on to be decoded.
    ///
    /// Otherwise the row group is finished, and nothing is kept for it.
    pub(super) fn end_read(&mut self, row_group_index: usize) -> Option<RowGroupBuffer> {
        let read = self.reads.remove(&row_group_index);
        let read = read.expect("the read that ends is under way");
        if read.is_last || read.passing_rows.is_empty() {
            self.filter_columns_of_passing_rows.remove(&row_group_index);
            self.fetched_row_groups.remove(&row_group_index);
            if self.unfinished_row_groups.fetch_sub(1, Ordering::AcqRel) == 1 {
                // This was the scan's last unfinished row group. The
                // indexers were waiting for it and may be parked, so wake
                // them to let them finish.
                dispatch::waker::waker_set().notify_all();
            }
            return None;
        }
        // The batches of a read arrive in any order. No batch is empty,
        // and no two batches hold the same row.
        let mut passing_rows = read.passing_rows;
        passing_rows.sort_unstable_by_key(|batch| row_index(batch).value(0));
        self.filter_columns_of_passing_rows
            .insert(row_group_index, passing_rows);
        let planned = self.plan_read(row_group_index, read.condition_groups.end);
        let fetched = &self.fetched_row_groups[&row_group_index];
        let next_read = fetched.select_read(planned.metadata.clone());
        if planned.is_last {
            self.fetched_row_groups.remove(&row_group_index);
        }
        self.reads.insert(row_group_index, planned);
        Some(next_read)
    }

    /// Returns `row_count` consecutive rows of `batches` as one batch,
    /// starting from row `first_row`. Rows are counted over the batches in
    /// order, as if the batches were one.
    ///
    /// Rows that all lie in one batch are returned as a slice of it.
    /// Rows spread over several batches are copied into a new batch.
    fn collect_consecutive_rows(
        batches: &[RecordBatch],
        mut first_row: usize,
        mut row_count: usize,
        allocator: &mut SlabAllocator,
    ) -> RecordBatch {
        let mut slices: Vec<RecordBatch> = Vec::new();
        for batch in batches {
            if row_count == 0 {
                break;
            }
            if first_row >= batch.num_rows() {
                first_row -= batch.num_rows();
                continue;
            }
            let rows_in_batch = row_count.min(batch.num_rows() - first_row);
            slices.push(batch.slice(first_row, rows_in_batch));
            first_row = 0;
            row_count -= rows_in_batch;
        }
        if slices.len() == 1 {
            return slices.swap_remove(0);
        }
        let schema = slices[0].schema();
        let columns = (0..schema.fields().len())
            .map(|column| {
                let chunks: Vec<ArrayRef> = slices
                    .iter()
                    .map(|slice| slice.column(column).clone())
                    .collect();
                concat_chunks(allocator, &chunks).expect("one read's batches share their types")
            })
            .collect();
        RecordBatch::try_new(schema, columns).expect("concatenated columns keep their types")
    }
}

/// How many rows were checked against one condition group, and how many of
/// them passed.
#[derive(Default)]
pub(super) struct PassCount {
    rows_checked: u64,
    rows_passed: u64,
}

impl PassCount {
    /// Adds the rows of one batch: `rows_checked` rows were checked against
    /// the group and `rows_passed` of them passed.
    pub(super) fn record(&mut self, rows_checked: usize, rows_passed: usize) {
        self.rows_checked += rows_checked as u64;
        self.rows_passed += rows_passed as u64;
        if self.rows_checked > ROWS_COUNTED_BEFORE_HALVING {
            self.rows_checked /= 2;
            self.rows_passed /= 2;
        }
    }

    /// Returns the fraction of rows expected to pass the group.
    ///
    /// Returns 0 for a group no row was checked against yet. A read then
    /// stops at that group and brings its columns alone, which is how the
    /// worker learns the real fraction.
    fn estimate_pass_fraction(&self) -> f64 {
        match self.rows_checked {
            0 => 0.0,
            rows_checked => self.rows_passed as f64 / rows_checked as f64,
        }
    }
}

/// One read of a row group, from when it is planned until its last batch
/// has been checked.
pub(super) struct ReadInProgress {
    /// What the read is decoded through. It names the columns and the rows
    /// of this read.
    pub(super) metadata: QueryRowGroupMetadata,
    /// The condition groups the rows of this read are checked against.
    pub(super) condition_groups: Range<usize>,
    /// Whether this is the row group's last read. A last read brings every
    /// column still missing, so the rows that pass it are complete and are
    /// emitted.
    pub(super) is_last: bool,
    /// How many rows of this read have not arrived in a batch yet. The
    /// read ends when this reaches 0.
    pub(super) rows_awaited: usize,
    /// The rows that passed this read's conditions so far, with the filter
    /// columns read so far and their row positions. Each decoded batch
    /// that has passing rows adds one entry.
    ///
    /// When the read ends, the entries become the row group's
    /// `filter_columns_of_passing_rows`. A last read emits its rows
    /// instead, so it keeps this empty.
    pub(super) passing_rows: Vec<RecordBatch>,
}
