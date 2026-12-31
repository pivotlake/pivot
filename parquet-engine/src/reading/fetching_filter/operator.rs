//! The [`FetchingFilter`] operator.

use super::plan::FetchingFilterPlan;
use super::state::{FetchingFilterState, PassCount};
use crate::reading::decoding::DecodedBatch;
use crate::reading::record_batch_metadata::global_row_group;
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt32Type;
use dispatch::arrays::take;
use dispatch::memory::SlabAllocator;
use dispatch::{
    Built, BuiltUnary, MpscSender, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryError,
    UnaryFactory, UnaryResult, WorkStatus,
};
use planner::compile::ExprEvalFn;
use planner::operator::ConditionMask;
use std::ops::Range;
use std::sync::{Arc, Mutex};

/// Builds one worker's [`FetchingFilter`].
pub(super) struct FetchingFilterFactory {
    plan: Arc<FetchingFilterPlan>,
    state: Arc<Mutex<FetchingFilterState>>,
    row_groups_needing_more_columns: MpscSender<usize>,
}

impl FetchingFilterFactory {
    /// Creates one factory for each worker. Worker `i` gets `states[i]`
    /// and `row_groups_needing_more_columns[i]`, which it shares with its fetcher.
    pub(super) fn create_for_workers(
        plan: &Arc<FetchingFilterPlan>,
        states: Vec<Arc<Mutex<FetchingFilterState>>>,
        row_groups_needing_more_columns: Vec<MpscSender<usize>>,
    ) -> Vec<Self> {
        let workers = states.into_iter().zip(row_groups_needing_more_columns);
        workers
            .map(|(state, row_groups_needing_more_columns)| Self {
                plan: plan.clone(),
                state,
                row_groups_needing_more_columns,
            })
            .collect()
    }
}

impl UnaryFactory<DecodedBatch, RecordBatch> for FetchingFilterFactory {
    type Unary = FetchingFilter;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        let conditions = self.plan.condition_groups.iter().map(|group| {
            let evaluators = group.conditions.iter();
            evaluators
                .map(|build_evaluator| build_evaluator())
                .collect()
        });
        Built::new(FetchingFilter {
            conditions: conditions.collect(),
            read_order_of_output_columns: self.plan.read_order_of_output_columns.clone(),
            state: self.state,
            row_groups_needing_more_columns: self.row_groups_needing_more_columns,
            allocator: SlabAllocator::new(false),
            passing_row_bits: Vec::new(),
            passing_row_indices: Vec::new(),
        })
    }
}

/// Checks the decoded batches of a scan against the filter's conditions
/// (see the [module docs](super) for the whole flow).
///
/// Each batch belongs to one read of one row group. The operator checks
/// the batch against the conditions of that read. What happens to the rows
/// that pass depends on the read:
///
/// - In the row group's last read, every column has been read. The rows
///   are emitted.
/// - In an earlier read, some columns are still missing. The rows are
///   kept in the worker's state, with the filter columns read so far.
///   When the read ends, the state plans the next read, and the operator
///   sends the row group back to this worker's fetcher.
pub struct FetchingFilter {
    /// This worker's evaluators of the conditions, for each condition
    /// group of the plan.
    conditions: Vec<Vec<ExprEvalFn>>,
    /// Where each column the scan emits is among the columns of a row
    /// that has passed its last read (see
    /// `FetchingFilterPlan::read_order_of_output_columns`).
    read_order_of_output_columns: Vec<usize>,
    /// The state this operator shares with this worker's fetcher. The two
    /// run on the same worker and never at the same time, so neither ever
    /// waits for the lock.
    state: Arc<Mutex<FetchingFilterState>>,
    /// Sends a row group back to this worker's fetcher for its next read.
    /// The value sent is the row group's index in the table.
    row_groups_needing_more_columns: MpscSender<usize>,
    /// Allocates the copies of the rows that pass.
    allocator: SlabAllocator,
    /// One bit for each row of the batch being checked. A bit is set while
    /// the row has passed every condition checked so far.
    passing_row_bits: Vec<u64>,
    /// The indices of the rows that passed, among the rows the last
    /// condition group was checked on.
    passing_row_indices: Vec<u32>,
}

impl FetchingFilter {
    /// Returns the rows of `rows` that pass every condition group in
    /// `condition_groups`. The rows keep their order.
    ///
    /// The groups are checked in order. After the last group, the rows
    /// that failed are left out of a copy of the rest. They are also left
    /// out after an earlier group that at most half of the rows passed, so
    /// that the next group is not evaluated on rows that have already
    /// failed.
    ///
    /// For each group, the number of rows checked and passed is added to
    /// `pass_counts`.
    fn select_passing_rows(
        &mut self,
        mut rows: RecordBatch,
        condition_groups: Range<usize>,
        pass_counts: &mut [PassCount],
    ) -> UnaryResult<RecordBatch> {
        let mut mask = ConditionMask::over(&mut self.passing_row_bits);
        let mut passing_row_count = rows.num_rows();
        for condition_group in condition_groups.clone() {
            let row_count = rows.num_rows();
            let rows_checked = passing_row_count;
            for evaluate in &mut self.conditions[condition_group] {
                let result = evaluate(&rows);
                let (result, _) = result.as_datum().get();
                let passes = result.as_boolean_opt().ok_or_else(|| {
                    let message = format!(
                        "a WHERE condition evaluated to {}, not BOOLEAN",
                        result.data_type()
                    );
                    UnaryError::Operator(message.into())
                })?;
                passing_row_count = mask.intersect(passes, row_count);
            }
            pass_counts[condition_group].record(rows_checked, passing_row_count);
            if passing_row_count == 0 {
                return Ok(rows.slice(0, 0));
            }
            let is_last_group = condition_group + 1 == condition_groups.end;
            let have_most_rows_failed = passing_row_count <= row_count / 2;
            if passing_row_count < row_count && (is_last_group || have_most_rows_failed) {
                mask.collect_indices(&mut self.passing_row_indices);
                let columns = rows.columns().iter().map(|column| {
                    take(&mut self.allocator, column, &self.passing_row_indices)
                        .expect("the rows are in bounds")
                });
                rows = RecordBatch::try_new(rows.schema(), columns.collect())
                    .expect("taken columns keep their types");
                mask = ConditionMask::over(&mut self.passing_row_bits);
            }
        }
        Ok(rows)
    }
}

impl Unary<DecodedBatch, RecordBatch> for FetchingFilter {
    /// Checks one decoded batch, then emits or keeps the rows that pass
    /// (see [`FetchingFilter`]).
    fn consume(
        &mut self,
        decoded: DecodedBatch,
        sender: &mut dyn Sender<RecordBatch>,
        _io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        // The `Arc` is cloned so that the lock guard does not borrow
        // `self`, which the calls below need mutably.
        let state = self.state.clone();
        let mut state = state.lock().expect("no holder of the state panics");
        let state = &mut *state;
        // Every row of a batch is in the same row group.
        let row_groups_of_batch = global_row_group(&decoded.batch).values();
        let row_group_index = row_groups_of_batch.as_primitive::<UInt32Type>().value(0) as usize;
        let rows =
            state.stitch_to_filter_columns(row_group_index, &decoded.batch, &mut self.allocator);
        let row_count = rows.num_rows();
        let read = state.reads.get_mut(&row_group_index);
        let read = read.expect("a batch belongs to a read this worker has under way");

        let condition_groups = read.condition_groups.clone();
        let passing_rows =
            self.select_passing_rows(rows, condition_groups, &mut state.pass_counts)?;
        if passing_rows.num_rows() > 0 {
            if read.is_last {
                // The rows have every column. Emit the columns in the
                // scan's order, without the row position column.
                let output = passing_rows.project(&self.read_order_of_output_columns);
                sender.send(output.expect("a row that passed its last read has every column"))?;
            } else {
                read.passing_rows.push(passing_rows);
            }
        }
        read.rows_awaited -= row_count;
        if read.rows_awaited == 0 && state.end_read(row_group_index) {
            self.row_groups_needing_more_columns.send(row_group_index)?;
        }
        Ok(())
    }

    /// Ends a read that will get no batch, if there is one. `consume` ends
    /// a read when its last batch arrives, so a read without batches has
    /// to be ended here.
    ///
    /// A read gets no batch when a dictionary shows that no row of the row
    /// group can match (the range cutter then marks its metadata pruned),
    /// or when the row group has no row.
    fn run(
        &mut self,
        _sender: &mut dyn Sender<RecordBatch>,
        _io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        let state = self.state.clone();
        let mut state = state.lock().expect("no holder of the state panics");
        let mut reads = state.reads.iter();
        let without_batch =
            reads.find(|(_, read)| read.rows_awaited == 0 || read.metadata.is_pruned());
        let Some((&row_group_index, _)) = without_batch else {
            return Ok(WorkStatus::Pending);
        };
        if state.end_read(row_group_index) {
            self.row_groups_needing_more_columns.send(row_group_index)?;
        }
        Ok(WorkStatus::Ran)
    }
}
