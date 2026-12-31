//! The [`FetchingFilter`] operator, and the [`ReadProgress`] it sends to
//! the gates.

use super::gate::ReadsUnderWay;
use super::plan::FetchingFilterPlan;
use crate::reading::decoding::DecodedBatch;
use crate::reading::record_batch_metadata::{global_row_group, global_row_group_column};
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt32Type;
use dispatch::memory::SlabAllocator;
use dispatch::{
    Built, BuiltUnary, ChannelError, Filter, FilterFactory, MpscSender, OperatorBuildContext,
    OperatorIO, RowDelivery, RowSelection, SelectionScratch, Sender, Unary, UnaryFactory,
    UnaryResult,
};
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

/// How one decoded batch went. A `FetchingFilter` sends it to the gate of
/// the worker that took the batch's row group.
pub(super) struct ReadProgress {
    /// The index in the table of the row group the batch is of.
    pub(super) row_group_index: usize,
    /// How many rows the batch had.
    pub(super) rows_checked: usize,
    /// How many of them passed the conditions of the batch's read.
    pub(super) rows_passed: usize,
    /// The rows that passed, for the gate to keep for the row group's next
    /// read. `None` when no row passed, and in a last read, whose rows are
    /// emitted.
    pub(super) passing_rows: Option<RecordBatch>,
}

/// The wrapped filter operator sends the rows that pass here. It sends at
/// most one batch for each batch it is given.
impl Sender<RecordBatch> for ReadProgress {
    fn send(&mut self, passing_rows: RecordBatch) -> Result<(), ChannelError> {
        self.rows_passed = passing_rows.num_rows();
        self.passing_rows = Some(passing_rows);
        Ok(())
    }
}

/// Selects the rows of a batch that pass the conditions of its read. This
/// is the function the wrapped filter operator is given.
type SelectPassingRows = Box<
    dyn FnMut(&RecordBatch, &mut SlabAllocator, &mut SelectionScratch) -> UnaryResult<RowSelection>
        + Send,
>;

/// Builds one worker's [`FetchingFilter`].
pub(super) struct FetchingFilterFactory {
    pub(super) plan: Arc<FetchingFilterPlan>,
    pub(super) reads_under_way: ReadsUnderWay,
    /// For each worker, the sender to its gate.
    pub(super) gates: Vec<MpscSender<ReadProgress>>,
}

impl UnaryFactory<DecodedBatch, RecordBatch> for FetchingFilterFactory {
    type Unary = FetchingFilter;

    fn build_unary(self, context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        let conditions_of_reads = self.plan.conditions_of_reads.iter();
        let filters = conditions_of_reads.map(|(condition_groups, conditions)| {
            let mut selector = conditions.selector();
            // The rows that pass a batch are sent at once, not collected
            // with those of other batches: they belong to the batch's read.
            let filter = FilterFactory::<SelectPassingRows>(
                Box::new(
                    move |batch: &RecordBatch,
                          allocator: &mut SlabAllocator,
                          scratch: &mut SelectionScratch| {
                        selector.select(batch, allocator, scratch)
                    },
                ),
                RowDelivery::Immediate,
            );
            (condition_groups.clone(), filter.build_unary(context).inner)
        });
        Built::new(FetchingFilter {
            filters: filters.collect(),
            read_order_of_output_columns: self.plan.read_order_of_output_columns.clone(),
            reads_under_way: self.reads_under_way,
            gates: self.gates,
            allocator: SlabAllocator::new(false),
            rows_in_kept_batches: Vec::new(),
        })
    }
}

/// Checks each decoded batch against the conditions of its read, on
/// whichever worker decoded it (see the [module docs](super) for the whole
/// flow).
///
/// It wraps the filter operator that an ordinary scan has above it, once
/// for each range of condition groups a read may check. That operator
/// evaluates the conditions and copies the rows that pass. What happens to
/// those rows depends on the read:
///
/// - In the row group's last read, every column has been read. The rows
///   are emitted, with the filter columns the earlier reads brought.
/// - In an earlier read, some columns are still missing. The rows go to
///   the gate of the worker that took the row group, which keeps them
///   for the row group's next read.
///
/// Either way the gate is told how many rows the batch had, so that it
/// knows when the read has ended.
pub struct FetchingFilter {
    /// The filter operator that checks the conditions of a read, by the
    /// range of condition groups the read checks.
    filters: HashMap<Range<usize>, Filter<SelectPassingRows>>,
    /// Where each column the scan emits is among the columns of a row
    /// that has passed its last read (see
    /// `FetchingFilterPlan::read_order_of_output_columns`).
    read_order_of_output_columns: Vec<usize>,
    reads_under_way: ReadsUnderWay,
    /// For each worker, the sender to its gate.
    gates: Vec<MpscSender<ReadProgress>>,
    /// Allocates the copies of the filter columns the earlier reads
    /// brought.
    allocator: SlabAllocator,
    /// Scratch space of `Read::join_filter_columns`.
    rows_in_kept_batches: Vec<(u32, u32)>,
}

impl Unary<DecodedBatch, RecordBatch> for FetchingFilter {
    fn consume(
        &mut self,
        decoded: DecodedBatch,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let row_group_index = global_row_group(&decoded.batch).values();
        let row_group_index = row_group_index.as_primitive::<UInt32Type>().value(0) as usize;
        let read = self.reads_under_way.get(row_group_index);
        let mut progress = ReadProgress {
            row_group_index,
            rows_checked: decoded.batch.num_rows(),
            rows_passed: 0,
            passing_rows: None,
        };
        // The row group column is left out from here on. It is the same
        // for every row, and the filter would copy it for each row that
        // passes.
        let row_group_column = global_row_group_column(&decoded.batch);
        let other_columns =
            (0..decoded.batch.num_columns()).filter(|&column| column != row_group_column);
        let other_columns: Vec<usize> = other_columns.collect();
        let rows = decoded.batch.project(&other_columns);
        let rows = rows.expect("the columns are the batch's own");
        match self.filters.get_mut(&read.condition_groups) {
            Some(filter) => filter.consume(rows, &mut progress, io)?,
            // Earlier reads checked every condition. This read brings the
            // columns that were left, for rows that all pass.
            None => progress.send(rows)?,
        }

        if let Some(passing_rows) = progress.passing_rows.take() {
            let passing_rows = read.join_filter_columns(
                &passing_rows,
                &mut self.rows_in_kept_batches,
                &mut self.allocator,
            );
            if read.is_last {
                // The rows have every column. Emit the columns in the
                // scan's order, without the row position column.
                let output = passing_rows.project(&self.read_order_of_output_columns);
                sender.send(output.expect("a row that passed its last read has every column"))?;
            } else {
                progress.passing_rows = Some(passing_rows);
            }
        }
        self.gates[decoded.claiming_worker].send(progress)?;
        Ok(())
    }
}
