//! Execute parallel merge tasks and label each batch with its output position.

use arrow_array::RecordBatch;
use dispatch::memory::SlabAllocator;
use dispatch::{OperatorIO, Sender, Unary};

use super::sort_key_merge::SortKeyMergeJob;

/// Consecutive rows in the sorted output.
#[derive(Debug)]
pub(super) struct MergedRows {
    /// Zero-based output position of the first row in this batch.
    pub first_row: u64,
    /// Sort columns followed by the input row group and row index.
    pub rows: RecordBatch,
}

#[derive(Default)]
pub(super) struct SortKeyMergeExecutor {
    allocator: Option<SlabAllocator>,
}

impl Unary<SortKeyMergeJob, MergedRows> for SortKeyMergeExecutor {
    fn consume(
        &mut self,
        job: SortKeyMergeJob,
        sender: &mut dyn Sender<MergedRows>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let (mut first_row, output) = match job {
            SortKeyMergeJob::AlreadySorted { first_row, output } => (first_row, output),
            SortKeyMergeJob::Task { first_row, task } => {
                let allocator = self
                    .allocator
                    .get_or_insert_with(|| SlabAllocator::new(false));
                // Only the last worker gets the complete merge in key order.
                let Some(output) = task.execute(allocator)? else {
                    return Ok(());
                };
                (first_row, output)
            }
        };
        for batch in output.into_batches() {
            let rows = batch.into_batch();
            let batch_row_count = rows.num_rows() as u64;
            sender.send(MergedRows { first_row, rows })?;
            first_row += batch_row_count;
        }
        Ok(())
    }
}
