//! The operator that does the work of the sort key merge.

use dispatch::memory::SlabAllocator;
use dispatch::{MergedOutput, OperatorIO, Sender, Unary};

use super::sort_key_merge::SortKeyMergeJob;

/// The keys of one step, in order. Each row also says which input row
/// group it is from and its position there.
pub(super) struct MergedSortKeys {
    /// The number of the step. Steps can finish out of order.
    pub(super) step: usize,
    pub(super) output: MergedOutput,
}

/// Does one job per turn, on any worker. A task compares the keys of its
/// key range and copies them out in order. When the last task of a step
/// finishes, the whole step's output is sent on.
#[derive(Default)]
pub(super) struct SortKeyMergeExecutor {
    /// Memory for the merged keys. Created on first use.
    allocator: Option<SlabAllocator>,
}

impl Unary<SortKeyMergeJob, MergedSortKeys> for SortKeyMergeExecutor {
    fn consume(
        &mut self,
        job: SortKeyMergeJob,
        sender: &mut dyn Sender<MergedSortKeys>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        match job {
            SortKeyMergeJob::Merged(merged) => sender.send(merged)?,
            SortKeyMergeJob::Task { step, task } => {
                let allocator = self
                    .allocator
                    .get_or_insert_with(|| SlabAllocator::new(false));
                if let Some(output) = task.execute(allocator)? {
                    sender.send(MergedSortKeys { step, output })?;
                }
            }
        }
        Ok(())
    }
}
