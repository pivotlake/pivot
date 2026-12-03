//! The operator that plans the sort key merge.

use arrow_array::RecordBatch;
use dispatch::{Built, BuiltUnary, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryFactory};

use super::sort_key_merge::{SortKeyMerge, SortKeyMergeJob};

/// Receives the decoded sort keys and plans the merge one step at a time
/// (see [`SortKeyMerge`]). Its output is jobs for the
/// [`SortKeyMergeExecutor`](super::sort_key_merge_executor::SortKeyMergeExecutor)s.
///
/// It runs on one worker, so that one planner sees all the sort keys.
pub(super) struct SortKeyMergePlanner {
    merge: SortKeyMerge,
}

impl SortKeyMergePlanner {
    /// A planner of `merge`.
    pub(super) fn new(merge: SortKeyMerge) -> Self {
        Self { merge }
    }
}

impl UnaryFactory<RecordBatch, SortKeyMergeJob> for SortKeyMergePlanner {
    type Unary = Self;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self> {
        Built::new(self)
    }
}

impl Unary<RecordBatch, SortKeyMergeJob> for SortKeyMergePlanner {
    /// Store the keys, then plan every step that is now possible.
    fn consume(
        &mut self,
        keys: RecordBatch,
        sender: &mut dyn Sender<SortKeyMergeJob>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        self.merge.store_arrived_keys(keys)?;
        while let Some(jobs) = self.merge.plan_next_step()? {
            for job in jobs {
                sender.send(job)?;
            }
        }
        Ok(())
    }
}
