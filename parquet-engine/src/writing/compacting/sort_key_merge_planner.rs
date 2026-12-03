//! The operator that plans the sort key merge.

use arrow_array::RecordBatch;
use dispatch::{Built, BuiltUnary, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryFactory};

use super::sort_key_merge::{SortKeyMerge, SortKeyMergeJob};

/// Receives the decoded sort keys and plans the merge one step at a time
/// (see [`SortKeyMerge`]). Its output is jobs for the
/// [`SortKeyMergeExecutor`](super::sort_key_merge_executor::SortKeyMergeExecutor)s.
///
/// Every worker has a planner, but all sort keys are sent to one worker.
/// Only that worker's planner holds the merge.
pub(super) struct SortKeyMergePlanner {
    /// The merge. `None` on the workers that receive no sort keys.
    merge: Option<SortKeyMerge>,
}

impl SortKeyMergePlanner {
    /// One planner per worker. The planner of `planner_worker` gets
    /// `merge`.
    pub(super) fn create_for_workers(
        merge: SortKeyMerge,
        worker_count: usize,
        planner_worker: usize,
    ) -> Vec<Self> {
        let mut merge = Some(merge);
        (0..worker_count)
            .map(|worker| SortKeyMergePlanner {
                merge: match worker == planner_worker {
                    true => merge.take(),
                    false => None,
                },
            })
            .collect()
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
        let merge = self
            .merge
            .as_mut()
            .expect("sort keys are only sent to the worker whose planner holds the merge");
        merge.store_arrived_keys(keys)?;
        while let Some(jobs) = merge.plan_next_step()? {
            for job in jobs {
                sender.send(job)?;
            }
        }
        Ok(())
    }
}
