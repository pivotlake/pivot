//! FIFO commit turns, with consecutive appends sharing one turn.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, PoisonError};

use object_storage::ObjectPath;

use crate::table::TableFile;
use crate::table_format::{PartitionHandle, RemovedFile};
use crate::{Error, Result};

/// The files one caller asks a table's next version to remove and add.
pub(crate) struct FileChanges {
    pub removed: Vec<(PartitionHandle, ObjectPath)>,
    pub added: Vec<TableFile>,
    pub data_change: bool,
}

impl FileChanges {
    pub(crate) fn new(
        removed: &[RemovedFile<'_>],
        added: Vec<TableFile>,
        data_change: bool,
    ) -> Self {
        Self {
            removed: removed
                .iter()
                .map(|file| (file.partition.clone(), file.path.clone()))
                .collect(),
            added,
            data_change,
        }
    }

    fn is_mergeable(&self) -> bool {
        self.removed.is_empty() && self.data_change
    }
}

type ResultSlot = Arc<Mutex<Option<Result<()>>>>;

enum Request {
    Files(FileChanges),
    Exclusive,
}

impl Request {
    fn is_mergeable(&self) -> bool {
        matches!(self, Self::Files(changes) if changes.is_mergeable())
    }
}

pub(crate) struct QueuedRequest {
    request: Request,
    result: ResultSlot,
}

#[derive(Default)]
pub(crate) struct QueueState {
    /// The requests no turn has taken yet, oldest first.
    pub(crate) pending: VecDeque<QueuedRequest>,
    /// Whether a turn is in progress.
    active: bool,
}

/// The order in which one table's in-process writers commit. One turn runs
/// at a time, turns are taken oldest request first, and the appends queued
/// directly behind an append share its turn and its version. Every other
/// request commits alone.
///
/// A turn that ends in a panic ends like any other: the queue is free for
/// the next request, and the requests no turn has taken yet are led as
/// usual. The requests the panicked turn took and left without an outcome
/// are answered with [`Error::CommitterPanicked`].
#[derive(Default)]
pub(crate) struct TableCommitQueue {
    pub(crate) state: Mutex<QueueState>,
    changed: Condvar,
}

enum Turn<'queue> {
    Completed(Result<()>),
    Leader(CommitTurn<'queue>, Vec<QueuedRequest>),
}

/// Exclusive access until this turn is dropped.
pub(crate) struct CommitTurn<'queue> {
    queue: &'queue TableCommitQueue,
}

impl Drop for CommitTurn<'_> {
    fn drop(&mut self) {
        let mut state = self.queue.state.lock().unwrap();
        state.active = false;
        self.queue.changed.notify_all();
    }
}

/// The result slots of the requests one turn took. Dropped while the
/// leader's thread is panicking, it answers every request still without an
/// outcome with [`Error::CommitterPanicked`], so that no writer waits for
/// an outcome nobody is left to give. It is dropped before the turn, whose
/// end is what wakes the waiting writers.
struct TurnOutcomes {
    slots: Vec<ResultSlot>,
}

impl Drop for TurnOutcomes {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            return;
        }
        for slot in &self.slots {
            slot.lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get_or_insert(Err(Error::CommitterPanicked));
        }
    }
}

impl TableCommitQueue {
    /// Wait for this request's turn and return its outcome. The caller whose
    /// request heads the queue when no turn is in progress leads the turn: it
    /// runs `commit` on its request and the appends queued directly behind
    /// it, and `commit` answers with one outcome per request, in order. Every
    /// other caller waits for the leader of its turn to hand it its outcome.
    ///
    /// When `commit` panics, the panic carries on through the leader, and
    /// every other request of the turn still without an outcome is answered
    /// with [`Error::CommitterPanicked`]: whether its files were committed
    /// is unknown.
    pub(crate) fn commit(
        &self,
        changes: FileChanges,
        commit: impl FnOnce(Vec<FileChanges>) -> Vec<Result<()>>,
    ) -> Result<()> {
        match self.wait_for_turn(Request::Files(changes)) {
            Turn::Completed(result) => result,
            Turn::Leader(turn, requests) => {
                let (changes, slots): (Vec<_>, Vec<_>) = requests
                    .into_iter()
                    .map(|queued| {
                        let Request::Files(changes) = queued.request else {
                            unreachable!("a file commit leads only file requests")
                        };
                        (changes, queued.result)
                    })
                    .unzip();
                // Declared after `turn`, so an unwinding panic drops the
                // outcomes first and the turn, which wakes the waiters, last.
                let outcomes = TurnOutcomes { slots };
                let results = commit(changes);
                assert_eq!(results.len(), outcomes.slots.len());
                for (slot, result) in outcomes.slots.iter().zip(results) {
                    *slot.lock().unwrap() = Some(result);
                }
                let result = outcomes.slots[0].lock().unwrap().take().unwrap();
                drop(outcomes);
                drop(turn);
                result
            }
        }
    }

    /// Take an unmerged turn for a metadata operation. The turn ends when
    /// it is dropped, a panic of its holder included.
    pub(crate) fn acquire_turn(&self) -> CommitTurn<'_> {
        match self.wait_for_turn(Request::Exclusive) {
            Turn::Leader(turn, _) => turn,
            Turn::Completed(_) => unreachable!("an exclusive request leads its own turn"),
        }
    }

    fn wait_for_turn(&self, request: Request) -> Turn<'_> {
        let result: ResultSlot = Arc::default();
        let mut state = self.state.lock().unwrap();
        state.pending.push_back(QueuedRequest {
            request,
            result: Arc::clone(&result),
        });
        loop {
            if let Some(result) = result.lock().unwrap().take() {
                return Turn::Completed(result);
            }
            if !state.active
                && state
                    .pending
                    .front()
                    .is_some_and(|front| Arc::ptr_eq(&front.result, &result))
            {
                state.active = true;
                let first = state.pending.pop_front().unwrap();
                let mergeable = first.request.is_mergeable();
                let mut requests = vec![first];
                while mergeable
                    && state
                        .pending
                        .front()
                        .is_some_and(|next| next.request.is_mergeable())
                {
                    requests.push(state.pending.pop_front().unwrap());
                }
                return Turn::Leader(CommitTurn { queue: self }, requests);
            }
            state = self.changed.wait(state).unwrap();
        }
    }
}

/// Keep the original error and its commit certainty for every group member.
pub(crate) fn share_result(result: Result<()>, count: usize) -> Vec<Result<()>> {
    if count == 1 {
        return vec![result];
    }
    let shared = result.map_err(Arc::new);
    (0..count)
        .map(|_| shared.clone().map_err(Error::SharedCommit))
        .collect()
}
