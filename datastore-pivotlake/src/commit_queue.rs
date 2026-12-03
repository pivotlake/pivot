//! FIFO commit turns, with consecutive appends sharing one turn.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use tokio::runtime::Handle;
use tokio::sync::oneshot;

use crate::table::TableFile;
use crate::table_format::RemovedFile;
use crate::{Error, Result};

/// The files one caller asks a table's next version to remove and add.
pub(crate) struct FileChanges {
    pub removed: Vec<RemovedFile>,
    pub added: Vec<TableFile>,
    pub data_change: bool,
}

impl FileChanges {
    fn is_mergeable(&self) -> bool {
        self.removed.is_empty() && self.data_change
    }
}

/// The outcomes of the requests of one turn, one per request, in order.
pub(crate) type GroupOutcome = Pin<Box<dyn Future<Output = Vec<Result<()>>> + Send>>;

/// Commits the requests that share one turn.
pub(crate) type GroupCommitter = Box<dyn FnOnce(Vec<FileChanges>) -> GroupOutcome + Send>;

enum Request {
    /// File changes the queue commits for the caller.
    Commit {
        changes: FileChanges,
        /// What commits the turn this request is the first of.
        committer: GroupCommitter,
        outcome: oneshot::Sender<Result<()>>,
    },
    /// A turn the caller has to itself, doing its own work while it holds
    /// the lock it is granted.
    Lock {
        granted: oneshot::Sender<CommitLock>,
    },
}

impl Request {
    fn is_mergeable(&self) -> bool {
        matches!(self, Self::Commit { changes, .. } if changes.is_mergeable())
    }
}

pub(crate) struct QueuedRequest {
    request: Request,
    /// The runtime of the caller, which a turn this request is the first of
    /// runs on: a caller waiting for its outcome keeps that runtime alive.
    runtime: Handle,
}

#[derive(Default)]
pub(crate) struct QueueState {
    /// The requests no turn has taken yet, oldest first.
    pub(crate) pending: VecDeque<QueuedRequest>,
    /// Whether a turn is in progress, or about to be started.
    driving: bool,
}

/// The order in which one table's in-process writers commit. One turn runs
/// at a time, turns are taken oldest request first, and the appends queued
/// directly behind an append share its turn and its version. Every other
/// request commits alone.
///
/// A caller waits for its turn as a future, holding no thread. Each turn
/// runs as a task of its own, on the runtime of the caller whose request is
/// its first, and the turn that ends starts the next: a caller that stops
/// waiting neither stops its request from being committed nor holds up the
/// requests behind it.
///
/// A turn whose commit panics answers each of its requests with
/// [`Error::CommitterPanicked`], and a turn whose runtime shut down under
/// it leaves each of them with [`Error::CommitTurnAbandoned`]. The queue
/// carries on with the next request either way.
#[derive(Default)]
pub(crate) struct TableCommitQueue {
    pub(crate) state: Mutex<QueueState>,
}

/// Holds a table's commits to its holder alone: the queue starts no other
/// turn until this lock is dropped.
pub(crate) struct CommitLock {
    /// Dropped with the lock, which is what the queue waits for.
    _released: oneshot::Sender<()>,
}

/// Starts the queue's next turn when the turn holding it ends, however it
/// ends: finished, panicked, or dropped by a runtime that shut down.
struct TurnHandoff {
    queue: Arc<TableCommitQueue>,
}

impl Drop for TurnHandoff {
    fn drop(&mut self) {
        self.queue.start_next_turn();
    }
}

impl TableCommitQueue {
    /// Queue `changes` and wait for their outcome. The request shares a
    /// turn with the appends queued directly around it when it is an append
    /// itself, and the committer of the turn's first request commits them
    /// all, answering with one outcome per request, in order.
    ///
    /// Called on a Tokio runtime, which runs the turn this request is the
    /// first of.
    pub(crate) async fn commit(
        self: &Arc<Self>,
        changes: FileChanges,
        committer: GroupCommitter,
    ) -> Result<()> {
        let (outcome, received) = oneshot::channel();
        self.enqueue(Request::Commit {
            changes,
            committer,
            outcome,
        });
        received.await.unwrap_or(Err(Error::CommitTurnAbandoned))
    }

    /// Lock the table's commits for work the caller does itself, such as a
    /// metadata operation. The lock is granted in the queue's order, in a
    /// turn no other request shares, and that turn ends when the lock is
    /// dropped.
    ///
    /// Called on a Tokio runtime, which runs the turn.
    pub(crate) async fn lock(self: &Arc<Self>) -> Result<CommitLock> {
        let (granted, received) = oneshot::channel();
        self.enqueue(Request::Lock { granted });
        received.await.map_err(|_| Error::CommitTurnAbandoned)
    }

    fn enqueue(self: &Arc<Self>, request: Request) {
        let queued = QueuedRequest {
            request,
            runtime: Handle::current(),
        };
        let mut state = self.state.lock().unwrap();
        state.pending.push_back(queued);
        if state.driving {
            return;
        }
        state.driving = true;
        drop(state);
        self.start_next_turn();
    }

    /// Take the oldest request, with the appends directly behind it when it
    /// is an append, and run their turn as a task on the runtime of that
    /// request's caller. With no request left, no turn is in progress.
    fn start_next_turn(self: &Arc<Self>) {
        let (runtime, requests) = {
            let mut state = self.state.lock().unwrap();
            let Some(first) = state.pending.pop_front() else {
                state.driving = false;
                return;
            };
            let mergeable = first.request.is_mergeable();
            let mut requests = vec![first.request];
            while mergeable
                && state
                    .pending
                    .front()
                    .is_some_and(|next| next.request.is_mergeable())
            {
                requests.push(state.pending.pop_front().unwrap().request);
            }
            (first.runtime, requests)
        };
        // The task owns the handoff from before its first poll, so a
        // runtime that drops it unpolled still starts the next turn.
        let handoff = TurnHandoff {
            queue: Arc::clone(self),
        };
        runtime.spawn(async move {
            let _handoff = handoff;
            run_turn(requests).await;
        });
    }
}

/// Run the turn of `requests`: grant a lock request its lock and wait for
/// it to be dropped, or commit the file changes of its commit requests
/// together and send each its outcome. A caller that stopped waiting is not sent anything.
async fn run_turn(mut requests: Vec<Request>) {
    if matches!(requests[..], [Request::Lock { .. }]) {
        let Some(Request::Lock { granted }) = requests.pop() else {
            unreachable!("matched just above")
        };
        let (released, lock_dropped) = oneshot::channel();
        // A caller that stopped waiting drops the lock it is sent.
        if granted
            .send(CommitLock {
                _released: released,
            })
            .is_ok()
        {
            let _ = lock_dropped.await;
        }
        return;
    }
    let mut group_committer = None;
    let mut group_changes = Vec::with_capacity(requests.len());
    let mut outcomes = Vec::with_capacity(requests.len());
    for request in requests {
        let Request::Commit {
            changes,
            committer,
            outcome,
        } = request
        else {
            unreachable!("a lock request shares its turn with no other")
        };
        group_committer.get_or_insert(committer);
        group_changes.push(changes);
        outcomes.push(outcome);
    }
    let group_committer = group_committer.expect("a turn holds a request");
    let request_count = outcomes.len();
    // The commit runs as a task of its own, so its panic ends that task
    // and not the turn.
    let committed = tokio::spawn(async move {
        let results = group_committer(group_changes).await;
        assert_eq!(results.len(), request_count);
        results
    })
    .await;
    match committed {
        Ok(results) => {
            for (outcome, result) in outcomes.into_iter().zip(results) {
                let _ = outcome.send(result);
            }
        }
        Err(stopped) => {
            for outcome in outcomes {
                let error = if stopped.is_panic() {
                    Error::CommitterPanicked
                } else {
                    Error::CommitTurnAbandoned
                };
                let _ = outcome.send(Err(error));
            }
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
