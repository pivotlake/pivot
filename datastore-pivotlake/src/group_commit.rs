//! One writer per table. Queue whole batches so only the next writer wakes
//! when a commit finishes. An exclusive request separates append batches.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;

use crate::table::WrittenFiles;
use crate::{Error, Result};

#[derive(Default)]
pub(super) struct CommitLock {
    queue: Mutex<Queue>,
}

#[derive(Default)]
struct Queue {
    busy: bool,
    pending: VecDeque<Pending>,
}

enum Pending {
    Exclusive(oneshot::Sender<Turn>),
    Appends(AppendGroup, oneshot::Sender<(Turn, AppendGroup)>),
}

struct AppendGroup {
    added: WrittenFiles,
    waiters: Vec<oneshot::Sender<Result<(), Arc<Error>>>>,
}

/// Decide under the queue lock, then release it before awaiting the turn or result.
enum AppendTurn {
    Immediate(Turn, WrittenFiles),
    Lead(oneshot::Receiver<(Turn, AppendGroup)>),
    Follow(oneshot::Receiver<Result<(), Arc<Error>>>),
}

/// Send the turn itself so a cancelled receiver releases it even if it
/// disappears between being woken and polling its channel.
pub(super) struct Turn(Arc<CommitLock>);

impl Drop for Turn {
    fn drop(&mut self) {
        let next = {
            let mut queue = self.0.queue.lock().unwrap();
            loop {
                match queue.pending.pop_front() {
                    Some(Pending::Exclusive(ready)) if ready.is_closed() => continue,
                    Some(Pending::Appends(_, ready)) if ready.is_closed() => continue,
                    Some(next) => break next,
                    None => {
                        queue.busy = false;
                        return;
                    }
                }
            }
        };
        // Sending to a closed channel drops the turn. Release the mutex
        // first so that handoff can safely advance the queue again.
        let turn = Turn(Arc::clone(&self.0));
        match next {
            Pending::Exclusive(ready) => {
                let _ = ready.send(turn);
            }
            Pending::Appends(group, ready) => {
                let _ = ready.send((turn, group));
            }
        }
    }
}

impl CommitLock {
    pub(super) async fn acquire_exclusive(self: &Arc<Self>) -> Turn {
        let wait = {
            let mut queue = self.queue.lock().unwrap();
            if !queue.busy {
                queue.busy = true;
                return Turn(Arc::clone(self));
            }
            let (ready, wait) = oneshot::channel();
            queue.pending.push_back(Pending::Exclusive(ready));
            wait
        };
        wait.await.expect("the previous turn hands off to the next")
    }

    pub(super) async fn append<F>(
        self: &Arc<Self>,
        added: WrittenFiles,
        commit: impl FnOnce(WrittenFiles) -> F,
    ) -> Result<()>
    where
        F: Future<Output = Result<()>>,
    {
        let request = {
            let mut queue = self.queue.lock().unwrap();
            if !queue.busy {
                queue.busy = true;
                AppendTurn::Immediate(Turn(Arc::clone(self)), added)
            } else if let Some(Pending::Appends(group, ready)) = queue.pending.back_mut()
                && !ready.is_closed()
                && group.added.layout == added.layout
            {
                let (sender, receiver) = oneshot::channel();
                group.added.files.extend(added.files);
                group.waiters.push(sender);
                AppendTurn::Follow(receiver)
            } else {
                let (ready, wait) = oneshot::channel();
                let group = AppendGroup {
                    added,
                    waiters: Vec::new(),
                };
                queue.pending.push_back(Pending::Appends(group, ready));
                AppendTurn::Lead(wait)
            }
        };
        let (turn, group) = match request {
            AppendTurn::Immediate(_turn, added) => return commit(added).await,
            AppendTurn::Follow(result) => {
                // A disconnected channel means the leader unwound. Its write
                // may already be durable, so preserve this writer's uploads.
                return result
                    .await
                    .map_err(|_| Error::CommitterPanicked)?
                    .map_err(Error::GroupCommit);
            }
            AppendTurn::Lead(ready) => ready
                .await
                .expect("the previous turn hands off to the next"),
        };
        let result = commit(group.added).await;
        drop(turn);

        if group.waiters.is_empty() {
            return result;
        }
        let result = result.map_err(Arc::new);
        for waiter in group.waiters {
            let _ = waiter.send(result.clone());
        }
        result.map_err(Error::GroupCommit)
    }
}

#[cfg(feature = "test-support")]
impl crate::CatalogTable {
    /// Wait for `count` writers to queue behind [`Self::pause_commits`].
    pub fn wait_for_queued_commits(&self, count: usize) {
        use std::time::{Duration, Instant};

        let commits = self.commit_lock();
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let queued: usize = commits
                .queue
                .lock()
                .unwrap()
                .pending
                .iter()
                .map(|request| match request {
                    Pending::Exclusive(_) => 1,
                    Pending::Appends(group, _) => 1 + group.waiters.len(),
                })
                .sum();
            if queued >= count {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "only {queued} of {count} writers queued"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::{Context, Waker};

    #[tokio::test]
    async fn cancelling_before_or_after_handoff_releases_the_next_writer() {
        let lock = Arc::new(CommitLock::default());
        let held = lock.acquire_exclusive().await;
        let mut context = Context::from_waker(Waker::noop());
        let mut queued = Box::pin(lock.acquire_exclusive());
        let mut woken = Box::pin(lock.acquire_exclusive());
        let mut next = Box::pin(lock.acquire_exclusive());
        assert!(queued.as_mut().poll(&mut context).is_pending());
        assert!(woken.as_mut().poll(&mut context).is_pending());
        assert!(next.as_mut().poll(&mut context).is_pending());

        drop(queued);
        drop(held);
        drop(woken);
        assert!(next.as_mut().poll(&mut context).is_ready());
        assert!(
            std::pin::pin!(lock.acquire_exclusive())
                .poll(&mut context)
                .is_ready()
        );
    }
}
