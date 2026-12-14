//! One writer per table. Queue whole batches so only the next writer wakes
//! when a commit finishes. An exclusive request separates append batches.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, mpsc};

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
    Exclusive(mpsc::SyncSender<()>),
    Appends(AppendGroup, mpsc::SyncSender<AppendGroup>),
}

struct AppendGroup {
    added: WrittenFiles,
    waiters: Vec<mpsc::SyncSender<Result<(), Arc<Error>>>>,
}

/// The queue mutex is never held during I/O. Even if a writer panics,
/// dropping its turn hands ownership to the next writer.
pub(super) struct Turn<'a>(&'a CommitLock);

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let mut queue = self.0.queue.lock().unwrap();
        match queue.pending.pop_front() {
            Some(Pending::Exclusive(ready)) => ready.send(()).unwrap(),
            Some(Pending::Appends(group, ready)) => ready.send(group).unwrap(),
            None => queue.busy = false,
        }
    }
}

impl CommitLock {
    /// Claim the table for a single write without joining the queue.
    pub(super) fn take_if_idle(&self) -> Option<Turn<'_>> {
        let mut queue = self.queue.lock().unwrap();
        if queue.busy {
            return None;
        }
        queue.busy = true;
        Some(Turn(self))
    }

    pub(super) fn acquire_exclusive(&self) -> Turn<'_> {
        let mut queue = self.queue.lock().unwrap();
        if queue.busy {
            let (ready, wait) = mpsc::sync_channel(1);
            queue.pending.push_back(Pending::Exclusive(ready));
            drop(queue);
            wait.recv().unwrap();
        } else {
            queue.busy = true;
        }
        Turn(self)
    }

    pub(super) fn append(
        &self,
        added: WrittenFiles,
        commit: impl FnOnce(WrittenFiles) -> Result<()>,
    ) -> Result<()> {
        let mut queue = self.queue.lock().unwrap();
        if let Some(Pending::Appends(group, _)) = queue.pending.back_mut()
            && group.added.layout == added.layout
        {
            let (sender, receiver) = mpsc::sync_channel(1);
            group.added.files.extend(added.files);
            group.waiters.push(sender);
            drop(queue);
            // A disconnected channel means the leader unwound. Its write
            // may already be durable, so preserve this writer's uploads.
            return receiver
                .recv()
                .map_err(|_| Error::CommitterPanicked)?
                .map_err(Error::GroupCommit);
        }

        let group = AppendGroup {
            added,
            waiters: Vec::new(),
        };
        let group = if queue.busy {
            let (ready, wait) = mpsc::sync_channel(1);
            queue.pending.push_back(Pending::Appends(group, ready));
            drop(queue);
            wait.recv().unwrap()
        } else {
            queue.busy = true;
            drop(queue);
            group
        };
        let turn = Turn(self);
        let result = commit(group.added);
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
