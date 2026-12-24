//! The [`DeleteReadHandoff`]: where one worker's fetcher holds the reads of
//! deleted positions that have come back, and how it hands them on to the
//! stages that gather the positions (see
//! [`crate::reading::deleted_positions`]).

use crate::reading::deleted_positions::FetchedPositions;
use crate::reading::fetching::table_source::{
    FileAwaitingDeletes, FilesAwaitingDeletes, FilesAwaitingDeletesFactory,
};
use crate::types::metadata::QueryRowGroupMetadata;
use crossbeam_deque::{Injector, Steal};
use dispatch::{Sender, SharedWorkQueueChannelFactory, SharedWorkQueueSender, WorkStatus};
use std::sync::Arc;

/// The reads of deleted positions of a scan that have come back and wait
/// to be handed on, oldest first, by the node of the worker that asked for
/// them. A worker hands on those of its node first, whichever of its
/// workers asked, then those of another node.
///
/// A read waits while its node has an in-memory row group to take, and a
/// worker of any node may be the one to take the last of those, which wakes
/// nobody. So no read is left to the workers of its node alone: whichever
/// worker takes that row group comes to the read itself, on the turn it
/// finds nothing else to do.
struct FetchedPositionsQueues {
    by_node: Box<[Injector<FetchedPositions>]>,
}

impl FetchedPositionsQueues {
    fn new(node_count: usize) -> Self {
        Self {
            by_node: (0..node_count).map(|_| Injector::new()).collect(),
        }
    }

    /// Keep `fetched`, asked for by a worker of `node`, for any worker of
    /// the node to hand on.
    fn push(&self, node: usize, fetched: FetchedPositions) {
        self.by_node[node].push(fetched);
        // A push into a queue, unlike a channel send, wakes nobody.
        dispatch::waker::waker_set().notify_one_near(node);
    }

    /// Take the oldest read waiting on `node`.
    fn take(&self, node: usize) -> Option<FetchedPositions> {
        loop {
            match self.by_node[node].steal() {
                Steal::Success(fetched) => return Some(fetched),
                Steal::Empty => return None,
                Steal::Retry => {}
            }
        }
    }

    /// Take the oldest read waiting on `node`, or with none there, on the
    /// next node in turn that has one. A node `can_hand_on` is false of is
    /// passed over.
    fn take_from_any_node(
        &self,
        node: usize,
        can_hand_on: impl Fn(usize) -> bool,
    ) -> Option<FetchedPositions> {
        let node_count = self.by_node.len();
        (0..node_count)
            .map(|offset| (node + offset) % node_count)
            .filter(|&node| can_hand_on(node))
            .find_map(|node| self.take(node))
    }

    fn is_empty(&self) -> bool {
        self.by_node.iter().all(Injector::is_empty)
    }
}

/// Builds one worker's [`DeleteReadHandoff`]: the files of a table scan
/// whose positions are still to be read, where the reads that have come
/// back wait, and the worker's end of the queue such a read is handed on
/// through.
pub struct DeleteReadHandoffFactory {
    files: FilesAwaitingDeletesFactory,
    waiting_positions: Arc<FetchedPositionsQueues>,
    fetched_channel: SharedWorkQueueChannelFactory<FetchedPositions>,
}

impl DeleteReadHandoffFactory {
    /// One factory for each of `fetched_channels`, a worker's end of the
    /// queue the reads of the positions of `files` are handed on through.
    /// The reads that have come back wait in queues the workers share, one
    /// for each of the scan's `node_count` nodes.
    pub(crate) fn create_for_workers(
        files: &FilesAwaitingDeletesFactory,
        fetched_channels: Vec<SharedWorkQueueChannelFactory<FetchedPositions>>,
        node_count: usize,
    ) -> Vec<Self> {
        let waiting_positions = Arc::new(FetchedPositionsQueues::new(node_count));
        let factories = fetched_channels.into_iter().map(|fetched_channel| Self {
            files: files.clone(),
            waiting_positions: waiting_positions.clone(),
            fetched_channel,
        });
        factories.collect()
    }

    /// Runs on the worker thread: the handoff snapshots which node's queues
    /// are local to the worker.
    pub(super) fn build(self) -> DeleteReadHandoff {
        DeleteReadHandoff {
            files: self.files.build(),
            waiting_positions: self.waiting_positions,
            fetched_sender: self.fetched_channel.build_sender(),
            numa_node_idx: dispatch::worker::current_node(),
        }
    }
}

/// What one worker's fetcher reads a table scan's deleted positions with.
/// It holds each read of positions that has come back until the worker's
/// node has no in-memory row group left to take, then hands it on to the
/// stages that gather the positions. The files are claimed, and their row
/// groups released, through `files`.
pub struct DeleteReadHandoff {
    /// The files with row groups that wait for a read of their deleted
    /// positions.
    pub(super) files: FilesAwaitingDeletes,
    /// The reads of positions that have come back, waiting to be handed on
    /// until no in-memory row group is left.
    waiting_positions: Arc<FetchedPositionsQueues>,
    /// Where a read of positions that has come back is handed on, for any
    /// worker to decode.
    fetched_sender: SharedWorkQueueSender<FetchedPositions>,
    /// Index of this worker's node's queues of row groups.
    numa_node_idx: usize,
}

impl DeleteReadHandoff {
    /// The first row group of `file` that is in memory, holding the deleted
    /// rows the cache of deleted rows keeps of the file (see
    /// [`FilesAwaitingDeletes::take_cached_deleted_rows`]).
    pub(super) fn take_cached_deleted_rows(
        &self,
        file: FileAwaitingDeletes,
    ) -> Option<QueryRowGroupMetadata> {
        self.files
            .take_cached_deleted_rows(file, self.numa_node_idx)
    }

    /// Keep a read of deleted positions that has come back, with those of
    /// this worker's node, until a worker hands it on.
    pub(super) fn keep_fetched_positions(&self, fetched: FetchedPositions) {
        self.waiting_positions.push(self.numa_node_idx, fetched);
    }

    /// Hand on the oldest read of deleted positions that has come back to a
    /// worker of this one's node, for any worker to decode, or with none
    /// waiting there, one that has come back to a worker of another node.
    /// None is handed on while this worker's node has an in-memory row group
    /// to take: the worker that found none may only have lost it to another.
    /// Nor is a read of a node that has one, which is taken first by its own
    /// workers or by this one.
    pub(super) fn hand_on_fetched_positions(&mut self) -> dispatch::UnaryResult<WorkStatus> {
        let files = &self.files;
        if files.should_prioritize_in_memory_work(self.numa_node_idx) {
            return Ok(WorkStatus::Pending);
        }
        let fetched = self
            .waiting_positions
            .take_from_any_node(self.numa_node_idx, |node| {
                !files.should_prioritize_in_memory_work(node)
            });
        let Some(fetched) = fetched else {
            return Ok(WorkStatus::Pending);
        };
        self.fetched_sender.send(fetched)?;
        Ok(WorkStatus::Ran)
    }

    /// Whether an in-memory row group of the worker's node is still to be
    /// taken.
    pub(super) fn awaits_in_memory_row_groups(&self) -> bool {
        self.files
            .should_prioritize_in_memory_work(self.numa_node_idx)
    }

    /// Whether a read of deleted positions that has come back, to a worker
    /// of any node, still waits to be handed on.
    pub(super) fn has_waiting_positions(&self) -> bool {
        !self.waiting_positions.is_empty()
    }
}
