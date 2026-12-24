//! The [`RowGroupFetcher`]: drives the column-chunk IO for in-flight row groups.
//!
//! It accepts claimed row groups, as their metadata
//! ([`QueryRowGroupMetadata`]) or as the claims of a table scan, which it
//! builds the metadata for (see [`FetcherInput`]), takes the pages
//! the decompressed cache already holds for each one, and reads the rest of
//! its projected column chunks — local files via io_uring disk reads, remote
//! objects via HTTP range reads on the same ring. Non-key compaction reads keep
//! completed buffers compressed until the shared release order allows them through. The
//! slot/routing/in-flight bookkeeping lives in the dispatch requester; this
//! type retains only the [`RowGroupRequest`] keyed by the logical request id.
//!
//! Row groups reach the fetcher from three places:
//!
//! - Those expected to be in memory arrive on its input channel and are taken
//!   on the worker's CPU turn, which reaches the fetcher only when nothing
//!   further down the pipeline has work. One that is in memory is sent on
//!   straight away. One that needs a read after all is not read there: it is
//!   pushed to the queue of uncached row groups, below. A file that
//!   arrives there first has its deleted rows taken from the cache of
//!   deleted rows (see [Deleted positions](#deleted-positions)).
//! - Those expected to need a read wait in a receiver the fetcher holds
//!   itself.
//! - The uncached row groups, shared by every worker's fetcher, are kept in
//!   the order they were found.
//!
//! The next read asked for is always an uncached row group when there is one,
//! and only then one expected to need a read: the cache holds part of an
//! uncached row group, so its read is the smaller one and those pages are
//! there to be used before they are evicted. A plain scan asks for the next
//! read whenever the worker saturates the available IO, ahead of its CPU work,
//! so the read is on its way before the worker needs it. A Top-N scan asks
//! only on the CPU turn, once no in-memory row group is left: a row group it
//! asks for early is judged against a boundary that has not tightened yet,
//! and is read for nothing.
//!
//! Every read counts its row group's projected bytes against the worker's
//! read-ahead budget for the medium the table is read from (see
//! [`dispatch::io::ReadAheadBudget`] and
//! [`ParquetTable::get_read_medium`](crate::ParquetTable::get_read_medium)),
//! and the fetcher asks for one only while that budget has room.
//!
//! A row group whose read has come back is not sent on at once. It waits in
//! the fetcher, still counted against the budget, and is sent on once no
//! in-memory row group is left, so what is in memory is worked on first.
//!
//! # Deleted positions
//!
//! A table scan's fetcher also reads the positions a table format deleted
//! from a file, for the row groups that wait for a read of them (see
//! [`FilesAwaitingDeletes`]): every row group of a file whose deleted rows
//! no cache seemed to hold when the scan's queues were filled, which the
//! fetcher claims as it claims a read, and every row group of a file the
//! cache of deleted rows seemed to keep the rows of and keeps no longer
//! when a fetcher is handed the file. It is then the only
//! one to read, for those row groups, the objects the file's positions are
//! stored in. It decodes none of them: each read that has come back is
//! handed on to the stages that gather the positions (see
//! [`crate::reading::deleted_positions`]), which queue the row groups once
//! they hold every position. Those row groups then reach a fetcher like any
//! other: on its input channel when expected to be in memory, and among
//! what is expected to need a read otherwise.
//!
//! When the cache of deleted rows keeps the file's rows by the time the
//! fetcher comes to read them (see [`crate::reading::deleted_positions`]),
//! none of this is done: the fetcher takes the rows from the cache and
//! queues the row groups at once, with nothing read and nothing counted
//! against the budget.
//!
//! Where the cache keeps the rows of only some of the objects a file's
//! positions are stored in, the fetcher reads the others alone, and the
//! positions gathered from them are added to the rows kept.
//!
//! The order of the next read asked for is then:
//!
//! 1. the positions of a file that was claimed with a row group expected
//!    to be in memory and whose deleted rows a fetcher found cached no
//!    longer, which that row group may need nothing else to be worked on;
//! 2. an uncached row group;
//! 3. whatever the scan's order has next among the row groups expected to
//!    need a read and the files queued whole.
//!
//! A file's read counts against the read-ahead budget too, from the claim
//! until its row groups are queued, on whichever worker queues them: the
//! bytes of the positions read, and the projected bytes of the row groups
//! the decompressed cache holds no page of, which are asked for next.
//!
//! # What the fetcher does on a CPU turn
//!
//! The worker's CPU turn reaches the fetcher when no stage after it has
//! work, and the fetcher then does the first of these it can, the third and
//! the fourth in one turn:
//!
//! 1. Take an in-memory row group of its node and send it on: one of a file
//!    with nothing to read, one queued since with its file's positions, or
//!    one of a file whose deleted rows it takes from the cache.
//! 2. Hand on a read of deleted positions that has come back, the oldest
//!    first, one a turn: its own or one another worker of its node asked
//!    for, as that worker may be busy with a row group while this one has
//!    none, and with none of its node's waiting, one of another node that
//!    has no in-memory row group to take either. Until then the read waits
//!    with those of its node (see [`FetchedPositionsQueues`]), its file
//!    still counted against the budget of the worker that asked, so
//!    positions are decoded only when a worker would otherwise run out of
//!    in-memory row groups, and while reads of them wait no further file's
//!    are asked for than the budget has room for.
//! 3. Ask for the next read, while the budget has room.
//! 4. Send on a row group whose read has come back. In a scan with deleted
//!    positions to read it waits while the worker's node has an in-memory
//!    row group to take that the worker only lost to another: what is in
//!    memory is worked on first, and those row groups are about to be.
//! 5. Take an in-memory row group of another node.

use super::ReleaseOrder;
use crate::reading::deleted_positions::{
    CachedDeletedRows, DeletedRowsKey, FetchedPositions, GatheredPositions, OpenedPositionsObject,
    PositionsObject,
};
use crate::reading::fetching::table_source::{
    FetcherInput, FileAwaitingDeletes, FilesAwaitingDeletes,
};
use crate::reading::scan_live_stats::{ROW_GROUP_FROM_MEMORY, ROW_GROUP_READ};
use crate::types::metadata::QueryRowGroupMetadata;
use crate::types::requests::{RowGroupBuffer, RowGroupRequest};
use crate::types::segmented_bytes::SegmentedBytes;
use crossbeam_deque::{Injector, Steal};
use dispatch::Receiver;
use dispatch::Sender;
use dispatch::Unary;
use dispatch::WorkStatus;
use dispatch::io::{
    OpenFile, OperatorIO, ReadAheadCharge, ReadMedium, ReadRequestId, ReadResponse,
};
use dispatch::memory::{SlabAllocator, memory_ctx};
use dispatch::{SharedWorkQueueReceiver, SharedWorkQueueSender};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::Ordering;

type CacheMissQueue = (
    SharedWorkQueueSender<QueryRowGroupMetadata>,
    SharedWorkQueueReceiver<QueryRowGroupMetadata>,
);

/// A read on its way.
enum InFlightRead {
    /// A row group's projected column chunks, with what the read counts
    /// against the worker's read-ahead budget.
    RowGroup(RowGroupRequest, ReadAheadCharge),
    /// One object of a file's deleted positions, read from `open_file`,
    /// whose positions are gathered in `gathered`.
    Positions {
        object: PositionsObject,
        open_file: OpenFile,
        gathered: Arc<GatheredPositions>,
    },
}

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
pub struct FetchedPositionsQueues {
    by_node: Box<[Injector<FetchedPositions>]>,
}

impl FetchedPositionsQueues {
    pub(crate) fn new(node_count: usize) -> Self {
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

/// What a table scan's fetcher reads deleted positions with.
pub struct DeletedPositionsReads {
    /// The files with row groups that wait for a read of their deleted
    /// positions.
    pub(super) files: FilesAwaitingDeletes,
    /// The reads of positions that have come back, waiting to be handed on
    /// until no in-memory row group is left.
    pub(super) waiting_positions: Arc<FetchedPositionsQueues>,
    /// Where a read of positions that has come back is handed on, for any
    /// worker to decode.
    pub(super) fetched_sender: SharedWorkQueueSender<FetchedPositions>,
    /// Index of this worker's node's queues of row groups.
    pub(super) numa_node_idx: usize,
}

/// `ReadsReceiver` is the source of what is expected to need a read: a table
/// scan's injector, or the queue a late materialization or a compaction
/// sends row groups to as the dataflow runs. It hands out what the fetcher's
/// input channel does: a table scan's claims, which the fetcher builds the
/// metadata of as it takes them, or the metadata whoever sent a row group
/// built (see [`FetcherInput`]).
pub struct RowGroupFetcher<ReadsReceiver> {
    /// The medium the table is read from, whose read-ahead budget the
    /// fetcher's reads count against.
    read_medium: ReadMedium,
    /// Whether the reads are asked for ahead of the worker's CPU work. A
    /// Top-N scan asks for them on the CPU turn.
    reads_ahead_of_cpu_work: bool,
    /// Created on the first direct read so idle workers reserve no ring buffers.
    read_allocator: Option<SlabAllocator>,
    /// What is expected to need a read.
    reads_receiver: ReadsReceiver,
    populate_cache: bool,
    /// Scans share unexpected cache misses. Compaction reads misses directly.
    cache_misses: Option<CacheMissQueue>,
    /// What the deleted positions of a table scan's files are read with;
    /// `None` for a scan none of whose files has any still to be read, for a
    /// late materialization, whose rows already passed a scan, and for a
    /// compaction.
    deleted_positions: Option<DeletedPositionsReads>,
    /// The reads on their way.
    in_flight: HashMap<ReadRequestId, InFlightRead>,
    /// Shared across workers of one ordered scan. Other scans send in completion order.
    release_order: Option<Arc<ReleaseOrder>>,
    /// Completed reads, still compressed and charged to the read-ahead budget.
    fetched_row_groups: VecDeque<RowGroupBuffer>,
    /// What this fetcher reports each row group it reads or finds in memory
    /// through. It sends nothing for a query without live stats.
    custom_stat_sender: dispatch::CustomStatSender,
}

impl<R> RowGroupFetcher<R> {
    #[allow(clippy::too_many_arguments)] // one call per worker's fetcher; each piece is needed
    pub(super) fn new(
        read_medium: ReadMedium,
        reads_ahead_of_cpu_work: bool,
        reads_receiver: R,
        populate_cache: bool,
        cache_misses: Option<CacheMissQueue>,
        release_order: Option<Arc<ReleaseOrder>>,
        deleted_positions: Option<DeletedPositionsReads>,
        custom_stat_sender: dispatch::CustomStatSender,
    ) -> Self {
        Self {
            read_medium,
            reads_ahead_of_cpu_work,
            read_allocator: None,
            reads_receiver,
            populate_cache,
            cache_misses,
            deleted_positions,
            in_flight: HashMap::new(),
            release_order,
            fetched_row_groups: VecDeque::new(),
            custom_stat_sender,
        }
    }

    fn next_ready_read(&mut self) -> Option<RowGroupBuffer> {
        let Some(order) = &self.release_order else {
            return self.fetched_row_groups.pop_front();
        };
        let limit = order.release_limit();
        let index = self
            .fetched_row_groups
            .iter()
            .position(|buffer| buffer.metadata.request_number < limit)?;
        self.fetched_row_groups.remove(index)
    }

    /// Ask for the next read while the read-ahead budget has room: the
    /// deleted positions of a file claimed with them expected in the caches
    /// that turned out to wait for them when there is one, otherwise an
    /// uncached row group, otherwise what is expected to need a read, this
    /// worker's own queue first, then a peer's. What the receiver hands out
    /// has its metadata built here.
    fn issue_next_read<I>(&mut self, io: &mut OperatorIO) -> dispatch::UnaryResult<WorkStatus>
    where
        I: Into<FetcherInput>,
        R: Receiver<I>,
    {
        if !io.has_read_ahead_room(self.read_medium) {
            return Ok(WorkStatus::Pending);
        }
        let reads = self.deleted_positions.as_ref();
        let file_missing_deletes = reads.and_then(|reads| reads.files.take_file_missing_deletes());
        let next = file_missing_deletes
            .map(FetcherInput::File)
            .or_else(|| {
                let cache_misses = self.cache_misses.as_ref();
                let row_group = cache_misses.and_then(|(_, receiver)| receiver.try_recv());
                row_group.map(FetcherInput::RowGroup)
            })
            .or_else(|| {
                let reads_receiver = &self.reads_receiver;
                let claimed = reads_receiver.try_recv().or_else(|| reads_receiver.steal());
                claimed.map(Into::into)
            });
        match next {
            None => return Ok(WorkStatus::Pending),
            Some(FetcherInput::RowGroup(row_group)) => self.read_row_group(row_group, io)?,
            Some(FetcherInput::File(file)) => self.read_file_deletes(file, io)?,
        }
        Ok(WorkStatus::Ran)
    }

    /// Ask for the projected column chunks of `row_group` the decompressed
    /// cache does not hold.
    fn read_row_group(
        &mut self,
        row_group: QueryRowGroupMetadata,
        io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let projected_bytes = row_group.compute_projected_bytes();
        let read_ahead_charge = io.charge_read_ahead(self.read_medium, projected_bytes);
        let request = RowGroupRequest::from(row_group);
        if request.reads_nothing() {
            self.custom_stat_sender.report(ROW_GROUP_FROM_MEMORY, || {
                request
                    .metadata
                    .row_group_metadata
                    .describe_for_live_stats()
            });
            // In memory after all. It still waits its turn behind the row
            // groups that were expected to be.
            self.fetched_row_groups
                .push_back(request.into_row_group_buffer(None, Some(read_ahead_charge)));
        } else {
            self.custom_stat_sender.report(ROW_GROUP_READ, || {
                let mut row_group = request
                    .metadata
                    .row_group_metadata
                    .describe_for_live_stats();
                let bytes: usize = request.file_ranges().map(|range| range.len).sum();
                row_group["bytes"] = bytes.into();
                row_group
            });
            let file = request.open_file().clone();
            let cache = &memory_ctx().page_caches().compressed;
            let id = if self.populate_cache {
                io.read(cache, file, request.file_ranges())?
            } else {
                let allocator = self
                    .read_allocator
                    .get_or_insert_with(|| SlabAllocator::new(false));
                io.read_direct_ranges(file, request.file_ranges(), allocator, cache)?
            };
            self.in_flight
                .insert(id, InFlightRead::RowGroup(request, read_ahead_charge));
        }
        Ok(())
    }

    /// Queue the row groups of `file` with the deleted rows the cache of
    /// deleted rows keeps for it, when it keeps those of every object the
    /// file's positions are stored in. Otherwise ask for the objects whose
    /// rows it does not keep, every one of them when it keeps nothing the
    /// scan can start from: the row groups are queued once the positions of
    /// the last one are gathered, and the file counts against the read-ahead
    /// budget, and holds its place in a Top-N scan's allowance, until then.
    fn read_file_deletes(
        &mut self,
        file: FileAwaitingDeletes,
        io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let key = DeletedRowsKey::new(file.open_file(), file.deletes());
        let partial = match key.find_deleted_rows(memory_ctx().deleted_rows_cache()) {
            CachedDeletedRows::Whole(deleted) => {
                let reads = self.deleted_positions.as_ref();
                let reads =
                    reads.expect("a file is claimed by a scan with deleted positions to read");
                reads.files.release(file, &Arc::new(deleted));
                return Ok(());
            }
            CachedDeletedRows::Partial(partial) => Some(partial),
            CachedDeletedRows::Unusable => None,
        };
        let mut objects = PositionsObject::list(file.deletes());
        if let Some(partial) = &partial {
            objects.retain(|object| !partial.covers(object));
        }
        // Only what is read counts against the budget.
        let position_bytes: usize = objects.iter().map(|object| object.find_bytes().1.len).sum();
        let objects =
            OpenedPositionsObject::open_all(objects).map_err(dispatch::UnaryError::Operator)?;
        // The row groups the decompressed cache holds no page of are asked
        // for as soon as the positions are gathered, so their bytes count
        // from here.
        let row_groups_to_read = file.row_groups().iter().filter(|row_group| {
            let cached_pages = &row_group.get_metadata().live_decompressed_pages;
            cached_pages.load(Ordering::Relaxed) == 0
        });
        let row_group_bytes: usize = row_groups_to_read
            .map(QueryRowGroupMetadata::compute_projected_bytes)
            .sum();
        let read_ahead_charge =
            io.charge_read_ahead(self.read_medium, position_bytes + row_group_bytes);
        let gathered = Arc::new(GatheredPositions::new(
            file,
            read_ahead_charge,
            objects.len(),
            key,
            partial.map(|partial| partial.deleted),
        ));
        for OpenedPositionsObject { object, open_file } in objects {
            let slice = object.locate();
            if slice.range.len == 0 {
                // The ring is never asked for an empty range.
                self.keep_fetched_positions(FetchedPositions {
                    object,
                    open_file,
                    bytes: SegmentedBytes::default(),
                    gathered: gathered.clone(),
                });
                continue;
            }
            let id = io.read(
                &memory_ctx().page_caches().compressed,
                open_file.clone(),
                [slice.range],
            )?;
            self.in_flight.insert(
                id,
                InFlightRead::Positions {
                    object,
                    open_file,
                    gathered: gathered.clone(),
                },
            );
        }
        Ok(())
    }

    /// Keep a read of deleted positions that has come back, with those of
    /// this worker's node, until a worker hands it on.
    fn keep_fetched_positions(&self, fetched: FetchedPositions) {
        let reads = self
            .deleted_positions
            .as_ref()
            .expect("deleted positions are read by a scan with files that have some to read");
        reads.waiting_positions.push(reads.numa_node_idx, fetched);
    }

    /// Hand on the oldest read of deleted positions that has come back to a
    /// worker of this one's node, for any worker to decode, or with none
    /// waiting there, one that has come back to a worker of another node.
    /// None is handed on while this worker's node has an in-memory row group
    /// to take: the worker that found none may only have lost it to another.
    /// Nor is a read of a node that has one, which is taken first by its own
    /// workers or by this one.
    fn hand_on_fetched_positions(&mut self) -> dispatch::UnaryResult<WorkStatus> {
        let Some(reads) = &mut self.deleted_positions else {
            return Ok(WorkStatus::Pending);
        };
        let files = &reads.files;
        if files.has_in_memory_row_group_to_take(reads.numa_node_idx) {
            return Ok(WorkStatus::Pending);
        }
        let fetched = reads
            .waiting_positions
            .take_from_any_node(reads.numa_node_idx, |node| {
                !files.has_in_memory_row_group_to_take(node)
            });
        let Some(fetched) = fetched else {
            return Ok(WorkStatus::Pending);
        };
        reads.fetched_sender.send(fetched)?;
        Ok(WorkStatus::Ran)
    }

    /// Whether an in-memory row group of the worker's node is still to be
    /// taken in a scan with deleted positions to read.
    fn awaits_in_memory_row_groups(&self) -> bool {
        self.deleted_positions.as_ref().is_some_and(|reads| {
            let files = &reads.files;
            files.has_in_memory_row_group_to_take(reads.numa_node_idx)
        })
    }
}

impl<I, R> Unary<I, RowGroupBuffer> for RowGroupFetcher<R>
where
    I: Into<FetcherInput>,
    R: Receiver<I>,
{
    /// Take a row group expected to be in memory, whose metadata is built
    /// here when `claimed` comes without. One that is in memory builds its
    /// buffer straight away and counts against no budget. One that needs a
    /// read is pushed to the uncached row groups, to be asked for once no
    /// in-memory row group is left.
    ///
    /// A file arrives in place of a row group when the cache of deleted
    /// rows seemed to keep its rows: they are taken from the cache here,
    /// for the file's every row group (see
    /// [`FilesAwaitingDeletes::take_cached_deleted_rows`]). When the cache
    /// keeps them no longer the file is left for a fetcher to read its
    /// positions, and nothing is sent on.
    fn consume(
        &mut self,
        claimed: I,
        sender: &mut dyn Sender<RowGroupBuffer>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let (misses, _) = self.cache_misses.as_mut().ok_or_else(|| {
            crate::op_err(std::io::Error::other("direct read received a cache probe"))
        })?;
        let row_group = match claimed.into() {
            FetcherInput::RowGroup(row_group) => row_group,
            FetcherInput::File(file) => {
                let reads = self.deleted_positions.as_ref();
                let reads =
                    reads.expect("a file is claimed by a scan with deleted positions to read");
                match reads
                    .files
                    .take_cached_deleted_rows(file, reads.numa_node_idx)
                {
                    Some(holding_deleted_rows) => holding_deleted_rows,
                    None => return Ok(()),
                }
            }
        };
        let request = RowGroupRequest::from(row_group);
        if request.reads_nothing() {
            self.custom_stat_sender.report(ROW_GROUP_FROM_MEMORY, || {
                request
                    .metadata
                    .row_group_metadata
                    .describe_for_live_stats()
            });
            sender.send(request.into_row_group_buffer(None, None))?;
            return Ok(());
        }
        misses.send(request.into_metadata())?;
        Ok(())
    }

    fn saturates_available_io(&self) -> bool {
        true
    }

    /// Ask for the next read ahead of the worker's CPU work, unless this is a
    /// scan that asks only on the CPU turn.
    fn saturate_available_io(
        &mut self,
        _sender: &mut dyn Sender<RowGroupBuffer>,
        io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<WorkStatus> {
        if !self.reads_ahead_of_cpu_work {
            return Ok(WorkStatus::Pending);
        }
        self.issue_next_read(io)
    }

    /// Keep what has come back until the worker's CPU turn reaches the
    /// fetcher with no in-memory row group to take (see [`run`](Self::run)).
    fn process_read_response(
        &mut self,
        _sender: &mut dyn Sender<RowGroupBuffer>,
        _io: &mut OperatorIO,
        response: ReadResponse,
    ) -> dispatch::UnaryResult<()> {
        let read = self
            .in_flight
            .remove(&response.id())
            .expect("response for an unknown read");
        match read {
            InFlightRead::RowGroup(request, read_ahead_charge) => {
                self.fetched_row_groups.push_back(
                    request.into_row_group_buffer(Some(response), Some(read_ahead_charge)),
                );
            }
            InFlightRead::Positions {
                object,
                open_file,
                gathered,
            } => self.keep_fetched_positions(FetchedPositions {
                object,
                open_file,
                bytes: SegmentedBytes::new(response.into_segments()),
                gathered,
            }),
        }
        Ok(())
    }

    /// The worker's CPU turn with no in-memory row group of its node to
    /// take. Hand on a read of deleted positions that has come back.
    /// Otherwise ask for the next read while the budget has room and, in
    /// the same turn, send on a row group whose read is back, unless an
    /// in-memory row group is still to come.
    fn run(
        &mut self,
        sender: &mut dyn Sender<RowGroupBuffer>,
        io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<WorkStatus> {
        if let WorkStatus::Ran = self.hand_on_fetched_positions()? {
            return Ok(WorkStatus::Ran);
        }
        let read_status = self.issue_next_read(io)?;
        if self.awaits_in_memory_row_groups() {
            return Ok(read_status);
        }
        match self.next_ready_read() {
            Some(row_group_buffer) => {
                let request_number = row_group_buffer.metadata.request_number;
                sender.send(row_group_buffer)?;
                if let Some(order) = &self.release_order {
                    order.sent(request_number);
                }
                Ok(WorkStatus::Ran)
            }
            None => Ok(read_status),
        }
    }

    fn finish(&mut self, _sender: &mut dyn Sender<RowGroupBuffer>) -> dispatch::UnaryResult<bool> {
        let has_no_waiting_positions = self
            .deleted_positions
            .as_ref()
            .is_none_or(|reads| reads.waiting_positions.is_empty());
        Ok(self.in_flight.is_empty()
            && self.fetched_row_groups.is_empty()
            && has_no_waiting_positions)
    }

    /// The row groups still to be asked for or sent on keep the fetcher from
    /// finishing. The row groups in the shared queues do so on every worker:
    /// any of them may be the one to take the next. So does a row group that
    /// still waits for its file's deleted rows, whichever workers are
    /// reading, handing on and decoding the positions.
    fn has_pending_work(&self) -> bool {
        !self.fetched_row_groups.is_empty()
            || !self.reads_receiver.is_empty()
            || self
                .cache_misses
                .as_ref()
                .is_some_and(|(_, receiver)| !receiver.is_empty())
            || self
                .deleted_positions
                .as_ref()
                .is_some_and(|reads| reads.files.has_row_groups_awaiting_deletes())
    }
}
