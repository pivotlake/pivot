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
//! A table scan's fetcher. Solid arrows are what it takes and sends on.
//! Dashed arrows are what is put in the scan's queues as the scan runs.
//!
//! ```text
//!   ┌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌┐
//!   ╎ a table scan's queues: state its workers share, not an operator ╎◀┄┄┄┄┄┄┄┐
//!   └╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌┘        ┆
//!        │ 1            │ 2            │ 3*               ▲                    ┆
//!        │              │              │                  ┆ 5*                 ┆ 6*
//!        ▼              ▼              ▼                  ▼                    ┆
//!   ┌─────────────────────────────────────────────────────────────────┐        ┆
//!   │                         RowGroupFetcher                         │◀──▶ 4  ┆
//!   └─────────────────────────────────────────────────────────────────┘        ┆
//!        │ RowGroupBuffer                 │ FetchedPositions*                  ┆
//!        ▼                                ▼                                    ┆
//!   the next stage              ┌─────────────────────────────────────┐        ┆
//!                               │ stages gathering deleted positions* │┄┄┄┄┄┄┄┄┘
//!                               └─────────────────────────────────────┘
//!
//!   1  The in-memory injector, the operator's input, taken in `consume`: a row
//!      group expected to be in memory, or a file whose deleted rows seemed
//!      cached.
//!   2  The read injector, which the fetcher holds, taken when it asks for a
//!      read: a row group, or a file whose deleted positions are to be read.
//!   3* A file of 1 whose deleted rows the cache keeps no longer, taken when
//!      the fetcher asks for a read.
//!   4  The uncached row groups, a queue every worker's fetcher shares: pushed
//!      to in `consume`, taken from when the fetcher asks for a read.
//!   5* A read of positions that has come back is kept in the scan's queues,
//!      by node, until a fetcher takes it to hand it on.
//!   6* Once a file's deleted rows are at hand its row groups are queued, each
//!      holding the file's bitmap, for 1 and 2 to hand out: by the stages, or
//!      by the fetcher where the cache of deleted rows keeps them.
//! ```
//!
//! What is marked `*` is there only in a scan with files whose deleted
//! positions are still to be read; the stages that gather them are those of
//! [`crate::reading::deleted_positions`]. A late materialization's fetcher
//! takes 1 and 2 from queues its materializer sends row groups to, and a
//! compaction's takes 2 alone, from the queue its row groups are sent to:
//! neither has a scan's queues.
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
//! The next read asked for is an uncached row group when there is one, and
//! only then one expected to need a read: the cache holds part of an
//! uncached row group, so its read is the smaller one and those pages are
//! there to be used before they are evicted. A file whose deleted rows were
//! not fully cached goes before both (see
//! [Deleted positions](#deleted-positions)). A plain scan asks for the next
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
//! The fetcher reads the objects that store a file's deleted positions.
//! It decodes none of them. It hands each finished read to the stages in
//! [`crate::reading::deleted_positions`]. The file's read counts against
//! the read-ahead budget until those stages queue the waiting row groups.
//!
//! If all deleted rows are cached, the fetcher releases the row groups
//! without a read or a budget charge. If cached rows cover only some objects,
//! it reads the rest. The stages add their positions to the cached rows.
//!
//! Each object is opened as its read is asked for, and each read counts
//! against the reads a turn may ask for. The objects of a file that a turn
//! has no read left for wait in the fetcher that claimed the file. It asks
//! for them on its next turns whatever room the budget has: the file's
//! charge already counts their bytes.
//!
//! The fetcher chooses the next read in this order.
//!
//! 1. An object of a file it claimed that waits for a turn with a read left.
//! 2. A file from the in-memory queue whose deleted rows were not fully cached.
//! 3. An uncached row group.
//! 4. The next row group or whole file from its `reads_receiver`.
//!
//! # What the fetcher does on a CPU turn
//!
//! The fetcher takes the first available action.
//!
//! 1. Process a row group or file from this node's in-memory queues.
//! 2. Hand on one finished read of deleted positions, this node's first,
//!    then another node's. A plain scan hands none on while this node has an
//!    in-memory row group to take, and none of a node that has one.
//! 3. Request the next read: a waiting object of deleted positions, or another
//!    read if the budget allows. Also send a ready row group.
//! 4. If idle, try the in-memory queues on any node.

use super::ReleaseOrder;
use crate::reading::deleted_positions::{
    CachedDeletedRows, DeletedRowsKey, FetchedPositions, GatheredPositions, PositionsObject,
};
use crate::reading::fetching::table_source::{
    FetcherInput, FileAwaitingDeletes, FilesAwaitingDeletes,
};
use crate::reading::scan_live_stats::{ROW_GROUP_FROM_MEMORY, ROW_GROUP_READ};
use crate::types::metadata::QueryRowGroupMetadata;
use crate::types::requests::{RowGroupBuffer, RowGroupRequest};
use crate::types::segmented_bytes::SegmentedBytes;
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
    DeletedPositions {
        object: PositionsObject,
        open_file: OpenFile,
        gathered: Arc<GatheredPositions>,
    },
}

/// What one worker's fetcher reads a table scan's deleted positions with.
pub(super) struct DeleteReads {
    /// The files with row groups that wait for a read of their deleted
    /// positions, and the reads of positions that have come back and wait
    /// to be handed on.
    pub(super) files: FilesAwaitingDeletes,
    /// Where a read of positions that has come back is handed on, for any
    /// worker to decode.
    pub(super) fetched_sender: SharedWorkQueueSender<FetchedPositions>,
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
    deletes: Option<DeleteReads>,
    /// The objects of a file this fetcher claimed that wait for a turn with
    /// a read left, each with what its positions are gathered in.
    positions_objects_to_read: VecDeque<(PositionsObject, Arc<GatheredPositions>)>,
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
        deletes: Option<DeleteReads>,
        custom_stat_sender: dispatch::CustomStatSender,
    ) -> Self {
        Self {
            read_medium,
            reads_ahead_of_cpu_work,
            read_allocator: None,
            reads_receiver,
            populate_cache,
            cache_misses,
            deletes,
            positions_objects_to_read: VecDeque::new(),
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

    /// Ask for the next read. The objects of a claimed file that wait for a
    /// turn with a read left come first, whatever room the read-ahead budget
    /// has. Anything else is asked for while the budget has room: the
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
        if !self.positions_objects_to_read.is_empty() {
            return self.read_waiting_positions_objects(io);
        }
        if !io.has_read_ahead_room(self.read_medium) {
            return Ok(WorkStatus::Pending);
        }
        let deletes = self.deletes.as_ref();
        let file_missing_deletes =
            deletes.and_then(|deletes| deletes.files.take_file_missing_deletes());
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
    ///
    /// The objects are asked for as the reads a turn may ask for allow: the
    /// first with the file's charge, which counts one read, and the others
    /// one read each, those the turn has none left for on the turns after.
    fn read_file_deletes(
        &mut self,
        file: FileAwaitingDeletes,
        io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let key = DeletedRowsKey::new(file.open_file(), file.deletes());
        let partial = match key.find_deleted_rows(memory_ctx().deleted_rows_cache()) {
            CachedDeletedRows::Whole(deleted) => {
                let deletes = self.expect_deletes();
                deletes.files.release(file, &Arc::new(deleted));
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
        let position_bytes: usize = objects
            .iter()
            .map(|object| object.get_file_and_range().1.len)
            .sum();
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
        let mut objects = objects.into_iter();
        let first_object = objects
            .next()
            .expect("a file whose deleted rows are not all cached has an object to read");
        // The file's charge counted this read against the turn.
        self.read_positions_object(first_object, gathered.clone(), io)?;
        let waiting_objects = objects.map(|object| (object, gathered.clone()));
        self.positions_objects_to_read.extend(waiting_objects);
        self.read_waiting_positions_objects(io)?;
        Ok(())
    }

    /// Ask for the objects of deleted positions that wait for a turn with a
    /// read left, as many as this turn has reads left for, each counting
    /// one. An object with no bytes is kept without a read and counts none.
    /// No room is asked of the read-ahead budget: their file's charge
    /// already counts their bytes, and is given back only once the
    /// positions of every one of them are gathered.
    fn read_waiting_positions_objects(
        &mut self,
        io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<WorkStatus> {
        let mut status = WorkStatus::Pending;
        while let Some((object, _)) = self.positions_objects_to_read.front() {
            let needs_read = object.get_file_and_range().1.len > 0;
            if needs_read && !io.try_count_read_this_turn() {
                break;
            }
            let waiting = self.positions_objects_to_read.pop_front();
            let (object, gathered) = waiting.expect("the object at the front was just seen");
            self.read_positions_object(object, gathered, io)?;
            status = WorkStatus::Ran;
        }
        Ok(status)
    }

    /// Open `object` and ask for the bytes a scan reads of it, for its
    /// positions to be gathered in `gathered`. One with no bytes is kept as
    /// read at once.
    fn read_positions_object(
        &mut self,
        object: PositionsObject,
        gathered: Arc<GatheredPositions>,
        io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let open_file = object.open().map_err(dispatch::UnaryError::Operator)?;
        let slice = object.to_file_slice();
        if slice.range.len == 0 {
            // The ring is never asked for an empty range.
            let fetched = FetchedPositions {
                object,
                open_file,
                bytes: SegmentedBytes::default(),
                gathered,
            };
            let deletes = self.expect_deletes();
            deletes.files.keep_fetched_positions(fetched);
            return Ok(());
        }
        let id = io.read(
            &memory_ctx().page_caches().compressed,
            open_file.clone(),
            [slice.range],
        )?;
        self.in_flight.insert(
            id,
            InFlightRead::DeletedPositions {
                object,
                open_file,
                gathered,
            },
        );
        Ok(())
    }

    /// What this fetcher reads deleted positions with: a file, and a read of
    /// a file's positions, reach only the fetcher of a scan that has some to
    /// read.
    fn expect_deletes(&self) -> &DeleteReads {
        let deletes = self.deletes.as_ref();
        deletes.expect("a file is claimed by a scan with deleted positions to read")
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
        let row_group = match claimed.into() {
            FetcherInput::RowGroup(row_group) => row_group,
            FetcherInput::File(file) => {
                let deletes = self.expect_deletes();
                match deletes.files.take_cached_deleted_rows(file) {
                    Some(holding_deleted_rows) => holding_deleted_rows,
                    None => return Ok(()),
                }
            }
        };
        let (misses, _) = self.cache_misses.as_mut().ok_or_else(|| {
            crate::op_err(std::io::Error::other("direct read received a cache probe"))
        })?;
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
            InFlightRead::DeletedPositions {
                object,
                open_file,
                gathered,
            } => {
                let fetched = FetchedPositions {
                    object,
                    open_file,
                    bytes: SegmentedBytes::new(response.into_segments()),
                    gathered,
                };
                let deletes = self.expect_deletes();
                deletes.files.keep_fetched_positions(fetched);
            }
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
        if let Some(deletes) = &mut self.deletes
            && let Some(fetched) = deletes.files.take_fetched_positions_to_hand_on()
        {
            deletes.fetched_sender.send(fetched)?;
            return Ok(WorkStatus::Ran);
        }
        let read_status = self.issue_next_read(io)?;
        let deletes = self.deletes.as_ref();
        if deletes.is_some_and(|deletes| deletes.files.should_prioritize_in_memory_work()) {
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
        let deletes = self.deletes.as_ref();
        let has_no_waiting_positions =
            deletes.is_none_or(|deletes| !deletes.files.has_fetched_positions_to_hand_on());
        Ok(self.in_flight.is_empty()
            && self.positions_objects_to_read.is_empty()
            && self.fetched_row_groups.is_empty()
            && has_no_waiting_positions)
    }

    /// The row groups still to be asked for or sent on keep the fetcher from
    /// finishing. The row groups in the shared queues do so on every worker:
    /// any of them may be the one to take the next. So does a row group that
    /// still waits for its file's deleted rows, whichever workers are
    /// reading, handing on and decoding the positions, and an object of
    /// positions this fetcher has still to ask for.
    fn has_pending_work(&self) -> bool {
        !self.fetched_row_groups.is_empty()
            || !self.positions_objects_to_read.is_empty()
            || !self.reads_receiver.is_empty()
            || self
                .cache_misses
                .as_ref()
                .is_some_and(|(_, receiver)| !receiver.is_empty())
            || self
                .deletes
                .as_ref()
                .is_some_and(|deletes| deletes.files.has_row_groups_awaiting_deletes())
    }
}
