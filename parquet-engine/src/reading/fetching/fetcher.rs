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
//!        │ 1            │ 2a*          │ 3                ▲                    ┆
//!        │              │              │                  ┆ 4*                 ┆ 5*
//!        ▼              ▼              ▼                  ▼                    ┆
//!   ┌─────────────────────────────────────────────────────────────────┐        ┆
//!   │                         RowGroupFetcher                         │◀──▶ 2b ┆
//!   └─────────────────────────────────────────────────────────────────┘        ┆
//!        │ RowGroupBuffer                 │ FetchedPositions*                  ┆
//!        ▼                                ▼                                    ┆
//!   the next stage              ┌─────────────────────────────────────┐        ┆
//!                               │ stages gathering deleted positions* │┄┄┄┄┄┄┄┄┘
//!                               └─────────────────────────────────────┘
//!
//!   1   Expected in memory: the in-memory injector, the operator's input,
//!       taken in `consume`. A row group expected to be in memory, or a file
//!       whose deleted rows seemed cached.
//!   2a* File cache misses: a file of 1 whose deleted rows the cache does not
//!       keep whole after all, taken when the fetcher asks for a read.
//!   2b  Row-group cache misses: a row group of 1 that needs a read after
//!       all. A queue every worker's fetcher shares: pushed to in `consume`,
//!       taken from when the fetcher asks for a read.
//!   3   Expected reads: the read injector, which the fetcher holds, taken
//!       when it asks for a read. A row group, or a file whose deleted
//!       positions are to be read.
//!   4*  A read of positions that has come back is kept in the scan's queues,
//!       by node, until a fetcher takes it to hand it on.
//!   5*  Once a file's deleted rows are at hand its row groups are queued,
//!       each holding the file's bitmap, for 1 and 3 to hand out: by the
//!       stages, or by the fetcher where the cache of deleted rows keeps
//!       them.
//! ```
//!
//! What is marked `*` is there only in a scan with files whose deleted
//! positions are still to be read; the stages that gather them are those of
//! [`crate::reading::deleted_positions`]. A late materialization's fetcher
//! takes 1 and 3 from queues its materializer sends row groups to and has a
//! 2b of its own, and a compaction's takes 3 alone, from the queue its row
//! groups are sent to: neither has a scan's queues.
//!
//! What the fetcher does with each source:
//!
//! - What is expected in memory (1) arrives on its input channel and is
//!   taken on the worker's CPU turn, which reaches the fetcher only when
//!   nothing further down the pipeline has work. A row group that is in
//!   memory is sent on straight away. One that needs a read after all is
//!   not read there: it is pushed to the row-group cache misses (2b). A
//!   file that arrives there has its deleted rows taken from the cache of
//!   deleted rows, and goes to the file cache misses (2a) when the cache
//!   does not keep them whole (see [Deleted positions](#deleted-positions)).
//! - The cache misses (2a, 2b) are shared by every worker's fetcher and
//!   kept in the order they were found.
//! - The expected reads (3) wait in a receiver the fetcher holds itself.
//!
//! The next read asked for is a row-group cache miss when there is one, and
//! only then an expected read: the cache holds part of such a row group, so
//! its read is the smaller one and those pages are there to be used before
//! they are evicted. A file cache miss goes before both (see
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
//! The fetcher reads the objects that store a file's deleted positions: one
//! blob, or Parquet files. It decodes none of them. It hands each finished
//! read to the stages in [`crate::reading::deleted_positions`]. The file's
//! read counts against the read-ahead budget until those stages queue the
//! waiting row groups.
//!
//! If all deleted rows are cached, the fetcher releases the row groups
//! without a read or a budget charge. If cached rows cover only some of a
//! file's Parquet files, it reads the rest. The stages add their positions
//! to the cached rows.
//!
//! A blob is one read, which carries what its file is released with. The
//! reads of a file's Parquet files share what their positions are gathered
//! in.
//!
//! Each object is opened as its read is asked for, and each read counts
//! against the reads a turn may ask for. The Parquet files of a file that a
//! turn has no read left for wait in the fetcher that claimed the file. It
//! asks for them on its next turns whatever room the budget has: the file's
//! charge already counts their bytes.
//!
//! The fetcher chooses the next read in this order.
//!
//! 1. A Parquet file of positions, of a file it claimed, that waits for a
//!    turn with a read left.
//! 2. A file cache miss (2a).
//! 3. A row-group cache miss (2b).
//! 4. The next row group or whole file of the expected reads (3).
//!
//! # What the fetcher does on a CPU turn
//!
//! The fetcher takes the first available action.
//!
//! 1. Process a row group or file expected in memory (1), from this node's
//!    queues.
//! 2. Hand on one finished read of deleted positions, this node's first,
//!    then another node's. A plain scan hands none on while this node has an
//!    in-memory row group to take, and none of a node that has one.
//! 3. Request the next read: a waiting Parquet file of positions, or another
//!    read if the budget allows. Also send a ready row group.
//! 4. If idle, try what is expected in memory (1) at any node.

use super::ReleaseOrder;
use crate::reading::deleted_positions::{
    CachedDeletedRows, DeletedRowsKey, FetchedPositions, FileDeletesInProgress, PendingFileRelease,
    open_positions_object,
};
use crate::reading::fetching::table_source::{
    FetcherInput, FileAwaitingDeletes, FilesAwaitingDeletes,
};
use crate::reading::scan_live_stats::{ROW_GROUP_FROM_MEMORY, ROW_GROUP_READ};
use crate::types::deletes::{DeletedPositionsBlob, DeletedPositionsFile, FileDeletes};
use crate::types::metadata::QueryRowGroupMetadata;
use crate::types::requests::{RowGroupBuffer, RowGroupRequest};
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
    /// The blob that holds every deleted position of a file, with what the
    /// file is released with.
    PositionsBlob {
        blob: DeletedPositionsBlob,
        pending_release: PendingFileRelease,
    },
    /// One of the Parquet files that delete positions from a data file, read
    /// whole from `open_positions_file`.
    PositionsFile {
        positions_file: DeletedPositionsFile,
        open_positions_file: OpenFile,
        /// The data file's deletes, which every read of its Parquet files of
        /// positions shares.
        shared_deleted_positions: Arc<FileDeletesInProgress>,
    },
}

/// What one worker's fetcher reads a table scan's deleted positions with.
pub(super) struct DeleteReadHandles {
    /// The files with row groups that wait for a read of their deleted
    /// positions, and the reads of positions that have come back and wait
    /// to be handed on.
    pub(super) files: FilesAwaitingDeletes,
    /// Where a read of positions that has come back is handed on, for any
    /// worker to decode.
    pub(super) fetched_sender: SharedWorkQueueSender<FetchedPositions>,
}

/// `ReadsReceiver` is the source of the expected reads: a table scan's read
/// injector, or the queue a late materialization or a compaction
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
    /// The expected reads: what is expected to need a read.
    expected_reads: ReadsReceiver,
    populate_cache: bool,
    /// The row-group cache misses: the row groups expected to be in memory
    /// that need a read after all, shared by the workers' fetchers. `None`
    /// for a compaction, which takes expected reads alone.
    row_group_cache_misses: Option<CacheMissQueue>,
    /// What the deleted positions of a table scan's files are read with;
    /// `None` for a scan none of whose files has any still to be read, for a
    /// late materialization, whose rows already passed a scan, and for a
    /// compaction.
    deletes: Option<DeleteReadHandles>,
    /// The Parquet files of positions, of a file this fetcher claimed, that
    /// wait for a turn with a read left, each with the deletes of that file.
    pending_delete_objects: VecDeque<(DeletedPositionsFile, Arc<FileDeletesInProgress>)>,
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
        expected_reads: R,
        populate_cache: bool,
        row_group_cache_misses: Option<CacheMissQueue>,
        release_order: Option<Arc<ReleaseOrder>>,
        deletes: Option<DeleteReadHandles>,
        custom_stat_sender: dispatch::CustomStatSender,
    ) -> Self {
        Self {
            read_medium,
            reads_ahead_of_cpu_work,
            read_allocator: None,
            expected_reads,
            populate_cache,
            row_group_cache_misses,
            deletes,
            pending_delete_objects: VecDeque::new(),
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

    /// Ask for the next read. The Parquet files of positions of a claimed
    /// file that wait for a turn with a read left come first, whatever room
    /// the read-ahead budget has. Anything else is asked for while the budget
    /// has room, in the
    /// order of [`take_next_to_read`](Self::take_next_to_read).
    fn issue_next_read<I>(&mut self, io: &mut OperatorIO) -> dispatch::UnaryResult<WorkStatus>
    where
        I: Into<FetcherInput>,
        R: Receiver<I>,
    {
        if !self.pending_delete_objects.is_empty() {
            return self.read_pending_delete_objects(io);
        }
        if !io.has_read_ahead_room(self.read_medium) {
            return Ok(WorkStatus::Pending);
        }
        match self.take_next_to_read() {
            None => return Ok(WorkStatus::Pending),
            Some(FetcherInput::RowGroup(row_group)) => self.read_row_group(row_group, io)?,
            Some(FetcherInput::File(file)) => self.read_file_deletes(file, io)?,
        }
        Ok(WorkStatus::Ran)
    }

    /// Take what the next read is asked for, from the first of these that
    /// has something:
    ///
    /// - 2a, the file cache misses: a file whose deleted rows were expected
    ///   in the cache of deleted rows and were not all there;
    /// - 2b, the row-group cache misses: a row group expected to be in
    ///   memory that needs a read after all;
    /// - 3, the expected reads: what the receiver's `try_recv` hands out,
    ///   then what its `steal` does. For a table scan that is this worker's
    ///   node's queues, then every node's. What the receiver hands out has
    ///   its metadata built here.
    fn take_next_to_read<I>(&self) -> Option<FetcherInput>
    where
        I: Into<FetcherInput>,
        R: Receiver<I>,
    {
        if let Some(deletes) = &self.deletes
            && let Some(file) = deletes.files.take_file_cache_miss()
        {
            return Some(FetcherInput::File(file));
        }
        if let Some((_, receiver)) = &self.row_group_cache_misses
            && let Some(row_group) = receiver.try_recv()
        {
            return Some(FetcherInput::RowGroup(row_group));
        }
        let expected_reads = &self.expected_reads;
        let claimed = expected_reads
            .try_recv()
            .or_else(|| expected_reads.steal())?;
        Some(claimed.into())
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
    /// rows it does not keep: a blob, or the Parquet files, every one of
    /// them when it keeps nothing the scan can start from. The row groups
    /// are queued once the positions of the last one are at hand, and the
    /// file counts against the read-ahead budget, and holds its place in a
    /// Top-N scan's allowance, until then.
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
        // The row groups the decompressed cache holds no page of are asked
        // for as soon as the positions are at hand, so their bytes count
        // from here.
        let row_groups_to_read = file.row_groups().iter().filter(|row_group| {
            let cached_pages = &row_group.get_metadata().live_decompressed_pages;
            cached_pages.load(Ordering::Relaxed) == 0
        });
        let row_group_bytes: usize = row_groups_to_read
            .map(QueryRowGroupMetadata::compute_projected_bytes)
            .sum();
        let file_deletes = file.deletes().clone();
        match file_deletes.as_ref() {
            // A blob is its file's one object, so the cache keeps its rows
            // whole or keeps none of them.
            FileDeletes::Blob(blob) => {
                let read_ahead_charge =
                    io.charge_read_ahead(self.read_medium, blob.slice.range.len + row_group_bytes);
                let pending_release = PendingFileRelease::new(file, read_ahead_charge, key);
                // The file's charge counted this read against the turn.
                self.read_positions_blob(blob.clone(), pending_release, io)
            }
            FileDeletes::ParquetFiles(positions_files) => {
                let uncovered_files = positions_files.iter().filter(|positions_file| {
                    let partial = partial.as_ref();
                    partial.is_none_or(|partial| !partial.covers(positions_file))
                });
                let files_to_read: Vec<DeletedPositionsFile> = uncovered_files.cloned().collect();
                // Only what is read counts against the budget.
                let position_bytes: usize = files_to_read
                    .iter()
                    .map(|positions_file| positions_file.get_byte_range().len)
                    .sum();
                let read_ahead_charge =
                    io.charge_read_ahead(self.read_medium, position_bytes + row_group_bytes);
                let pending_release = PendingFileRelease::new(file, read_ahead_charge, key);
                let shared_deleted_positions = Arc::new(FileDeletesInProgress::new(
                    pending_release,
                    files_to_read.len(),
                    partial.map(|partial| partial.deleted),
                ));
                let mut files_to_read = files_to_read.into_iter();
                let first_file = files_to_read.next().expect(
                    "a file whose deleted rows are not all cached has a file of positions to read",
                );
                // The file's charge counted this read against the turn.
                self.read_positions_file(first_file, shared_deleted_positions.clone(), io)?;
                let waiting_files = files_to_read
                    .map(|positions_file| (positions_file, shared_deleted_positions.clone()));
                self.pending_delete_objects.extend(waiting_files);
                self.read_pending_delete_objects(io)?;
                Ok(())
            }
        }
    }

    /// Ask for the Parquet files of positions that wait for a turn with a
    /// read left, as many as this turn has reads left for, each counting
    /// one. A file with no bytes is kept without a read and counts none.
    /// No room is asked of the read-ahead budget: their data file's charge
    /// already counts their bytes, and is given back only once the
    /// positions of every one of them are gathered.
    fn read_pending_delete_objects(
        &mut self,
        io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<WorkStatus> {
        let mut status = WorkStatus::Pending;
        while let Some((positions_file, _)) = self.pending_delete_objects.front() {
            let needs_read = positions_file.get_byte_range().len > 0;
            if needs_read && !io.try_count_read_this_turn() {
                break;
            }
            let waiting = self.pending_delete_objects.pop_front();
            let (positions_file, shared_deleted_positions) =
                waiting.expect("the file at the front was just seen");
            self.read_positions_file(positions_file, shared_deleted_positions, io)?;
            status = WorkStatus::Ran;
        }
        Ok(status)
    }

    /// Open the file of `blob` and ask for the blob's bytes, the read
    /// carrying `pending_release`, what the blob's data file is released
    /// with. A blob with no bytes is kept as read at once.
    fn read_positions_blob(
        &mut self,
        blob: DeletedPositionsBlob,
        pending_release: PendingFileRelease,
        io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let open_file =
            open_positions_object(&blob.slice.file).map_err(dispatch::UnaryError::Operator)?;
        if blob.slice.range.len == 0 {
            // The ring is never asked for an empty range.
            let fetched = FetchedPositions::Blob {
                blob,
                bytes: Vec::new(),
                pending_release,
            };
            let deletes = self.expect_deletes();
            deletes.files.keep_fetched_positions(fetched);
            return Ok(());
        }
        let cache = &memory_ctx().page_caches().compressed;
        let id = io.read(cache, open_file, [blob.slice.range])?;
        let read = InFlightRead::PositionsBlob {
            blob,
            pending_release,
        };
        self.in_flight.insert(id, read);
        Ok(())
    }

    /// Open `positions_file` and ask for all its bytes, for its positions to
    /// be gathered in `shared_deleted_positions`. A file with no bytes is
    /// kept as read at once.
    fn read_positions_file(
        &mut self,
        positions_file: DeletedPositionsFile,
        shared_deleted_positions: Arc<FileDeletesInProgress>,
        io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let open_positions_file =
            open_positions_object(&positions_file.file).map_err(dispatch::UnaryError::Operator)?;
        let range = positions_file.get_byte_range();
        if range.len == 0 {
            // The ring is never asked for an empty range.
            let fetched = FetchedPositions::ParquetFile {
                positions_file,
                open_positions_file,
                bytes: Vec::new(),
                shared_deleted_positions,
            };
            let deletes = self.expect_deletes();
            deletes.files.keep_fetched_positions(fetched);
            return Ok(());
        }
        let cache = &memory_ctx().page_caches().compressed;
        let id = io.read(cache, open_positions_file.clone(), [range])?;
        let read = InFlightRead::PositionsFile {
            positions_file,
            open_positions_file,
            shared_deleted_positions,
        };
        self.in_flight.insert(id, read);
        Ok(())
    }

    /// What this fetcher reads deleted positions with: a file, and a read of
    /// a file's positions, reach only the fetcher of a scan that has some to
    /// read.
    fn expect_deletes(&self) -> &DeleteReadHandles {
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
    /// read is pushed to the row-group cache misses, to be asked for once
    /// no in-memory row group is left.
    ///
    /// A file arrives in place of a row group when the cache of deleted
    /// rows seemed to keep its rows: they are taken from the cache here,
    /// for the file's every row group (see
    /// [`FilesAwaitingDeletes::try_take_row_group_with_cached_deletes`]).
    /// When the cache does not keep them whole the file goes to the file
    /// cache misses, for a fetcher to read its positions, and nothing is
    /// sent on.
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
                match deletes.files.try_take_row_group_with_cached_deletes(file) {
                    Some(holding_deleted_rows) => holding_deleted_rows,
                    None => return Ok(()),
                }
            }
        };
        let (misses, _) = self.row_group_cache_misses.as_mut().ok_or_else(|| {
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
            InFlightRead::PositionsBlob {
                blob,
                pending_release,
            } => {
                let fetched = FetchedPositions::Blob {
                    blob,
                    bytes: response.into_segments(),
                    pending_release,
                };
                let deletes = self.expect_deletes();
                deletes.files.keep_fetched_positions(fetched);
            }
            InFlightRead::PositionsFile {
                positions_file,
                open_positions_file,
                shared_deleted_positions,
            } => {
                let fetched = FetchedPositions::ParquetFile {
                    positions_file,
                    open_positions_file,
                    bytes: response.into_segments(),
                    shared_deleted_positions,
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
            && self.pending_delete_objects.is_empty()
            && self.fetched_row_groups.is_empty()
            && has_no_waiting_positions)
    }

    /// The row groups still to be asked for or sent on keep the fetcher from
    /// finishing. The row groups in the shared queues do so on every worker:
    /// any of them may be the one to take the next. So does a row group that
    /// still waits for its file's deleted rows, whichever workers are
    /// reading, handing on and decoding the positions, and a Parquet file
    /// of positions this fetcher has still to ask for.
    fn has_pending_work(&self) -> bool {
        !self.fetched_row_groups.is_empty()
            || !self.pending_delete_objects.is_empty()
            || !self.expected_reads.is_empty()
            || self
                .row_group_cache_misses
                .as_ref()
                .is_some_and(|(_, receiver)| !receiver.is_empty())
            || self
                .deletes
                .as_ref()
                .is_some_and(|deletes| deletes.files.has_row_groups_awaiting_deletes())
    }
}
