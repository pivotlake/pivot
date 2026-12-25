//! What one worker's fetcher reads a table scan's deleted positions with
//! ([`DeleteReadState`]): the Parquet files of positions of a claimed file it
//! has still to ask for, the reads of positions on their way, and where a
//! read that has come back goes. The fetcher decides when each is asked for
//! and handed on (see [Deleted positions](super::fetcher#deleted-positions)).

use crate::reading::deleted_positions::{
    CachedDeletedRows, DeletedRowsKey, FetchedPositions, FileDeletesInProgress, PendingFileRelease,
    open_positions_object,
};
use crate::reading::fetching::table_source::{
    FileAwaitingDeletes, ScanDeleteQueues, ScanDeleteQueuesFactory,
};
use crate::types::deletes::{DeletedPositionsBlob, DeletedPositionsFile, FileDeletes};
use crate::types::metadata::QueryRowGroupMetadata;
use dispatch::Sender;
use dispatch::SharedWorkQueueSender;
use dispatch::WorkStatus;
use dispatch::io::{OpenFile, OperatorIO, ReadMedium, ReadRequestId, ReadResponse};
use dispatch::memory::memory_ctx;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::Ordering;

/// A read of deleted positions on its way.
enum InFlightPositionsRead {
    /// The blob that holds every deleted position of a file, with what the
    /// file is released with.
    Blob {
        blob: DeletedPositionsBlob,
        pending_release: PendingFileRelease,
    },
    /// One of the Parquet files that delete positions from a data file, read
    /// whole from `open_positions_file`.
    ParquetFile {
        positions_file: DeletedPositionsFile,
        open_positions_file: OpenFile,
        /// The data file's deletes, which every read of its Parquet files of
        /// positions shares.
        shared_deleted_positions: Arc<FileDeletesInProgress>,
    },
}

/// What one worker's fetcher reads a table scan's deleted positions with,
/// and the reads of them it has asked for or has still to ask for.
pub(super) struct DeleteReadState {
    /// This worker's handle onto the scan's queues, for what reading deleted
    /// positions needs of them.
    pub(super) delete_queues: ScanDeleteQueues,
    /// Where a read of positions that has come back is handed on, for any
    /// worker to decode.
    fetched_sender: SharedWorkQueueSender<FetchedPositions>,
    /// The Parquet files of positions, of a file this fetcher claimed, still
    /// to be asked for, each with the deletes of that file. They are not all
    /// asked for at once because a worker's turn may ask for only so many
    /// reads (see [`OperatorIO::try_count_read_this_turn`]), so that many
    /// small reads do not keep it from its CPU work; a data file can have
    /// more files of positions than that.
    queued_positions_files: VecDeque<(DeletedPositionsFile, Arc<FileDeletesInProgress>)>,
    /// The reads of positions on their way.
    in_flight: HashMap<ReadRequestId, InFlightPositionsRead>,
}

/// Builds one worker's [`DeleteReadState`].
pub(super) struct DeleteReadStateFactory {
    /// The factory of the worker's handle onto the scan's queues.
    pub(super) delete_queues: ScanDeleteQueuesFactory,
    /// The factory of the worker's end of the queue the reads of positions
    /// that have come back are handed on through.
    pub(super) fetched_positions: dispatch::SharedWorkQueueChannelFactory<FetchedPositions>,
}

impl DeleteReadStateFactory {
    /// Runs on the worker thread, where the fetcher is built: the handle
    /// onto the scan's queues snapshots which node's queues are local to
    /// the worker.
    pub(super) fn build(self) -> DeleteReadState {
        DeleteReadState {
            delete_queues: self.delete_queues.build(),
            fetched_sender: self.fetched_positions.build_sender(),
            queued_positions_files: VecDeque::new(),
            in_flight: HashMap::new(),
        }
    }
}

impl DeleteReadState {
    /// Whether a Parquet file of positions, of a file this fetcher claimed,
    /// is still to be asked for.
    pub(super) fn has_queued_positions_files(&self) -> bool {
        !self.queued_positions_files.is_empty()
    }

    /// Queue the row groups of `file` with the deleted rows the cache of
    /// deleted rows keeps for it, when it keeps those of every object the
    /// file's positions are stored in. Otherwise ask for the objects whose
    /// rows it does not keep: a blob, or the Parquet files, every one of
    /// them when it keeps nothing the scan can start from. The row groups
    /// are queued once the positions of the last one are at hand, and the
    /// file counts against the read-ahead budget of `read_medium`, and holds
    /// its place in a Top-N scan's allowance, until then.
    ///
    /// The objects are asked for as the reads a turn may ask for allow, each
    /// counting one read: a blob at once, and the Parquet files in their
    /// order, those the turn has no read left for on the turns after.
    pub(super) fn read_file_deletes(
        &mut self,
        file: FileAwaitingDeletes,
        read_medium: ReadMedium,
        io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let key = DeletedRowsKey::new(file.open_file(), file.deletes());
        let partial = match key.find_deleted_rows(memory_ctx().deleted_rows_cache()) {
            CachedDeletedRows::Whole(deleted) => {
                self.delete_queues.release(file, &Arc::new(deleted));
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
                    io.charge_read_ahead(read_medium, blob.slice.range.len + row_group_bytes);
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
                assert!(
                    !files_to_read.is_empty(),
                    "a file whose deleted rows are not all cached has a file of positions to read"
                );
                // Each read is counted against the turn as it is asked for.
                let read_ahead_charge =
                    io.charge_read_ahead_bytes(read_medium, position_bytes + row_group_bytes);
                let pending_release = PendingFileRelease::new(file, read_ahead_charge, key);
                let shared_deleted_positions = Arc::new(FileDeletesInProgress::new(
                    pending_release,
                    files_to_read.len(),
                    partial.map(|partial| partial.deleted),
                ));
                let queued_files = files_to_read
                    .into_iter()
                    .map(|positions_file| (positions_file, shared_deleted_positions.clone()));
                self.queued_positions_files.extend(queued_files);
                self.read_queued_positions_files(io)?;
                Ok(())
            }
        }
    }

    /// Ask for the Parquet files of positions still to be asked for, in
    /// their order, as many as this turn has reads left for, each counting
    /// one. A file with no bytes is kept without a read and counts none.
    /// No room is asked of the read-ahead budget: their data file's charge
    /// already counts their bytes, and is given back only once the
    /// positions of every one of them are gathered.
    pub(super) fn read_queued_positions_files(
        &mut self,
        io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<WorkStatus> {
        let mut status = WorkStatus::Pending;
        while let Some((positions_file, _)) = self.queued_positions_files.front() {
            let needs_read = positions_file.get_byte_range().len > 0;
            if needs_read && !io.try_count_read_this_turn() {
                break;
            }
            let waiting = self.queued_positions_files.pop_front();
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
            self.delete_queues.keep_fetched_positions(fetched);
            return Ok(());
        }
        let cache = &memory_ctx().page_caches().compressed;
        let id = io.read(cache, open_file, [blob.slice.range])?;
        let read = InFlightPositionsRead::Blob {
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
            self.delete_queues.keep_fetched_positions(fetched);
            return Ok(());
        }
        let cache = &memory_ctx().page_caches().compressed;
        let id = io.read(cache, open_positions_file.clone(), [range])?;
        let read = InFlightPositionsRead::ParquetFile {
            positions_file,
            open_positions_file,
            shared_deleted_positions,
        };
        self.in_flight.insert(id, read);
        Ok(())
    }

    /// Keep the read of positions `response` answers with those that have
    /// come back to the workers of this one's node, until a fetcher hands
    /// it on.
    pub(super) fn keep_positions_read(&mut self, response: ReadResponse) {
        let read = self.in_flight.remove(&response.id());
        let fetched = match read.expect("response for an unknown read") {
            InFlightPositionsRead::Blob {
                blob,
                pending_release,
            } => FetchedPositions::Blob {
                blob,
                bytes: response.into_segments(),
                pending_release,
            },
            InFlightPositionsRead::ParquetFile {
                positions_file,
                open_positions_file,
                shared_deleted_positions,
            } => FetchedPositions::ParquetFile {
                positions_file,
                open_positions_file,
                bytes: response.into_segments(),
                shared_deleted_positions,
            },
        };
        self.delete_queues.keep_fetched_positions(fetched);
    }

    /// Hand on one read of positions that has come back, for any worker to
    /// decode, when the scan's queues have one to hand on now (see
    /// [`ScanDeleteQueues::take_fetched_positions_to_hand_on`]): whether
    /// one was handed on.
    pub(super) fn try_hand_on_fetched_positions(&mut self) -> dispatch::UnaryResult<bool> {
        let Some(fetched) = self.delete_queues.take_fetched_positions_to_hand_on() else {
            return Ok(false);
        };
        self.fetched_sender.send(fetched)?;
        Ok(true)
    }

    /// Whether a read of positions is still to be asked for, on its way, or
    /// back and waiting to be handed on: the fetcher is not finished while
    /// one is.
    pub(super) fn has_unfinished_reads(&self) -> bool {
        !self.in_flight.is_empty()
            || !self.queued_positions_files.is_empty()
            || self.delete_queues.has_fetched_positions_to_hand_on()
    }

    /// Whether reading deleted positions keeps the fetcher from finishing:
    /// a Parquet file of positions it has still to ask for does, and so
    /// does a row group that still waits for its file's deleted rows,
    /// whichever workers are reading, handing on and decoding the positions.
    pub(super) fn has_pending_work(&self) -> bool {
        !self.queued_positions_files.is_empty()
            || self.delete_queues.has_row_groups_awaiting_deletes()
    }
}
