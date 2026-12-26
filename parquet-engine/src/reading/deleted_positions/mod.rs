//! The operators that turn what a scan's fetcher read of a data file's
//! deleted positions (see
//! [`DataFileDeletes`](crate::types::deletes::DataFileDeletes)) into the
//! data file's deleted rows: [`DeletedPositionsOpener`] and
//! [`parquet_files::DeletedPositionsCollector`], with the operators that
//! decode a delete file's row groups between them. Solid arrows carry data.
//! The dashed line is a write to a cache.
//!
//! ```text
//!                 │ a data file whose row groups wait for its deleted positions
//!                 ▼
//!   ┌───────────────────────────┐
//!   │      RowGroupFetcher      │
//!   └───────────────────────────┘
//!                 │ FetchedPositions: the bytes of one object,
//!                 │ for any worker to take
//!                 ▼
//!   ┌───────────────────────────┐  a blob: checked, its bitmap the data file's
//!   │   DeletedPositionsOpener  │─────────────────────────────────┐
//!   └───────────────────────────┘                                 │
//!                 │ a delete file: its row groups                 │
//!                 ▼                                               │
//!   ┌───────────────────────────┐                                 │
//!   │          Indexer          │                                 │
//!   │        Decompressor       │                                 │
//!   │        RangeCutter        │                                 │
//!   │          Decoder          │                                 │
//!   └───────────────────────────┘                                 │
//!                 │ batches of the delete file's rows             │
//!                 ▼                                               │
//!   ┌───────────────────────────┐                                 │
//!   │ DeletedPositionsCollector │                                 │
//!   └───────────────────────────┘                                 │
//!                 │ the data file's positions, once all are in    │
//!                 └────────────────────────┬──────────────────────┘
//!                                          ▼
//!               the data file's row groups are queued for the scan's fetchers,
//!               each a deleted row falls in holding the data file's bitmap
//!               where the cache keeps it
//!                                          ┆
//!                  cache of deleted rows: the bitmap is written there before
//!                  the row groups are queued, and a later scan finds it there
//! ```
//!
//! A blob holds every deleted position of its data file, so its read
//! gathers nothing: it carries the data file whose deletes it reads (a
//! [`DataFileWithDeletesBeingRead`]), and the opener checks the blob's
//! bitmap where the read left its bytes, copies it into the cache of deleted
//! rows and queues the data file's row groups. The positions delete files
//! delete from one data file are added to one [`DataFileDeletesInProgress`]
//! by whichever workers decode them. The worker that adds the last writes
//! them as a roaring bitmap into the cache of deleted rows and queues the
//! data file's row groups. They are queued for any worker's fetcher to
//! claim, each holding the bitmap, pinned, when a deleted row falls in it
//! (see [`ScanDeleteQueues::queue_row_groups_with_pinned_deletes`]). The
//! row groups read the bitmap where the cache keeps it, or in working
//! memory with the cache off: never from the bytes of a read. [`cache`] says
//! what the cache holds of a data file, how it is laid out there and how a
//! later scan uses it.
//!
//! No row group of the table passes through these operators: the fetcher
//! sends each one straight to the operator that takes a scan's row groups.
//! That operator takes these as a second input, which sends it nothing, so
//! a worker looks for work in them before it asks its fetcher (see
//! [`dispatch::ConvergingUnaryOperatorFactory`]): positions the fetcher
//! handed on are gathered before the fetcher is asked for anything else.

mod cache;
mod parquet_files;

pub(crate) use cache::{CachedDeletedRows, DeletedRowsKey};
pub(crate) use parquet_files::{
    DecodingRowGroups, DeletedPositionsCollectorFactory, count_delete_file_columns,
};

use crate::reading::fetching::{
    DataFileAwaitingDeletes, ScanDeleteQueues, ScanDeleteQueuesFactory,
};
use crate::types::deletes::{
    DeleteError, DeleteFile, DeletedPositionsBlob, UnreadableDeletesError,
};
use crate::types::deletion_bitmap::DeletionBitmap;
use crate::types::deletion_bitmap_builder::{DeletionBitmapBuilder, RoaringEncoding};
use crate::types::projection::Projection;
use crate::types::requests::RowGroupBuffer;
use bytes::Bytes;
use dispatch::io::{OpenFile, OperatorIO, ReadAheadCharge};
use dispatch::memory::{SlabAllocator, memory_ctx};
use dispatch::{BuiltUnary, OperatorBuildContext, Sender, Unary, UnaryFactory};
use object_storage::DataFile;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

/// Open `file`, which stores deleted positions, for a scan to read it.
/// Nothing of a remote object is asked of its store.
pub(crate) fn open_positions_object(file: &DataFile) -> Result<OpenFile, DeleteError> {
    let open_file = file.source.clone().open_read(file.file.size);
    open_file.map_err(|error| wrap_read_error(file, error))
}

/// One read of a data file's deleted positions that has come back. The
/// bytes are as the read handed them back, in order, a piece per extent of
/// the compressed cache they cross: holding them holds its slots.
pub(crate) enum FetchedPositions {
    /// The bytes of `blob`, which holds every position of its data file:
    /// nothing is gathered, and the read carries the data file whose
    /// deletes it reads.
    Blob {
        blob: DeletedPositionsBlob,
        bytes: Vec<Bytes>,
        data_file_with_deletes_being_read: DataFileWithDeletesBeingRead,
    },
    /// The whole of `delete_file`, one of a data file's delete files, read
    /// from `open_delete_file`.
    ParquetFile {
        delete_file: DeleteFile,
        open_delete_file: OpenFile,
        bytes: Vec<Bytes>,
        /// The data file's deletes, which every read of its delete files
        /// shares.
        shared_deleted_positions: Arc<DataFileDeletesInProgress>,
    },
}

/// A data file whose row groups wait for its deleted positions to be read,
/// with what queuing them once the positions are read takes.
pub(crate) struct DataFileWithDeletesBeingRead {
    data_file_awaiting_deletes: DataFileAwaitingDeletes,
    /// What the data file counts against the read-ahead budget of the worker
    /// that claimed it, until its row groups are queued.
    read_ahead_charge: ReadAheadCharge,
    /// What the data file's deleted rows are kept by in the cache of deleted
    /// rows.
    key: DeletedRowsKey,
}

impl DataFileWithDeletesBeingRead {
    pub(crate) fn new(
        data_file_awaiting_deletes: DataFileAwaitingDeletes,
        read_ahead_charge: ReadAheadCharge,
        key: DeletedRowsKey,
    ) -> Self {
        Self {
            data_file_awaiting_deletes,
            read_ahead_charge,
            key,
        }
    }

    /// Queue the data file's row groups with the positions `bytes` hold,
    /// the bytes of `blob` as a read handed them back: the blob's bitmap is
    /// checked where they are, then copied into the cache of deleted rows
    /// in place of what it kept of the data file, where the data file's row
    /// groups read it.
    /// Refused, with nothing copied, when the bytes are not the blob the
    /// table format framed, and when the positions are not as many as the
    /// table's metadata counts.
    fn cache_blob_and_queue_row_groups(
        self,
        delete_queues: &ScanDeleteQueues,
        blob: &DeletedPositionsBlob,
        bytes: Vec<Bytes>,
    ) -> Result<(), DeleteError> {
        let checked =
            blob.check_positions(&bytes, self.data_file_awaiting_deletes.get_file_row_count())?;
        let deleted = self
            .key
            .cache_checked_rows(memory_ctx().deleted_rows_cache(), &checked);
        self.queue_row_groups(delete_queues, deleted);
        Ok(())
    }

    /// Queue the data file's row groups with `encoding`, every position
    /// gathered of it: they are written into the cache of deleted rows in
    /// place of what it kept of the data file, where the data file's row
    /// groups read them.
    fn cache_gathered_and_queue_row_groups(
        self,
        delete_queues: &ScanDeleteQueues,
        encoding: &RoaringEncoding,
    ) {
        let deleted = self
            .key
            .cache_deleted_rows(memory_ctx().deleted_rows_cache(), encoding);
        self.queue_row_groups(delete_queues, deleted);
    }

    /// Queue the data file's row groups, each holding `deleted_rows`, the
    /// data file's deleted rows, when one falls in it.
    fn queue_row_groups(self, delete_queues: &ScanDeleteQueues, deleted_rows: DeletionBitmap) {
        delete_queues.queue_row_groups_with_pinned_deletes(
            self.data_file_awaiting_deletes,
            &Arc::new(deleted_rows),
        );
        // The data file counts against the budget until its row groups are
        // queued.
        drop(self.read_ahead_charge);
    }
}

/// The positions delete files delete from one data file as a scan gathers
/// them, on whichever workers decode those delete files, each adding its own
/// without waiting on the others.
///
/// It counts the parts still to come: a delete file whose bytes are not
/// cut into row groups yet, and each row group of one not decoded to its
/// last row. Once none is left the data file's row groups are queued,
/// holding the positions.
pub(crate) struct DataFileDeletesInProgress {
    /// One bit per row of the data file, held in ring memory from the first
    /// part gathered: a data file whose positions are read and wait to be
    /// decoded holds none yet.
    bitmap_builder: OnceLock<DeletionBitmapBuilder>,
    parts_left: AtomicUsize,
    /// The rows of the delete files that are not read, as the cache of
    /// deleted rows kept them: the positions gathered start from these.
    /// `None` for a data file whose every delete file is read.
    cached_rows: Option<DeletionBitmap>,
    /// How many rows the data file stores, deleted ones included.
    file_row_count: u64,
    /// `None` once the data file's row groups are queued.
    data_file_with_deletes_being_read: Mutex<Option<DataFileWithDeletesBeingRead>>,
}

impl DataFileDeletesInProgress {
    /// The deletes of the data file of `data_file_with_deletes_being_read`,
    /// to be gathered from `delete_file_count` delete files on top of
    /// `cached_rows`, the rows of its other delete files.
    pub(crate) fn new(
        data_file_with_deletes_being_read: DataFileWithDeletesBeingRead,
        delete_file_count: usize,
        cached_rows: Option<DeletionBitmap>,
    ) -> Self {
        Self {
            bitmap_builder: OnceLock::new(),
            parts_left: AtomicUsize::new(delete_file_count),
            cached_rows,
            file_row_count: data_file_with_deletes_being_read
                .data_file_awaiting_deletes
                .get_file_row_count(),
            data_file_with_deletes_being_read: Mutex::new(Some(data_file_with_deletes_being_read)),
        }
    }

    /// The positions gathered so far, for a part to add its own to. The
    /// first part to ask has them carved out of ring memory by `allocator`,
    /// starting from the rows the cache of deleted rows kept.
    fn get_or_create_bitmap_builder(
        &self,
        allocator: &mut Option<SlabAllocator>,
    ) -> Result<&DeletionBitmapBuilder, DeleteError> {
        if let Some(bitmap_builder) = self.bitmap_builder.get() {
            return Ok(bitmap_builder);
        }
        // The allocator takes its first buffer for the first data file
        // gathered.
        let allocator = allocator.get_or_insert_with(|| SlabAllocator::new(true));
        let bitmap_builder = DeletionBitmapBuilder::new(self.file_row_count, allocator);
        if let Some(cached_rows) = &self.cached_rows {
            bitmap_builder.add_bitmap(cached_rows)?;
        }
        // Another worker may have started them meanwhile: its are kept.
        Ok(self.bitmap_builder.get_or_init(|| bitmap_builder))
    }

    /// Count `row_group_count` more parts to come: the row groups a delete
    /// file turned out to hold, before any of them is sent to be decoded.
    fn add_pending_row_groups(&self, row_group_count: usize) {
        self.parts_left.fetch_add(row_group_count, Ordering::AcqRel);
    }

    /// Count one part as gathered: a delete file cut into its row groups,
    /// or a row group of one decoded to its last row. The last one queues
    /// the data file's row groups with the positions gathered, and the ring
    /// memory they were gathered in is given back with `self`. A part adds
    /// its positions before it counts as gathered, so the count orders
    /// every part's positions before the row groups are queued.
    fn finish_part(
        &self,
        delete_queues: &ScanDeleteQueues,
        allocator: &mut Option<SlabAllocator>,
    ) -> Result<(), DeleteError> {
        if self.parts_left.fetch_sub(1, Ordering::AcqRel) > 1 {
            return Ok(());
        }
        // A data file whose every delete file held no position has none
        // started yet.
        let encoding = self.get_or_create_bitmap_builder(allocator)?.encode();
        let data_file_with_deletes_being_read = self
            .data_file_with_deletes_being_read
            .lock()
            .unwrap()
            .take();
        let data_file_with_deletes_being_read =
            data_file_with_deletes_being_read.expect("a data file's row groups are queued once");
        data_file_with_deletes_being_read
            .cache_gathered_and_queue_row_groups(delete_queues, &encoding);
        Ok(())
    }
}

/// The error of the engine failing to read `file`, an object of deleted
/// positions, with `error`.
pub(crate) fn wrap_read_error(file: &DataFile, error: impl Into<DeleteError>) -> DeleteError {
    Box::new(UnreadableDeletesError {
        file: file.file.path.to_string(),
        source: error.into(),
    })
}

/// What the stages of a scan that decode delete files share: the columns
/// those delete files are read by, all of them, and the row groups of them
/// being decoded.
#[derive(Clone)]
pub(crate) struct DeleteFileDecoding {
    pub(crate) file_projection: Arc<Projection>,
    pub(crate) row_groups: Arc<DecodingRowGroups>,
}

/// Builds each worker's [`DeletedPositionsOpener`].
pub(crate) struct DeletedPositionsOpenerFactory {
    pub(crate) delete_queues: ScanDeleteQueuesFactory,
    /// `None` for a scan none of whose data files has its positions in
    /// delete files.
    pub(crate) delete_file_decoding: Option<DeleteFileDecoding>,
}

impl UnaryFactory<FetchedPositions, RowGroupBuffer> for DeletedPositionsOpenerFactory {
    type Unary = DeletedPositionsOpener;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        dispatch::Built::new(DeletedPositionsOpener {
            delete_queues: self.delete_queues.build(),
            delete_file_decoding: self.delete_file_decoding,
            allocator: None,
        })
    }
}

/// Takes each read of deleted positions a fetcher hands on. A blob is the
/// positions of its data file, whose row groups are queued with them. A
/// delete file is cut into its row groups, which are sent on to be decoded.
pub(crate) struct DeletedPositionsOpener {
    delete_queues: ScanDeleteQueues,
    delete_file_decoding: Option<DeleteFileDecoding>,
    /// Carves the ring memory each data file's deleted positions are
    /// gathered in.
    allocator: Option<SlabAllocator>,
}

impl Unary<FetchedPositions, RowGroupBuffer> for DeletedPositionsOpener {
    fn consume(
        &mut self,
        fetched: FetchedPositions,
        sender: &mut dyn Sender<RowGroupBuffer>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        match fetched {
            FetchedPositions::Blob {
                blob,
                bytes,
                data_file_with_deletes_being_read,
            } => data_file_with_deletes_being_read
                .cache_blob_and_queue_row_groups(&self.delete_queues, &blob, bytes)
                .map_err(dispatch::UnaryError::Operator),
            FetchedPositions::ParquetFile {
                delete_file,
                open_delete_file,
                bytes,
                shared_deleted_positions,
            } => {
                let decoding = self
                    .delete_file_decoding
                    .as_ref()
                    .expect("a scan with a delete file has the stages to decode it");
                let row_groups = parquet_files::cut_into_row_groups(
                    &delete_file,
                    open_delete_file,
                    bytes.concat(),
                    decoding,
                    &shared_deleted_positions,
                )
                .map_err(dispatch::UnaryError::Operator)?;
                // The row groups count as still to come before the delete
                // file counts as cut into them.
                shared_deleted_positions.add_pending_row_groups(row_groups.len());
                shared_deleted_positions
                    .finish_part(&self.delete_queues, &mut self.allocator)
                    .map_err(dispatch::UnaryError::Operator)?;
                for row_group in row_groups {
                    sender.send(row_group)?;
                }
                Ok(())
            }
        }
    }

    /// A row group that still waits for its data file's deleted rows keeps
    /// every worker's opener from finishing: a read of the data file's
    /// positions may still be handed on, to any of them.
    fn has_pending_work(&self) -> bool {
        self.delete_queues.has_row_groups_awaiting_deletes()
    }
}
