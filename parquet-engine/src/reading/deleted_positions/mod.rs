//! The operators that turn what a scan's fetcher read of a file's deleted
//! positions (see [`FileDeletes`](crate::types::deletes::FileDeletes)) into
//! the file's deleted rows: [`DeletedPositionsOpener`] and
//! [`parquet_files::DeletedPositionsCollector`], with the operators that
//! decode any Parquet row group between them. Solid arrows carry data. The
//! dashed line is a write to a cache.
//!
//! ```text
//!                 │ a file whose row groups wait for its deleted positions
//!                 ▼
//!   ┌───────────────────────────┐
//!   │      RowGroupFetcher      │
//!   └───────────────────────────┘
//!                 │ FetchedPositions: the bytes of one object,
//!                 │ for any worker to take
//!                 ▼
//!   ┌───────────────────────────┐  a blob: checked, its bitmap the file's
//!   │   DeletedPositionsOpener  │─────────────────────────────────┐
//!   └───────────────────────────┘                                 │
//!                 │ a Parquet file of positions: its row groups   │
//!                 ▼                                               │
//!   ┌───────────────────────────┐                                 │
//!   │          Indexer          │                                 │
//!   │        Decompressor       │                                 │
//!   │        RangeCutter        │                                 │
//!   │          Decoder          │                                 │
//!   └───────────────────────────┘                                 │
//!                 │ batches of the Parquet file's rows            │
//!                 ▼                                               │
//!   ┌───────────────────────────┐                                 │
//!   │ DeletedPositionsCollector │                                 │
//!   └───────────────────────────┘                                 │
//!                 │ the data file's positions, once all are in    │
//!                 └────────────────────────┬──────────────────────┘
//!                                          ▼
//!                  the file's row groups are queued for the scan's fetchers,
//!                  each holding the file's bitmap where the cache keeps it
//!                                          ┆
//!                  cache of deleted rows: the bitmap is written there before
//!                  the row groups are queued, and a later scan finds it there
//! ```
//!
//! A blob holds every deleted position of its data file, so its read
//! gathers nothing: it carries what the file is released with (a
//! [`PendingFileRelease`]), and the opener checks the blob's bitmap where
//! the read left its bytes, copies it into the cache of deleted rows and
//! releases the file. The positions Parquet files delete from one data file
//! are added to one [`FileDeletesInProgress`] by whichever workers decode
//! them. The worker that adds the last writes them as a roaring bitmap into
//! the cache of deleted rows and releases the file. A released file has its
//! row groups queued for any worker's fetcher to claim (see
//! [`ScanDeleteQueues::release`]). The row groups read the bitmap where
//! the cache keeps it, or in working memory with the cache off: never from
//! the bytes of a read. [`cache`] says what the cache holds of a file, how
//! it is laid out there and how a later scan uses it.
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
    DecodingRowGroups, DeletedPositionsCollectorFactory, count_positions_file_columns,
};

use crate::reading::fetching::{FileAwaitingDeletes, ScanDeleteQueues, ScanDeleteQueuesFactory};
use crate::types::deletes::{
    DeleteError, DeletedPositionsBlob, DeletedPositionsFile, UnreadableDeletesError,
};
use crate::types::deletion_bitmap::DeletionBitmap;
use crate::types::deletion_bitmap_builder::{DeletionBitmapBuilder, RoaringEncoding};
use crate::types::projection::Projection;
use crate::types::requests::RowGroupBuffer;
use bytes::Bytes;
use dispatch::io::{FileRange, OpenFile, OperatorIO, ReadAheadCharge};
use dispatch::memory::{ObjectSlice, SlabAllocator, memory_ctx};
use dispatch::{BuiltUnary, OperatorBuildContext, Sender, Unary, UnaryFactory};
use object_storage::DataFile;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

/// What tells an object of deleted positions from every other the table
/// stores positions in, with nothing of it opened: `file`, where it is
/// stored, and `range`, the bytes of it a scan reads. That is a blob's slice
/// of its file, and a Parquet file whole.
pub(crate) fn identify_positions_object(file: &DataFile, range: FileRange) -> ObjectSlice {
    ObjectSlice {
        location: file.source.identify(),
        range,
    }
}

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
    /// nothing is gathered, and the read carries what the file is released
    /// with.
    Blob {
        blob: DeletedPositionsBlob,
        bytes: Vec<Bytes>,
        pending_release: PendingFileRelease,
    },
    /// The whole of `positions_file`, one of the Parquet files that delete
    /// positions from a data file, read from `open_positions_file`.
    ParquetFile {
        positions_file: DeletedPositionsFile,
        open_positions_file: OpenFile,
        bytes: Vec<Bytes>,
        /// The data file's deletes, which every read of its Parquet files of
        /// positions shares.
        shared_deleted_positions: Arc<FileDeletesInProgress>,
    },
}

/// A data file whose row groups wait for its deleted positions to be read,
/// with what releasing it takes.
pub(crate) struct PendingFileRelease {
    file: FileAwaitingDeletes,
    /// What the file counts against the read-ahead budget of the worker
    /// that claimed it, until its row groups are queued.
    read_ahead_charge: ReadAheadCharge,
    /// What the file's deleted rows are kept by in the cache of deleted
    /// rows.
    key: DeletedRowsKey,
}

impl PendingFileRelease {
    pub(crate) fn new(
        file: FileAwaitingDeletes,
        read_ahead_charge: ReadAheadCharge,
        key: DeletedRowsKey,
    ) -> Self {
        Self {
            file,
            read_ahead_charge,
            key,
        }
    }

    /// Release the data file with the positions `bytes` hold, the bytes of
    /// `blob` as a read handed them back: the blob's bitmap is checked
    /// where they are, then copied into the cache of deleted rows in place
    /// of what it kept of the file, where the file's row groups read it.
    /// Refused, with nothing copied, when the bytes are not the blob the
    /// table format framed, and when the positions are not as many as the
    /// table's metadata counts.
    fn release_with_blob(
        self,
        delete_queues: &ScanDeleteQueues,
        blob: &DeletedPositionsBlob,
        bytes: Vec<Bytes>,
    ) -> Result<(), DeleteError> {
        let checked = blob.check_positions(&bytes, self.file.get_file_row_count())?;
        let deleted = self
            .key
            .cache_checked_rows(memory_ctx().deleted_rows_cache(), &checked);
        self.release(delete_queues, deleted);
        Ok(())
    }

    /// Release the data file with `encoding`, every position gathered of
    /// it: they are written into the cache of deleted rows in place of what
    /// it kept of the file, where the file's row groups read them.
    fn release_with_gathered(self, delete_queues: &ScanDeleteQueues, encoding: &RoaringEncoding) {
        let deleted = self
            .key
            .cache_deleted_rows(memory_ctx().deleted_rows_cache(), encoding);
        self.release(delete_queues, deleted);
    }

    /// Queue the file's row groups, each holding `deleted`, the file's
    /// deleted rows.
    fn release(self, delete_queues: &ScanDeleteQueues, deleted: DeletionBitmap) {
        delete_queues.release(self.file, &Arc::new(deleted));
        // The file counts against the budget until its row groups are queued.
        drop(self.read_ahead_charge);
    }
}

/// The positions Parquet files delete from one data file as a scan gathers
/// them, on whichever workers decode those files, each adding its own
/// without waiting on the others.
///
/// It counts the parts still to come: a Parquet file whose bytes are not
/// cut into row groups yet, and each row group of one not decoded to its
/// last row. Once none is left the data file is released: its row groups
/// are queued, holding the positions.
pub(crate) struct FileDeletesInProgress {
    /// One bit per row of the data file, held in ring memory from the first
    /// part gathered: a file whose positions are read and wait to be decoded
    /// holds none yet.
    bitmap_builder: OnceLock<DeletionBitmapBuilder>,
    parts_left: AtomicUsize,
    /// The rows of the Parquet files that are not read, as the cache of
    /// deleted rows kept them: the positions gathered start from these.
    /// `None` for a data file whose every Parquet file of positions is read.
    cached_rows: Option<DeletionBitmap>,
    /// How many rows the data file stores, deleted ones included.
    file_row_count: u64,
    /// `None` once the data file is released.
    pending_release: Mutex<Option<PendingFileRelease>>,
}

impl FileDeletesInProgress {
    /// The deletes of the data file `pending_release` releases, to be
    /// gathered from `positions_file_count` Parquet files on top of
    /// `cached_rows`, the rows of its other Parquet files.
    pub(crate) fn new(
        pending_release: PendingFileRelease,
        positions_file_count: usize,
        cached_rows: Option<DeletionBitmap>,
    ) -> Self {
        Self {
            bitmap_builder: OnceLock::new(),
            parts_left: AtomicUsize::new(positions_file_count),
            cached_rows,
            file_row_count: pending_release.file.get_file_row_count(),
            pending_release: Mutex::new(Some(pending_release)),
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
        // The allocator takes its first buffer for the first file gathered.
        let allocator = allocator.get_or_insert_with(|| SlabAllocator::new(true));
        let bitmap_builder = DeletionBitmapBuilder::new(self.file_row_count, allocator);
        if let Some(cached_rows) = &self.cached_rows {
            bitmap_builder.add_bitmap(cached_rows)?;
        }
        // Another worker may have started them meanwhile: its are kept.
        Ok(self.bitmap_builder.get_or_init(|| bitmap_builder))
    }

    /// Count `row_group_count` more parts to come: the row groups a Parquet
    /// file turned out to hold, before any of them is sent to be decoded.
    fn add_pending_row_groups(&self, row_group_count: usize) {
        self.parts_left.fetch_add(row_group_count, Ordering::AcqRel);
    }

    /// Count one part as gathered: a Parquet file cut into its row groups,
    /// or a row group of one decoded to its last row. The last one releases
    /// the data file with the positions gathered, and the ring memory they
    /// were gathered in is given back with `self`. A part adds its
    /// positions before it counts as gathered, so the count orders every
    /// part's positions before the release.
    fn finish_part(
        &self,
        delete_queues: &ScanDeleteQueues,
        allocator: &mut Option<SlabAllocator>,
    ) -> Result<(), DeleteError> {
        if self.parts_left.fetch_sub(1, Ordering::AcqRel) > 1 {
            return Ok(());
        }
        // A file whose every Parquet file held no position has none started
        // yet.
        let encoding = self.get_or_create_bitmap_builder(allocator)?.encode();
        let pending_release = self.pending_release.lock().unwrap().take();
        let pending_release = pending_release.expect("a file is released once");
        pending_release.release_with_gathered(delete_queues, &encoding);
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

/// What the stages of a scan that decode Parquet files of positions share:
/// the columns those files are read by, all of them, and the row groups of
/// them being decoded.
#[derive(Clone)]
pub(crate) struct PositionsFileDecoding {
    pub(crate) file_projection: Arc<Projection>,
    pub(crate) row_groups: Arc<DecodingRowGroups>,
}

/// Builds each worker's [`DeletedPositionsOpener`].
pub(crate) struct DeletedPositionsOpenerFactory {
    pub(crate) delete_queues: ScanDeleteQueuesFactory,
    /// `None` for a scan none of whose files has its positions in Parquet
    /// files.
    pub(crate) file_decoding: Option<PositionsFileDecoding>,
}

impl UnaryFactory<FetchedPositions, RowGroupBuffer> for DeletedPositionsOpenerFactory {
    type Unary = DeletedPositionsOpener;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        dispatch::Built::new(DeletedPositionsOpener {
            delete_queues: self.delete_queues.build(),
            file_decoding: self.file_decoding,
            allocator: None,
        })
    }
}

/// Takes each read of deleted positions a fetcher hands on. A blob is the
/// positions of its data file, which is released with them. A Parquet file
/// is cut into its row groups, which are sent on to be decoded.
pub(crate) struct DeletedPositionsOpener {
    delete_queues: ScanDeleteQueues,
    file_decoding: Option<PositionsFileDecoding>,
    /// Carves the ring memory each file's deleted positions are gathered
    /// in.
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
                pending_release,
            } => pending_release
                .release_with_blob(&self.delete_queues, &blob, bytes)
                .map_err(dispatch::UnaryError::Operator),
            FetchedPositions::ParquetFile {
                positions_file,
                open_positions_file,
                bytes,
                shared_deleted_positions,
            } => {
                let decoding = self
                    .file_decoding
                    .as_ref()
                    .expect("a scan with a Parquet file of positions has the stages to decode it");
                let row_groups = parquet_files::cut_into_row_groups(
                    &positions_file,
                    open_positions_file,
                    bytes.concat(),
                    decoding,
                    &shared_deleted_positions,
                )
                .map_err(dispatch::UnaryError::Operator)?;
                // The row groups count as still to come before the file
                // counts as cut into them.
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

    /// A row group that still waits for its file's deleted rows keeps every
    /// worker's opener from finishing: a read of the file's positions may
    /// still be handed on, to any of them.
    fn has_pending_work(&self) -> bool {
        self.delete_queues.has_row_groups_awaiting_deletes()
    }
}
