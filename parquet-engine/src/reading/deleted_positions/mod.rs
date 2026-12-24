//! The operators that turn what a scan's fetcher read of a file's deleted
//! positions (see [`FileDeletes`]) into the file's deleted rows:
//! [`DeletedPositionsOpener`] and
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
//!   ┌───────────────────────────┐  a blob: checked, the file's bitmap as is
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
//! The positions Parquet files delete from one data file are added to one
//! [`GatheredPositions`] by whichever workers decode them. The worker that
//! adds the last writes them as a roaring bitmap into the cache of deleted
//! rows and queues the file's row groups for any worker's fetcher to claim
//! (see [`FilesAwaitingDeletes::release`]). The row groups read the bitmap
//! where the cache keeps it; with the cache off, one on the heap, or a
//! blob's bytes as the read handed them back. [`cache`] says what the cache
//! holds of a file and how a later scan uses it.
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

use crate::reading::fetching::{
    FileAwaitingDeletes, FilesAwaitingDeletes, FilesAwaitingDeletesFactory,
};
use crate::types::deletes::{
    DeleteError, DeletedPositionsBlob, DeletedPositionsFile, FileDeletes, UnreadableDeletesError,
};
use crate::types::deletion_bitmap::DeletionBitmap;
use crate::types::deletion_bitmap_builder::DeletionBitmapBuilder;
use crate::types::projection::Projection;
use crate::types::requests::RowGroupBuffer;
use crate::types::segmented_bytes::SegmentedBytes;
use dispatch::io::{FileRange, OpenFile, OperatorIO, ReadAheadCharge};
use dispatch::memory::{ObjectSlice, SlabAllocator, memory_ctx};
use dispatch::{BuiltUnary, OperatorBuildContext, Sender, Unary, UnaryFactory};
use object_storage::{DataFile, FileSlice};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

/// One object a data file's deleted positions are stored in.
#[derive(Clone)]
pub(crate) enum PositionsObject {
    Blob(DeletedPositionsBlob),
    ParquetFile(DeletedPositionsFile),
}

impl PositionsObject {
    /// The objects `deletes` stores a data file's positions in.
    pub(crate) fn list(deletes: &FileDeletes) -> Vec<Self> {
        match deletes {
            FileDeletes::Blob(blob) => vec![Self::Blob(blob.clone())],
            FileDeletes::ParquetFiles(files) => {
                assert!(!files.is_empty(), "deleted positions are stored somewhere");
                files.iter().cloned().map(Self::ParquetFile).collect()
            }
        }
    }

    /// The object's file and the bytes of it a scan reads: a blob's slice
    /// of its file, and a Parquet file whole.
    pub(crate) fn get_file_and_range(&self) -> (&DataFile, FileRange) {
        match self {
            Self::Blob(blob) => (&blob.slice.file, blob.slice.range),
            Self::ParquetFile(file) => {
                (&file.file, FileRange::new(0, file.file.file.size as usize))
            }
        }
    }

    /// What tells the object from every other the table stores positions
    /// in, with nothing of it opened: where it is stored, and the bytes of
    /// it a scan reads.
    pub(crate) fn identify(&self) -> ObjectSlice {
        let (file, range) = self.get_file_and_range();
        ObjectSlice {
            location: file.source.identify(),
            range,
        }
    }

    /// Where the bytes a scan reads of the object are.
    pub(crate) fn to_file_slice(&self) -> FileSlice {
        let (file, range) = self.get_file_and_range();
        FileSlice {
            file: file.clone(),
            range,
        }
    }

    /// Open the object's file for a scan to read it. Nothing of a remote
    /// object is asked of its store.
    pub(crate) fn open(&self) -> Result<OpenFile, DeleteError> {
        let (file, _) = self.get_file_and_range();
        let open_file = file.source.clone().open_read(file.file.size);
        open_file.map_err(|error| wrap_read_error(file, error))
    }
}

/// One read of a data file's deleted positions that has come back: the bytes
/// of `object` the scan reads, read from `open_file`.
pub(crate) struct FetchedPositions {
    pub(crate) object: PositionsObject,
    pub(crate) open_file: OpenFile,
    /// As the read handed them back: holding them holds the slots of the
    /// compressed cache they are in.
    pub(crate) bytes: SegmentedBytes,
    /// The positions of the data file the object's are deleted from.
    pub(crate) gathered: Arc<GatheredPositions>,
}

/// The positions deleted from one data file as a scan gathers them, on
/// whichever workers decode the objects they are stored in, each adding its
/// own without waiting on the others.
///
/// It counts the parts still to come: an object whose bytes are not decoded
/// yet, and each row group of a Parquet file not decoded to its last row.
/// Once none is left the data file is released: its row groups are queued,
/// holding the positions.
pub(crate) struct GatheredPositions {
    /// One bit per row of the data file, held in ring memory from the first
    /// part gathered: a file whose positions are read and wait to be decoded
    /// holds none yet, and one whose positions a blob stores never does.
    bitmap_builder: OnceLock<DeletionBitmapBuilder>,
    parts_left: AtomicUsize,
    /// What the positions are kept by in the cache of deleted rows once
    /// they are all there.
    key: DeletedRowsKey,
    /// The rows of the file's objects that are not read, as the cache of
    /// deleted rows kept them: the positions gathered start from these.
    /// `None` for a file whose every object is read.
    cached_rows: Option<DeletionBitmap>,
    /// The data file with what it counts against the read-ahead budget of
    /// the worker that claimed it; `None` once it is released.
    pending_release: Mutex<Option<PendingFileRelease>>,
}

struct PendingFileRelease {
    file: FileAwaitingDeletes,
    read_ahead_charge: ReadAheadCharge,
}

impl GatheredPositions {
    /// The positions of `file`, to be gathered from `object_count` objects
    /// on top of `cached_rows`, the rows of its other objects, and kept by
    /// `key`. The file counts `read_ahead_charge` against the budget of the
    /// worker that claimed it until it is released.
    pub(crate) fn new(
        file: FileAwaitingDeletes,
        read_ahead_charge: ReadAheadCharge,
        object_count: usize,
        key: DeletedRowsKey,
        cached_rows: Option<DeletionBitmap>,
    ) -> Self {
        Self {
            bitmap_builder: OnceLock::new(),
            parts_left: AtomicUsize::new(object_count),
            key,
            cached_rows,
            pending_release: Mutex::new(Some(PendingFileRelease {
                file,
                read_ahead_charge,
            })),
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
        let file_row_count = {
            let pending_release = self.pending_release.lock().unwrap();
            let pending_release = pending_release
                .as_ref()
                .expect("a part of a file not yet released");
            pending_release.file.get_file_row_count()
        };
        // The allocator takes its first buffer for the first file gathered.
        let allocator = allocator.get_or_insert_with(|| SlabAllocator::new(true));
        let bitmap_builder = DeletionBitmapBuilder::new(file_row_count, allocator);
        if let Some(cached_rows) = &self.cached_rows {
            bitmap_builder.add_bitmap(cached_rows)?;
        }
        // Another worker may have started them meanwhile: its are kept.
        Ok(self.bitmap_builder.get_or_init(|| bitmap_builder))
    }

    /// Release the data file with the positions `bytes` hold, the bytes of
    /// `blob` as a read handed them back: nothing is gathered, and the
    /// blob's bitmap is copied into the cache of deleted rows in place of
    /// what it kept of the file, where the file's row groups read it.
    /// Refused when the bytes are not the blob the table format framed, and
    /// when the positions are not as many as the table's metadata counts.
    fn release_with_blob(
        &self,
        files: &FilesAwaitingDeletes,
        blob: &DeletedPositionsBlob,
        bytes: SegmentedBytes,
    ) -> Result<(), DeleteError> {
        let parts_left = self.parts_left.fetch_sub(1, Ordering::AcqRel);
        assert_eq!(parts_left, 1, "one blob holds every position of the file");
        let pending_release = self.pending_release.lock().unwrap().take();
        let PendingFileRelease {
            file,
            read_ahead_charge,
        } = pending_release.expect("a file is released once");
        let deleted = blob.open_positions(bytes, file.get_file_row_count())?;
        let deleted = self
            .key
            .cache_opened_rows(memory_ctx().deleted_rows_cache(), deleted);
        files.release(file, &Arc::new(deleted));
        // The file counts against the budget until its row groups are queued.
        drop(read_ahead_charge);
        Ok(())
    }

    /// Count `row_group_count` more parts to come: the row groups a Parquet
    /// file turned out to hold, before any of them is sent to be decoded.
    fn add_pending_row_groups(&self, row_group_count: usize) {
        self.parts_left.fetch_add(row_group_count, Ordering::AcqRel);
    }

    /// Count one part as gathered: an object decoded, or a row group of a
    /// Parquet file decoded to its last row. The last one writes the file's
    /// deleted rows into the cache of deleted rows, in place of what it kept
    /// of the file, and releases the data file to `files`. A part adds its
    /// positions before it counts as gathered, so the count orders every
    /// part's positions before the release.
    fn finish_part(
        &self,
        files: &FilesAwaitingDeletes,
        allocator: &mut Option<SlabAllocator>,
    ) -> Result<(), DeleteError> {
        if self.parts_left.fetch_sub(1, Ordering::AcqRel) > 1 {
            return Ok(());
        }
        // A file whose every object held no position has none started yet.
        let encoding = self.get_or_create_bitmap_builder(allocator)?.encode();
        // The file's row groups read the bitmap the cache keeps, or one on
        // the heap where it keeps none, and the ring memory the positions
        // were gathered in is given back with `self`.
        let deleted = self
            .key
            .cache_deleted_rows(memory_ctx().deleted_rows_cache(), &encoding);
        let pending_release = self.pending_release.lock().unwrap().take();
        let PendingFileRelease {
            file,
            read_ahead_charge,
        } = pending_release.expect("a file is released once");
        files.release(file, &Arc::new(deleted));
        // The file counts against the budget until its row groups are queued.
        drop(read_ahead_charge);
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
    pub(crate) files: FilesAwaitingDeletesFactory,
    /// `None` for a scan none of whose files has its positions in Parquet
    /// files.
    pub(crate) file_decoding: Option<PositionsFileDecoding>,
}

impl UnaryFactory<FetchedPositions, RowGroupBuffer> for DeletedPositionsOpenerFactory {
    type Unary = DeletedPositionsOpener;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        dispatch::Built::new(DeletedPositionsOpener {
            files: self.files.build(),
            file_decoding: self.file_decoding,
            allocator: None,
        })
    }
}

/// Takes each read of deleted positions a fetcher hands on. A blob is the
/// positions of its data file, which is released with them. A Parquet file
/// is cut into its row groups, which are sent on to be decoded.
pub(crate) struct DeletedPositionsOpener {
    files: FilesAwaitingDeletes,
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
        let FetchedPositions {
            object,
            open_file,
            bytes,
            gathered,
        } = fetched;
        let row_groups = match object {
            PositionsObject::Blob(blob) => {
                return gathered
                    .release_with_blob(&self.files, &blob, bytes)
                    .map_err(dispatch::UnaryError::Operator);
            }
            PositionsObject::ParquetFile(file) => {
                let decoding = self
                    .file_decoding
                    .as_ref()
                    .expect("a scan with a Parquet file of positions has the stages to decode it");
                let bytes = bytes.to_vec();
                parquet_files::cut_into_row_groups(&file, open_file, bytes, decoding, &gathered)
                    .map_err(dispatch::UnaryError::Operator)?
            }
        };
        // The row groups count as still to come before the object counts as
        // decoded.
        gathered.add_pending_row_groups(row_groups.len());
        gathered
            .finish_part(&self.files, &mut self.allocator)
            .map_err(dispatch::UnaryError::Operator)?;
        for row_group in row_groups {
            sender.send(row_group)?;
        }
        Ok(())
    }

    /// A row group that still waits for its file's deleted rows keeps every
    /// worker's opener from finishing: a read of the file's positions may
    /// still be handed on, to any of them.
    fn has_pending_work(&self) -> bool {
        self.files.has_row_groups_awaiting_deletes()
    }
}
