//! The stages that gather the deleted positions planning left unread (see
//! [`UnreadDeletes`]) from what a scan's fetcher read of them.
//!
//! The fetcher claims a file with row groups that wait for a read of its
//! positions, reads each object they are stored in, and hands each read on
//! as one [`FetchedPositions`] (see [`crate::reading::fetching`]). The
//! stages here take it from there:
//!
//! - A [`FetchedPositionsDecoder`] takes a blob, a roaring bitmap of every
//!   position deleted from its file, as the file's positions: it checks the
//!   blob as the table format frames it, and nothing is gathered. A Parquet
//!   file of positions it cuts into its row groups, which it sends on.
//! - Those row groups go through the stages that cut any Parquet row group
//!   into the ranges it is decoded by, and a
//!   [`parquet_files::PositionsRangeDecoder`] decodes each range and takes
//!   the positions out of each batch it decodes.
//!
//! The positions Parquet files delete from one data file are gathered in
//! one [`GatheredPositions`], a bit per row in ring memory, by whichever
//! workers decode the files. The worker that gathers the last of them
//! writes them as a roaring bitmap, the form a scan reads deleted positions
//! in (see [`crate::types::deletion_bitmap`]), and queues the row groups
//! that waited for them, each holding the bitmap from then on, for any
//! worker's fetcher to claim like the row groups of the files with nothing
//! to read (see [`FilesAwaitingDeletes::release`]).
//!
//! The bitmap is written into the cache of deleted rows (see [`cache`]), one
//! per data file with the objects it was gathered from, and the row groups
//! read it there. A blob's bitmap is copied there as the blob holds it. A
//! scan that finds, when it fills its queues, that the bitmap kept there
//! covers a file's every object queues the file among the row groups it
//! expects in memory, and the fetcher of whoever claims it takes the bitmap
//! (see [`DeletedRowsKey::find_whole`]): the scan reads no object of the file,
//! and none of these stages hears of it. So does a fetcher that claims a
//! file whose bitmap was kept since: it queues the file's row groups at
//! once. Where the bitmap covers only some of the file's objects, the
//! fetcher reads the others, and the positions gathered from them are added
//! to those it holds.
//!
//! So an object of deleted positions is kept as the bytes the fetcher read,
//! in the compressed cache, and as the rows it deletes, in the cache of
//! deleted rows, and a scan that finds the rows reads none of the bytes. A
//! blob's bytes are checked against its checksum every time a read hands
//! them back. A Parquet file's pages are decompressed into working memory
//! and gone once decoded: none is looked for in the decompressed cache and
//! none is kept there. A scan that does not find the rows of an object kept
//! reads the object again, from the compressed cache while it holds the
//! bytes.
//!
//! # Where the stages stand in a scan
//!
//! No row group of the table passes through these stages: the fetcher sends
//! each one straight to the stage that takes a scan's row groups. That stage
//! takes these stages as a second input, which sends it nothing: it places
//! them after the fetcher in the order a worker looks for work (see
//! [`dispatch::ConvergingUnaryOperatorFactory`]). A worker runs the stage
//! nearest the end of the scan that has work, so positions the fetcher
//! handed on are gathered before the fetcher is asked for anything else.

mod cache;
mod parquet_files;

pub(crate) use cache::{DeletedRowsKey, KeptDeletedRows};
pub(crate) use parquet_files::{
    DecodingRowGroups, PositionsRangeDecoderFactory, count_positions_file_columns,
};

use crate::reading::fetching::{
    FileAwaitingDeletes, FilesAwaitingDeletes, FilesAwaitingDeletesFactory,
};
use crate::types::deletes::{
    DeleteError, DeletedPositionsBlob, DeletedPositionsFile, UnreadDeletes, UnreadableDeletesError,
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
    /// The objects `unread` stores a data file's positions in.
    pub(crate) fn list(unread: &UnreadDeletes) -> Vec<Self> {
        match unread {
            UnreadDeletes::Blob(blob) => vec![Self::Blob(blob.clone())],
            UnreadDeletes::ParquetFiles(files) => {
                files.iter().cloned().map(Self::ParquetFile).collect()
            }
        }
    }

    /// The object's file and the bytes of it a scan reads: a blob's slice
    /// of its file, and a Parquet file whole.
    pub(crate) fn find_bytes(&self) -> (&DataFile, FileRange) {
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
        let (file, range) = self.find_bytes();
        ObjectSlice {
            location: file.source.identify(),
            range,
        }
    }

    /// Where the bytes a scan reads of the object are.
    pub(crate) fn locate(&self) -> FileSlice {
        let (file, range) = self.find_bytes();
        FileSlice {
            file: file.clone(),
            range,
        }
    }
}

/// One object of a data file's deleted positions, opened: where its bytes
/// are read from.
pub(crate) struct OpenedPositionsObject {
    pub(crate) object: PositionsObject,
    pub(crate) open_file: OpenFile,
}

impl OpenedPositionsObject {
    /// Open each of `objects`. Nothing of a remote object is asked of its
    /// store.
    pub(crate) fn open_all(objects: Vec<PositionsObject>) -> Result<Vec<Self>, DeleteError> {
        let open = |object: PositionsObject| {
            let (file, _) = object.find_bytes();
            let open_file = file.source.clone().open_read(file.file.size);
            let open_file = open_file.map_err(|error| fail_to_read(file, error))?;
            Ok(Self { object, open_file })
        };
        objects.into_iter().map(open).collect()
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
    deleted: OnceLock<DeletionBitmapBuilder>,
    parts_left: AtomicUsize,
    /// What the positions are kept by in the cache of deleted rows once
    /// they are all there; `None` for a file whose positions are not kept.
    key: Option<DeletedRowsKey>,
    /// The rows of the file's objects that are not read, as the cache of
    /// deleted rows kept them: the positions gathered start from these.
    /// `None` for a file whose every object is read.
    kept_rows: Option<DeletionBitmap>,
    /// The data file with what it counts against the read-ahead budget of
    /// the worker that claimed it; `None` once it is released.
    claimed: Mutex<Option<ClaimedFile>>,
}

struct ClaimedFile {
    file: FileAwaitingDeletes,
    read_ahead_charge: ReadAheadCharge,
}

/// How many rows the data file `file` holds, deleted ones included.
fn read_file_row_count(file: &FileAwaitingDeletes) -> u64 {
    let row_group = file.row_groups().first();
    let row_group = row_group.expect("a file is claimed with a row group left to read");
    row_group.get_metadata().file_row_count
}

impl GatheredPositions {
    /// The positions of `file`, to be gathered from `object_count` objects
    /// on top of `kept_rows`, the rows of its other objects, and kept by
    /// `key`. The file counts `read_ahead_charge` against the budget of the
    /// worker that claimed it until it is released.
    pub(crate) fn new(
        file: FileAwaitingDeletes,
        read_ahead_charge: ReadAheadCharge,
        object_count: usize,
        key: Option<DeletedRowsKey>,
        kept_rows: Option<DeletionBitmap>,
    ) -> Self {
        Self {
            deleted: OnceLock::new(),
            parts_left: AtomicUsize::new(object_count),
            key,
            kept_rows,
            claimed: Mutex::new(Some(ClaimedFile {
                file,
                read_ahead_charge,
            })),
        }
    }

    /// The positions gathered so far, for a part to add its own to. The
    /// first part to ask has them carved out of ring memory by `allocator`,
    /// starting from the positions planning read and the rows the cache of
    /// deleted rows kept.
    fn start_or_continue(
        &self,
        allocator: &mut Option<SlabAllocator>,
    ) -> Result<&DeletionBitmapBuilder, DeleteError> {
        if let Some(deleted) = self.deleted.get() {
            return Ok(deleted);
        }
        let (deletes, file_row_count) = {
            let claimed = self.claimed.lock().unwrap();
            let claimed = claimed.as_ref().expect("a part of a file not yet released");
            let file = &claimed.file;
            (file.deletes().clone(), read_file_row_count(file))
        };
        // The allocator takes its first buffer for the first file gathered.
        let allocator = allocator.get_or_insert_with(|| SlabAllocator::new(true));
        let deleted = DeletionBitmapBuilder::new(file_row_count, allocator);
        if let Some(read) = deletes.read_positions() {
            deleted.add_bitmap(read)?;
        }
        if let Some(kept_rows) = &self.kept_rows {
            deleted.add_bitmap(kept_rows)?;
        }
        // Another worker may have started them meanwhile: its are kept.
        Ok(self.deleted.get_or_init(|| deleted))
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
        let claimed = self.claimed.lock().unwrap().take();
        let ClaimedFile {
            file,
            read_ahead_charge,
        } = claimed.expect("a file is released once");
        let deleted = file
            .deletes()
            .open_blob(blob, bytes, read_file_row_count(&file))?;
        let key = self.key.as_ref();
        let key = key.expect("planning reads no position of a file whose positions a blob stores");
        let deleted = key.keep_opened_rows(memory_ctx().deleted_rows_cache(), deleted);
        files.release(file, &Arc::new(deleted));
        // The file counts against the budget until its row groups are queued.
        drop(read_ahead_charge);
        Ok(())
    }

    /// Count `row_groups` more parts to come: the row groups a Parquet file
    /// turned out to hold, before any of them is sent to be decoded.
    fn expect_row_groups(&self, row_groups: usize) {
        self.parts_left.fetch_add(row_groups, Ordering::AcqRel);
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
        let encoding = self.start_or_continue(allocator)?.encode();
        // The file's row groups read the bitmap the cache keeps, or one on
        // the heap where it keeps none, and the ring memory the positions
        // were gathered in is given back with `self`.
        let deleted = match &self.key {
            Some(key) => key.keep_deleted_rows(memory_ctx().deleted_rows_cache(), &encoding),
            None => encoding.to_bitmap(),
        };
        let claimed = self.claimed.lock().unwrap().take();
        let ClaimedFile {
            file,
            read_ahead_charge,
        } = claimed.expect("a file is released once");
        files.release(file, &Arc::new(deleted));
        // The file counts against the budget until its row groups are queued.
        drop(read_ahead_charge);
        Ok(())
    }
}

/// The error of the engine failing to read `file`, an object of deleted
/// positions, with `error`.
pub(crate) fn fail_to_read(file: &DataFile, error: impl Into<DeleteError>) -> DeleteError {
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

/// Builds each worker's [`FetchedPositionsDecoder`].
pub(crate) struct FetchedPositionsDecoderFactory {
    pub(crate) files: FilesAwaitingDeletesFactory,
    /// `None` for a scan none of whose files has its positions in Parquet
    /// files.
    pub(crate) file_decoding: Option<PositionsFileDecoding>,
}

impl UnaryFactory<FetchedPositions, RowGroupBuffer> for FetchedPositionsDecoderFactory {
    type Unary = FetchedPositionsDecoder;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        dispatch::Built::new(FetchedPositionsDecoder {
            files: self.files.build(),
            file_decoding: self.file_decoding,
            allocator: None,
        })
    }
}

/// Takes each read of deleted positions a fetcher hands on. A blob is the
/// positions of its data file, which is released with them. A Parquet file
/// is cut into its row groups, which are sent on to be decoded.
pub(crate) struct FetchedPositionsDecoder {
    files: FilesAwaitingDeletes,
    file_decoding: Option<PositionsFileDecoding>,
    /// Carves the ring memory each file's deleted positions are gathered
    /// in.
    allocator: Option<SlabAllocator>,
}

impl Unary<FetchedPositions, RowGroupBuffer> for FetchedPositionsDecoder {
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
        gathered.expect_row_groups(row_groups.len());
        gathered
            .finish_part(&self.files, &mut self.allocator)
            .map_err(dispatch::UnaryError::Operator)?;
        for row_group in row_groups {
            sender.send(row_group)?;
        }
        Ok(())
    }

    /// A row group that still waits for its file's deleted rows keeps every
    /// worker's decoder from finishing: a read of the file's positions may
    /// still be handed on, to any of them.
    fn has_pending_work(&self) -> bool {
        self.files.has_row_groups_awaiting_deletes()
    }
}
