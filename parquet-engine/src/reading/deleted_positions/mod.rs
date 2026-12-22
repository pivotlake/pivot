//! The stages that gather the deleted positions planning left unread (see
//! [`UnreadDeletes`]) from what a scan's fetcher read of them.
//!
//! The fetcher claims a file whose positions are still to be read, reads
//! each object they are stored in, and hands each read on as one
//! [`FetchedPositions`] (see [`crate::reading::fetching`]). The stages here
//! take it from there:
//!
//! - A [`FetchedPositionsDecoder`] takes a blob that stores the file's
//!   positions as a roaring bitmap as the positions themselves, read where
//!   the fetcher's read left its bytes, when the file has no other. Any
//!   other blob it decodes into the file's positions. A Parquet file of
//!   positions it cuts into its row groups, which it sends on.
//! - Those row groups go through the stages that cut any Parquet row group
//!   into the ranges it is decoded by, and a
//!   [`parquet_files::PositionsRangeDecoder`] decodes each range and takes
//!   the positions out of each batch it decodes.
//!
//! The positions of one data file are gathered in one
//! [`GatheredPositions`], a bit per row, by whichever workers decode its
//! objects. The worker that gathers the last of them queues the file's row
//! groups, each holding the positions from then on, for any worker's fetcher
//! to claim like the row groups of the files with nothing to read (see
//! [`FilesAwaitingDeletes::release`]).
//!
//! That worker first keeps the positions in the cache of deleted rows, as a
//! roaring bitmap, which is what the row groups read (see [`cache`]). A
//! fetcher that claims a file whose positions are kept there takes them
//! from it and queues the file's row groups at once: it reads no object, and
//! none of these stages hears of the file.
//!
//! So a blob that is a roaring bitmap is kept once, as the bytes the fetcher
//! read, in the compressed cache: every scan reads them there. Any other
//! object is kept as those bytes and as the positions gathered from it. The
//! pages of a Parquet file of positions are decompressed into working memory
//! and gone once decoded: none is looked for in the decompressed cache and
//! none is kept there. A scan that does not find a file's positions kept
//! decompresses them again.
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

pub(crate) use cache::DeletedRowsKey;
pub(crate) use parquet_files::{
    DecodingRowGroups, PositionsRangeDecoderFactory, count_positions_file_columns,
};

use crate::reading::fetching::{
    FileAwaitingDeletes, FilesAwaitingDeletes, FilesAwaitingDeletesFactory,
};
use crate::types::deletes::{
    DeleteError, DeletedPositionsBlob, DeletedPositionsFile, FileDeletes, UnreadDeletes,
    UnreadableDeletesError,
};
use crate::types::deletion_bitmap::DeletionBitmapBuilder;
use crate::types::projection::Projection;
use crate::types::requests::RowGroupBuffer;
use crate::types::roaring_positions::SegmentedBytes;
use dispatch::io::{FileRange, OpenFile, OperatorIO, ReadAheadCharge};
use dispatch::memory::{SlabAllocator, memory_ctx};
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

    /// Where the bytes a scan reads of the object are: a blob's slice of
    /// its file, and a Parquet file whole.
    pub(crate) fn locate(&self) -> FileSlice {
        match self {
            Self::Blob(blob) => blob.slice.clone(),
            Self::ParquetFile(file) => FileSlice {
                file: file.file.clone(),
                range: FileRange::new(0, file.file.file.size as usize),
            },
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
    /// Open every object the positions `deletes` leaves unread are stored
    /// in. Nothing of a remote object is asked of its store.
    pub(crate) fn open_all(deletes: &FileDeletes) -> Result<Vec<Self>, DeleteError> {
        let unread = deletes
            .unread()
            .expect("the objects opened are those of positions still to be read");
        let open = |object: PositionsObject| {
            let file = object.locate().file;
            let open_file = file.source.clone().open_read(file.file.size);
            let open_file = open_file.map_err(|error| fail_to_read(&file, error))?;
            Ok(Self { object, open_file })
        };
        PositionsObject::list(unread)
            .into_iter()
            .map(open)
            .collect()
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
    /// holds none yet.
    deleted: OnceLock<DeletionBitmapBuilder>,
    parts_left: AtomicUsize,
    /// What the positions are kept under in the cache of deleted rows once
    /// they are all gathered; `None` for a file whose positions are not
    /// kept.
    key: Option<DeletedRowsKey>,
    /// Whether the positions are read where the bytes of the one blob
    /// storing them are, and none is gathered.
    reads_in_place: bool,
    /// The data file with what it counts against the read-ahead budget of
    /// the worker that claimed it; `None` once it is released.
    claimed: Mutex<Option<ClaimedFile>>,
}

struct ClaimedFile {
    file: FileAwaitingDeletes,
    read_ahead_charge: ReadAheadCharge,
}

impl GatheredPositions {
    /// The positions of `file`, to be gathered from `object_count` objects
    /// and kept under `key`. The file counts `read_ahead_charge` against the
    /// budget of the worker that claimed it until it is released.
    pub(crate) fn new(
        file: FileAwaitingDeletes,
        read_ahead_charge: ReadAheadCharge,
        object_count: usize,
        key: Option<DeletedRowsKey>,
    ) -> Self {
        Self {
            deleted: OnceLock::new(),
            parts_left: AtomicUsize::new(object_count),
            key,
            reads_in_place: file.deletes().open_in_place().is_some(),
            claimed: Mutex::new(Some(ClaimedFile {
                file,
                read_ahead_charge,
            })),
        }
    }

    /// The positions gathered so far, for a part to add its own to. The
    /// first part to ask has them carved out of ring memory by `allocator`,
    /// starting from the positions planning read.
    fn start_or_continue(
        &self,
        allocator: &mut Option<SlabAllocator>,
    ) -> Result<&DeletionBitmapBuilder, DeleteError> {
        if let Some(deleted) = self.deleted.get() {
            return Ok(deleted);
        }
        let deletes = {
            let claimed = self.claimed.lock().unwrap();
            let claimed = claimed.as_ref().expect("a part of a file not yet released");
            claimed.file.deletes().clone()
        };
        // The allocator takes its first buffer for the first file gathered.
        let allocator = allocator.get_or_insert_with(|| SlabAllocator::new(true));
        let deleted =
            DeletionBitmapBuilder::new_in_ring_memory(deletes.stored_row_count(), allocator);
        if let Some(read) = deletes.read_positions() {
            deleted.add_bitmap(read)?;
        }
        // Another worker may have started them meanwhile: its are kept.
        Ok(self.deleted.get_or_init(|| deleted))
    }

    /// Release the data file with `bytes`, the bytes of the one blob that
    /// stores its positions as a roaring bitmap, as its positions: read
    /// where they are, with nothing gathered and nothing kept in the cache
    /// of deleted rows. Refused when the positions are not as many as the
    /// table's metadata counts.
    fn release_in_place(
        &self,
        files: &FilesAwaitingDeletes,
        bytes: SegmentedBytes,
    ) -> Result<(), DeleteError> {
        let parts_left = self.parts_left.fetch_sub(1, Ordering::AcqRel);
        assert_eq!(parts_left, 1, "one blob holds every position of the file");
        let claimed = self.claimed.lock().unwrap().take();
        let ClaimedFile {
            file,
            read_ahead_charge,
        } = claimed.expect("a file is released once");
        let deletes = file.deletes().clone();
        let open = deletes
            .open_in_place()
            .expect("a file released in place has a blob read in place");
        let deleted = open(bytes, deletes.stored_row_count())?;
        deletes.check_gathered_row_count(&deleted)?;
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
    /// Parquet file decoded to its last row. The last one keeps the
    /// positions in the cache of deleted rows and releases the data file to
    /// `files`, unless they are not as many as the table's metadata counts.
    /// A part adds its positions before it counts as gathered, so the count
    /// orders every part's positions before the release.
    fn finish_part(
        &self,
        files: &FilesAwaitingDeletes,
        allocator: &mut Option<SlabAllocator>,
    ) -> Result<(), DeleteError> {
        if self.parts_left.fetch_sub(1, Ordering::AcqRel) > 1 {
            return Ok(());
        }
        // A file whose every object held no position has none started yet.
        let deleted = self.start_or_continue(allocator)?.finish();
        {
            let claimed = self.claimed.lock().unwrap();
            let claimed = claimed.as_ref().expect("a file is released once");
            claimed.file.deletes().check_gathered_row_count(&deleted)?;
        }
        // The file's row groups read the positions the cache keeps, and the
        // ring memory they were gathered in is given back with `self`.
        let deleted = match &self.key {
            Some(key) => key.keep_deleted_rows(memory_ctx().deleted_rows_cache(), deleted),
            None => deleted,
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
    pub(crate) file_projection: Projection,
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

/// Takes each read of deleted positions a fetcher hands on. A blob is
/// decoded here, into the positions of its data file. A Parquet file is cut
/// into its row groups, which are sent on to be decoded.
pub(crate) struct FetchedPositionsDecoder {
    files: FilesAwaitingDeletes,
    file_decoding: Option<PositionsFileDecoding>,
    /// Carves the ring memory each file's deleted positions are held in.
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
            PositionsObject::Blob(_) if gathered.reads_in_place => {
                return gathered
                    .release_in_place(&self.files, bytes)
                    .map_err(dispatch::UnaryError::Operator);
            }
            PositionsObject::Blob(blob) => {
                let deleted = gathered
                    .start_or_continue(&mut self.allocator)
                    .map_err(dispatch::UnaryError::Operator)?;
                let bytes = bytes
                    .slice(0..bytes.len())
                    .expect("every byte read is within the bytes read");
                (blob.decode)(&bytes, deleted).map_err(dispatch::UnaryError::Operator)?;
                Vec::new()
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

    /// A file not yet released keeps every worker's decoder from finishing:
    /// a read of its positions may still be handed on, to any of them.
    fn has_pending_work(&self) -> bool {
        self.files.has_unreleased_files()
    }
}
