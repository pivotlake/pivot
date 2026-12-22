//! The rows a table format's row-level deletes removed from a data file, as
//! the engine carries them from planning into a scan.
//!
//! Planning says where a file's deleted positions are stored
//! ([`UnreadDeletes`]) and reads none of them: a scan reads them when it
//! reaches the file, and holds them only while it reads the file's row
//! groups. A blob that stores them as a roaring bitmap is read where its
//! bytes are, every scan. Positions stored in any other form are gathered,
//! unless the cache of deleted rows keeps what a scan before gathered of
//! them. Positions planning did read arrive already read, and a scan takes
//! them as they are.

use crate::types::columns::TableColumns;
use crate::types::deletion_bitmap::{DeletionBitmap, DeletionBitmapBuilder};
use crate::types::roaring_positions::SegmentedBytes;
use arrow_array::RecordBatch;
use dispatch::io::FileRange;
use object_storage::{DataFile, FileSlice};
use roaring::RoaringTreemap;
use std::error::Error;
use std::sync::Arc;

/// What reading a file's deleted positions may fail with, as the table
/// format words it.
pub type DeleteError = Box<dyn Error + Send + Sync>;

/// Decodes the bytes of a [`DeletedPositionsBlob`], adding the positions
/// they delete to those collected so far.
pub type DecodeDeletedPositions =
    Arc<dyn Fn(&[u8], &DeletionBitmapBuilder) -> Result<(), DeleteError> + Send + Sync>;

/// Reads the bytes of a [`DeletedPositionsBlob`] that stores its positions
/// as a roaring bitmap, where they are, as the positions they delete from a
/// data file of that many rows (see [`DeletionBitmap::from_roaring`]).
pub type OpenDeletedPositions =
    Arc<dyn Fn(SegmentedBytes, u64) -> Result<DeletionBitmap, DeleteError> + Send + Sync>;

/// Adds the positions the rows of one batch of a [`DeletedPositionsFile`]
/// delete to those collected so far, on any number of workers at once.
pub type CollectDeletedPositions =
    Arc<dyn Fn(&RecordBatch, &DeletionBitmapBuilder) -> Result<(), DeleteError> + Send + Sync>;

/// An object of deleted positions the engine could not read: it would not
/// open, or is no Parquet file of the columns it is read by. What decoding
/// its positions refuses is reported as the table format words it.
#[derive(Debug, thiserror::Error)]
#[error("reading the deleted rows in `{file}`: {source}")]
pub struct UnreadableDeletesError {
    pub file: String,
    #[source]
    pub source: DeleteError,
}

/// The deleted positions a scan read of a data file are not as many as the
/// table's metadata counts in the objects they are stored in.
#[derive(Debug, thiserror::Error)]
#[error("the deleted rows in {objects} are {gathered}, and the table's metadata counts {counted}")]
pub struct MiscountedDeletesError {
    /// The objects the positions are stored in, each quoted.
    pub objects: String,
    pub counted: u64,
    pub gathered: u64,
}

/// A slice of an object holding deleted positions in a form `decode` reads.
#[derive(Clone)]
pub struct DeletedPositionsBlob {
    pub slice: FileSlice,
    pub decode: DecodeDeletedPositions,
    /// For a blob that stores the positions as a roaring bitmap: a scan
    /// whose file has no other deleted position reads them through this,
    /// where the blob's bytes are, and gathers nothing.
    pub open_in_place: Option<OpenDeletedPositions>,
}

/// A Parquet file whose rows each name a deleted position. Its bytes are read
/// whole, its row groups are decoded by `columns` as a table's are, and
/// `collect` takes the positions out of each batch of them.
#[derive(Clone)]
pub struct DeletedPositionsFile {
    pub file: DataFile,
    pub columns: TableColumns,
    pub collect: CollectDeletedPositions,
}

/// Where the deleted positions of a data file that are still to be read are
/// stored: in one blob, or in Parquet files, never in both.
#[derive(Clone)]
pub enum UnreadDeletes {
    Blob(DeletedPositionsBlob),
    /// At least one file. Every such file of a table is read by as many
    /// columns as the others.
    ParquetFiles(Vec<DeletedPositionsFile>),
}

impl UnreadDeletes {
    /// Hand `visit` each object the positions are stored in: its file and
    /// the bytes of it a scan reads, a blob's slice of its file and a
    /// Parquet file whole.
    pub(crate) fn visit_objects(&self, mut visit: impl FnMut(&DataFile, FileRange)) {
        match self {
            Self::Blob(blob) => visit(&blob.slice.file, blob.slice.range),
            Self::ParquetFiles(files) => {
                for file in files {
                    visit(&file.file, FileRange::new(0, file.file.file.size as usize));
                }
            }
        }
    }

    /// The bytes a scan reads for these positions.
    pub(crate) fn count_bytes(&self) -> usize {
        match self {
            Self::Blob(blob) => blob.slice.range.len,
            Self::ParquetFiles(files) => {
                files.iter().map(|file| file.file.file.size as usize).sum()
            }
        }
    }
}

/// The rows deleted from one data file, shared by the row groups of the file
/// that may hold any.
pub struct FileDeletes {
    /// The deleted positions already read, by position in the file.
    read_positions: Option<Arc<DeletionBitmap>>,
    /// Where the rest are stored. A scan reads them when it reaches the
    /// file, or takes the rows they delete from the cache of deleted rows.
    unread: Option<UnreadDeletes>,
    /// How many of the file's rows are deleted in all, when the table's
    /// metadata counts them exactly.
    deleted_row_count: Option<u64>,
    /// How many rows the file stores, deleted ones included.
    pub(crate) stored_row_count: u64,
}

impl FileDeletes {
    /// The deletes of a file whose `read_positions` are read and whose
    /// `unread` hold the rest, `deleted_row_count` rows in all when the
    /// table's metadata counts them exactly.
    pub fn new(
        read_positions: Option<RoaringTreemap>,
        unread: Option<UnreadDeletes>,
        deleted_row_count: Option<u64>,
    ) -> Self {
        if let Some(UnreadDeletes::ParquetFiles(files)) = &unread {
            assert!(!files.is_empty(), "unread positions are stored somewhere");
        }
        Self {
            read_positions: read_positions
                .map(|positions| Arc::new(DeletionBitmap::from_treemap(&positions))),
            unread,
            deleted_row_count,
            stored_row_count: 0,
        }
    }

    /// The deletes of a file whose deleted positions are all read.
    pub fn from_positions(deleted: RoaringTreemap) -> Self {
        Self::new(Some(deleted), None, None)
    }

    /// Whether every deleted position is read.
    pub fn is_read(&self) -> bool {
        self.unread.is_none()
    }

    /// The deleted positions already read.
    pub fn read_positions(&self) -> Option<&Arc<DeletionBitmap>> {
        self.read_positions.as_ref()
    }

    /// How many rows the file stores, deleted ones included.
    pub fn stored_row_count(&self) -> u64 {
        self.stored_row_count
    }

    /// Where the positions still to be read are stored.
    pub fn unread(&self) -> Option<&UnreadDeletes> {
        self.unread.as_ref()
    }

    /// How the file's deleted positions are read where their bytes are:
    /// when one blob that stores them as a roaring bitmap holds them all.
    pub(crate) fn open_in_place(&self) -> Option<&OpenDeletedPositions> {
        match (&self.read_positions, &self.unread) {
            (None, Some(UnreadDeletes::Blob(blob))) => blob.open_in_place.as_ref(),
            _ => None,
        }
    }

    /// How many of the file's rows are deleted in all, when the table's
    /// metadata counts them exactly.
    pub fn deleted_row_count(&self) -> Option<u64> {
        self.deleted_row_count
    }

    /// Refuse `deleted`, every position deleted from the file as a scan read
    /// them, when they are not as many as the table's metadata counts: a
    /// count of the file's rows is answered from that count with nothing
    /// read.
    pub(crate) fn check_gathered_row_count(
        &self,
        deleted: &DeletionBitmap,
    ) -> Result<(), MiscountedDeletesError> {
        let Some(counted) = self.deleted_row_count else {
            return Ok(());
        };
        let gathered = deleted.count_deleted_in(0..self.stored_row_count);
        if gathered == counted {
            return Ok(());
        }
        let mut objects = Vec::new();
        if let Some(unread) = &self.unread {
            unread.visit_objects(|file, _| objects.push(format!("`{}`", file.file.path)));
        }
        Err(MiscountedDeletesError {
            objects: objects.join(", "),
            counted,
            gathered,
        })
    }
}
