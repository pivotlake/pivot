//! The rows a table format's row-level deletes removed from a data file, as
//! the engine carries them from planning into a scan.
//!
//! Planning says where a file's deleted positions are stored
//! ([`UnreadDeletes`]) and reads none of them: a scan reads them when it
//! reaches the file, and holds them only while it reads the file's row
//! groups. A blob stores every deleted position of its file as a roaring
//! bitmap, which a scan reads where the blob's bytes are, every time.
//! Positions stored in Parquet files are gathered, but for those whose rows
//! the cache of deleted rows keeps as a scan before it gathered them.
//! Positions planning did read arrive already read, and a scan takes them
//! as they are.

use crate::types::columns::TableColumns;
use crate::types::deletion_bitmap::DeletionBitmap;
use crate::types::deletion_bitmap_builder::DeletionBitmapBuilder;
use crate::types::segmented_bytes::SegmentedBytes;
use arrow_array::RecordBatch;
use object_storage::{DataFile, FileSlice};
use roaring::RoaringTreemap;
use std::error::Error;
use std::sync::Arc;

/// What reading a file's deleted positions may fail with, as the table
/// format words it.
pub type DeleteError = Box<dyn Error + Send + Sync>;

/// Whether the bytes of a [`DeletedPositionsBlob`] handed to its `open`
/// have passed the checksum the blob carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlobChecksum {
    /// Nothing says they have: `open` checks them.
    Unverified,
    /// An `open` of these very bytes, where they are still held, found them
    /// to pass: `open` need not compute the checksum again.
    Verified,
}

/// Reads the bytes of a [`DeletedPositionsBlob`], where they are, as the
/// positions they delete from a data file of that many rows (see
/// [`DeletionBitmap::from_roaring`]), refusing bytes that are
/// [unverified](BlobChecksum) and fail the blob's checksum.
pub type OpenDeletedPositions = Arc<
    dyn Fn(SegmentedBytes, u64, BlobChecksum) -> Result<DeletionBitmap, DeleteError> + Send + Sync,
>;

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

/// The rows deleted from a data file, as a scan gathered them from what it
/// read and what the cache of deleted rows kept, are not as many as the
/// table's metadata counts in the objects they are stored in.
#[derive(Debug, thiserror::Error)]
#[error("the deleted rows in {objects} are {gathered}, and the table's metadata counts {counted}")]
pub struct MiscountedDeletesError {
    /// The objects the positions are stored in, each quoted.
    pub objects: String,
    pub counted: u64,
    pub gathered: u64,
}

/// A slice of an object holding every deleted position of a data file as a
/// roaring bitmap, in a frame `open` reads.
#[derive(Clone)]
pub struct DeletedPositionsBlob {
    pub slice: FileSlice,
    pub open: OpenDeletedPositions,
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
    /// Hand `visit` the file of each object the positions are stored in.
    pub(crate) fn visit_files(&self, mut visit: impl FnMut(&DataFile)) {
        match self {
            Self::Blob(blob) => visit(&blob.slice.file),
            Self::ParquetFiles(files) => {
                for file in files {
                    visit(&file.file);
                }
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
    /// file, or takes the rows Parquet files delete from the cache of
    /// deleted rows.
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
    /// table's metadata counts them exactly. A blob holds every deleted
    /// position of its file, so it comes with none read.
    pub fn new(
        read_positions: Option<RoaringTreemap>,
        unread: Option<UnreadDeletes>,
        deleted_row_count: Option<u64>,
    ) -> Self {
        match &unread {
            Some(UnreadDeletes::ParquetFiles(files)) => {
                assert!(!files.is_empty(), "unread positions are stored somewhere");
            }
            Some(UnreadDeletes::Blob(_)) => {
                assert!(
                    read_positions.is_none(),
                    "a blob stores every deleted position of its file"
                );
            }
            None => {}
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

    /// How many of the file's rows are deleted in all, when the table's
    /// metadata counts them exactly.
    pub fn deleted_row_count(&self) -> Option<u64> {
        self.deleted_row_count
    }

    /// The positions `bytes`, the bytes of `blob`, delete from the file,
    /// read where the bytes are. Refused when they are not as many as the
    /// table's metadata counts.
    pub(crate) fn open_blob(
        &self,
        blob: &DeletedPositionsBlob,
        bytes: SegmentedBytes,
        checksum: BlobChecksum,
    ) -> Result<DeletionBitmap, DeleteError> {
        let deleted = (blob.open)(bytes, self.stored_row_count, checksum)?;
        self.check_gathered_row_count(deleted.count_deleted_in(0..u64::MAX))?;
        Ok(deleted)
    }

    /// Refuse `gathered`, how many positions a scan gathered as deleted
    /// from the file, every one of them, when they are not as many as the
    /// table's metadata counts: a count of the file's rows is answered from
    /// that count with nothing read.
    pub(crate) fn check_gathered_row_count(
        &self,
        gathered: u64,
    ) -> Result<(), MiscountedDeletesError> {
        let Some(counted) = self.deleted_row_count else {
            return Ok(());
        };
        if gathered == counted {
            return Ok(());
        }
        let mut objects = Vec::new();
        if let Some(unread) = &self.unread {
            unread.visit_files(|file| objects.push(format!("`{}`", file.file.path)));
        }
        Err(MiscountedDeletesError {
            objects: objects.join(", "),
            counted,
            gathered,
        })
    }
}
