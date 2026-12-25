//! Where the rows a table format's row-level deletes removed from a data
//! file are stored, as the engine carries it from planning into a scan.
//!
//! Planning says where a file's deleted positions are stored
//! ([`FileDeletes`]) and reads none of them: a scan reads them when it
//! reaches the file, and holds them only while it reads the file's row
//! groups. A blob stores every deleted position of its file as a roaring
//! bitmap, which is the file's deleted rows as it is. Positions stored in
//! Parquet files are gathered. Either way the cache of deleted rows keeps
//! the rows of a file once a scan has them, and a scan that finds them
//! there reads none of the file's positions.

use crate::types::columns::TableColumns;
use crate::types::deletion_bitmap::DeletionBitmap;
use crate::types::deletion_bitmap_builder::DeletionBitmapBuilder;
use crate::types::segmented_bytes::SegmentedBytes;
use arrow_array::RecordBatch;
use dispatch::io::FileRange;
use object_storage::{DataFile, FileSlice};
use std::error::Error;
use std::sync::Arc;

/// What reading a file's deleted positions may fail with, as the table
/// format words it.
pub type DeleteError = Box<dyn Error + Send + Sync>;

/// Reads the bytes of a [`DeletedPositionsBlob`], where they are, as the
/// positions they delete from a data file of that many rows (see
/// [`DeletionBitmap::from_roaring`]), refusing bytes that fail the blob's
/// checksum.
pub type OpenDeletedPositions =
    Arc<dyn Fn(SegmentedBytes, u64) -> Result<DeletionBitmap, DeleteError> + Send + Sync>;

/// Adds the positions the rows of one batch of a [`DeletedPositionsFile`]
/// delete to those collected so far, on any number of workers at once. The
/// batch holds the columns the file is read by first, in their order.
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

/// The rows a blob deletes from a data file are not as many as the table's
/// metadata counts in it.
#[derive(Debug, thiserror::Error)]
#[error("the deleted rows in `{blob}` are {opened}, and the table's metadata counts {counted}")]
pub struct MiscountedDeletesError {
    /// The object the blob is stored in.
    pub blob: String,
    pub counted: u64,
    pub opened: u64,
}

/// A slice of an object holding every deleted position of a data file as a
/// roaring bitmap, in a frame `open` reads.
#[derive(Clone)]
pub struct DeletedPositionsBlob {
    pub slice: FileSlice,
    pub open: OpenDeletedPositions,
    /// How many rows the blob deletes, when the table's metadata counts
    /// them exactly.
    pub deleted_row_count: Option<u64>,
}

impl DeletedPositionsBlob {
    /// The positions `bytes`, the blob's bytes, delete from its data file,
    /// a file of `file_row_count` rows, read where the bytes are. Refused
    /// when they are not as many as the table's metadata counts.
    pub(crate) fn open_positions(
        &self,
        bytes: SegmentedBytes,
        file_row_count: u64,
    ) -> Result<DeletionBitmap, DeleteError> {
        let deleted = (self.open)(bytes, file_row_count)?;
        let opened = deleted.count_deleted_in(0..u64::MAX);
        match self.deleted_row_count {
            Some(counted) if counted != opened => Err(Box::new(MiscountedDeletesError {
                blob: self.slice.file.file.path.to_string(),
                counted,
                opened,
            })),
            _ => Ok(deleted),
        }
    }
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

impl DeletedPositionsFile {
    /// The bytes of the file a scan reads: all of them.
    pub(crate) fn get_byte_range(&self) -> FileRange {
        FileRange::new(0, self.file.file.size as usize)
    }
}

/// Where the rows deleted from one data file are stored: in one blob, or in
/// Parquet files, never in both. Shared by the row groups of the file: a
/// scan reads the positions when it reaches the file, or takes the rows they
/// delete from the cache of deleted rows.
pub enum FileDeletes {
    Blob(DeletedPositionsBlob),
    /// At least one file. Every such file of a table is read by as many
    /// columns as the others.
    ParquetFiles(Vec<DeletedPositionsFile>),
}

impl FileDeletes {
    /// How many of the file's rows are deleted, when the table's metadata
    /// counts them exactly: a blob's count. Nothing counts the rows Parquet
    /// files delete, which may hold a position more than once.
    pub fn count_deleted_rows(&self) -> Option<u64> {
        match self {
            Self::Blob(blob) => blob.deleted_row_count,
            Self::ParquetFiles(_) => None,
        }
    }
}
