//! The rows a table format's row-level deletes removed from a data file, as
//! the engine carries them from planning into a scan.
//!
//! Planning says where a file's deleted positions are stored
//! ([`UnreadDeletes`]) and reads none of them: a scan reads them when it
//! reaches the file, and holds them only while it reads the file's row
//! groups. A blob stores every deleted position of its file as a roaring
//! bitmap, which is the file's deleted rows as it is. Positions stored in
//! Parquet files are gathered. Either way the cache of deleted rows keeps
//! the rows of a file once a scan has them, and a scan that finds them
//! there reads none of the file's positions. Positions planning did read
//! arrive already read, and a scan takes them as they are.

use crate::types::columns::TableColumns;
use crate::types::deletion_bitmap::DeletionBitmap;
use crate::types::deletion_bitmap_builder::DeletionBitmapBuilder;
use crate::types::segmented_bytes::SegmentedBytes;
use arrow_array::RecordBatch;
use object_storage::{DataFile, FileSlice};
use roaring::RoaringTreemap;
use std::error::Error;
use std::ops::Range;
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

/// The rows deleted from one data file, shared by the row groups of the file
/// that may hold any.
pub struct FileDeletes {
    /// The deleted positions already read, by position in the file.
    read_positions: Option<Arc<DeletionBitmap>>,
    /// Where the rest are stored. A scan reads them when it reaches the
    /// file, or takes the rows they delete from the cache of deleted rows.
    unread: Option<UnreadDeletes>,
    /// How many of the file's rows its blob deletes, when the table's
    /// metadata counts them exactly.
    deleted_row_count: Option<u64>,
}

impl FileDeletes {
    /// The deletes of a file whose `read_positions` are read and whose
    /// `unread` hold the rest. A blob holds every deleted position of its
    /// file, so it comes with none read, and with `deleted_row_count`, how
    /// many rows it deletes, when the table's metadata counts them exactly.
    /// Nothing counts the rows Parquet files delete, which may hold a
    /// position more than once.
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
        assert!(
            deleted_row_count.is_none() || matches!(unread, Some(UnreadDeletes::Blob(_))),
            "only a blob's deleted rows are counted"
        );
        Self {
            read_positions: read_positions
                .map(|positions| Arc::new(DeletionBitmap::from_treemap(&positions))),
            unread,
            deleted_row_count,
        }
    }

    /// The deletes of a file whose deleted positions are all read.
    pub fn from_positions(deleted: RoaringTreemap) -> Self {
        Self::new(Some(deleted), None, None)
    }

    /// Whether some of the file's deleted positions are still stored and
    /// not read: until they are, which rows they delete is not known.
    pub fn has_unread_positions(&self) -> bool {
        self.unread.is_some()
    }

    /// Whether one of the file's rows at `positions` may be deleted: any of
    /// them may be while some deleted positions are still to be read, and
    /// once all are read, only a position among those read is.
    pub fn may_delete_from(&self, positions: Range<u64>) -> bool {
        if self.has_unread_positions() {
            return true;
        }
        self.read_positions
            .as_ref()
            .is_some_and(|deleted| deleted.any_deleted_in(positions))
    }

    /// The deleted positions already read.
    pub fn read_positions(&self) -> Option<&Arc<DeletionBitmap>> {
        self.read_positions.as_ref()
    }

    /// Where the positions still to be read are stored.
    pub fn unread(&self) -> Option<&UnreadDeletes> {
        self.unread.as_ref()
    }

    /// How many of the file's rows its blob deletes, when the table's
    /// metadata counts them exactly.
    pub fn deleted_row_count(&self) -> Option<u64> {
        self.deleted_row_count
    }

    /// The positions `bytes`, the bytes of `blob`, delete from the file, a
    /// file of `file_row_count` rows, read where the bytes are. Refused when
    /// they are not as many as the table's metadata counts.
    pub(crate) fn open_blob(
        &self,
        blob: &DeletedPositionsBlob,
        bytes: SegmentedBytes,
        file_row_count: u64,
    ) -> Result<DeletionBitmap, DeleteError> {
        let deleted = (blob.open)(bytes, file_row_count)?;
        let opened = deleted.count_deleted_in(0..u64::MAX);
        match self.deleted_row_count {
            Some(counted) if counted != opened => Err(Box::new(MiscountedDeletesError {
                blob: blob.slice.file.file.path.to_string(),
                counted,
                opened,
            })),
            _ => Ok(deleted),
        }
    }
}
