//! The rows a table format's row-level deletes removed from a data file, as
//! the engine carries them from planning into a scan.
//!
//! Planning says where a file's deleted positions are stored
//! ([`DeleteSource`]) and reads none of them: a scan reads them when it
//! reaches the file, and holds them only while it reads the file's row
//! groups. Positions planning did read arrive already read, and a scan takes
//! them as they are.

use crate::types::columns::TableColumns;
use arrow_array::RecordBatch;
use object_storage::{DataFile, FileSlice};
use roaring::RoaringTreemap;
use std::error::Error;
use std::sync::Arc;

/// What reading a file's deleted positions may fail with, as the table
/// format words it.
pub type DeleteError = Box<dyn Error + Send + Sync>;

/// Decodes the bytes of a [`DeleteSource::Blob`] into the positions they
/// delete.
pub type DecodeDeletedPositions =
    Arc<dyn Fn(&[u8]) -> Result<RoaringTreemap, DeleteError> + Send + Sync>;

/// Adds the positions the rows of one batch of a
/// [`DeleteSource::ParquetFile`] delete to those collected so far.
pub type CollectDeletedPositions =
    Arc<dyn Fn(&RecordBatch, &mut RoaringTreemap) -> Result<(), DeleteError> + Send + Sync>;

/// A source of deleted positions the engine could not read: the object
/// would not open, or is no Parquet file of the columns it is read by. What
/// a source's own decoding refuses is reported as the table format words it.
#[derive(Debug, thiserror::Error)]
#[error("reading the deleted rows in `{file}`: {source}")]
pub struct DeleteSourceError {
    pub file: String,
    #[source]
    pub source: DeleteError,
}

/// Where some of a data file's deleted positions are stored.
#[derive(Clone)]
pub enum DeleteSource {
    /// A slice of an object holding the positions in a form `decode` reads.
    Blob {
        slice: FileSlice,
        decode: DecodeDeletedPositions,
    },
    /// A Parquet file whose rows each name a deleted position. It is read
    /// whole by `columns`, and `collect` takes the positions out of each
    /// batch of them.
    ParquetFile {
        file: DataFile,
        columns: TableColumns,
        collect: CollectDeletedPositions,
    },
}

impl DeleteSource {
    /// The bytes read for this source.
    pub(crate) fn slice(&self) -> FileSlice {
        match self {
            Self::Blob { slice, .. } => slice.clone(),
            Self::ParquetFile { file, .. } => FileSlice {
                file: file.clone(),
                range: dispatch::io::FileRange::new(0, file.file.size as usize),
            },
        }
    }
}

/// The rows deleted from one data file, shared by the row groups of the file
/// that may hold any.
pub struct FileDeletes {
    /// The deleted positions already read, by position in the file.
    read_positions: Option<Arc<RoaringTreemap>>,
    /// Where the rest are stored. A scan reads them when it reaches the file.
    unread_sources: Vec<DeleteSource>,
    /// How many of the file's rows are deleted in all, when the table's
    /// metadata counts them exactly.
    deleted_row_count: Option<u64>,
    /// How many rows the file stores, deleted ones included.
    pub(crate) stored_row_count: u64,
}

impl FileDeletes {
    /// The deletes of a file whose `read_positions` are read and whose
    /// `unread_sources` hold the rest, `deleted_row_count` rows in all when
    /// the table's metadata counts them exactly.
    pub fn new(
        read_positions: Option<RoaringTreemap>,
        unread_sources: Vec<DeleteSource>,
        deleted_row_count: Option<u64>,
    ) -> Self {
        Self {
            read_positions: read_positions.map(Arc::new),
            unread_sources,
            deleted_row_count,
            stored_row_count: 0,
        }
    }

    /// The deletes of a file whose deleted positions are all read.
    pub fn from_positions(deleted: RoaringTreemap) -> Self {
        Self::new(Some(deleted), Vec::new(), None)
    }

    /// Whether every deleted position is read.
    pub fn is_read(&self) -> bool {
        self.unread_sources.is_empty()
    }

    /// The deleted positions already read.
    pub fn read_positions(&self) -> Option<&Arc<RoaringTreemap>> {
        self.read_positions.as_ref()
    }

    /// Where the positions still to be read are stored.
    pub fn unread_sources(&self) -> &[DeleteSource] {
        &self.unread_sources
    }

    /// How many of the file's rows are deleted in all, when the table's
    /// metadata counts them exactly.
    pub fn deleted_row_count(&self) -> Option<u64> {
        self.deleted_row_count
    }
}
