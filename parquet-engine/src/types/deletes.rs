//! The rows a table format's row-level deletes removed from a data file, as
//! the engine carries them from planning into a scan.
//!
//! Planning says where a file's deleted positions are stored
//! ([`DeleteSource`]) and reads none of them: a scan reads them when it
//! reaches the file, and holds them only while it reads the file's row
//! groups. Positions planning did read arrive already read, and a scan takes
//! them as they are.
//!
//! A scan gathers a file's positions in a [`DeletedPositionsCollector`]. A
//! blob's are decoded as soon as its bytes are back. A Parquet file's are
//! decoded by the stages that decode the table's own row groups: its row
//! groups go through them marked with their [`ScannedDeleteFile`], and each
//! batch decoded from one goes to the collector, not to the scan's output.

use crate::types::columns::TableColumns;
use crate::types::projection::Projection;
use arrow_array::RecordBatch;
use object_storage::{DataFile, FileSlice};
use roaring::RoaringTreemap;
use std::error::Error;
use std::sync::{Arc, Mutex};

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
    /// A Parquet file whose rows each name a deleted position. Its bytes are
    /// read whole, its row groups are decoded by `columns` as a table's are,
    /// and `collect` takes the positions out of each batch of them.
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

/// Takes every position deleted from a data file, once a scan has gathered
/// them all.
pub type ReleaseDeletedPositions = Box<dyn FnOnce(RoaringTreemap) + Send>;

/// The positions deleted from one data file as a scan gathers them from the
/// file's sources, on whichever workers decode them.
///
/// It starts from the positions planning read and counts the parts still to
/// come: a source whose bytes are not back, and each row group of a Parquet
/// source not decoded to its last row. Once none is left it hands every
/// position gathered to what the scan releases the file's row groups with.
pub struct DeletedPositionsCollector {
    gathering: Mutex<Gathering>,
}

struct Gathering {
    /// The positions gathered so far.
    deleted: RoaringTreemap,
    /// How many parts are still to come.
    parts_left: usize,
    /// What takes the positions once they are all gathered; `None` once it
    /// has.
    release: Option<ReleaseDeletedPositions>,
}

impl DeletedPositionsCollector {
    /// A collector holding `deleted`, with `sources` sources still to be
    /// read, that hands every position to `release` once they are gathered.
    pub fn new(deleted: RoaringTreemap, sources: usize, release: ReleaseDeletedPositions) -> Self {
        assert!(sources > 0, "positions are gathered from a source");
        Self {
            gathering: Mutex::new(Gathering {
                deleted,
                parts_left: sources,
                release: Some(release),
            }),
        }
    }

    /// Add `positions` to those gathered so far.
    pub fn add(&self, positions: RoaringTreemap) {
        self.gathering.lock().unwrap().deleted |= positions;
    }

    /// Hand `collect` the positions gathered so far, for it to add to.
    pub fn collect<E>(
        &self,
        collect: impl FnOnce(&mut RoaringTreemap) -> Result<(), E>,
    ) -> Result<(), E> {
        collect(&mut self.gathering.lock().unwrap().deleted)
    }

    /// Count `row_groups` more parts to come: the row groups a Parquet
    /// source turned out to hold, before any of them is sent to be decoded.
    pub fn expect_row_groups(&self, row_groups: usize) {
        self.gathering.lock().unwrap().parts_left += row_groups;
    }

    /// Count one part as gathered: a source read, or a row group decoded to
    /// its last row. The last one releases the positions.
    pub fn finish_part(&self) {
        let gathered = {
            let mut gathering = self.gathering.lock().unwrap();
            gathering.parts_left -= 1;
            (gathering.parts_left == 0).then(|| {
                let release = gathering
                    .release
                    .take()
                    .expect("positions are released once");
                (release, std::mem::take(&mut gathering.deleted))
            })
        };
        // Released outside the lock: releasing queues row groups and wakes
        // workers.
        if let Some((release, deleted)) = gathered {
            release(deleted);
        }
    }
}

/// A Parquet file of deleted positions a scan is decoding. Its row groups go
/// through the scan's stages marked with it: they are decoded by the file's
/// own columns, and what is decoded from them is collected, not returned.
pub struct ScannedDeleteFile {
    /// The file's path, which an error decoding it names.
    path: String,
    /// The columns its row groups are read by: all of the file's.
    projection: Projection,
    collect: CollectDeletedPositions,
    collector: Arc<DeletedPositionsCollector>,
}

impl ScannedDeleteFile {
    pub fn new(
        path: String,
        projection: Projection,
        collect: CollectDeletedPositions,
        collector: Arc<DeletedPositionsCollector>,
    ) -> Self {
        Self {
            path,
            projection,
            collect,
            collector,
        }
    }

    /// The columns the file's row groups are read by.
    pub fn projection(&self) -> &Projection {
        &self.projection
    }

    /// Add the positions the rows of `batch`, decoded from the file, delete
    /// to those gathered for the data file.
    pub fn collect(&self, batch: &RecordBatch) -> Result<(), DeleteError> {
        self.collector
            .collect(|deleted| (self.collect)(batch, deleted))
    }

    /// Count one of the file's row groups as decoded to its last row.
    pub fn finish_row_group(&self) {
        self.collector.finish_part();
    }

    /// The error of the engine failing to decode the file with `error`.
    pub fn fail_to_read(&self, error: DeleteError) -> DeleteSourceError {
        DeleteSourceError {
            file: self.path.clone(),
            source: error,
        }
    }
}
