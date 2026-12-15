//! The stages that read the deleted positions planning left unread (see
//! [`UnreadDeletes`]), ahead of the stage that reads the row groups they are
//! deleted from.
//!
//! A scan with files whose positions are still to be read starts with one
//! chain of stages for each way they are stored:
//!
//! - In a blob: a [`blob::DeletedPositionsBlobFetcher`] claims a file and
//!   reads its blob, and a [`blob::DeletedPositionsBlobDecoder`] decodes it.
//! - In Parquet files: a [`parquet_files::DeletedPositionsFileFetcher`]
//!   claims a file and reads each of its Parquet files of positions whole.
//!   Their row groups go through the stages that decode any Parquet row
//!   group, and a [`parquet_files::DeletedPositionsCollector`] takes the
//!   positions out of each decoded batch.
//!
//! Either chain ends by handing on the row groups of the data file, each
//! holding the file's positions as one bit per row, once they are all read:
//! a row group expected to be in memory on the chain's output channel, which
//! is the input of the stage that reads the row groups, and one expected to
//! need a read on the queue that stage takes its uncached row groups from.
//!
//! A fetcher claims a file only while its worker's read-ahead budget has
//! room, and the file counts against the budget until its row groups are
//! handed on: the bytes of its positions and, when none of its row groups is
//! in memory, the projected bytes of its row groups, which are asked for
//! next. The stage that reads the row groups is asked for its reads before
//! these fetchers are, and takes an uncached row group before anything else,
//! so the row groups handed on are read before the positions of one more
//! file are. A plain scan asks whenever the worker saturates the available
//! IO, and a Top-N scan on the CPU turn alone (see
//! [`crate::reading::fetching`]).

mod blob;
mod parquet_files;

pub(crate) use blob::{DeletedPositionsBlobDecoderFactory, DeletedPositionsBlobFetcherFactory};
pub(crate) use parquet_files::create_deleted_positions_file_stages;

use crate::reading::fetching::{FileAwaitingDeletes, FileInjector, FileInjectorFactory};
use crate::types::deletes::{DeleteError, FileDeletes, UnreadDeletes, UnreadableDeletesError};
use crate::types::deletion_bitmap::{DeletionBitmap, DeletionBitmapBuilder};
use crate::types::metadata::QueryRowGroupMetadata;
use crate::types::projection::Projection;
use dispatch::io::{OperatorIO, ReadAheadCharge, ReadMedium};
use dispatch::memory::SlabAllocator;
use dispatch::{
    OperatorBuildContext, Sender, SharedWorkQueueChannelFactory, SharedWorkQueueSender,
};
use object_storage::DataFile;
use std::sync::Arc;
use std::sync::atomic::Ordering;

/// What a fetcher of deleted positions claims its files by.
#[derive(Clone)]
pub(crate) struct FileClaimerFactory {
    /// The files whose positions are stored the way the fetcher reads.
    pub(crate) files: FileInjectorFactory,
    /// The medium the table is read from, whose read-ahead budget the
    /// fetcher's reads count against.
    pub(crate) read_medium: ReadMedium,
    /// The columns the scan reads from every row group.
    pub(crate) projection: Arc<Projection>,
    /// Whether the positions are asked for ahead of the worker's CPU work. A
    /// Top-N scan asks for them on the CPU turn.
    pub(crate) reads_ahead_of_cpu_work: bool,
}

impl FileClaimerFactory {
    fn build(self, context: &OperatorBuildContext) -> FileClaimer {
        FileClaimer {
            files: self.files.build(context),
            read_medium: self.read_medium,
            projection: self.projection,
            reads_ahead_of_cpu_work: self.reads_ahead_of_cpu_work,
        }
    }
}

/// Claims the files a fetcher of deleted positions reads, against its
/// worker's read-ahead budget.
struct FileClaimer {
    files: FileInjector,
    read_medium: ReadMedium,
    projection: Arc<Projection>,
    reads_ahead_of_cpu_work: bool,
}

impl FileClaimer {
    /// Claim a file while the read-ahead budget has room, with what it counts
    /// against the budget until its row groups are handed on.
    fn claim(&self, io: &mut OperatorIO) -> Option<(FileAwaitingDeletes, ReadAheadCharge)> {
        if !io.has_read_ahead_room(self.read_medium) {
            return None;
        }
        let file = self.files.claim()?;
        let position_bytes = expect_unread_deletes(file.deletes()).count_bytes();
        // The row groups of a file with none whose columns are all in memory
        // are asked for as soon as its positions are read, so their bytes
        // count from here.
        let row_group_bytes: usize = if file.has_cached_row_groups() {
            0
        } else {
            file.row_groups()
                .iter()
                .map(|row_group| row_group.compute_projected_bytes(&self.projection))
                .sum()
        };
        let charge = io.charge_read_ahead(self.read_medium, position_bytes + row_group_bytes);
        Some((file, charge))
    }

    /// Whether no file is left to claim.
    fn is_empty(&self) -> bool {
        self.files.is_empty()
    }
}

/// Where the deleted positions of a claimed file are stored.
fn expect_unread_deletes(deletes: &FileDeletes) -> &UnreadDeletes {
    deletes
        .unread()
        .expect("a file is claimed for the deleted positions it still has to have read")
}

/// The positions deleted from the file of `deletes` that are read already,
/// held in ring memory `allocator` carves, for the rest to be added to.
fn start_gathering(
    deletes: &FileDeletes,
    allocator: &mut Option<SlabAllocator>,
) -> Result<DeletionBitmapBuilder, DeleteError> {
    // The allocator takes its first buffer for the first file gathered.
    let allocator = allocator.get_or_insert_with(|| SlabAllocator::new(true));
    let deleted = DeletionBitmapBuilder::new_in_ring_memory(deletes.stored_row_count(), allocator);
    if let Some(read) = deletes.read_positions() {
        deleted.add_bitmap(read)?;
    }
    Ok(deleted)
}

/// The error of the engine failing to read `file`, an object of deleted
/// positions, with `error`.
fn fail_to_read(file: &DataFile, error: impl Into<DeleteError>) -> DeleteError {
    Box::new(UnreadableDeletesError {
        file: file.file.path.to_string(),
        source: error.into(),
    })
}

/// Builds each worker's [`ReleasedRowGroupSender`].
#[derive(Clone)]
pub(crate) struct ReleasedRowGroupSenderFactory {
    /// The files whose positions the chain reads.
    pub(crate) files: FileInjectorFactory,
    /// The queue the stage that reads the row groups takes its uncached row
    /// groups from; `None` when that stage reads none.
    pub(crate) uncached_row_groups: Option<SharedWorkQueueChannelFactory<QueryRowGroupMetadata>>,
}

impl ReleasedRowGroupSenderFactory {
    fn build(self, context: &OperatorBuildContext) -> ReleasedRowGroupSender {
        ReleasedRowGroupSender {
            files: self.files.build(context),
            uncached_row_groups: self
                .uncached_row_groups
                .map(|channel| channel.build_sender()),
        }
    }
}

/// Hands on the row groups of a file whose deleted positions are all read,
/// at the end of a chain that reads them.
struct ReleasedRowGroupSender {
    files: FileInjector,
    uncached_row_groups: Option<SharedWorkQueueSender<QueryRowGroupMetadata>>,
}

impl ReleasedRowGroupSender {
    /// Hand on the row groups of `file` the scan still reads, each holding
    /// `deleted`, every position deleted from the file: to `sender`, the
    /// chain's output, when the row group is expected to be in memory, and
    /// to the queue of uncached row groups otherwise.
    fn send(
        &mut self,
        file: FileAwaitingDeletes,
        deleted: DeletionBitmap,
        sender: &mut dyn Sender<QueryRowGroupMetadata>,
    ) -> dispatch::UnaryResult<()> {
        for row_group in self.files.release_row_groups(file, &Arc::new(deleted)) {
            let holds_pages = row_group
                .get_metadata()
                .live_decompressed_pages
                .load(Ordering::Relaxed)
                > 0;
            match &mut self.uncached_row_groups {
                Some(uncached_row_groups) if !holds_pages => uncached_row_groups.send(row_group)?,
                _ => sender.send(row_group)?,
            }
        }
        Ok(())
    }
}
