//! Reading the deleted positions a file has in Parquet files: the fetcher
//! that reads those files, and the collector that takes the positions out of
//! the batches the decode stages between the two make of them.
//!
//! A data file may have several Parquet files of positions, each of several
//! row groups, decoded on different workers. The positions of one data file
//! are gathered in one [`GatheredPositions`], which counts the parts still to
//! come and releases the data file once none is left. The collector that
//! gathers the last part hands the data file's row groups on. When the last
//! part is a Parquet file with no row to decode, the fetcher that read it
//! queues the data file for any worker's collector to do so.

use super::{
    FileClaimer, FileClaimerFactory, ReleasedRowGroupSender, ReleasedRowGroupSenderFactory,
    expect_unread_deletes, fail_to_read, start_gathering,
};
use crate::metadata::footer_len_from_tail;
use crate::reading::fetching::FileAwaitingDeletes;
use crate::reading::record_batch_metadata::global_row_group;
use crate::types::deletes::{
    CollectDeletedPositions, DeleteError, DeletedPositionsFile, UnreadDeletes,
};
use crate::types::deletion_bitmap::{DeletionBitmap, DeletionBitmapBuilder};
use crate::types::metadata::{QueryRowGroupMetadata, RowGroupMetadata, RowSelection};
use crate::types::projection::Projection;
use crate::types::requests::{RowGroupBuffer, RowGroupRequest};
use crate::types::table::{Error as TableError, ParquetTable, row_groups_from_footer};
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt32Type;
use bytes::Bytes;
use dispatch::io::{OpenFile, OperatorIO, ReadAheadCharge, ReadData, ReadRequestId, ReadResponse};
use dispatch::memory::{SlabAllocator, memory_ctx};
use dispatch::{
    Built, BuiltNullary, BuiltUnary, Nullary, NullaryFactory, NullaryResult, OperatorBuildContext,
    Receiver, Sender, SharedWorkQueueChannelFactory, SharedWorkQueueReceiver,
    SharedWorkQueueSender, Unary, UnaryFactory, WorkStatus, shared_work_queue,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// The Parquet files the deleted positions of a claimed file are stored in.
fn expect_parquet_files(file: &FileAwaitingDeletes) -> &[DeletedPositionsFile] {
    match expect_unread_deletes(file.deletes()) {
        UnreadDeletes::ParquetFiles(files) => files,
        UnreadDeletes::Blob(_) => {
            unreachable!("the file was claimed among those with Parquet files of positions")
        }
    }
}

/// A data file whose deleted positions are all read, with what it counted
/// against its claimer's read-ahead budget, which it gives back once its row
/// groups are handed on.
struct ReleasedFile {
    file: FileAwaitingDeletes,
    deleted: DeletionBitmap,
    read_ahead_charge: ReadAheadCharge,
}

/// The positions deleted from one data file as a scan gathers them from the
/// file's Parquet files of positions, on whichever workers decode them, each
/// adding its own without waiting on the others.
///
/// It starts from the positions planning read and counts the parts still to
/// come: a Parquet file whose bytes are not back, and each row group of one
/// not decoded to its last row. Once none is left the data file is released.
struct GatheredPositions {
    deleted: DeletionBitmapBuilder,
    parts: Mutex<PartsToCome>,
}

struct PartsToCome {
    left: usize,
    /// The data file with what it counts against the read-ahead budget;
    /// `None` once it is released.
    claimed: Option<(FileAwaitingDeletes, ReadAheadCharge)>,
}

impl GatheredPositions {
    /// Count `row_groups` more parts to come: the row groups a Parquet file
    /// turned out to hold, before any of them is sent to be decoded.
    fn expect_row_groups(&self, row_groups: usize) {
        self.parts.lock().unwrap().left += row_groups;
    }

    /// Count one part as gathered: a Parquet file read, or a row group
    /// decoded to its last row. The last one releases the data file, which
    /// comes back for the caller to hand on. A part adds its positions before
    /// it counts as gathered, so the lock orders every part's positions
    /// before the release.
    fn finish_part(&self) -> Option<ReleasedFile> {
        let mut parts = self.parts.lock().unwrap();
        parts.left -= 1;
        if parts.left > 0 {
            return None;
        }
        let (file, read_ahead_charge) = parts.claimed.take().expect("a file is released once");
        Some(ReleasedFile {
            file,
            deleted: self.deleted.finish(),
            read_ahead_charge,
        })
    }
}

/// A row group of a Parquet file of positions that is being decoded.
struct DecodingRowGroup {
    /// The rows whose positions are not collected yet.
    rows_left: AtomicUsize,
    collect: CollectDeletedPositions,
    /// The positions of the data file the row group's are deleted from.
    gathered: Arc<GatheredPositions>,
}

/// The row groups of Parquet files of positions a scan is decoding, by the
/// index each goes through the decode stages by: its own among the row
/// groups of every such file of the scan, which those stages tell row groups
/// apart by.
#[derive(Default)]
struct DecodingRowGroups {
    next_index: AtomicUsize,
    by_index: Mutex<HashMap<usize, Arc<DecodingRowGroup>>>,
}

impl DecodingRowGroups {
    /// Take `row_group` in under an index no other row group has.
    fn insert(&self, row_group: DecodingRowGroup) -> usize {
        let index = self.next_index.fetch_add(1, Ordering::Relaxed);
        self.by_index
            .lock()
            .unwrap()
            .insert(index, Arc::new(row_group));
        index
    }

    fn get(&self, index: usize) -> Arc<DecodingRowGroup> {
        self.by_index.lock().unwrap()[&index].clone()
    }

    fn remove(&self, index: usize) {
        self.by_index.lock().unwrap().remove(&index);
    }
}

/// What the stages of a scan that read Parquet files of positions share,
/// with the factories of each worker's fetcher and collector.
pub(crate) fn create_deleted_positions_file_stages(
    claimer: FileClaimerFactory,
    released_row_groups: ReleasedRowGroupSenderFactory,
    file_projection: Projection,
    worker_count: usize,
) -> Vec<(
    DeletedPositionsFileFetcherFactory,
    DeletedPositionsCollectorFactory,
)> {
    let decoding = Arc::new(DecodingRowGroups::default());
    shared_work_queue::<ReleasedFile>(worker_count)
        .into_iter()
        .map(|released_files| {
            let fetcher = DeletedPositionsFileFetcherFactory {
                claimer: claimer.clone(),
                file_projection: file_projection.clone(),
                decoding: decoding.clone(),
                released_files: released_files.clone(),
            };
            let collector = DeletedPositionsCollectorFactory {
                file_column_count: file_projection.indices().len(),
                decoding: decoding.clone(),
                released_files,
                released_row_groups: released_row_groups.clone(),
            };
            (fetcher, collector)
        })
        .collect()
}

/// Builds one worker's [`DeletedPositionsFileFetcher`].
pub(crate) struct DeletedPositionsFileFetcherFactory {
    claimer: FileClaimerFactory,
    file_projection: Projection,
    decoding: Arc<DecodingRowGroups>,
    released_files: SharedWorkQueueChannelFactory<ReleasedFile>,
}

impl NullaryFactory<RowGroupBuffer> for DeletedPositionsFileFetcherFactory {
    type Nullary = DeletedPositionsFileFetcher;

    /// Runs on the worker thread, where the claimer snapshots which node's
    /// queues are local to the worker.
    fn build_nullary(self, context: &OperatorBuildContext) -> BuiltNullary<Self::Nullary> {
        Built::new(DeletedPositionsFileFetcher {
            claimer: self.claimer.build(context),
            file_projection: self.file_projection,
            decoding: self.decoding,
            released_files: self.released_files.build_sender(),
            in_flight: HashMap::new(),
            allocator: None,
        })
    }
}

/// A Parquet file of positions whose bytes are on their way.
struct FileOnItsWay {
    positions_file: DeletedPositionsFile,
    open_file: OpenFile,
    /// The positions of the data file the file's are deleted from.
    gathered: Arc<GatheredPositions>,
}

/// Claims the files whose deleted positions are still to be read from
/// Parquet files, reads each of those whole, and sends its row groups on to
/// be decoded.
pub(crate) struct DeletedPositionsFileFetcher {
    claimer: FileClaimer,
    /// The columns a Parquet file of positions is read by: all of them.
    file_projection: Projection,
    decoding: Arc<DecodingRowGroups>,
    /// Where a data file goes when the last of its positions is read here,
    /// for any worker's [`DeletedPositionsCollector`] to hand its row groups on.
    released_files: SharedWorkQueueSender<ReleasedFile>,
    in_flight: HashMap<ReadRequestId, FileOnItsWay>,
    /// Carves the ring memory each file's deleted positions are gathered in.
    allocator: Option<SlabAllocator>,
}

impl DeletedPositionsFileFetcher {
    /// Claim a file while the read-ahead budget has room, and ask for each
    /// of its Parquet files of positions.
    fn issue_next_reads(
        &mut self,
        sender: &mut dyn Sender<RowGroupBuffer>,
        io: &mut OperatorIO,
    ) -> NullaryResult<WorkStatus> {
        let Some((file, read_ahead_charge)) = self.claimer.claim(io) else {
            return Ok(WorkStatus::Pending);
        };
        let positions_files = expect_parquet_files(&file).to_vec();
        let gathered = Arc::new(GatheredPositions {
            deleted: start_gathering(file.deletes(), &mut self.allocator)?,
            parts: Mutex::new(PartsToCome {
                left: positions_files.len(),
                claimed: Some((file, read_ahead_charge)),
            }),
        });
        for positions_file in positions_files {
            let size = positions_file.file.file.size;
            let open_file = positions_file
                .file
                .source
                .clone()
                .open_read(size)
                .map_err(|error| fail_to_read(&positions_file.file, error))?;
            let on_its_way = FileOnItsWay {
                positions_file,
                open_file: open_file.clone(),
                gathered: gathered.clone(),
            };
            if size == 0 {
                // The ring is never asked for an empty range.
                self.send_row_groups(on_its_way, Bytes::new(), sender)?;
                continue;
            }
            let whole_file = dispatch::io::FileRange::new(0, size as usize);
            let id = io
                .read(
                    &memory_ctx().page_caches().compressed,
                    open_file,
                    [whole_file],
                )
                .map_err(|error| Box::new(error) as DeleteError)?;
            self.in_flight.insert(id, on_its_way);
        }
        Ok(WorkStatus::Ran)
    }

    /// Send on the row groups of `file`, whose whole content is `bytes`, to
    /// be decoded, each from the bytes in hand. A row group with no row has
    /// no page for a stage to see and no position to gather, so it is not
    /// sent. The data file's positions count the row groups sent as still to
    /// come before the file counts as read.
    fn send_row_groups(
        &mut self,
        file: FileOnItsWay,
        bytes: Bytes,
        sender: &mut dyn Sender<RowGroupBuffer>,
    ) -> NullaryResult<()> {
        let FileOnItsWay {
            positions_file,
            open_file,
            gathered,
        } = file;
        let fail = |error: TableError| fail_to_read(&positions_file.file, error);
        let row_groups = parse_row_groups(&bytes, open_file, &positions_file).map_err(fail)?;
        let file_table = ParquetTable::new(row_groups);
        let buffers = (0..file_table.row_groups().len())
            .filter(|&index| file_table.row_groups()[index].num_rows > 0)
            .map(|index| {
                let mut row_group =
                    QueryRowGroupMetadata::new(&file_table, index, RowSelection::All);
                row_group.row_group_index = self.decoding.insert(DecodingRowGroup {
                    rows_left: AtomicUsize::new(row_group.num_rows() as usize),
                    collect: positions_file.collect.clone(),
                    gathered: gathered.clone(),
                });
                build_row_group_buffer(row_group, &self.file_projection, &bytes)
            })
            .collect::<Result<Vec<_>, TableError>>()
            .map_err(fail)?;
        gathered.expect_row_groups(buffers.len());
        if let Some(released) = gathered.finish_part() {
            self.released_files.send(released)?;
        }
        for buffer in buffers {
            sender.send(buffer)?;
        }
        Ok(())
    }
}

/// The row groups of `positions_file`, the Parquet file whose whole content
/// is `bytes`, read from `open_file`, which its pages are cached under.
fn parse_row_groups(
    bytes: &Bytes,
    open_file: OpenFile,
    positions_file: &DeletedPositionsFile,
) -> Result<Vec<Arc<RowGroupMetadata>>, TableError> {
    let footer_length = footer_len_from_tail(bytes)?;
    let Some(footer_start) = bytes.len().checked_sub(8 + footer_length) else {
        return Err(TableError::InvalidFooter(format!(
            "footer length {footer_length} exceeds file size {}",
            bytes.len()
        )));
    };
    let footer = &bytes[footer_start..bytes.len() - 8];
    let row_groups = row_groups_from_footer(footer, open_file, &positions_file.columns)?;
    Ok(row_groups.into_iter().map(Arc::new).collect())
}

/// `row_group`, of the file whose whole content is `file_bytes`, as a
/// fetcher sends a row group on: the pages of `projection` the decompressed
/// cache holds, and the rest out of `file_bytes`.
fn build_row_group_buffer(
    row_group: QueryRowGroupMetadata,
    projection: &Projection,
    file_bytes: &Bytes,
) -> Result<RowGroupBuffer, TableError> {
    let request = RowGroupRequest::from(row_group, projection);
    let resolved = request
        .file_ranges()
        .map(|range| {
            let end = range
                .offset
                .checked_add(range.len)
                .filter(|end| *end <= file_bytes.len());
            let Some(end) = end else {
                return Err(TableError::InvalidFooter(format!(
                    "a column chunk at offset {} of {} bytes is past the end of the file",
                    range.offset, range.len
                )));
            };
            Ok(ReadData {
                offset: range.offset,
                bytes: vec![file_bytes.slice(range.offset..end)],
            })
        })
        .collect::<Result<Vec<_>, TableError>>()?;
    Ok(request.into_row_group_buffer_of(resolved, None))
}

impl Nullary<RowGroupBuffer> for DeletedPositionsFileFetcher {
    /// The worker's CPU turn: ask for the Parquet files of positions of the
    /// next file.
    fn run(
        &mut self,
        sender: &mut dyn Sender<RowGroupBuffer>,
        io: &mut OperatorIO,
    ) -> NullaryResult<WorkStatus> {
        self.issue_next_reads(sender, io)
    }

    fn saturates_available_io(&self) -> bool {
        true
    }

    /// Ask for the Parquet files of positions of the next file ahead of the
    /// worker's CPU work, unless this is a scan that asks only on the CPU
    /// turn.
    fn saturate_available_io(
        &mut self,
        sender: &mut dyn Sender<RowGroupBuffer>,
        io: &mut OperatorIO,
    ) -> NullaryResult<WorkStatus> {
        if !self.claimer.reads_ahead_of_cpu_work {
            return Ok(WorkStatus::Pending);
        }
        self.issue_next_reads(sender, io)
    }

    fn process_read_response(
        &mut self,
        sender: &mut dyn Sender<RowGroupBuffer>,
        _io: &mut OperatorIO,
        response: ReadResponse,
    ) -> NullaryResult<()> {
        let file = self
            .in_flight
            .remove(&response.id())
            .expect("response for an unknown read");
        self.send_row_groups(file, Bytes::from(response.into_bytes()), sender)
    }

    /// A file still to be claimed keeps every worker's fetcher from
    /// finishing: any of them may be the one to claim it.
    fn finish(&mut self, _sender: &mut dyn Sender<RowGroupBuffer>) -> NullaryResult<bool> {
        Ok(self.claimer.is_empty() && self.in_flight.is_empty())
    }
}

/// Builds one worker's [`DeletedPositionsCollector`].
pub(crate) struct DeletedPositionsCollectorFactory {
    file_column_count: usize,
    decoding: Arc<DecodingRowGroups>,
    released_files: SharedWorkQueueChannelFactory<ReleasedFile>,
    released_row_groups: ReleasedRowGroupSenderFactory,
}

impl UnaryFactory<RecordBatch, QueryRowGroupMetadata> for DeletedPositionsCollectorFactory {
    type Unary = DeletedPositionsCollector;

    fn build_unary(self, context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        Built::new(DeletedPositionsCollector {
            file_columns: (0..self.file_column_count).collect(),
            decoding: self.decoding,
            released_files: dispatch::RootChannelFactory::build(self.released_files, context),
            released_row_groups: self.released_row_groups.build(context),
        })
    }
}

/// Takes the deleted positions out of each batch decoded from a Parquet file
/// of positions, and hands on the row groups of each data file whose
/// positions are all read, which hold them from then on.
///
/// The batches arrive with the row group each was decoded from named in the
/// columns a scan appends for it (see
/// [`crate::reading::record_batch_metadata`]).
pub(crate) struct DeletedPositionsCollector {
    /// The columns of a batch that the Parquet file of positions holds.
    file_columns: Vec<usize>,
    decoding: Arc<DecodingRowGroups>,
    /// The data files released by a fetcher, on any worker.
    released_files: SharedWorkQueueReceiver<ReleasedFile>,
    released_row_groups: ReleasedRowGroupSender,
}

impl DeletedPositionsCollector {
    /// Hand on the row groups of `released`, a data file whose positions
    /// are all read.
    fn send_row_groups(
        &mut self,
        released: ReleasedFile,
        sender: &mut dyn Sender<QueryRowGroupMetadata>,
    ) -> dispatch::UnaryResult<()> {
        let ReleasedFile {
            file,
            deleted,
            read_ahead_charge,
        } = released;
        self.released_row_groups.send(file, deleted, sender)?;
        // The file counts against the budget until its row groups are handed
        // on.
        drop(read_ahead_charge);
        Ok(())
    }
}

impl Unary<RecordBatch, QueryRowGroupMetadata> for DeletedPositionsCollector {
    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<QueryRowGroupMetadata>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let row_group_indices = global_row_group(&batch).values();
        let row_group_index = row_group_indices.as_primitive::<UInt32Type>().value(0) as usize;
        let row_group = self.decoding.get(row_group_index);
        let positions = batch.project(&self.file_columns)?;
        (row_group.collect)(&positions, &row_group.gathered.deleted)
            .map_err(dispatch::UnaryError::Operator)?;
        // The positions are collected before their rows count as such: the
        // last row of the data file's last row group releases the file.
        let rows = batch.num_rows();
        if row_group.rows_left.fetch_sub(rows, Ordering::AcqRel) == rows {
            self.decoding.remove(row_group_index);
            if let Some(released) = row_group.gathered.finish_part() {
                self.send_row_groups(released, sender)?;
            }
        }
        Ok(())
    }

    /// Hand on the row groups of a data file a fetcher released.
    fn run(
        &mut self,
        sender: &mut dyn Sender<QueryRowGroupMetadata>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<WorkStatus> {
        let Some(released) = self.released_files.try_recv() else {
            return Ok(WorkStatus::Pending);
        };
        self.send_row_groups(released, sender)?;
        Ok(WorkStatus::Ran)
    }

    /// A data file a fetcher released keeps every worker's collector from
    /// finishing: any of them may be the one to hand its row groups on.
    fn has_pending_work(&self) -> bool {
        !self.released_files.is_empty()
    }
}
