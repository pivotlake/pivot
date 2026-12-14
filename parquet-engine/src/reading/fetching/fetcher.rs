//! The [`RowGroupFetcher`]: drives the column-chunk IO for in-flight row groups.
//!
//! It accepts claimed row groups ([`QueryRowGroupMetadata`]), takes the pages
//! the decompressed cache already holds for each one, and reads the rest of
//! its projected column chunks — local files via io_uring disk reads, remote
//! objects via HTTP range reads on the same ring — emitting a
//! [`RowGroupBuffer`] once a row group's last block lands. The
//! slot/routing/in-flight bookkeeping lives in the dispatch requester; this
//! type retains only the [`RowGroupRequest`] keyed by the logical request id.
//!
//! Row groups reach the fetcher from three places:
//!
//! - Those expected to be in memory arrive on its input channel and are taken
//!   on the worker's CPU turn, which reaches the fetcher only when nothing
//!   further down the pipeline has work. One that is in memory is sent on
//!   straight away. One that needs a read after all is not read there: it is
//!   pushed to the queue of uncached row groups, below.
//! - Those expected to need a read wait in a receiver the fetcher holds
//!   itself.
//! - The uncached row groups, shared by every worker's fetcher, are kept in
//!   the order they were found.
//!
//! The next read asked for is always an uncached row group when there is one,
//! and only then one expected to need a read: the cache holds part of an
//! uncached row group, so its read is the smaller one and those pages are
//! there to be used before they are evicted. A plain scan asks for the next
//! read whenever the worker saturates the available IO, ahead of its CPU work,
//! so the read is on its way before the worker needs it. A Top-N scan asks
//! only on the CPU turn, once no in-memory row group is left: a row group it
//! asks for early is judged against a boundary that has not tightened yet,
//! and is read for nothing.
//!
//! Every read counts its row group's projected bytes against the worker's
//! read-ahead budget for the medium the table is read from (see
//! [`dispatch::io::ReadAheadBudget`] and
//! [`ParquetTable::get_read_medium`](crate::ParquetTable::get_read_medium)),
//! and the fetcher asks for one only while that budget has room.
//!
//! A row group whose read has come back is not sent on at once. It waits in
//! the fetcher, still counted against the budget, and is sent on once no
//! in-memory row group is left, so what is in memory is worked on first.
//!
//! # Deleted positions
//!
//! A table scan's fetcher also reads the positions a table format deleted
//! from a file, for the files that came with some still to be read (see
//! [`FilesAwaitingDeletes`]). It claims such a file as it claims a read, and
//! is then the only one to read the file's sources of positions. A blob is
//! decoded as soon as its bytes are back. A Parquet file's bytes are cut
//! into its row groups, which are sent on to be decoded by the stages that
//! decode the table's own, marked with the file they are of (see
//! [`ScannedDeleteFile`]). Everything gathered goes to the file's
//! [`DeletedPositionsCollector`]. Once it holds every position it queues the
//! file's row groups, which hold them from then on, for any worker to claim:
//! from this fetcher when the last gathered were a blob's, from the decoder
//! of a Parquet file's last row otherwise. The order of the next read asked
//! for is then:
//!
//! 1. the positions of a file with a row group whose every page of the
//!    columns the scan reads was in the decompressed cache when the scan was
//!    planned, which that row group needs nothing else to be worked on;
//! 2. an uncached row group;
//! 3. whatever the scan's order has next among the row groups expected to
//!    need a read and the other files, each of whose row groups has pages of
//!    the scan's columns to read.
//!
//! A file's read counts against the read-ahead budget too, from the claim
//! until its row groups are queued, on whichever worker queues them: the
//! bytes of the positions, and for a file of that last kind the projected
//! bytes of its row groups, which are asked for next. So the positions of a
//! file are asked for only when the worker has room to read the file's row
//! groups, and a scan holds the positions of the files it is reading and of
//! few others.

use crate::metadata::footer_len_from_tail;
use crate::reading::fetching::table_source::{FileAwaitingDeletes, FilesAwaitingDeletes, NextRead};
use crate::reading::scan_live_stats::{ROW_GROUP_FROM_MEMORY, ROW_GROUP_READ};
use crate::types::columns::TableColumns;
use crate::types::deletes::{
    DeleteSource, DeleteSourceError, DeletedPositionsCollector, ScannedDeleteFile,
};
use crate::types::deletion_bitmap::DeletionBitmapBuilder;
use crate::types::metadata::{QueryRowGroupMetadata, RowGroupMetadata};
use crate::types::projection::Projection;
use crate::types::requests::{RowGroupBuffer, RowGroupRequest};
use crate::types::table::{Error as TableError, ParquetTable, row_groups_from_footer};
use bytes::Bytes;
use dispatch::Receiver;
use dispatch::Sender;
use dispatch::Unary;
use dispatch::WorkStatus;
use dispatch::io::{
    OpenFile, OperatorIO, ReadAheadCharge, ReadData, ReadMedium, ReadRequestId, ReadResponse,
};
use dispatch::memory::{SlabAllocator, memory_ctx};
use dispatch::{SharedWorkQueueReceiver, SharedWorkQueueSender};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

/// A read on its way.
enum InFlightRead {
    /// A row group's projected column chunks, with what the read counts
    /// against the worker's read-ahead budget.
    RowGroup(RowGroupRequest, ReadAheadCharge),
    /// One source of a file's deleted positions, read from `open_file`,
    /// whose positions go to `collector`.
    DeleteSource {
        source: DeleteSource,
        open_file: OpenFile,
        collector: Arc<DeletedPositionsCollector>,
    },
}

/// `ReadsReceiver` is the source of what is expected to need a read: a table
/// scan's injector, or the queue a late materialization sends row groups to.
pub struct RowGroupFetcher<ReadsReceiver: Receiver<NextRead>> {
    /// The columns the scan reads from every row group.
    projection: Arc<Projection>,
    /// The medium the table is read from, whose read-ahead budget the
    /// fetcher's reads count against.
    read_medium: ReadMedium,
    /// Whether the reads are asked for ahead of the worker's CPU work. A
    /// Top-N scan asks for them on the CPU turn.
    reads_ahead_of_cpu_work: bool,
    /// What is expected to need a read.
    reads_receiver: ReadsReceiver,
    /// Where a row group that was expected to be in memory and needs a read
    /// is pushed, for any worker's fetcher to ask for.
    uncached_row_groups_sender: SharedWorkQueueSender<QueryRowGroupMetadata>,
    uncached_row_groups_receiver: SharedWorkQueueReceiver<QueryRowGroupMetadata>,
    /// The files of a table scan whose deleted positions are still to be
    /// read; `None` for a late materialization, whose rows already passed a
    /// scan.
    files_awaiting_deletes: Option<FilesAwaitingDeletes>,
    /// The reads on their way.
    in_flight: HashMap<ReadRequestId, InFlightRead>,
    /// The row groups whose reads are back, oldest first, waiting to be sent
    /// on until no in-memory row group is left.
    fetched_row_groups: VecDeque<RowGroupBuffer>,
    /// Carves the ring memory each file's deleted positions are gathered in.
    /// It takes its first buffer for the first file with any: a scan of
    /// files with no deletes holds none.
    deleted_positions_allocator: Option<SlabAllocator>,
    /// What this fetcher reports each row group it reads or finds in memory
    /// through. It sends nothing for a query without live stats.
    custom_stat_sender: dispatch::CustomStatSender,
}

impl<R: Receiver<NextRead>> RowGroupFetcher<R> {
    #[allow(clippy::too_many_arguments)] // one call per worker's fetcher; each piece is needed
    pub fn new(
        projection: Arc<Projection>,
        read_medium: ReadMedium,
        reads_ahead_of_cpu_work: bool,
        reads_receiver: R,
        uncached_row_groups_sender: SharedWorkQueueSender<QueryRowGroupMetadata>,
        uncached_row_groups_receiver: SharedWorkQueueReceiver<QueryRowGroupMetadata>,
        files_awaiting_deletes: Option<FilesAwaitingDeletes>,
        custom_stat_sender: dispatch::CustomStatSender,
    ) -> Self {
        Self {
            projection,
            read_medium,
            reads_ahead_of_cpu_work,
            reads_receiver,
            uncached_row_groups_sender,
            uncached_row_groups_receiver,
            files_awaiting_deletes,
            in_flight: HashMap::new(),
            fetched_row_groups: VecDeque::new(),
            deleted_positions_allocator: None,
            custom_stat_sender,
        }
    }

    /// Ask for the next read while the read-ahead budget has room: the
    /// deleted positions of a file with a row group that waits for nothing
    /// else when there is one, otherwise an uncached row group, otherwise
    /// what is expected to need a read, this worker's own queue first, then a
    /// peer's.
    fn issue_next_read(
        &mut self,
        sender: &mut dyn Sender<RowGroupBuffer>,
        io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<WorkStatus> {
        if !io.has_read_ahead_room(self.read_medium) {
            return Ok(WorkStatus::Pending);
        }
        let file_with_cached_row_groups = self
            .files_awaiting_deletes
            .as_ref()
            .and_then(|files| files.take_file_with_cached_row_groups(&self.custom_stat_sender));
        let next = file_with_cached_row_groups
            .map(NextRead::FileDeletes)
            .or_else(|| {
                self.uncached_row_groups_receiver
                    .try_recv()
                    .map(NextRead::RowGroup)
            })
            .or_else(|| self.reads_receiver.try_recv())
            .or_else(|| self.reads_receiver.steal());
        match next {
            None => return Ok(WorkStatus::Pending),
            Some(NextRead::RowGroup(row_group)) => self.read_row_group(row_group, io)?,
            Some(NextRead::FileDeletes(file)) => self.read_file_deletes(file, sender, io)?,
        }
        Ok(WorkStatus::Ran)
    }

    /// Ask for the projected column chunks of `row_group` the decompressed
    /// cache does not hold.
    fn read_row_group(
        &mut self,
        row_group: QueryRowGroupMetadata,
        io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let projected_bytes = row_group.compute_projected_bytes(&self.projection);
        let read_ahead_charge = io.charge_read_ahead(self.read_medium, projected_bytes);
        let request = RowGroupRequest::from(row_group, &self.projection);
        if request.reads_nothing() {
            self.custom_stat_sender.report(ROW_GROUP_FROM_MEMORY, || {
                request
                    .metadata
                    .row_group_metadata
                    .describe_for_live_stats()
            });
            // In memory after all. It still waits its turn behind the row
            // groups that were expected to be.
            self.fetched_row_groups
                .push_back(request.into_row_group_buffer(None, Some(read_ahead_charge)));
        } else {
            self.custom_stat_sender.report(ROW_GROUP_READ, || {
                let mut row_group = request
                    .metadata
                    .row_group_metadata
                    .describe_for_live_stats();
                let bytes: usize = request.file_ranges().map(|range| range.len).sum();
                row_group["bytes"] = bytes.into();
                row_group
            });
            let id = io.read(
                &memory_ctx().page_caches().compressed,
                request.open_file().clone(),
                request.file_ranges(),
            )?;
            self.in_flight
                .insert(id, InFlightRead::RowGroup(request, read_ahead_charge));
        }
        Ok(())
    }

    /// Ask for every source of the deleted positions of `file` still to be
    /// read. The file's row groups are queued once the positions of the last
    /// one are gathered, and the file counts against the read-ahead budget,
    /// and holds its place in a Top-N scan's allowance, until then.
    fn read_file_deletes(
        &mut self,
        file: FileAwaitingDeletes,
        sender: &mut dyn Sender<RowGroupBuffer>,
        io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let deletes = file.deletes().clone();
        let delete_bytes: usize = deletes
            .unread_sources()
            .iter()
            .map(|source| source.slice().range.len)
            .sum();
        // The row groups of a file with none whose columns are all in memory
        // are asked for as soon as its positions are back, so their bytes
        // count from here.
        let row_group_bytes: usize = if file.has_cached_row_groups() {
            0
        } else {
            file.row_groups()
                .iter()
                .map(|row_group| row_group.compute_projected_bytes(&self.projection))
                .sum()
        };
        let read_ahead_charge =
            io.charge_read_ahead(self.read_medium, delete_bytes + row_group_bytes);
        let files_awaiting_deletes = self.files_awaiting_deletes().clone();
        let allocator = self
            .deleted_positions_allocator
            .get_or_insert_with(|| SlabAllocator::new(true));
        let deleted =
            DeletionBitmapBuilder::new_in_ring_memory(deletes.stored_row_count(), allocator);
        if let Some(read) = deletes.read_positions() {
            deleted.add_bitmap(read).map_err(crate::op_err)?;
        }
        // Whichever worker gathers the last position releases the file: this
        // one when that is a blob's, a decoder's when it is a Parquet file's.
        let collector = Arc::new(DeletedPositionsCollector::new(
            deleted,
            deletes.unread_sources().len(),
            Box::new(move |deleted| {
                files_awaiting_deletes.release(file, &Arc::new(deleted));
                drop(read_ahead_charge);
            }),
        ));
        for source in deletes.unread_sources() {
            let slice = source.slice();
            let open_file = slice
                .file
                .source
                .clone()
                .open_read(slice.file.file.size)
                .map_err(|error| fail_to_read(source, Box::new(error)))?;
            if slice.range.len == 0 {
                // The ring is never asked for an empty range.
                self.gather_source(source, Vec::new(), open_file, &collector, sender)?;
                continue;
            }
            let id = io.read(
                &memory_ctx().page_caches().compressed,
                open_file.clone(),
                [slice.range],
            )?;
            self.in_flight.insert(
                id,
                InFlightRead::DeleteSource {
                    source: source.clone(),
                    open_file,
                    collector: collector.clone(),
                },
            );
        }
        Ok(())
    }

    /// The files of the table scan this fetcher reads for.
    fn files_awaiting_deletes(&self) -> &FilesAwaitingDeletes {
        self.files_awaiting_deletes
            .as_ref()
            .expect("only a table scan's source hands out files")
    }

    /// Take in `bytes`, everything `source` holds, read from `open_file`. A
    /// blob's positions are decoded here and go to `collector`. A Parquet
    /// file's row groups with any row are sent on to be decoded, each from
    /// the bytes in hand and marked with the file, and `collector` counts
    /// them as still to come before the source counts as read.
    fn gather_source(
        &self,
        source: &DeleteSource,
        bytes: Vec<u8>,
        open_file: OpenFile,
        collector: &Arc<DeletedPositionsCollector>,
        sender: &mut dyn Sender<RowGroupBuffer>,
    ) -> dispatch::UnaryResult<()> {
        let row_groups = match source {
            DeleteSource::Blob { decode, .. } => {
                decode(&bytes, collector.deleted()).map_err(dispatch::UnaryError::Operator)?;
                Vec::new()
            }
            DeleteSource::ParquetFile {
                columns, collect, ..
            } => {
                let bytes = Bytes::from(bytes);
                let row_groups = parse_row_groups(&bytes, open_file, columns)
                    .map_err(|error| fail_to_read(source, Box::new(error)))?;
                let file_table = ParquetTable::new(row_groups);
                let projection = Projection::all(file_table.schema().fields().len());
                let delete_file = Arc::new(ScannedDeleteFile::new(
                    locate(source),
                    projection.clone(),
                    collect.clone(),
                    collector.clone(),
                ));
                // A row group with no row has no page for a stage to see,
                // and no position to gather.
                let with_rows: Vec<usize> = (0..file_table.row_groups().len())
                    .filter(|&index| file_table.row_groups()[index].num_rows > 0)
                    .collect();
                let row_group_indices = self
                    .files_awaiting_deletes()
                    .reserve_row_group_indices(with_rows.len());
                with_rows
                    .into_iter()
                    .zip(row_group_indices)
                    .map(|(index, row_group_index)| {
                        let row_group = QueryRowGroupMetadata::of_delete_file(
                            &file_table,
                            index,
                            row_group_index,
                            delete_file.clone(),
                        );
                        build_row_group_buffer(row_group, &projection, &bytes)
                            .map_err(|error| fail_to_read(source, Box::new(error)))
                    })
                    .collect::<dispatch::UnaryResult<Vec<_>>>()?
            }
        };
        collector.expect_row_groups(row_groups.len());
        collector.finish_part();
        for row_group in row_groups {
            sender.send(row_group)?;
        }
        Ok(())
    }
}

/// The path of the object `source` is read from.
fn locate(source: &DeleteSource) -> String {
    source.slice().file.file.path.to_string()
}

/// The error of a `source` of deleted positions the engine could not read.
fn fail_to_read(
    source: &DeleteSource,
    error: Box<dyn std::error::Error + Send + Sync>,
) -> dispatch::UnaryError {
    crate::op_err(DeleteSourceError {
        file: locate(source),
        source: error,
    })
}

/// The row groups of the Parquet file whose whole content is `bytes`, read by
/// `columns` from `open_file`, which its pages are cached under.
fn parse_row_groups(
    bytes: &Bytes,
    open_file: OpenFile,
    columns: &TableColumns,
) -> Result<Vec<Arc<RowGroupMetadata>>, TableError> {
    let footer_length = footer_len_from_tail(bytes)?;
    let Some(footer_start) = bytes.len().checked_sub(8 + footer_length) else {
        return Err(TableError::InvalidFooter(format!(
            "footer length {footer_length} exceeds file size {}",
            bytes.len()
        )));
    };
    let footer = &bytes[footer_start..bytes.len() - 8];
    let row_groups = row_groups_from_footer(footer, open_file, columns)?;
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

impl<R: Receiver<NextRead>> Unary<QueryRowGroupMetadata, RowGroupBuffer> for RowGroupFetcher<R> {
    /// Take a row group expected to be in memory. One that is builds its
    /// buffer straight away and counts against no budget. One that needs a
    /// read is pushed to the uncached row groups, to be asked for once no
    /// in-memory row group is left.
    fn consume(
        &mut self,
        row_group: QueryRowGroupMetadata,
        sender: &mut dyn Sender<RowGroupBuffer>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let request = RowGroupRequest::from(row_group, &self.projection);
        if request.reads_nothing() {
            self.custom_stat_sender.report(ROW_GROUP_FROM_MEMORY, || {
                request
                    .metadata
                    .row_group_metadata
                    .describe_for_live_stats()
            });
            sender.send(request.into_row_group_buffer(None, None))?;
            return Ok(());
        }
        self.uncached_row_groups_sender
            .send(request.into_metadata())?;
        Ok(())
    }

    fn saturates_available_io(&self) -> bool {
        true
    }

    /// Ask for the next read ahead of the worker's CPU work, unless this is a
    /// scan that asks only on the CPU turn.
    fn saturate_available_io(
        &mut self,
        sender: &mut dyn Sender<RowGroupBuffer>,
        io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<WorkStatus> {
        if !self.reads_ahead_of_cpu_work {
            return Ok(WorkStatus::Pending);
        }
        self.issue_next_read(sender, io)
    }

    fn process_read_response(
        &mut self,
        sender: &mut dyn Sender<RowGroupBuffer>,
        _io: &mut OperatorIO,
        response: ReadResponse,
    ) -> dispatch::UnaryResult<()> {
        let read = self
            .in_flight
            .remove(&response.id())
            .expect("response for an unknown read");
        match read {
            InFlightRead::RowGroup(request, read_ahead_charge) => {
                self.fetched_row_groups.push_back(
                    request.into_row_group_buffer(Some(response), Some(read_ahead_charge)),
                );
            }
            InFlightRead::DeleteSource {
                source,
                open_file,
                collector,
            } => {
                self.gather_source(
                    &source,
                    response.into_bytes(),
                    open_file,
                    &collector,
                    sender,
                )?;
            }
        }
        Ok(())
    }

    /// The worker's CPU turn with no in-memory row group to take. Ask for the
    /// next read while the budget has room. Otherwise send on a row group
    /// whose read is back.
    fn run(
        &mut self,
        sender: &mut dyn Sender<RowGroupBuffer>,
        io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<WorkStatus> {
        if let WorkStatus::Ran = self.issue_next_read(sender, io)? {
            return Ok(WorkStatus::Ran);
        }
        match self.fetched_row_groups.pop_front() {
            Some(row_group_buffer) => {
                sender.send(row_group_buffer)?;
                Ok(WorkStatus::Ran)
            }
            None => Ok(WorkStatus::Pending),
        }
    }

    fn finish(&mut self, _sender: &mut dyn Sender<RowGroupBuffer>) -> dispatch::UnaryResult<bool> {
        Ok(self.in_flight.is_empty() && self.fetched_row_groups.is_empty())
    }

    /// The row groups still to be asked for or sent on keep the fetcher from
    /// finishing. Those in the shared queues do so on every worker: any of
    /// them may be the one to take the next. So does a file whose row groups
    /// are not queued yet, whichever workers are reading and decoding its
    /// deleted positions.
    fn has_pending_work(&self) -> bool {
        !self.fetched_row_groups.is_empty()
            || !self.reads_receiver.is_empty()
            || !self.uncached_row_groups_receiver.is_empty()
            || self
                .files_awaiting_deletes
                .as_ref()
                .is_some_and(|files| files.has_unreleased_files())
    }
}
