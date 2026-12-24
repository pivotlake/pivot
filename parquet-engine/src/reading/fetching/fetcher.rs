//! The [`RowGroupFetcher`]: drives the column-chunk IO for in-flight row groups.
//!
//! It accepts claimed row groups ([`QueryRowGroupMetadata`]), takes the pages
//! the decompressed cache already holds for each one, and reads the rest of
//! its projected column chunks — local files via io_uring disk reads, remote
//! objects via HTTP range reads on the same ring. Non-key compaction reads keep
//! completed buffers compressed until the shared release order allows them through. The
//! slot/routing/in-flight bookkeeping lives in the dispatch requester; this
//! type retains only the [`RowGroupRequest`] keyed by the logical request id.
//!
//! Row groups reach the fetcher from four places:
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
//! - Those with rows that passed a pushed-down filter come back from the
//!   decoders for the columns not read yet (see
//!   [`ScanStages`](crate::reading::scan_stages::ScanStages)).
//!
//! The next read asked for is one of a row group that came back when there is
//! one, then of an uncached row group, and only then of one expected to need a
//! read: the cache holds part of a row group of the first two kinds, so its
//! read is the smaller one and those pages are there to be used before they
//! are evicted. A plain scan asks for the next read whenever the worker
//! saturates the available IO, ahead of its CPU work, so the read is on its
//! way before the worker needs it. A Top-N scan asks only on the CPU turn,
//! once no in-memory row group is left: a row group it asks for early is
//! judged against a boundary that has not tightened yet, and is read for
//! nothing.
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

use super::ReleaseOrder;
use crate::reading::scan_live_stats::{
    ROW_GROUP_FROM_MEMORY, ROW_GROUP_READ, ROW_GROUP_READ_AFTER_FILTER,
};
use crate::reading::scan_stages::ScanStages;
use crate::types::metadata::QueryRowGroupMetadata;
use crate::types::requests::{RowGroupBuffer, RowGroupRequest};
use dispatch::Receiver;
use dispatch::Sender;
use dispatch::Unary;
use dispatch::WorkStatus;
use dispatch::io::{OperatorIO, ReadAheadCharge, ReadMedium, ReadRequestId, ReadResponse};
use dispatch::memory::{SlabAllocator, memory_ctx};
use dispatch::{SharedWorkQueueReceiver, SharedWorkQueueSender};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

type CacheMissQueue = (
    SharedWorkQueueSender<QueryRowGroupMetadata>,
    SharedWorkQueueReceiver<QueryRowGroupMetadata>,
);

/// `IoRowGroupsReceiver` is the source of the row groups expected to need a
/// read. Scans use an injector, while compaction and late materialization
/// supply requests as the dataflow runs.
pub struct RowGroupFetcher<IoRowGroupsReceiver: Receiver<QueryRowGroupMetadata>> {
    /// The medium the table is read from, whose read-ahead budget the
    /// fetcher's reads count against.
    read_medium: ReadMedium,
    /// Whether the row groups expected to need a read are asked for ahead of
    /// the worker's CPU work. A Top-N scan asks for them on the CPU turn.
    reads_ahead_of_cpu_work: bool,
    /// Created on the first direct read so idle workers reserve no ring buffers.
    read_allocator: Option<SlabAllocator>,
    /// The row groups expected to need a read.
    io_row_groups_receiver: IoRowGroupsReceiver,
    populate_cache: bool,
    /// Scans share unexpected cache misses. Compaction reads misses directly.
    cache_misses: Option<CacheMissQueue>,
    /// The requests whose reads are on their way, each with what it counts
    /// against the worker's read-ahead budget.
    in_flight: HashMap<ReadRequestId, (RowGroupRequest, ReadAheadCharge)>,
    /// Shared across workers of one ordered scan. Other scans send in completion order.
    release_order: Option<Arc<ReleaseOrder>>,
    /// Completed reads, still compressed and charged to the read-ahead budget.
    fetched_row_groups: VecDeque<RowGroupBuffer>,
    /// What this fetcher reports each row group it reads or finds in memory
    /// through. It sends nothing for a query without live stats.
    custom_stat_sender: dispatch::CustomStatSender,
    /// Plans the reads of a scan that reads its filters' columns first.
    scan_stages: Option<Arc<ScanStages>>,
}

impl<I: Receiver<QueryRowGroupMetadata>> RowGroupFetcher<I> {
    pub(super) fn new(
        read_medium: ReadMedium,
        reads_ahead_of_cpu_work: bool,
        io_row_groups_receiver: I,
        populate_cache: bool,
        cache_misses: Option<CacheMissQueue>,
        release_order: Option<Arc<ReleaseOrder>>,
        custom_stat_sender: dispatch::CustomStatSender,
    ) -> Self {
        Self {
            read_medium,
            reads_ahead_of_cpu_work,
            read_allocator: None,
            io_row_groups_receiver,
            populate_cache,
            cache_misses,
            in_flight: HashMap::new(),
            release_order,
            fetched_row_groups: VecDeque::new(),
            custom_stat_sender,
            scan_stages: None,
        }
    }

    pub(super) fn with_scan_stages(mut self, scan_stages: Option<Arc<ScanStages>>) -> Self {
        self.scan_stages = scan_stages;
        self
    }

    /// The first read of a claimed row group.
    fn plan_first_read(&self, row_group: QueryRowGroupMetadata) -> QueryRowGroupMetadata {
        match &self.scan_stages {
            Some(scan_stages) => scan_stages.plan_first_read(row_group),
            None => row_group,
        }
    }

    /// Reports the read of a row group no stage has filtered yet.
    fn report_first_read(&self, request: &RowGroupRequest) {
        if request.reads_nothing() {
            self.custom_stat_sender.report(ROW_GROUP_FROM_MEMORY, || {
                request
                    .metadata
                    .row_group_metadata
                    .describe_for_live_stats()
            });
        } else {
            self.custom_stat_sender
                .report(ROW_GROUP_READ, || request.describe_for_live_stats());
        }
    }

    fn next_ready_read(&mut self) -> Option<RowGroupBuffer> {
        let Some(order) = &self.release_order else {
            return self.fetched_row_groups.pop_front();
        };
        let limit = order.release_limit();
        let index = self
            .fetched_row_groups
            .iter()
            .position(|buffer| buffer.metadata.request_number < limit)?;
        self.fetched_row_groups.remove(index)
    }

    /// Ask for the next read while the read-ahead budget has room: a row group
    /// that came back from the decoders when there is one, then an uncached
    /// one, otherwise one expected to need a read, this worker's own queue
    /// first, then a peer's.
    fn issue_next_read(&mut self, io: &mut OperatorIO) -> dispatch::UnaryResult<WorkStatus> {
        if !io.has_read_ahead_room(self.read_medium) {
            return Ok(WorkStatus::Pending);
        }
        let read_after_filter = self
            .scan_stages
            .as_ref()
            .and_then(|scan_stages| scan_stages.take_next_read());
        let passed_a_filter = read_after_filter.is_some();
        let next = read_after_filter
            .or_else(|| {
                let (_, receiver) = self.cache_misses.as_ref()?;
                receiver.try_recv()
            })
            .or_else(|| {
                let claimed = self
                    .io_row_groups_receiver
                    .try_recv()
                    .or_else(|| self.io_row_groups_receiver.steal())?;
                Some(self.plan_first_read(claimed))
            });
        let Some(row_group) = next else {
            return Ok(WorkStatus::Pending);
        };

        let projected_bytes = row_group.compute_projected_bytes();
        let read_ahead_charge = io.charge_read_ahead(self.read_medium, projected_bytes);
        let request = RowGroupRequest::from(row_group);
        if passed_a_filter {
            self.custom_stat_sender
                .report(ROW_GROUP_READ_AFTER_FILTER, || {
                    request.describe_for_live_stats()
                });
        } else {
            self.report_first_read(&request);
        }
        if request.reads_nothing() {
            // In memory after all. It still waits its turn behind the row
            // groups that were expected to be.
            self.fetched_row_groups
                .push_back(request.into_row_group_buffer(None, Some(read_ahead_charge)));
        } else {
            let file = request.open_file().clone();
            let cache = &memory_ctx().page_caches().compressed;
            let id = if self.populate_cache {
                io.read(cache, file, request.file_ranges())?
            } else {
                let allocator = self
                    .read_allocator
                    .get_or_insert_with(|| SlabAllocator::new(false));
                io.read_direct_ranges(file, request.file_ranges(), allocator, cache)?
            };
            self.in_flight.insert(id, (request, read_ahead_charge));
        }
        Ok(WorkStatus::Ran)
    }
}

impl<I: Receiver<QueryRowGroupMetadata>> Unary<QueryRowGroupMetadata, RowGroupBuffer>
    for RowGroupFetcher<I>
{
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
        let request = RowGroupRequest::from(self.plan_first_read(row_group));
        let (misses, _) = self.cache_misses.as_mut().ok_or_else(|| {
            crate::op_err(std::io::Error::other("direct read received a cache probe"))
        })?;
        if request.reads_nothing() {
            self.report_first_read(&request);
            sender.send(request.into_row_group_buffer(None, None))?;
            return Ok(());
        }
        misses.send(request.into_metadata())?;
        Ok(())
    }

    fn saturates_available_io(&self) -> bool {
        true
    }

    /// Ask for the next read ahead of the worker's CPU work, unless this is a
    /// scan that asks only on the CPU turn.
    fn saturate_available_io(
        &mut self,
        _sender: &mut dyn Sender<RowGroupBuffer>,
        io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<WorkStatus> {
        if !self.reads_ahead_of_cpu_work {
            return Ok(WorkStatus::Pending);
        }
        self.issue_next_read(io)
    }

    fn process_read_response(
        &mut self,
        _sender: &mut dyn Sender<RowGroupBuffer>,
        _io: &mut OperatorIO,
        response: ReadResponse,
    ) -> dispatch::UnaryResult<()> {
        let (request, read_ahead_charge) = self
            .in_flight
            .remove(&response.id())
            .expect("response for an unknown row-group request");
        self.fetched_row_groups
            .push_back(request.into_row_group_buffer(Some(response), Some(read_ahead_charge)));
        Ok(())
    }

    /// Once no in-memory row group is left, start another read if the budget
    /// allows and pass on a completed row group in the same turn.
    fn run(
        &mut self,
        sender: &mut dyn Sender<RowGroupBuffer>,
        io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<WorkStatus> {
        let read_status = self.issue_next_read(io)?;
        match self.next_ready_read() {
            Some(row_group_buffer) => {
                let request_number = row_group_buffer.metadata.request_number;
                sender.send(row_group_buffer)?;
                if let Some(order) = &self.release_order {
                    order.sent(request_number);
                }
                Ok(WorkStatus::Ran)
            }
            None => Ok(read_status),
        }
    }

    fn finish(&mut self, _sender: &mut dyn Sender<RowGroupBuffer>) -> dispatch::UnaryResult<bool> {
        Ok(self.in_flight.is_empty() && self.fetched_row_groups.is_empty())
    }

    /// The row groups still to be asked for or sent on keep the fetcher from
    /// finishing. Those in the shared queues, and those the decoders may still
    /// send back, do so on every worker: any of them may be the one to take the
    /// next.
    fn has_pending_work(&self) -> bool {
        !self.fetched_row_groups.is_empty()
            || !self.io_row_groups_receiver.is_empty()
            || self
                .cache_misses
                .as_ref()
                .is_some_and(|(_, receiver)| !receiver.is_empty())
            || self
                .scan_stages
                .as_ref()
                .is_some_and(|scan_stages| scan_stages.has_row_groups_in_stages())
    }
}
