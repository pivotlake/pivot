//! Row-group fetching pipeline: issuing IO requests and collecting raw column
//! buffers.
//!
//! This module turns claimed row groups
//! ([`QueryRowGroupMetadata`])
//! into fully populated [`RowGroupBuffer`](crate::RowGroupBuffer)s by reading
//! column chunks from disk via io-uring, with cache lookups to avoid redundant
//! reads.
//!
//! - [`RowGroupInjectorFactory`] / `RowGroupInjector` — the root data source
//!   that enqueues every row group in a [`ParquetTable`](crate::ParquetTable)
//!   into work-stealing [`Injector`](crossbeam_deque::Injector)s so workers
//!   can pull row groups on demand: one set for the row groups expected to be
//!   in memory, one for those expected to need a read.
//! - [`RowGroupFetcherFactory`] / [`fetcher::RowGroupFetcher`] — the unary
//!   operator that receives a claimed row group, plans its read against the
//!   decompressed cache, submits IO requests for what is missing (disk or
//!   HTTP), collects completions, and emits the finished `RowGroupBuffer`
//!   downstream. It takes the row groups expected to be in memory when its
//!   worker has no other work, and asks for the others ahead of the worker's
//!   CPU work, bounded by the worker's read-ahead budgets of bytes.

/// Builds one worker's [`RowGroupFetcher`], carrying the medium its table
/// is read from (see
/// [`ParquetTable::get_read_medium`](crate::ParquetTable::get_read_medium)),
/// whether it asks for reads ahead of its worker's CPU work, the factory of
/// the receiver the row groups expected to need a read wait in (a table
/// scan's [`RowGroupInjectorFactory`] over them, or the queue a late
/// materialization's materializer sends them to), and the queue every
/// worker's fetcher pushes the uncached row groups to and takes them from.
pub struct RowGroupFetcherFactory<IoRowGroupsReceiverFactory> {
    read_medium: dispatch::io::ReadMedium,
    reads_ahead_of_cpu_work: bool,
    io_row_groups_receiver_factory: IoRowGroupsReceiverFactory,
    /// Shared by the workers that release non-key reads in request order.
    release_order: Option<std::sync::Arc<ReleaseOrder>>,
    populate_cache: bool,
    /// Regular scans can move a predicted hit to this queue after eviction.
    cache_misses: Option<dispatch::SharedWorkQueueChannelFactory<QueryRowGroupMetadata>>,
    /// Reads the columns of the pushed-down filters ahead of the others.
    scan_stages: Option<std::sync::Arc<ScanStages>>,
}

impl<IoRowGroupsReceiverFactory> RowGroupFetcherFactory<IoRowGroupsReceiverFactory> {
    pub fn new(
        read_medium: dispatch::io::ReadMedium,
        reads_ahead_of_cpu_work: bool,
        io_row_groups_receiver_factory: IoRowGroupsReceiverFactory,
        uncached_row_groups_channel: dispatch::SharedWorkQueueChannelFactory<QueryRowGroupMetadata>,
    ) -> Self {
        Self {
            read_medium,
            reads_ahead_of_cpu_work,
            io_row_groups_receiver_factory,
            release_order: None,
            populate_cache: true,
            cache_misses: Some(uncached_row_groups_channel),
            scan_stages: None,
        }
    }

    /// Read each row group in the stages of `scan_stages`, if any.
    pub fn with_scan_stages(mut self, scan_stages: Option<std::sync::Arc<ScanStages>>) -> Self {
        self.scan_stages = scan_stages;
        self
    }

    /// Direct reads come exclusively from the I/O receiver.
    pub(crate) fn direct(
        read_medium: dispatch::io::ReadMedium,
        requests: IoRowGroupsReceiverFactory,
        release_order: Option<std::sync::Arc<ReleaseOrder>>,
    ) -> Self {
        Self {
            read_medium,
            reads_ahead_of_cpu_work: true,
            io_row_groups_receiver_factory: requests,
            release_order,
            populate_cache: false,
            cache_misses: None,
            scan_stages: None,
        }
    }
}

impl<IoRowGroupsReceiverFactory>
    dispatch::UnaryFactory<QueryRowGroupMetadata, crate::RowGroupBuffer>
    for RowGroupFetcherFactory<IoRowGroupsReceiverFactory>
where
    IoRowGroupsReceiverFactory: dispatch::RootChannelFactory<QueryRowGroupMetadata> + 'static,
{
    type Unary = RowGroupFetcher<IoRowGroupsReceiverFactory::Receiver>;

    /// Runs on the worker thread, where the receivers are built: a table
    /// scan's snapshots which node's queue is local to the worker.
    fn build_unary(self, context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        let fetcher = RowGroupFetcher::new(
            self.read_medium,
            self.reads_ahead_of_cpu_work,
            // Built for the same operator, so what it skips is reported as
            // the fetcher's.
            dispatch::RootChannelFactory::build(self.io_row_groups_receiver_factory, context),
            self.populate_cache,
            self.cache_misses.map(dispatch::ChannelFactory::build),
            self.release_order,
            context.create_custom_stat_sender(),
        );
        Built::new(fetcher.with_scan_stages(self.scan_stages))
    }
}
mod fetcher;
mod release_order;
pub(crate) use release_order::ReleaseOrder;

mod table_source;
use crate::reading::fetching::fetcher::RowGroupFetcher;
use crate::reading::scan_stages::ScanStages;
use crate::types::metadata::QueryRowGroupMetadata;
use dispatch::OperatorBuildContext;
use dispatch::{Built, BuiltUnary};
pub use table_source::RowGroupInjectorFactory;
pub(crate) use table_source::plain_scan_order;
