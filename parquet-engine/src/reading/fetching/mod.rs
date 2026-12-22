//! Row-group fetching pipeline: issuing IO requests and collecting raw column
//! buffers.
//!
//! This module turns claimed row groups
//! ([`QueryRowGroupMetadata`])
//! into fully populated [`RowGroupBuffer`](crate::RowGroupBuffer)s by reading
//! column chunks from disk via io-uring, with cache lookups to avoid redundant
//! reads.
//!
//! - [`create_scan_source`] / `RowGroupInjector` / `ReadInjector` — the root
//!   data source that enqueues every row group in a
//!   [`ParquetTable`](crate::ParquetTable) into work-stealing
//!   [`Injector`](crossbeam_deque::Injector)s so workers can pull row groups
//!   on demand: one set for the row groups expected to be in memory, one for
//!   those expected to need a read. The row groups of a file whose deleted
//!   positions are still to be read are enqueued once a fetcher has read
//!   them and they are all gathered, or has found the rows they delete in
//!   the cache of deleted rows (see [`crate::reading::deleted_positions`]).
//! - [`RowGroupFetcherFactory`] / [`fetcher::RowGroupFetcher`] — the unary
//!   operator that receives a claimed row group, plans its read against the
//!   decompressed cache, submits IO requests for what is missing (disk or
//!   HTTP), collects completions, and emits the finished `RowGroupBuffer`
//!   downstream. It takes the row groups expected to be in memory when its
//!   worker has no other work, and asks for the others ahead of the worker's
//!   CPU work, bounded by the worker's read-ahead budgets of bytes.

/// Builds what one worker's fetcher reads deleted positions with: the files
/// of a table scan whose positions are still to be read, where the reads
/// that have come back wait, and the worker's end of the queue such a read
/// is handed on through.
pub struct DeletedPositionsReadsFactory {
    pub(crate) files: FilesAwaitingDeletesFactory,
    pub(crate) waiting_positions: Arc<FetchedPositionsQueues>,
    pub(crate) fetched_channel: dispatch::SharedWorkQueueChannelFactory<FetchedPositions>,
}

/// Builds one worker's [`RowGroupFetcher`], carrying the scan's projection,
/// the medium its table is read from (see
/// [`ParquetTable::get_read_medium`](crate::ParquetTable::get_read_medium)),
/// whether it asks for reads ahead of its worker's CPU work, the factory of
/// the receiver of what is expected to need a read (a table scan's
/// [`table_source::ReadInjectorFactory`], or a [`RowGroupReadsFactory`] over the queue a
/// late materialization's materializer sends row groups to), the queue every
/// worker's fetcher pushes the uncached row groups to and takes them from,
/// and, for a table scan with files whose deleted positions are still to be
/// read, what the fetcher reads them with.
pub struct RowGroupFetcherFactory<ReadsReceiverFactory> {
    projection: std::sync::Arc<crate::types::projection::Projection>,
    read_medium: dispatch::io::ReadMedium,
    reads_ahead_of_cpu_work: bool,
    reads_receiver_factory: ReadsReceiverFactory,
    uncached_row_groups_channel: dispatch::SharedWorkQueueChannelFactory<QueryRowGroupMetadata>,
    deleted_positions: Option<DeletedPositionsReadsFactory>,
}

impl<ReadsReceiverFactory> RowGroupFetcherFactory<ReadsReceiverFactory> {
    pub fn new(
        projection: std::sync::Arc<crate::types::projection::Projection>,
        read_medium: dispatch::io::ReadMedium,
        reads_ahead_of_cpu_work: bool,
        reads_receiver_factory: ReadsReceiverFactory,
        uncached_row_groups_channel: dispatch::SharedWorkQueueChannelFactory<QueryRowGroupMetadata>,
        deleted_positions: Option<DeletedPositionsReadsFactory>,
    ) -> Self {
        Self {
            projection,
            read_medium,
            reads_ahead_of_cpu_work,
            reads_receiver_factory,
            uncached_row_groups_channel,
            deleted_positions,
        }
    }
}

impl<ReadsReceiverFactory> dispatch::UnaryFactory<QueryRowGroupMetadata, crate::RowGroupBuffer>
    for RowGroupFetcherFactory<ReadsReceiverFactory>
where
    ReadsReceiverFactory: dispatch::RootChannelFactory<NextRead> + 'static,
{
    type Unary = RowGroupFetcher<ReadsReceiverFactory::Receiver>;

    /// Runs on the worker thread, where the receivers are built: a table
    /// scan's snapshots which node's queue is local to the worker.
    fn build_unary(self, context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        let (uncached_row_groups_sender, uncached_row_groups_receiver) =
            dispatch::ChannelFactory::build(self.uncached_row_groups_channel);
        Built::new(RowGroupFetcher::new(
            self.projection,
            self.read_medium,
            self.reads_ahead_of_cpu_work,
            // Built for the same operator, so what it skips is reported as
            // the fetcher's.
            dispatch::RootChannelFactory::build(self.reads_receiver_factory, context),
            uncached_row_groups_sender,
            uncached_row_groups_receiver,
            self.deleted_positions.map(|reads| DeletedPositionsReads {
                files: reads.files.build(),
                waiting_positions: reads.waiting_positions,
                fetched_sender: reads.fetched_channel.build_sender(),
                numa_node_idx: dispatch::worker::current_node(),
            }),
            context.create_custom_stat_sender(),
        ))
    }
}
mod fetcher;

mod table_source;
use crate::reading::deleted_positions::FetchedPositions;
pub(crate) use crate::reading::fetching::fetcher::FetchedPositionsQueues;
use crate::reading::fetching::fetcher::{DeletedPositionsReads, RowGroupFetcher};
use crate::types::metadata::QueryRowGroupMetadata;
use dispatch::OperatorBuildContext;
use dispatch::{Built, BuiltUnary};
use std::sync::Arc;
pub use table_source::{
    FileAwaitingDeletes, FilesAwaitingDeletes, FilesAwaitingDeletesFactory, NextRead,
    RowGroupInjectorFactory, RowGroupReadsFactory, create_scan_source,
};
pub(crate) use table_source::{has_files_awaiting_deletes, plain_scan_order};
