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
//!   [`ParquetTable`](crate::ParquetTable) into queues the workers claim
//!   from, so they can pull row groups on demand: one set for the row groups
//!   expected to be in memory, one for those expected to need a read. The
//!   row groups of a file whose deleted positions are still to be read wait
//!   together in one of the two, and are enqueued one by one once the rows
//!   the positions delete are at hand: taken from the caches by the fetcher
//!   of the worker that claims the file, or read by a fetcher and all
//!   gathered (see
//!   [`crate::reading::deleted_positions`]).
//! - [`RowGroupFetcherFactory`] / [`fetcher::RowGroupFetcher`] — the unary
//!   operator that receives a claimed row group, builds its metadata where
//!   the claim comes without (a table scan's), plans its read against the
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

/// Builds one worker's [`RowGroupFetcher`], carrying the medium its table
/// is read from (see
/// [`ParquetTable::get_read_medium`](crate::ParquetTable::get_read_medium)),
/// whether it asks for reads ahead of its worker's CPU work, the factory of
/// the receiver of what is expected to need a read (a table scan's
/// [`table_source::ReadInjectorFactory`], or the queue a late
/// materialization's materializer or a compaction sends row groups to), the
/// queue every worker's fetcher pushes the uncached row
/// groups to and takes them from, and, for a table scan with files whose
/// deleted positions are still to be read, what the fetcher reads them with.
pub struct RowGroupFetcherFactory<ReadsReceiverFactory> {
    read_medium: dispatch::io::ReadMedium,
    reads_ahead_of_cpu_work: bool,
    reads_receiver_factory: ReadsReceiverFactory,
    /// Shared by the workers that release non-key reads in request order.
    release_order: Option<std::sync::Arc<ReleaseOrder>>,
    populate_cache: bool,
    /// Regular scans can move a predicted hit to this queue after eviction.
    cache_misses: Option<dispatch::SharedWorkQueueChannelFactory<QueryRowGroupMetadata>>,
    deleted_positions: Option<DeletedPositionsReadsFactory>,
}

impl<ReadsReceiverFactory> RowGroupFetcherFactory<ReadsReceiverFactory> {
    pub fn new(
        read_medium: dispatch::io::ReadMedium,
        reads_ahead_of_cpu_work: bool,
        reads_receiver_factory: ReadsReceiverFactory,
        uncached_row_groups_channel: dispatch::SharedWorkQueueChannelFactory<QueryRowGroupMetadata>,
        deleted_positions: Option<DeletedPositionsReadsFactory>,
    ) -> Self {
        Self {
            read_medium,
            reads_ahead_of_cpu_work,
            reads_receiver_factory,
            release_order: None,
            populate_cache: true,
            cache_misses: Some(uncached_row_groups_channel),
            deleted_positions,
        }
    }

    /// Direct reads come exclusively from the receiver of reads, and none
    /// is of deleted positions.
    pub(crate) fn direct(
        read_medium: dispatch::io::ReadMedium,
        requests: ReadsReceiverFactory,
        release_order: Option<std::sync::Arc<ReleaseOrder>>,
    ) -> Self {
        Self {
            read_medium,
            reads_ahead_of_cpu_work: true,
            reads_receiver_factory: requests,
            release_order,
            populate_cache: false,
            cache_misses: None,
            deleted_positions: None,
        }
    }
}

impl<Input, ReadsReceiverFactory> dispatch::UnaryFactory<Input, crate::RowGroupBuffer>
    for RowGroupFetcherFactory<ReadsReceiverFactory>
where
    Input: Into<FetcherInput>,
    ReadsReceiverFactory: dispatch::RootChannelFactory<Input> + 'static,
{
    type Unary = RowGroupFetcher<ReadsReceiverFactory::Receiver>;

    /// Runs on the worker thread, where the receivers are built: a table
    /// scan's snapshots which node's queue is local to the worker.
    fn build_unary(self, context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        Built::new(RowGroupFetcher::new(
            self.read_medium,
            self.reads_ahead_of_cpu_work,
            // Built for the same operator, so what it skips is reported as
            // the fetcher's.
            dispatch::RootChannelFactory::build(self.reads_receiver_factory, context),
            self.populate_cache,
            self.cache_misses.map(dispatch::ChannelFactory::build),
            self.release_order,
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
mod release_order;
pub(crate) use release_order::ReleaseOrder;

mod table_source;
use crate::reading::deleted_positions::FetchedPositions;
pub(crate) use crate::reading::fetching::fetcher::FetchedPositionsQueues;
use crate::reading::fetching::fetcher::{DeletedPositionsReads, RowGroupFetcher};
use crate::types::metadata::QueryRowGroupMetadata;
use dispatch::OperatorBuildContext;
use dispatch::{Built, BuiltUnary};
use std::sync::Arc;
pub use table_source::{
    FetcherInput, FileAwaitingDeletes, FilesAwaitingDeletes, FilesAwaitingDeletesFactory,
    RowGroupInjectorFactory, create_scan_source,
};
pub(crate) use table_source::{has_files_awaiting_deletes, plain_scan_order};
