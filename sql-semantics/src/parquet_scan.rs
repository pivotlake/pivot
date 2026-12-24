//! The steps of pivot's scan of a Parquet table, for proved code to chain.
//!
//! Verus does not read this file. It has to do what `scan_steps` says.

use crate::chain::{Chain, ReturnsToWorker, StepFactory};
use crate::run_on_dispatch::DispatchStep;
use crate::scan_steps::{CutsReads, DecodeRange, Page};
use crate::step::SendsRows;
use dispatch::{
    DataFlowDispatcher, OperatorSpec, Projection, RECORD_BATCH_SIZE, RootUnaryOperatorFactory,
    UnaryFactory, shared_work_queue, stealable,
};
use parquet_engine::{
    DecoderFactory, DecompressedPage, DecompressorFactory, IndexerFactory, ParquetTable,
    RangeCutterFactory, RowGroupFetcherFactory, RowGroupInjectorFactory, WorkerAllocator,
};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

impl ReturnsToWorker for DecompressedPage {
    fn worker_id(&self) -> usize {
        self.worker_id
    }
}

impl Page for DecompressedPage {}

impl DecodeRange for parquet_engine::DecodeRange {}

/// The range cutter of pivot's scan.
pub type RangeCutter = DispatchStep<
    <RangeCutterFactory as UnaryFactory<DecompressedPage, parquet_engine::DecodeRange>>::Unary,
    CutsReads,
>;

/// The page decoder of pivot's scan.
pub type Decoder = DispatchStep<
    <DecoderFactory as UnaryFactory<parquet_engine::DecodeRange, arrow_array::RecordBatch>>::Unary,
    SendsRows<parquet_engine::DecodeRange>,
>;

/// Why proved code cannot scan a table.
#[derive(Debug, PartialEq, thiserror::Error)]
pub enum UnsupportedScan {
    /// The decoder gathers the rows left of several ranges into one batch, which can
    /// be of different reads.
    #[error("the table has deleted rows")]
    DeletedRows,
    /// Without a column there are no pages to read.
    #[error("the scan reads no columns")]
    NoColumns,
}

/// Reads `projection` of every row group of `table` once, up to its decompressed
/// pages. Any worker can read a row group.
pub fn read_pages(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    projection: Projection,
) -> Result<Chain<DecompressedPage>, UnsupportedScan> {
    let has_deleted_rows = |row_group: &Arc<_>| {
        let row_group: &parquet_engine::RowGroupMetadata = row_group;
        row_group.deleted_rows.is_some()
    };
    if table.row_groups().iter().any(has_deleted_rows) {
        return Err(UnsupportedScan::DeletedRows);
    }
    if projection.indices().is_empty() {
        return Err(UnsupportedScan::NoColumns);
    }
    let worker_count = dispatcher.worker_count();
    let topology = dispatcher.topology();
    // No filter and no order: both make the scan leave out row groups.
    let (cached_row_groups, uncached_row_groups, _) =
        RowGroupInjectorFactory::create_by_expected_need(
            table,
            projection,
            None,
            None,
            topology.node_count,
        );
    let workers_left = Arc::new(AtomicUsize::new(worker_count));
    let fetchers = shared_work_queue(worker_count)
        .into_iter()
        .map(|cache_misses| {
            RootUnaryOperatorFactory::new(
                RowGroupFetcherFactory::new(
                    table.get_read_medium(),
                    true, // reads_ahead_of_cpu_work
                    uncached_row_groups.clone(),
                    cache_misses,
                ),
                cached_row_groups.clone(),
                workers_left.clone(),
                dispatcher.plan_node_id(),
            )
        });
    let decompressors = (0..worker_count).map(|_| DecompressorFactory {
        use_page_cache: true,
    });
    let pages = OperatorSpec::new(dispatcher.clone(), fetchers)
        .chain(
            stealable(topology).into_iter().collect(),
            IndexerFactory::create_for_workers(worker_count),
        )
        .chain(
            stealable(topology).into_iter().collect(),
            decompressors.collect(),
        );
    Ok(Chain::from_spec(pages))
}

/// One range cutter per worker, for pages of [`read_pages`].
pub fn create_range_cutters(worker_count: usize) -> Vec<StepFactory<RangeCutter>> {
    let factories = (0..worker_count).map(|_| RangeCutterFactory {
        // Predicates make it leave out row groups.
        eq_predicates: Arc::default(),
        outstanding_row_groups: None,
        allocator: Arc::new(WorkerAllocator::new()),
    });
    factories.map(StepFactory::from_dispatch).collect()
}

/// One page decoder per worker, for the ranges of [`create_range_cutters`].
pub fn create_decoders(worker_count: usize) -> Vec<StepFactory<Decoder>> {
    let factories = (0..worker_count).map(|_| DecoderFactory {
        batch_size: RECORD_BATCH_SIZE,
        add_row_group_metadata: false,
        allocator: Arc::new(WorkerAllocator::new()),
    });
    factories.map(StepFactory::from_dispatch).collect()
}
