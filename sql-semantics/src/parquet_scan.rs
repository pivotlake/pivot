//! The steps of pivot's scan of a Parquet table, for proved code to chain.
//!
//! Verus does not read this file. It has to do what `scan_steps` says.

use crate::chain::{Chain, ReturnsToWorker, StepFactory};
use crate::request_injector::RequestInjector;
use crate::run_on_dispatch::DispatchStep;
use crate::scan_steps::{CutsReads, DecodeRange, Page};
use crate::step::SendsRows;
use dispatch::{
    DataFlowDispatcher, OperatorSpec, RECORD_BATCH_SIZE, RootUnaryOperatorFactory, UnaryFactory,
    shared_work_queue, stealable,
};
use parquet_engine::{
    DecoderFactory, DecompressedPage, DecompressorFactory, IndexerFactory, RangeCutterFactory,
    RowGroupFetcherFactory, WorkerAllocator,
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
}

/// Reads what `requests` asks for, up to its decompressed pages. A worker is done
/// once it handled all rows it read and no first request is left.
pub fn read_pages(
    dispatcher: &DataFlowDispatcher,
    requests: &RequestInjector,
) -> Chain<DecompressedPage> {
    let worker_count = dispatcher.worker_count();
    let topology = dispatcher.topology();
    let workers_left = Arc::new(AtomicUsize::new(worker_count));
    let fetchers =
        shared_work_queue(worker_count)
            .into_iter()
            .enumerate()
            .map(|(worker, cache_misses)| {
                RootUnaryOperatorFactory::new(
                    RowGroupFetcherFactory::new(
                        requests.table().get_read_medium(),
                        true, // reads_ahead_of_cpu_work
                        requests.create_receiver(worker),
                        // Stays empty: only what comes in over the channel below can go
                        // there, and with it to another worker.
                        cache_misses,
                    ),
                    (),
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
    Chain::from_spec(pages)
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
