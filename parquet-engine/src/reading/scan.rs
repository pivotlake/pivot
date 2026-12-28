//! Builders that assemble the Parquet read pipeline into a dispatch dataflow.
//!
//! These were inherent methods on dispatch's `OperatorSpec` / `RecordBatchOperatorSpec`
//! before the Parquet pipeline moved into `catalog`; they're now free functions
//! built on dispatch's public operator toolkit (`OperatorSpec::chain`,
//! `RootUnaryOperatorFactory`, the channel factories). The stages are: row-group
//! injection + fetching (source) → index → decompress → decode.

use std::marker::PhantomData;
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;

use crate::RowGroupFilter;
use crate::reading::empty_projection_scan::empty_projection_scan;
use crate::reading::fetching_filter::WorkerFilter;
use crate::types::metadata::QueryRowGroupMetadata;
use arrow_array::RecordBatch;
use dispatch::{
    ChannelFactory, DataFlowDispatcher, MpscReceiver, MpscSender, OperatorFactory, OperatorSpec,
    Projection, RECORD_BATCH_SIZE, RecordBatchOperatorSpec, RootUnaryOperatorFactory,
    SingleWorkerUnaryFactory, UnaryOperatorFactory, mpsc_channel, return_to_worker_mpsc,
    shared_work_queue, shared_work_queue_waking_io_waiters, stealable, stealable_fifo,
    to_single_worker_mpsc,
};

/// Non-stealable per-worker channel so a staged filtered scan keeps
/// `RangeCutter -> Decoder -> FetchingFilter` on the claiming worker.
struct LocalChannelFactory<T>(PhantomData<fn() -> T>);

impl<T: Send + 'static> LocalChannelFactory<T> {
    fn for_workers(workers: usize) -> Vec<Self> {
        (0..workers).map(|_| Self(PhantomData)).collect()
    }
}

impl<T: Send + 'static> ChannelFactory<T> for LocalChannelFactory<T> {
    type Sender = MpscSender<T>;
    type Receiver = MpscReceiver<T>;

    fn build(self) -> (Self::Sender, Self::Receiver) {
        mpsc_channel()
    }
}

use crate::{
    CompressedPage, DecodeRange, DecoderFactory, DecompressedPage, DecompressorFactory,
    IndexerFactory, MaterializerFactory, ParquetTable, RangeCutterFactory, RowGroupBuffer,
    RowGroupFetcherFactory, RowGroupInjectorFactory, ScanEqualityPredicate, ScanOrder,
    WorkerAllocator,
};

/// Builds a scan from requests that specify the columns and rows to read
/// from each input row group. Reuse resident pages and compressed bytes,
/// reading gaps directly without filling either cache. Each decoded row
/// carries its input row group and position.
///
/// Non-key reads prefer earlier requests so the coordinator can assemble
/// output groups sooner. Parallel workers can still finish out of order.
pub(crate) fn compaction_scan(
    dispatcher: &DataFlowDispatcher,
    table: &ParquetTable,
    requests: dispatch::ChannelSourceFactory<QueryRowGroupMetadata>,
    non_key_coordinator: Option<usize>,
) -> RecordBatchOperatorSpec {
    let workers = dispatcher.worker_count();
    let siblings_left = Arc::new(AtomicUsize::new(workers));
    let prefer_request_order = non_key_coordinator.is_some();
    let release_order =
        prefer_request_order.then(|| Arc::new(super::fetching::ReleaseOrder::default()));
    let fetchers = (0..workers).map(|worker| {
        // I/O completions run before the coordinator, and decompressed pages
        // return to the worker that claimed the read. Leave both to its peers.
        let fetcher = if workers > 1 && non_key_coordinator == Some(worker) {
            SingleWorkerUnaryFactory::Idle
        } else {
            SingleWorkerUnaryFactory::Operator(RowGroupFetcherFactory::direct(
                table.get_read_medium(),
                requests.clone(),
                release_order.clone(),
            ))
        };
        RootUnaryOperatorFactory::new(
            fetcher,
            (), // Direct scans only receive I/O requests.
            siblings_left.clone(),
            dispatcher.plan_node_id(),
        )
    });
    let buffers = OperatorSpec::new(dispatcher.clone(), fetchers);
    read_parquet(
        buffers,
        false, // populate_page_cache
        prefer_request_order,
        true, // add_row_group_metadata
        Arc::new(Vec::new()),
        None,
        None,
    )
}

/// Append the index → decompress → cut → decode stages onto a source of
/// [`RowGroupBuffer`]s, producing decoded `RecordBatch`es.
fn read_parquet<OF>(
    input: OperatorSpec<RowGroupBuffer, OF>,
    populate_page_cache: bool,
    prefer_request_order: bool,
    add_row_group_metadata: bool,
    eq_predicates: Arc<Vec<ScanEqualityPredicate>>,
    outstanding_row_groups: Option<Arc<AtomicUsize>>,
    staged_filter: Option<Vec<WorkerFilter>>,
) -> RecordBatchOperatorSpec
where
    OF: OperatorFactory<RowGroupBuffer> + Send + 'static,
{
    let workers = input.dispatcher().worker_count();
    // Match the indexer's page order to the queues. Shared FIFO queues
    // preserve the fetcher's priority, while local queues pop newest first.
    // A scan in request order reads far ahead, so its idle workers wait for
    // their reads and have to be woken for a row group or a page.
    if prefer_request_order {
        let pages = input.chain(
            shared_work_queue_waking_io_waiters(workers)
                .into_iter()
                .collect(),
            super::indexer::FifoIndexerFactory::create_for_workers(workers),
        );
        decode_pages(
            pages,
            shared_work_queue_waking_io_waiters(workers)
                .into_iter()
                .collect(),
            populate_page_cache,
            add_row_group_metadata,
            eq_predicates,
            outstanding_row_groups,
            staged_filter,
        )
    } else {
        let topology = input.dispatcher().topology();
        let pages = input.chain(
            stealable(topology).into_iter().collect(),
            IndexerFactory::create_for_workers(workers),
        );
        decode_pages(
            pages,
            stealable(topology).into_iter().collect(),
            populate_page_cache,
            add_row_group_metadata,
            eq_predicates,
            outstanding_row_groups,
            staged_filter,
        )
    }
}

/// Decompress each page and return it to the worker that claimed the read
/// so that worker can assemble decode ranges for the entire row group.
fn decode_pages(
    pages: OperatorSpec<CompressedPage, impl OperatorFactory<CompressedPage> + 'static>,
    page_channels: Vec<impl dispatch::ChannelFactory<CompressedPage> + 'static>,
    populate_page_cache: bool,
    add_row_group_metadata: bool,
    eq_predicates: Arc<Vec<ScanEqualityPredicate>>,
    outstanding_row_groups: Option<Arc<AtomicUsize>>,
    staged_filter: Option<Vec<WorkerFilter>>,
) -> RecordBatchOperatorSpec {
    let n = pages.dispatcher().worker_count();
    let topology = pages.dispatcher().topology();
    let decompressed = pages.chain(
        page_channels,
        (0..n)
            .map(|_| DecompressorFactory {
                use_page_cache: populate_page_cache,
            })
            .collect(),
    );
    // Two allocators per worker: one for the dictionaries its range cutter
    // builds, which live as long as their row group, and one for the batches
    // its decoder emits, which usually die before the next one is built. Kept
    // apart, a dictionary never pins the buffer the batches cycle through, so
    // the decoder keeps rewriting the same cache-resident bytes.
    let dictionary_allocators: Vec<Arc<WorkerAllocator>> =
        (0..n).map(|_| Arc::new(WorkerAllocator::new())).collect();
    let batch_allocators: Vec<Arc<WorkerAllocator>> =
        (0..n).map(|_| Arc::new(WorkerAllocator::new())).collect();
    let ranges = decompressed.chain(
        return_to_worker_mpsc::<DecompressedPage>(n)
            .into_iter()
            .collect(),
        dictionary_allocators
            .into_iter()
            .enumerate()
            .map(|(w, allocator)| RangeCutterFactory {
                eq_predicates: eq_predicates.clone(),
                outstanding_row_groups: outstanding_row_groups.clone(),
                staged_filter: staged_filter.as_ref().map(|states| states[w].clone()),
                allocator,
            })
            .collect(),
    );
    let decoders: Vec<_> = batch_allocators
        .into_iter()
        .map(|allocator| DecoderFactory {
            batch_size: RECORD_BATCH_SIZE,
            add_row_group_metadata,
            allocator,
        })
        .collect();
    // Staged filtered scans keep DecodeRange -> Decoder -> FetchingFilter on
    // the claiming worker so each worker's `WorkerFilter` mutex is never
    // contended.
    if let Some(worker_filters) = staged_filter {
        let filtered = ranges
            .chain(LocalChannelFactory::<DecodeRange>::for_workers(n), decoders)
            .chain(
                LocalChannelFactory::<RecordBatch>::for_workers(n),
                worker_filters,
            );
        return RecordBatchOperatorSpec::from_spec(filtered);
    }
    // A worker takes its own row groups' ranges oldest first, so it
    // follows each row group as one stream; a peer with nothing to do
    // takes the oldest range waiting on another worker.
    let decoded = ranges.chain(
        stealable_fifo::<DecodeRange>(topology)
            .into_iter()
            .collect(),
        decoders,
    );
    RecordBatchOperatorSpec::from_spec(decoded)
}

/// Build a Parquet scan, applying `row_filter` either via staged column
/// reads ([`FetchingFilter`]) when selective staging can skip columns, or as
/// a standard filter above the scan otherwise.
#[allow(clippy::too_many_arguments)]
pub fn table_input(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    projection: Projection,
    add_row_group_metadata: bool,
    row_group_filter: Option<RowGroupFilter>,
    scan_order: Option<ScanOrder>,
    eq_predicates: Arc<Vec<ScanEqualityPredicate>>,
    row_filter: Option<&planner::operator::Filter>,
) -> Result<RecordBatchOperatorSpec, planner::compile::Error> {
    let n = dispatcher.worker_count();
    if projection.indices().is_empty() {
        let spec = empty_projection_scan(dispatcher, table, row_group_filter, add_row_group_metadata);
        return match row_filter {
            Some(f) => f.compile(spec),
            None => Ok(spec),
        };
    }

    let shared_projection = Arc::new(projection);
    let staged_filter = match row_filter {
        Some(f) => WorkerFilter::try_new_for_workers(
            table.clone(),
            shared_projection.clone(),
            &f.conditions,
            add_row_group_metadata,
            n,
        )?,
        None => None,
    };

    // Give each worker its own 1-worker cache-miss queue during a staged scan:
    // if an in-memory-predicted row group misses the cache, it must stay on the
    // claiming worker because that worker's `WorkerFilter` owns its stage.
    let cache_miss_channels: Vec<_> = if staged_filter.is_some() {
        (0..n)
            .map(|_| {
                shared_work_queue::<QueryRowGroupMetadata>(1)
                    .into_iter()
                    .next()
                    .unwrap()
            })
            .collect()
    } else {
        shared_work_queue::<QueryRowGroupMetadata>(n)
            .into_iter()
            .collect()
    };

    // A Top-N scan asks for no read ahead of its CPU work: a row group asked
    // for early is judged against a boundary that has not tightened yet.
    let reads_ahead_of_cpu_work = scan_order.is_none();
    let (in_memory_injector, io_row_groups_injector, outstanding_row_groups) =
        RowGroupInjectorFactory::create_by_expected_need(
            table,
            shared_projection,
            row_group_filter,
            scan_order,
            dispatcher.topology().node_count,
        );
    let siblings = Arc::new(AtomicUsize::new(n));
    let read_medium = table.get_read_medium();
    let factories: Vec<_> = cache_miss_channels
        .into_iter()
        .enumerate()
        .map(|(worker, uncached_row_groups_channel)| {
            let (in_memory, io_injector) = match &staged_filter {
                Some(states) => (
                    in_memory_injector
                        .clone()
                        .for_filtered_worker(states[worker].clone()),
                    io_row_groups_injector
                        .clone()
                        .for_filtered_worker(states[worker].clone()),
                ),
                None => (in_memory_injector.clone(), io_row_groups_injector.clone()),
            };
            RootUnaryOperatorFactory::new(
                RowGroupFetcherFactory::new(
                    read_medium,
                    reads_ahead_of_cpu_work,
                    io_injector,
                    uncached_row_groups_channel,
                ),
                in_memory,
                siblings.clone(),
                dispatcher.plan_node_id(),
            )
        })
        .collect();
    let input = OperatorSpec::new(dispatcher.clone(), factories);
    let has_staged = staged_filter.is_some();
    let spec = read_parquet(
        input,
        true,  // populate_page_cache
        false, // prefer_request_order
        add_row_group_metadata || has_staged,
        eq_predicates,
        outstanding_row_groups,
        staged_filter,
    );
    match row_filter {
        Some(f) if !has_staged => f.compile(spec),
        _ => Ok(spec),
    }
}

/// Late materialization: take an existing `RecordBatch` spec (whose rows carry
/// row-group metadata), fetch `projection` for the surviving rows, and decode.
/// Chains a materializer + fetcher onto each worker's factory, then re-enters
/// the read pipeline.
pub fn materialize(
    spec: RecordBatchOperatorSpec,
    table: Arc<ParquetTable>,
    projection: Projection,
) -> RecordBatchOperatorSpec {
    let (dispatcher, mut heads) = spec.into_parts();
    let n = dispatcher.worker_count();
    let siblings_materializer = Arc::new(AtomicUsize::new(n));
    let siblings_fetcher = Arc::new(AtomicUsize::new(n));

    // Every surviving-row batch funnels to ONE worker's materializer, so each
    // row group is emitted exactly once, holding all of its surviving rows.
    // The range cutter relies on that: it tracks row groups by index and
    // drops pages of a group it already cut, so a second emission of the same
    // group would silently lose its rows. The funneled stage only merges tiny
    // index lists; the fetch and decode stay spread over every worker through
    // the stealable row-group channel. Successive
    // materializes take turns hosting the merge, so concurrent queries do not
    // all pin one worker.
    let host = dispatcher.next_worker();
    let read_medium = table.get_read_medium();
    let shared_projection = Arc::new(projection);
    let factories: Vec<_> = to_single_worker_mpsc::<RecordBatch>(n, host)
        .into_iter()
        .zip(stealable::<QueryRowGroupMetadata>(dispatcher.topology()))
        // The row groups the materializer expects to need a read go to one
        // queue every worker's fetcher takes from.
        .zip(shared_work_queue::<QueryRowGroupMetadata>(n))
        // The row groups a fetcher expected to be in memory and found to need a
        // read go to another queue every worker's fetcher takes from.
        .zip(shared_work_queue::<QueryRowGroupMetadata>(n))
        .map(
            |(((rb_ch, rq_ch), io_row_groups_channel), uncached_row_groups_channel)| {
                UnaryOperatorFactory::new(
                    UnaryOperatorFactory::new(
                        heads.pop_front().unwrap(),
                        MaterializerFactory::new(
                            table.clone(),
                            shared_projection.clone(),
                            io_row_groups_channel.clone(),
                        ),
                        rb_ch,
                        siblings_materializer.clone(),
                        dispatcher.plan_node_id(),
                    ),
                    RowGroupFetcherFactory::new(
                        read_medium,
                        true,
                        io_row_groups_channel,
                        uncached_row_groups_channel,
                    ),
                    rq_ch,
                    siblings_fetcher.clone(),
                    dispatcher.plan_node_id(),
                )
            },
        )
        .collect();
    let input = OperatorSpec::new(dispatcher, factories);
    read_parquet(
        input,
        true,  // populate_page_cache
        false, // prefer_request_order
        false, // add_row_group_metadata
        Arc::new(Vec::new()),
        None,
        None,
    )
}
