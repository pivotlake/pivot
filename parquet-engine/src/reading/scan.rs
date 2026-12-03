//! Builders that assemble the Parquet read pipeline into a dispatch dataflow.
//!
//! These were inherent methods on dispatch's `OperatorSpec` / `RecordBatchOperatorSpec`
//! before the Parquet pipeline moved into `catalog`; they're now free functions
//! built on dispatch's public operator toolkit (`OperatorSpec::chain`,
//! `RootUnaryOperatorFactory`, the channel factories). The stages are: row-group
//! injection + fetching (source) → index → decompress → decode.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use crate::RowGroupFilter;
use crate::reading::empty_projection_scan::{
    FetchedRowGroupRouterFactory, LiveRowEmitterFactory, awaits_deleted_positions,
    empty_projection_scan,
};
use crate::reading::fetching::{RowGroupReadsFactory, create_scan_source};
use crate::types::metadata::QueryRowGroupMetadata;
use arrow_array::RecordBatch;
use crossbeam_deque::Injector;
use dispatch::{
    DataFlowDispatcher, OperatorFactory, OperatorSpec, Projection, RECORD_BATCH_SIZE,
    RecordBatchOperatorSpec, RootUnaryOperatorFactory, UnaryOperatorFactory, return_to_worker_mpsc,
    shared_work_queue, stealable, stealable_fifo, to_single_worker_mpsc,
};

use crate::{
    CompressedPage, DecodeRange, DecoderFactory, DecompressedPage, DecompressorFactory,
    DeletedRowDelivery, IndexerFactory, MaterializerFactory, ParquetTable, RangeCutterFactory,
    RowGroupBuffer, RowGroupFetcherFactory, ScanEqualityPredicate, ScanOrder, WorkerAllocator,
};

/// Append the index → decompress → cut → decode stages onto a source of
/// [`RowGroupBuffer`]s, producing decoded `RecordBatch`es.
pub(crate) fn read_parquet<OF>(
    input: OperatorSpec<RowGroupBuffer, OF>,
    projection: Projection,
    batch_size: usize,
    add_row_group_metadata: bool,
    deleted_rows: DeletedRowDelivery,
    eq_predicates: Arc<Vec<ScanEqualityPredicate>>,
    outstanding_row_groups: Arc<AtomicUsize>,
) -> RecordBatchOperatorSpec
where
    OF: OperatorFactory<RowGroupBuffer> + Send + 'static,
{
    RecordBatchOperatorSpec::from_spec(decode_row_groups(
        input,
        projection,
        batch_size,
        add_row_group_metadata,
        deleted_rows,
        eq_predicates,
        outstanding_row_groups,
    ))
}

/// [`read_parquet`] as the stages themselves, for one more to be chained
/// after the decode.
fn decode_row_groups<OF>(
    input: OperatorSpec<RowGroupBuffer, OF>,
    projection: Projection,
    batch_size: usize,
    add_row_group_metadata: bool,
    deleted_rows: DeletedRowDelivery,
    eq_predicates: Arc<Vec<ScanEqualityPredicate>>,
    outstanding_row_groups: Arc<AtomicUsize>,
) -> OperatorSpec<RecordBatch, impl OperatorFactory<RecordBatch> + 'static>
where
    OF: OperatorFactory<RowGroupBuffer> + Send + 'static,
{
    let n = input.dispatcher().worker_count();
    let topology = input.dispatcher().topology();
    // Two allocators per worker: one for the dictionaries its range cutter
    // builds, which live as long as their row group, and one for the batches
    // its decoder emits, which usually die before the next one is built. Kept
    // apart, a dictionary never pins the buffer the batches cycle through, so
    // the decoder keeps rewriting the same cache-resident bytes.
    let dictionary_allocators: Vec<Arc<WorkerAllocator>> =
        (0..n).map(|_| Arc::new(WorkerAllocator::new())).collect();
    let batch_allocators: Vec<Arc<WorkerAllocator>> =
        (0..n).map(|_| Arc::new(WorkerAllocator::new())).collect();
    input
        .chain(
            stealable::<RowGroupBuffer>(topology).into_iter().collect(),
            (0..n).map(|_| IndexerFactory::new()).collect(),
        )
        .chain(
            stealable::<CompressedPage>(topology).into_iter().collect(),
            (0..n).map(|_| DecompressorFactory::new()).collect(),
        )
        .chain(
            return_to_worker_mpsc::<DecompressedPage>(n)
                .into_iter()
                .collect(),
            dictionary_allocators
                .into_iter()
                .map(|allocator| RangeCutterFactory {
                    projection: projection.clone(),
                    eq_predicates: eq_predicates.clone(),
                    outstanding_row_groups: outstanding_row_groups.clone(),
                    allocator,
                })
                .collect(),
        )
        // A worker takes its own row groups' ranges oldest first, so it
        // follows each row group as one stream; a peer with nothing to do
        // takes the oldest range waiting on another worker.
        .chain(
            stealable_fifo::<DecodeRange>(topology)
                .into_iter()
                .collect(),
            batch_allocators
                .into_iter()
                .map(|allocator| DecoderFactory {
                    batch_size,
                    add_row_group_metadata,
                    deleted_rows,
                    allocator,
                })
                .collect(),
        )
}

/// A [`RecordBatchOperatorSpec`] that scans a Parquet table.
pub fn table_input(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    projection: Projection,
    add_row_group_metadata: bool,
) -> RecordBatchOperatorSpec {
    table_input_with_filter_and_eq_predicates(
        dispatcher,
        table,
        projection,
        add_row_group_metadata,
        None,
        None,
        Arc::new(Vec::new()),
        DeletedRowDelivery::Dropped,
    )
}

/// Like [`table_input`] but with a dynamic [`RowGroupFilter`] consulted as each
/// row group is stolen (a Top-N above the scan pruning against a live predicate).
pub fn table_input_with_filter(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    projection: Projection,
    add_row_group_metadata: bool,
    filter: Option<RowGroupFilter>,
) -> RecordBatchOperatorSpec {
    table_input_with_filter_and_eq_predicates(
        dispatcher,
        table,
        projection,
        add_row_group_metadata,
        filter,
        None,
        Arc::new(Vec::new()),
        DeletedRowDelivery::Dropped,
    )
}

/// Like [`table_input`] but with both a dynamic [`RowGroupFilter`] and
/// pushed-down equality predicates (the decoder pruning row groups by
/// dictionary contents). Either can be inert (`None` / empty `Vec`).
/// `deleted_rows` says what the scan does with the rows a table format
/// deleted; a scan that emits no column drops them whatever it says.
#[allow(clippy::too_many_arguments)]
pub fn table_input_with_filter_and_eq_predicates(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    projection: Projection,
    add_row_group_metadata: bool,
    filter: Option<RowGroupFilter>,
    scan_order: Option<ScanOrder>,
    eq_predicates: Arc<Vec<ScanEqualityPredicate>>,
    deleted_rows: DeletedRowDelivery,
) -> RecordBatchOperatorSpec {
    // A projection with no data columns can't go through the column-driven page
    // pipeline (it would fetch nothing and emit no rows), so route it to a source
    // that emits each row group's rows straight from `num_rows` (no IO, no
    // decode), appending row-group/row-index metadata only when requested. Covers
    // a late-materialized plain `LIMIT` (metadata, for the downstream
    // `Materialize`) and any other zero-column scan (a row count). Such a scan
    // still goes through the fetcher when it has deleted positions to read
    // first. The fetcher reads them and hands each of the table's row groups
    // on with nothing else read, for its live rows to be emitted. A Parquet
    // file of deleted positions is decoded by the stages that decode any row
    // group, so those follow the fetcher here too: a router sends them the
    // file's row groups, and takes the table's past them to the emitter that
    // ends the chain.
    if projection.indices().is_empty() {
        if !awaits_deleted_positions(table, &filter, add_row_group_metadata) {
            return empty_projection_scan(dispatcher, table, filter, add_row_group_metadata);
        }
        let n = dispatcher.worker_count();
        let topology = dispatcher.topology();
        let outstanding_row_groups = Arc::new(AtomicUsize::new(0));
        let fetched = fetch_row_groups(
            dispatcher,
            table,
            projection.clone(),
            filter,
            None,
            outstanding_row_groups.clone(),
        );
        // What each worker's router hands its emitter.
        let row_groups_to_emit: Vec<Arc<Injector<QueryRowGroupMetadata>>> =
            (0..n).map(|_| Arc::default()).collect();
        let routed = fetched.chain(
            stealable::<RowGroupBuffer>(topology).into_iter().collect(),
            row_groups_to_emit
                .iter()
                .map(|row_groups_to_emit| FetchedRowGroupRouterFactory {
                    row_groups_to_emit: row_groups_to_emit.clone(),
                })
                .collect(),
        );
        let decoded = decode_row_groups(
            routed,
            projection,
            RECORD_BATCH_SIZE,
            false,
            DeletedRowDelivery::Dropped,
            Arc::new(Vec::new()),
            outstanding_row_groups,
        );
        return RecordBatchOperatorSpec::from_spec(
            decoded.chain(
                stealable::<RecordBatch>(topology).into_iter().collect(),
                row_groups_to_emit
                    .into_iter()
                    .map(|row_groups_to_emit| LiveRowEmitterFactory {
                        row_groups_to_emit,
                        add_row_group_metadata,
                    })
                    .collect(),
            ),
        );
    }
    // Counts the row groups the whole scan has claimed but not yet cut into
    // decode ranges. The injector increments it on claim, the range cutters
    // decrement it, and a Top-N scan throttles its claims against it while
    // its boundary converges (see `RowGroupInjector`).
    let outstanding_row_groups = Arc::new(AtomicUsize::new(0));
    let input = fetch_row_groups(
        dispatcher,
        table,
        projection.clone(),
        filter,
        scan_order,
        outstanding_row_groups.clone(),
    );
    read_parquet(
        input,
        projection,
        RECORD_BATCH_SIZE,
        add_row_group_metadata,
        deleted_rows,
        eq_predicates,
        outstanding_row_groups,
    )
}

/// The source of a scan of `table`: each worker claims row groups and reads
/// the `projection` of them, and before that the positions deleted from a
/// file when they are still to be read, emitting each row group once its
/// reads are back.
fn fetch_row_groups(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    projection: Projection,
    filter: Option<RowGroupFilter>,
    scan_order: Option<ScanOrder>,
    outstanding_row_groups: Arc<AtomicUsize>,
) -> OperatorSpec<RowGroupBuffer, impl OperatorFactory<RowGroupBuffer> + 'static> {
    let n = dispatcher.worker_count();
    // A Top-N scan asks for no read ahead of its CPU work: a row group asked
    // for early is judged against a boundary that has not tightened yet.
    let reads_ahead_of_cpu_work = scan_order.is_none();
    let (in_memory_injector, read_injector, files_awaiting_deletes) = create_scan_source(
        table,
        projection.clone(),
        filter,
        scan_order,
        outstanding_row_groups,
        dispatcher.topology().node_count,
        dispatcher.page_caches(),
    );
    let siblings = Arc::new(AtomicUsize::new(n));
    let shared_projection = Arc::new(projection);
    let read_medium = table.get_read_medium();
    let factories: Vec<_> = shared_work_queue::<QueryRowGroupMetadata>(n)
        .into_iter()
        .map(|uncached_row_groups_channel| {
            RootUnaryOperatorFactory::new(
                RowGroupFetcherFactory::new(
                    shared_projection.clone(),
                    read_medium,
                    reads_ahead_of_cpu_work,
                    read_injector.clone(),
                    uncached_row_groups_channel,
                    Some(files_awaiting_deletes.clone()),
                ),
                in_memory_injector.clone(),
                siblings.clone(),
                dispatcher.plan_node_id(),
            )
        })
        .collect();
    OperatorSpec::new(dispatcher.clone(), factories)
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
    let shared_projection = Arc::new(projection.clone());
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
                        MaterializerFactory::new(table.clone(), io_row_groups_channel.clone()),
                        rb_ch,
                        siblings_materializer.clone(),
                        dispatcher.plan_node_id(),
                    ),
                    RowGroupFetcherFactory::new(
                        shared_projection.clone(),
                        read_medium,
                        true,
                        RowGroupReadsFactory(io_row_groups_channel),
                        uncached_row_groups_channel,
                        None,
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
        projection,
        RECORD_BATCH_SIZE,
        false,
        DeletedRowDelivery::Dropped,
        Arc::new(Vec::new()),
        // The materializer path claims by explicit row-group requests, not the
        // injector, so this count is never consulted.
        Arc::new(AtomicUsize::new(0)),
    )
}
