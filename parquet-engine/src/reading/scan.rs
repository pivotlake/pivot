//! Builders that assemble the Parquet read pipeline into a dispatch dataflow.
//!
//! These were inherent methods on dispatch's `OperatorSpec` / `RecordBatchOperatorSpec`
//! before the Parquet pipeline moved into `catalog`; they're now free functions
//! built on dispatch's public operator toolkit (`OperatorSpec::chain`,
//! `RootUnaryOperatorFactory`, the channel factories). The stages are: row-group
//! injection + fetching (source) → index → decompress → decode. A scan with
//! files whose deleted positions are still to be read also has the stages
//! that gather them from what the fetcher read (see
//! [`crate::reading::deleted_positions`]), standing after the fetcher and
//! beside the path its row groups take.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use crate::RowGroupFilter;
use crate::reading::deleted_positions::{
    DecodingRowGroups, FetchedPositions, FetchedPositionsDecoderFactory, PositionsFileDecoding,
    PositionsRangeDecoderFactory, count_positions_file_columns,
};
use crate::reading::empty_projection_scan::{
    LiveRowEmitterFactory, count_rows_to_emit, empty_projection_scan,
};
use crate::reading::fetching::{
    DeletedPositionsReadsFactory, FetchedPositionsQueues, FilesAwaitingDeletes,
    RowGroupReadsFactory, create_scan_source,
};
use crate::types::metadata::QueryRowGroupMetadata;
use arrow_array::RecordBatch;
use dispatch::{
    ConvergingUnaryOperatorFactory, DataFlowDispatcher, OperatorFactory, OperatorSpec, Projection,
    RECORD_BATCH_SIZE, RecordBatchOperatorSpec, RootUnaryOperatorFactory,
    SharedWorkQueueChannelFactory, UnaryFactory, UnaryOperatorFactory, return_to_worker_mpsc,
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
    let indexed = input.chain(
        stealable::<RowGroupBuffer>(topology).into_iter().collect(),
        (0..n).map(|_| IndexerFactory::new()).collect(),
    );
    decode_indexed_row_groups(
        indexed,
        projection,
        batch_size,
        add_row_group_metadata,
        deleted_rows,
        eq_predicates,
        outstanding_row_groups,
    )
}

/// The decompress → cut → decode stages, appended onto the stage that
/// splits each row group into its compressed pages.
fn decode_indexed_row_groups<OF>(
    indexed: OperatorSpec<CompressedPage, OF>,
    projection: Projection,
    batch_size: usize,
    add_row_group_metadata: bool,
    deleted_rows: DeletedRowDelivery,
    eq_predicates: Arc<Vec<ScanEqualityPredicate>>,
    outstanding_row_groups: Arc<AtomicUsize>,
) -> OperatorSpec<RecordBatch, impl OperatorFactory<RecordBatch> + 'static>
where
    OF: OperatorFactory<CompressedPage> + Send + 'static,
{
    let n = indexed.dispatcher().worker_count();
    let topology = indexed.dispatcher().topology();
    let ranges = cut_indexed_row_groups(indexed, projection, eq_predicates, outstanding_row_groups);
    // A worker takes its own row groups' ranges oldest first, so it
    // follows each row group as one stream; a peer with nothing to do
    // takes the oldest range waiting on another worker.
    ranges.chain(
        stealable_fifo::<DecodeRange>(topology)
            .into_iter()
            .collect(),
        (0..n)
            .map(|_| DecoderFactory {
                batch_size,
                add_row_group_metadata,
                deleted_rows,
                allocator: Arc::new(WorkerAllocator::new()),
            })
            .collect(),
    )
}

/// The decompress → cut stages, appended onto the stage that splits each row
/// group into its compressed pages: the ranges each row group is decoded by.
///
/// A worker's cutter builds its dictionaries, which live as long as their
/// row group, out of an allocator of its own, apart from the one the stage
/// decoding the ranges builds its batches out of, which usually die before
/// the next one is built. Kept apart, a dictionary never pins the buffer the
/// batches cycle through, so the decoder keeps rewriting the same
/// cache-resident bytes.
fn cut_indexed_row_groups<OF>(
    indexed: OperatorSpec<CompressedPage, OF>,
    projection: Projection,
    eq_predicates: Arc<Vec<ScanEqualityPredicate>>,
    outstanding_row_groups: Arc<AtomicUsize>,
) -> OperatorSpec<DecodeRange, impl OperatorFactory<DecodeRange> + 'static>
where
    OF: OperatorFactory<CompressedPage> + Send + 'static,
{
    let n = indexed.dispatcher().worker_count();
    let topology = indexed.dispatcher().topology();
    indexed
        .chain(
            stealable::<CompressedPage>(topology).into_iter().collect(),
            (0..n).map(|_| DecompressorFactory::new()).collect(),
        )
        .chain(
            return_to_worker_mpsc::<DecompressedPage>(n)
                .into_iter()
                .collect(),
            (0..n)
                .map(|_| RangeCutterFactory {
                    projection: projection.clone(),
                    eq_predicates: eq_predicates.clone(),
                    outstanding_row_groups: outstanding_row_groups.clone(),
                    allocator: Arc::new(WorkerAllocator::new()),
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
    // first: the fetcher reads them, or finds the rows they delete in the
    // cache of deleted rows, and hands each of the table's row groups on with
    // nothing else read, for its live rows to be emitted.
    if projection.indices().is_empty() {
        let rows_to_emit = count_rows_to_emit(dispatcher, table, &filter, add_row_group_metadata);
        if let Some(live_rows) = rows_to_emit {
            return empty_projection_scan(
                dispatcher,
                table,
                filter,
                add_row_group_metadata,
                live_rows,
            );
        }
        let outstanding_row_groups = Arc::new(AtomicUsize::new(0));
        let fetched = fetch_row_groups(
            dispatcher,
            table,
            projection,
            filter,
            None,
            outstanding_row_groups,
        );
        let emitters = (0..dispatcher.worker_count())
            .map(|_| LiveRowEmitterFactory {
                add_row_group_metadata,
            })
            .collect();
        return RecordBatchOperatorSpec::from_spec(take_row_groups(dispatcher, fetched, emitters));
    }
    // Counts the row groups the whole scan has claimed but not yet cut into
    // decode ranges. The injector increments it on claim, the range cutters
    // decrement it, and a Top-N scan throttles its claims against it while
    // its boundary converges (see `RowGroupInjector`).
    let outstanding_row_groups = Arc::new(AtomicUsize::new(0));
    let fetched = fetch_row_groups(
        dispatcher,
        table,
        projection.clone(),
        filter,
        scan_order,
        outstanding_row_groups.clone(),
    );
    let indexers = (0..dispatcher.worker_count())
        .map(|_| IndexerFactory::new())
        .collect();
    RecordBatchOperatorSpec::from_spec(decode_indexed_row_groups(
        take_row_groups(dispatcher, fetched, indexers),
        projection,
        RECORD_BATCH_SIZE,
        add_row_group_metadata,
        deleted_rows,
        eq_predicates,
        outstanding_row_groups,
    ))
}

/// What sends row groups to one worker's stage that takes a scan's (see
/// [`take_row_groups`]): the worker's fetcher, then, in a scan with files
/// whose deleted positions are still to be read, the last of its stages that
/// gather them.
type RowGroupInputs = Vec<Box<dyn OperatorFactory<RowGroupBuffer>>>;

/// The stage that takes the row groups a scan's fetchers send on: one
/// operator per worker, the `i`th reading from `inputs[i]` and transforming
/// with `takers[i]`.
///
/// A worker with its fetcher alone reads it as any stage reads the one
/// before it. One that also has stages gathering deleted positions takes
/// them as a second input, which sends no row group: converging there puts
/// them after the fetcher in the order the worker looks for work, the last
/// input first, so a read of positions the fetcher handed on is decoded
/// before the fetcher is asked for anything else.
fn take_row_groups<O, UF>(
    dispatcher: &DataFlowDispatcher,
    inputs: Vec<RowGroupInputs>,
    takers: Vec<UF>,
) -> OperatorSpec<O, Box<dyn OperatorFactory<O>>>
where
    O: Send + 'static,
    UF: UnaryFactory<RowGroupBuffer, O>,
{
    let siblings = Arc::new(AtomicUsize::new(inputs.len()));
    let plan_node_id = dispatcher.plan_node_id();
    let factories = inputs
        .into_iter()
        .zip(takers)
        .zip(stealable::<RowGroupBuffer>(dispatcher.topology()))
        .map(|((mut inputs, taker), channel)| {
            if inputs.len() > 1 {
                return Box::new(ConvergingUnaryOperatorFactory::new(
                    inputs,
                    taker,
                    channel,
                    siblings.clone(),
                    plan_node_id,
                )) as Box<dyn OperatorFactory<O>>;
            }
            let fetcher = inputs
                .pop()
                .expect("a scan's row groups come from a fetcher");
            Box::new(UnaryOperatorFactory::new(
                fetcher,
                taker,
                channel,
                siblings.clone(),
                plan_node_id,
            ))
        });
    OperatorSpec::new(dispatcher.clone(), factories)
}

/// The source of a scan of `table`: each worker claims row groups and reads
/// the `projection` of them, emitting each row group once its reads are
/// back. Before a file's row groups it reads the positions deleted from the
/// file when they are still to be read, and a scan with such files comes
/// with the stages that gather them (see [`gather_deleted_positions`]).
fn fetch_row_groups(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    projection: Projection,
    filter: Option<RowGroupFilter>,
    scan_order: Option<ScanOrder>,
    outstanding_row_groups: Arc<AtomicUsize>,
) -> Vec<RowGroupInputs> {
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
    // A scan with files whose deleted positions are still to be read has
    // the queue every worker's fetcher hands its reads of them on through,
    // for any worker to decode, and the stages that gather them.
    let (fetched_positions, gatherers) = if files_awaiting_deletes.has_unreleased_files() {
        let fetched_positions: Vec<_> = shared_work_queue(n).into_iter().collect();
        let gatherers = gather_deleted_positions(
            dispatcher,
            table,
            &files_awaiting_deletes,
            fetched_positions.clone(),
        );
        (fetched_positions, gatherers)
    } else {
        (Vec::new(), Vec::new())
    };
    let (mut fetched_positions, mut gatherers) =
        (fetched_positions.into_iter(), gatherers.into_iter());
    let waiting_positions = Arc::new(FetchedPositionsQueues::new(
        dispatcher.topology().node_count,
    ));
    let siblings = Arc::new(AtomicUsize::new(n));
    let shared_projection = Arc::new(projection);
    let read_medium = table.get_read_medium();
    shared_work_queue::<QueryRowGroupMetadata>(n)
        .into_iter()
        .map(|uncached_row_groups_channel| {
            let fetched_channel = fetched_positions.next();
            let fetcher = RootUnaryOperatorFactory::new(
                RowGroupFetcherFactory::new(
                    shared_projection.clone(),
                    read_medium,
                    reads_ahead_of_cpu_work,
                    read_injector.clone(),
                    uncached_row_groups_channel,
                    fetched_channel.map(|fetched_channel| DeletedPositionsReadsFactory {
                        files: files_awaiting_deletes.clone(),
                        waiting_positions: waiting_positions.clone(),
                        fetched_channel,
                    }),
                ),
                in_memory_injector.clone(),
                siblings.clone(),
                dispatcher.plan_node_id(),
            );
            let mut inputs: RowGroupInputs = vec![Box::new(fetcher)];
            inputs.extend(gatherers.next());
            inputs
        })
        .collect()
}

/// The stages that gather the deleted positions the fetchers of a scan of
/// `table` read of `files`, as each worker's last of them: every worker
/// decodes what any worker's fetcher hands on through `fetched_positions`
/// (see [`crate::reading::deleted_positions`]). A scan none of whose files
/// has its positions in Parquet files has the one stage that decodes blobs.
fn gather_deleted_positions(
    dispatcher: &DataFlowDispatcher,
    table: &ParquetTable,
    files: &FilesAwaitingDeletes,
    fetched_positions: Vec<SharedWorkQueueChannelFactory<FetchedPositions>>,
) -> Vec<Box<dyn OperatorFactory<RowGroupBuffer>>> {
    let n = dispatcher.worker_count();
    let file_column_count = count_positions_file_columns(table);
    let decoding_row_groups = Arc::new(DecodingRowGroups::default());
    let siblings = Arc::new(AtomicUsize::new(n));
    let decoders = fetched_positions.into_iter().map(|fetched_positions| {
        RootUnaryOperatorFactory::new(
            FetchedPositionsDecoderFactory {
                files: files.clone(),
                file_decoding: file_column_count.map(|column_count| PositionsFileDecoding {
                    file_projection: Projection::all(column_count),
                    row_groups: decoding_row_groups.clone(),
                }),
            },
            fetched_positions,
            siblings.clone(),
            dispatcher.plan_node_id(),
        )
    });
    let decoded = OperatorSpec::new(dispatcher.clone(), decoders);
    let Some(file_column_count) = file_column_count else {
        let decoders = decoded.factories().into_iter();
        return decoders
            .map(|decoder| Box::new(decoder) as Box<dyn OperatorFactory<RowGroupBuffer>>)
            .collect();
    };
    let topology = dispatcher.topology();
    let indexed = decoded.chain(
        stealable::<RowGroupBuffer>(topology).into_iter().collect(),
        (0..n).map(|_| IndexerFactory::new()).collect(),
    );
    let ranges = cut_indexed_row_groups(
        indexed,
        Projection::all(file_column_count),
        Arc::new(Vec::new()),
        // No scan throttles its claims against the row groups of these
        // files, so this count is never consulted.
        Arc::new(AtomicUsize::new(0)),
    );
    let gathered = ranges.chain(
        stealable_fifo::<DecodeRange>(topology)
            .into_iter()
            .collect(),
        (0..n)
            .map(|_| PositionsRangeDecoderFactory {
                files: files.clone(),
                decoding: decoding_row_groups.clone(),
                batch_allocator: Arc::new(WorkerAllocator::new()),
            })
            .collect(),
    );
    let gatherers = gathered.factories().into_iter();
    gatherers
        .map(|gatherer| Box::new(gatherer) as Box<dyn OperatorFactory<RowGroupBuffer>>)
        .collect()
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
