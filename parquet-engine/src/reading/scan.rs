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
    DeletedPositionsReadsFactory, FetchedPositionsQueues, FilesAwaitingDeletesFactory,
    RowGroupReadsFactory, create_scan_source, has_files_awaiting_deletes,
};
use crate::types::metadata::QueryRowGroupMetadata;
use arrow_array::RecordBatch;
use dispatch::{
    ConvergingUnaryOperatorFactory, DataFlowDispatcher, MarkedRowsSpec, OperatorFactory,
    OperatorSpec, Projection, RECORD_BATCH_SIZE, RecordBatchOperatorSpec, RootUnaryOperatorFactory,
    RowDelivery, SharedWorkQueueChannelFactory, SingleWorkerUnaryFactory, UnaryFactory,
    UnaryOperatorFactory, return_to_worker_mpsc, shared_work_queue,
    shared_work_queue_waking_io_waiters, stealable, stealable_fifo, to_single_worker_mpsc,
};

use crate::{
    CompressedPage, DecodeRange, DecoderFactory, DecompressedPage, DecompressorFactory,
    IndexerFactory, MaterializerFactory, ParquetTable, RangeCutterFactory, RowGroupBuffer,
    RowGroupFetcherFactory, ScanEqualityPredicate, ScanOrder, WorkerAllocator,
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
                RowGroupReadsFactory(requests.clone()),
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
        true,  // add_row_group_metadata
        false, // marks_live_rows
        Arc::new(Vec::new()),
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
    marks_live_rows: bool,
    eq_predicates: Arc<Vec<ScanEqualityPredicate>>,
    outstanding_row_groups: Option<Arc<AtomicUsize>>,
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
            marks_live_rows,
            eq_predicates,
            outstanding_row_groups,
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
            marks_live_rows,
            eq_predicates,
            outstanding_row_groups,
        )
    }
}

/// The decompress → cut → decode stages, appended onto the stage that
/// splits each row group into its compressed pages.
fn decode_pages(
    pages: OperatorSpec<CompressedPage, impl OperatorFactory<CompressedPage> + 'static>,
    page_channels: Vec<impl dispatch::ChannelFactory<CompressedPage> + 'static>,
    populate_page_cache: bool,
    add_row_group_metadata: bool,
    marks_live_rows: bool,
    eq_predicates: Arc<Vec<ScanEqualityPredicate>>,
    outstanding_row_groups: Option<Arc<AtomicUsize>>,
) -> RecordBatchOperatorSpec {
    let n = pages.dispatcher().worker_count();
    let topology = pages.dispatcher().topology();
    let ranges = cut_pages(
        pages,
        page_channels,
        populate_page_cache,
        eq_predicates,
        outstanding_row_groups,
    );
    // A worker takes its own row groups' ranges oldest first, so it
    // follows each row group as one stream; a peer with nothing to do
    // takes the oldest range waiting on another worker.
    let decoded = ranges.chain(
        stealable_fifo::<DecodeRange>(topology)
            .into_iter()
            .collect(),
        (0..n)
            .map(|_| DecoderFactory {
                batch_size: RECORD_BATCH_SIZE,
                add_row_group_metadata,
                marks_live_rows,
                allocator: Arc::new(WorkerAllocator::new()),
            })
            .collect(),
    );
    RecordBatchOperatorSpec::from_spec(decoded)
}

/// The decompress → cut stages, appended onto the stage that splits each row
/// group into its compressed pages: the ranges each row group is decoded by.
/// Each page is decompressed and returned to the worker that claimed the
/// read, so that worker can assemble the ranges of the entire row group.
///
/// A worker's cutter builds its dictionaries, which live as long as their
/// row group, out of an allocator of its own, apart from the one the stage
/// decoding the ranges builds its batches out of, which usually die before
/// the next one is built. Kept apart, a dictionary never pins the buffer the
/// batches cycle through, so the decoder keeps rewriting the same
/// cache-resident bytes.
fn cut_pages(
    pages: OperatorSpec<CompressedPage, impl OperatorFactory<CompressedPage> + 'static>,
    page_channels: Vec<impl dispatch::ChannelFactory<CompressedPage> + 'static>,
    populate_page_cache: bool,
    eq_predicates: Arc<Vec<ScanEqualityPredicate>>,
    outstanding_row_groups: Option<Arc<AtomicUsize>>,
) -> OperatorSpec<DecodeRange, impl OperatorFactory<DecodeRange> + 'static> {
    let n = pages.dispatcher().worker_count();
    pages
        .chain(
            page_channels,
            (0..n)
                .map(|_| DecompressorFactory {
                    use_page_cache: populate_page_cache,
                })
                .collect(),
        )
        .chain(
            return_to_worker_mpsc::<DecompressedPage>(n)
                .into_iter()
                .collect(),
            (0..n)
                .map(|_| RangeCutterFactory {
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
    )
}

/// Like [`table_input`] but with both a dynamic [`RowGroupFilter`] and
/// pushed-down equality predicates (the decoder pruning row groups by
/// dictionary contents). Either can be inert (`None` / empty `Vec`).
///
/// No row the table format deleted is among the rows scanned: a scan that
/// decodes a table with deletes ends in the filter that drops them (see
/// [`table_input_marking_live_rows`]).
pub fn table_input_with_filter_and_eq_predicates(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    projection: Projection,
    add_row_group_metadata: bool,
    filter: Option<RowGroupFilter>,
    scan_order: Option<ScanOrder>,
    eq_predicates: Arc<Vec<ScanEqualityPredicate>>,
) -> RecordBatchOperatorSpec {
    // A projection with no data columns can't go through the column-driven page
    // pipeline (it would fetch nothing and emit no rows), so route it to a source
    // that emits each row group's rows straight from `num_rows` (no IO, no
    // decode), appending row-group/row-index metadata only when requested. Covers
    // a late-materialized plain `LIMIT` (metadata, for the downstream
    // `Materialize`) and any other zero-column scan (a row count). Such a scan
    // still goes through the fetcher when it has deleted positions to read
    // first: the fetcher reads those of the files whose live rows are not
    // counted, or finds the rows they delete in the cache of deleted rows,
    // and hands each of the table's row groups on with nothing else read,
    // for its live rows to be emitted.
    if projection.indices().is_empty() {
        let rows_to_emit = count_rows_to_emit(table, &filter, add_row_group_metadata);
        if rows_to_emit.iter().all(Option::is_some) {
            return empty_projection_scan(
                dispatcher,
                table,
                filter,
                add_row_group_metadata,
                rows_to_emit.into_iter().flatten().collect(),
            );
        }
        let (fetched, _) =
            fetch_row_groups(dispatcher, table, projection, filter, None, &rows_to_emit);
        let emitters = (0..dispatcher.worker_count())
            .map(|_| LiveRowEmitterFactory {
                add_row_group_metadata,
            })
            .collect();
        return RecordBatchOperatorSpec::from_spec(take_row_groups(dispatcher, fetched, emitters));
    }
    if table.has_deletes() {
        // A batch with row-group metadata is of one row group, so its live
        // rows leave as one batch rather than gathered with another's.
        let delivery = if add_row_group_metadata {
            RowDelivery::Immediate
        } else {
            RowDelivery::Coalesced
        };
        return table_input_marking_live_rows(
            dispatcher,
            table,
            projection,
            add_row_group_metadata,
            filter,
            scan_order,
            eq_predicates,
        )
        .keep_live_rows(delivery);
    }
    decode_table_columns(
        dispatcher,
        table,
        projection,
        add_row_group_metadata,
        filter,
        scan_order,
        eq_predicates,
        false, // marks_live_rows
    )
}

/// [`table_input_with_filter_and_eq_predicates`] with the rows the table
/// format deleted left in the batches, every one of which ends in the column
/// marking its live rows, after its row-group metadata where that is asked
/// for. Its caller adds the filter that drops them, to drop them with the
/// rows that filter's own conditions drop. `projection` names a column: a
/// scan that emits none has no batch to mark rows in.
pub fn table_input_marking_live_rows(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    projection: Projection,
    add_row_group_metadata: bool,
    filter: Option<RowGroupFilter>,
    scan_order: Option<ScanOrder>,
    eq_predicates: Arc<Vec<ScanEqualityPredicate>>,
) -> MarkedRowsSpec {
    assert!(
        !projection.indices().is_empty(),
        "a scan that emits no column marks no row"
    );
    MarkedRowsSpec::new(decode_table_columns(
        dispatcher,
        table,
        projection,
        add_row_group_metadata,
        filter,
        scan_order,
        eq_predicates,
        true, // marks_live_rows
    ))
}

/// The scan of the columns `projection` names: the fetch of the table's row
/// groups and the stages decoding them (see [`decode_pages`]).
#[allow(clippy::too_many_arguments)]
fn decode_table_columns(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    projection: Projection,
    add_row_group_metadata: bool,
    filter: Option<RowGroupFilter>,
    scan_order: Option<ScanOrder>,
    eq_predicates: Arc<Vec<ScanEqualityPredicate>>,
    marks_live_rows: bool,
) -> RecordBatchOperatorSpec {
    let (fetched, outstanding_row_groups) =
        fetch_row_groups(dispatcher, table, projection, filter, scan_order, &[]);
    let indexers = IndexerFactory::create_for_workers(dispatcher.worker_count());
    decode_pages(
        take_row_groups(dispatcher, fetched, indexers),
        stealable(dispatcher.topology()).into_iter().collect(),
        true, // populate_page_cache
        add_row_group_metadata,
        marks_live_rows,
        eq_predicates,
        outstanding_row_groups,
    )
}

/// What sends row groups to one worker's stage that takes a scan's (see
/// [`take_row_groups`]).
struct RowGroupInputs<Fetcher> {
    fetcher: Fetcher,
    /// The last of the worker's stages that gather deleted positions, in a
    /// scan with files whose deleted positions are still to be read.
    gatherer: Option<Box<dyn OperatorFactory<RowGroupBuffer>>>,
}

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
fn take_row_groups<O, UF, Fetcher>(
    dispatcher: &DataFlowDispatcher,
    inputs: Vec<RowGroupInputs<Fetcher>>,
    takers: Vec<UF>,
) -> OperatorSpec<O, impl OperatorFactory<O> + 'static>
where
    O: Send + 'static,
    UF: UnaryFactory<RowGroupBuffer, O>,
    Fetcher: OperatorFactory<RowGroupBuffer> + 'static,
{
    let siblings = Arc::new(AtomicUsize::new(inputs.len()));
    let plan_node_id = dispatcher.plan_node_id();
    let factories = inputs
        .into_iter()
        .zip(takers)
        .zip(stealable::<RowGroupBuffer>(dispatcher.topology()))
        .map(|((inputs, taker), channel)| {
            ConvergingUnaryOperatorFactory::new(
                inputs.fetcher,
                inputs.gatherer.into_iter().collect(),
                taker,
                channel,
                siblings.clone(),
                plan_node_id,
            )
        });
    OperatorSpec::new(dispatcher.clone(), factories)
}

/// The source of a scan of `table`: each worker claims row groups and reads
/// the `projection` of them, emitting each row group once its reads are
/// back. Before a file's row groups it reads the positions deleted from the
/// file when they are still to be read, and a scan with such files comes
/// with the stages that gather them (see [`gather_deleted_positions`]). A
/// row group `counted_live_rows` counts, by its index, is emitted with its
/// file's positions left unread (see [`create_scan_source`]).
///
/// A Top-N scan's source comes with the count of the row groups the whole
/// scan has claimed but not yet cut into decode ranges: a claim increments
/// it, the range cutters decrement it, and the scan throttles its claims
/// against it while its boundary converges.
fn fetch_row_groups(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    projection: Projection,
    filter: Option<RowGroupFilter>,
    scan_order: Option<ScanOrder>,
    counted_live_rows: &[Option<usize>],
) -> (
    Vec<RowGroupInputs<impl OperatorFactory<RowGroupBuffer> + 'static>>,
    Option<Arc<AtomicUsize>>,
) {
    let n = dispatcher.worker_count();
    let node_count = dispatcher.topology().node_count;
    // A Top-N scan asks for no read ahead of its CPU work: a row group asked
    // for early is judged against a boundary that has not tightened yet.
    let reads_ahead_of_cpu_work = scan_order.is_none();
    let (in_memory_injector, read_injector, files_awaiting_deletes, outstanding_row_groups) =
        create_scan_source(
            table,
            projection,
            filter,
            scan_order,
            node_count,
            counted_live_rows,
        );
    // A scan with files whose deleted positions are still to be read has,
    // for each worker, what its fetcher reads them with and the last of the
    // stages that gather them: the fetchers hand their reads on through one
    // queue, for any worker to decode.
    let mut deleted_positions_by_worker = has_files_awaiting_deletes(table, counted_live_rows)
        .then(|| {
            let fetched_positions: Vec<_> = shared_work_queue(n).into_iter().collect();
            let gatherers = gather_deleted_positions(
                dispatcher,
                table,
                &files_awaiting_deletes,
                fetched_positions.clone(),
            );
            let waiting_positions = Arc::new(FetchedPositionsQueues::new(node_count));
            let reads = fetched_positions.into_iter().map(move |fetched_channel| {
                DeletedPositionsReadsFactory {
                    files: files_awaiting_deletes.clone(),
                    waiting_positions: waiting_positions.clone(),
                    fetched_channel,
                }
            });
            reads.zip(gatherers)
        });
    let siblings = Arc::new(AtomicUsize::new(n));
    let read_medium = table.get_read_medium();
    let inputs = shared_work_queue::<QueryRowGroupMetadata>(n)
        .into_iter()
        .map(|uncached_row_groups_channel| {
            let of_this_worker = deleted_positions_by_worker.as_mut().map(|by_worker| {
                let of_this_worker = by_worker.next();
                of_this_worker.expect("a scan's stages are built once for each worker")
            });
            let (deleted_positions_reads, gatherer) = of_this_worker.unzip();
            let fetcher = RootUnaryOperatorFactory::new(
                RowGroupFetcherFactory::new(
                    read_medium,
                    reads_ahead_of_cpu_work,
                    read_injector.clone(),
                    uncached_row_groups_channel,
                    deleted_positions_reads,
                ),
                in_memory_injector.clone(),
                siblings.clone(),
                dispatcher.plan_node_id(),
            );
            RowGroupInputs { fetcher, gatherer }
        })
        .collect();
    (inputs, outstanding_row_groups)
}

/// The stages that gather the deleted positions the fetchers of a scan of
/// `table` read of `files`, as each worker's last of them: every worker
/// decodes what any worker's fetcher hands on through `fetched_positions`
/// (see [`crate::reading::deleted_positions`]). A scan none of whose files
/// has its positions in Parquet files has the one stage that takes blobs.
fn gather_deleted_positions(
    dispatcher: &DataFlowDispatcher,
    table: &ParquetTable,
    files: &FilesAwaitingDeletesFactory,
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
                    file_projection: Arc::new(Projection::all(column_count)),
                    row_groups: decoding_row_groups.clone(),
                }),
            },
            fetched_positions,
            siblings.clone(),
            dispatcher.plan_node_id(),
        )
    });
    let decoded = OperatorSpec::new(dispatcher.clone(), decoders);
    if file_column_count.is_none() {
        let decoders = decoded.factories().into_iter();
        return decoders
            .map(|decoder| Box::new(decoder) as Box<dyn OperatorFactory<RowGroupBuffer>>)
            .collect();
    }
    let topology = dispatcher.topology();
    let pages = decoded.chain(
        stealable::<RowGroupBuffer>(topology).into_iter().collect(),
        IndexerFactory::create_for_workers(n),
    );
    let ranges = cut_pages(
        pages,
        stealable(topology).into_iter().collect(),
        // The row groups of these files skip the decompressed cache
        // themselves (see `QueryRowGroupMetadata::skip_decompressed_cache`).
        true,
        Arc::new(Vec::new()),
        // No scan throttles its claims against the row groups of these files.
        None,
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
        true,  // populate_page_cache
        false, // prefer_request_order
        false, // add_row_group_metadata
        false, // marks_live_rows
        Arc::new(Vec::new()),
        None,
    )
}
