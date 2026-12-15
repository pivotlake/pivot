//! Builders that assemble the Parquet read pipeline into a dispatch dataflow.
//!
//! These were inherent methods on dispatch's `OperatorSpec` / `RecordBatchOperatorSpec`
//! before the Parquet pipeline moved into `catalog`; they're now free functions
//! built on dispatch's public operator toolkit (`OperatorSpec::chain`,
//! `RootUnaryOperatorFactory`, the channel factories). The stages are: row-group
//! injection + fetching (source) → index → decompress → decode. A scan with
//! files whose deleted positions are still to be read starts with the stages
//! that read them (see [`crate::reading::deleted_positions`]), which hand
//! those files' row groups to the fetching.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use crate::RowGroupFilter;
use crate::reading::deleted_positions::{
    DeletedPositionsBlobDecoderFactory, DeletedPositionsBlobFetcherFactory, FileClaimerFactory,
    ReleasedRowGroupSenderFactory, create_deleted_positions_file_stages,
};
use crate::reading::empty_projection_scan::{
    LiveRowEmitterFactory, awaits_deleted_positions, empty_projection_scan,
};
use crate::reading::fetching::{FileInjectorFactory, ScanSource, create_scan_source};
use crate::types::deletes::UnreadDeletes;
use crate::types::metadata::QueryRowGroupMetadata;
use arrow_array::RecordBatch;
use dispatch::io::ReadMedium;
use dispatch::{
    ConvergingUnaryOperatorFactory, DataFlowDispatcher, NullaryOperatorFactory, OperatorFactory,
    OperatorSpec, Projection, RECORD_BATCH_SIZE, RecordBatchOperatorSpec, RootUnaryOperatorFactory,
    SharedWorkQueueChannelFactory, UnaryOperatorFactory, return_to_worker_mpsc, shared_work_queue,
    stealable, stealable_fifo, to_single_worker_mpsc,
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
    // `Materialize`) and any other zero-column scan (a row count).
    if projection.indices().is_empty() {
        if !awaits_deleted_positions(table, &filter, add_row_group_metadata) {
            return empty_projection_scan(dispatcher, table, filter, add_row_group_metadata);
        }
        return emit_live_rows_of_released_row_groups(
            dispatcher,
            table,
            projection,
            filter,
            add_row_group_metadata,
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

/// One worker's heads of the chains that end with the row groups of the files
/// whose deleted positions a scan had to read: one chain per way the
/// positions are stored.
type ReleasedRowGroupChains = Vec<Box<dyn OperatorFactory<QueryRowGroupMetadata>>>;

/// What the stages that read the deleted positions of a scan are built from,
/// beside the files they claim.
struct DeletedPositionsRead {
    /// The columns the scan reads from every row group.
    projection: Arc<Projection>,
    /// The medium the table is read from.
    read_medium: ReadMedium,
    /// Whether the positions are asked for ahead of the worker's CPU work.
    reads_ahead_of_cpu_work: bool,
    /// The queue the stage that reads the row groups takes its uncached row
    /// groups from; `None` when that stage reads none.
    uncached_row_groups: Option<SharedWorkQueueChannelFactory<QueryRowGroupMetadata>>,
}

impl DeletedPositionsRead {
    fn create_file_claimer(&self, files: &FileInjectorFactory) -> FileClaimerFactory {
        FileClaimerFactory {
            files: files.clone(),
            read_medium: self.read_medium,
            projection: self.projection.clone(),
            reads_ahead_of_cpu_work: self.reads_ahead_of_cpu_work,
        }
    }

    fn create_row_group_sender(
        &self,
        files: &FileInjectorFactory,
    ) -> ReleasedRowGroupSenderFactory {
        ReleasedRowGroupSenderFactory {
            files: files.clone(),
            uncached_row_groups: self.uncached_row_groups.clone(),
        }
    }
}

/// The chains of stages that read the deleted positions of the files of
/// `source`, a scan of `table`, as each worker's heads of them (see
/// [`crate::reading::deleted_positions`]). A scan with no such file has no
/// chain: every worker's list is empty.
fn read_deleted_positions(
    dispatcher: &DataFlowDispatcher,
    table: &ParquetTable,
    source: &ScanSource,
    read: DeletedPositionsRead,
) -> Vec<ReleasedRowGroupChains> {
    let n = dispatcher.worker_count();
    let topology = dispatcher.topology();
    let plan_node_id = dispatcher.plan_node_id();
    let mut chains: Vec<ReleasedRowGroupChains> = (0..n).map(|_| Vec::new()).collect();
    let mut add_chain = |heads: Vec<Box<dyn OperatorFactory<QueryRowGroupMetadata>>>| {
        for (worker_chains, head) in chains.iter_mut().zip(heads) {
            worker_chains.push(head);
        }
    };

    if let Some(files) = &source.files_awaiting_blobs {
        let fetchers = (0..n).map(|_| {
            NullaryOperatorFactory::new(
                DeletedPositionsBlobFetcherFactory(read.create_file_claimer(files)),
                plan_node_id,
            )
        });
        let decoded = OperatorSpec::new(dispatcher.clone(), fetchers).chain(
            stealable(topology).into_iter().collect(),
            (0..n)
                .map(|_| DeletedPositionsBlobDecoderFactory(read.create_row_group_sender(files)))
                .collect(),
        );
        add_chain(
            decoded
                .factories()
                .into_iter()
                .map(|head| Box::new(head) as Box<dyn OperatorFactory<_>>)
                .collect(),
        );
    }

    if let Some(files) = &source.files_awaiting_parquet_files {
        let file_projection = Projection::all(count_deleted_positions_file_columns(table));
        let (fetchers, collectors): (Vec<_>, Vec<_>) = create_deleted_positions_file_stages(
            read.create_file_claimer(files),
            read.create_row_group_sender(files),
            file_projection.clone(),
            n,
        )
        .into_iter()
        .unzip();
        let fetched = OperatorSpec::new(
            dispatcher.clone(),
            fetchers
                .into_iter()
                .map(|fetcher| NullaryOperatorFactory::new(fetcher, plan_node_id)),
        );
        // The batches name the row group each was decoded from, which the
        // collector finds their data file by.
        let decoded = decode_row_groups(
            fetched,
            file_projection,
            RECORD_BATCH_SIZE,
            true,
            DeletedRowDelivery::Dropped,
            Arc::new(Vec::new()),
            // No scan throttles its claims against the row groups of these
            // files, so this count is never consulted.
            Arc::new(AtomicUsize::new(0)),
        );
        let collected = decoded.chain(
            stealable::<RecordBatch>(topology).into_iter().collect(),
            collectors,
        );
        add_chain(
            collected
                .factories()
                .into_iter()
                .map(|head| Box::new(head) as Box<dyn OperatorFactory<_>>)
                .collect(),
        );
    }
    chains
}

/// How many columns the Parquet files of deleted positions of `table` are
/// read by: as many for each of them.
fn count_deleted_positions_file_columns(table: &ParquetTable) -> usize {
    let mut column_counts = table
        .row_groups()
        .iter()
        .filter_map(|row_group| row_group.deletes.as_ref()?.unread())
        .filter_map(|unread| match unread {
            UnreadDeletes::ParquetFiles(files) => Some(files),
            UnreadDeletes::Blob(_) => None,
        })
        .flatten()
        .map(|file| file.columns.columns().len());
    let column_count = column_counts
        .next()
        .expect("the scan has a Parquet file of deleted positions");
    assert!(
        column_counts.all(|other| other == column_count),
        "the Parquet files of deleted positions of a table are read by the same columns"
    );
    column_count
}

/// A scan of `table` that emits no column and has deleted positions to read
/// first (see [`awaits_deleted_positions`]): the stages that read them hand
/// each file's row groups to the emitter that ends the chain, which emits
/// their live rows, and those of the row groups of the other files.
fn emit_live_rows_of_released_row_groups(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    projection: Projection,
    filter: Option<RowGroupFilter>,
    add_row_group_metadata: bool,
) -> RecordBatchOperatorSpec {
    let n = dispatcher.worker_count();
    let source = create_scan_source(
        table,
        projection.clone(),
        filter,
        None,
        Arc::new(AtomicUsize::new(0)),
        dispatcher.topology().node_count,
        dispatcher.page_caches(),
    );
    let read = DeletedPositionsRead {
        projection: Arc::new(projection),
        read_medium: table.get_read_medium(),
        reads_ahead_of_cpu_work: true,
        uncached_row_groups: None,
    };
    let siblings = Arc::new(AtomicUsize::new(n));
    let factories: Vec<_> = read_deleted_positions(dispatcher, table, &source, read)
        .into_iter()
        .zip(stealable::<QueryRowGroupMetadata>(dispatcher.topology()))
        .map(|(released_row_groups, released_row_groups_channel)| {
            ConvergingUnaryOperatorFactory::new(
                released_row_groups,
                LiveRowEmitterFactory {
                    row_groups_awaiting_nothing: [
                        source.row_groups_in_memory.clone(),
                        source.row_groups_to_read.clone(),
                    ],
                    add_row_group_metadata,
                },
                released_row_groups_channel,
                siblings.clone(),
                dispatcher.plan_node_id(),
            )
        })
        .collect();
    RecordBatchOperatorSpec::from_spec(OperatorSpec::new(dispatcher.clone(), factories))
}

/// The source of a scan of `table`: each worker claims row groups and reads
/// the `projection` of them, emitting each row group once its reads are
/// back. When files of the table have deleted positions still to be read,
/// the stages that read them come first and hand those files' row groups to
/// the fetcher (see [`read_deleted_positions`]).
fn fetch_row_groups(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    projection: Projection,
    filter: Option<RowGroupFilter>,
    scan_order: Option<ScanOrder>,
    outstanding_row_groups: Arc<AtomicUsize>,
) -> OperatorSpec<RowGroupBuffer, Box<dyn OperatorFactory<RowGroupBuffer>>> {
    let n = dispatcher.worker_count();
    // A Top-N scan asks for no read ahead of its CPU work: a row group asked
    // for early is judged against a boundary that has not tightened yet.
    let reads_ahead_of_cpu_work = scan_order.is_none();
    let source = create_scan_source(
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
    let uncached_row_groups_channels: Vec<_> = shared_work_queue::<QueryRowGroupMetadata>(n)
        .into_iter()
        .collect();
    let has_files_awaiting_deletes =
        source.files_awaiting_blobs.is_some() || source.files_awaiting_parquet_files.is_some();
    if !has_files_awaiting_deletes {
        let factories = uncached_row_groups_channels.into_iter().map(|uncached| {
            let fetcher = RowGroupFetcherFactory::new(
                shared_projection.clone(),
                read_medium,
                reads_ahead_of_cpu_work,
                source.row_groups_to_read.clone(),
                None,
                uncached,
            );
            Box::new(RootUnaryOperatorFactory::new(
                fetcher,
                source.row_groups_in_memory.clone(),
                siblings.clone(),
                dispatcher.plan_node_id(),
            )) as Box<dyn OperatorFactory<RowGroupBuffer>>
        });
        return OperatorSpec::new(dispatcher.clone(), factories);
    }

    let read = DeletedPositionsRead {
        projection: shared_projection.clone(),
        read_medium,
        reads_ahead_of_cpu_work,
        uncached_row_groups: Some(uncached_row_groups_channels[0].clone()),
    };
    let factories = read_deleted_positions(dispatcher, table, &source, read)
        .into_iter()
        .zip(uncached_row_groups_channels)
        .zip(stealable::<QueryRowGroupMetadata>(dispatcher.topology()))
        .map(
            |((released_row_groups, uncached), released_row_groups_channel)| {
                // The input channel carries the row groups of the files whose
                // deleted positions were read, so the fetcher holds the receiver
                // of the other row groups expected to be in memory itself.
                let fetcher = RowGroupFetcherFactory::new(
                    shared_projection.clone(),
                    read_medium,
                    reads_ahead_of_cpu_work,
                    source.row_groups_to_read.clone(),
                    Some(source.row_groups_in_memory.clone()),
                    uncached,
                );
                Box::new(ConvergingUnaryOperatorFactory::new(
                    released_row_groups,
                    fetcher,
                    released_row_groups_channel,
                    siblings.clone(),
                    dispatcher.plan_node_id(),
                )) as Box<dyn OperatorFactory<RowGroupBuffer>>
            },
        );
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
                        io_row_groups_channel,
                        None,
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
