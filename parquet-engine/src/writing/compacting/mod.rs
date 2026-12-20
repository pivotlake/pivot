//! [`encode_compaction_spec`] produces encoded columns in completion order.
//! The planner prefetches sort keys in file order. Merge jobs can finish
//! out of order, so the fetcher waits for each batch's turn in output order.
//!
//! Both scans run in one dataflow. Solid arrows
//! carry data. Dashed lines show requests.
//!
//! ```text
//!                 Sort keys                                      Non-key columns
//!
//!       ┌───────────────────────────┐                     ┌───────────────────────────┐
//!       │     Sort key requests     │◀╌╌╌┐           ┌╌╌╌▶│      Non-key requests     │
//!       └───────────────────────────┘    ┆           ┆    └───────────────────────────┘
//!                     │ sort columns     ┆           ┆                  │ one column, one range
//!                     ▼                  ┆           ┆                  ▼
//!       ┌───────────────────────────┐    ┆           ┆    ┌───────────────────────────┐
//!       │      RowGroupFetcher      │    ┆           ┆    │      RowGroupFetcher      │
//!       │          Indexer          │    ┆           ┆    │          Indexer          │
//!       │        Decompressor       │    ┆           ┆    │        Decompressor       │
//!       │        RangeCutter        │    ┆           ┆    │        RangeCutter        │
//!       │          Decoder          │    ┆           ┆    │          Decoder          │
//!       └───────────────────────────┘    ┆           ┆    └───────────────────────────┘
//!                     │ sort keys        ┆           ┆                  │
//!                     ▼                  ┆           ┆                  │
//!       ┌───────────────────────────┐    ┆           ┆                  │
//!       │    SortKeyMergePlanner    │╌╌╌╌┘           ┆                  │
//!       └───────────────────────────┘                ┆                  │
//!                     │ merge jobs                   ┆                  │
//!                     ▼                              ┆                  │
//!       ┌───────────────────────────┐                ┆                  │
//!       │    SortKeyMergeExecutor   │                ┆                  │
//!       └───────────────────────────┘                ┆                  │
//!                     │ merged keys                  ┆                  │
//!                     ▼                              ┆                  │
//!       ┌───────────────────────────┐                ┆                  │
//!       │  PositionedColumnFetcher  │╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌┘                  │
//!       └───────────────────────────┘                                   │
//!                     │ one sort column                                 │ one non-key column
//!                     └────────────────────────┬────────────────────────┘
//!                                              ▼
//!                                           fan_in
//!                                              ▼
//!                                ┌───────────────────────────┐
//!                                │     ColumnCoordinator     │
//!                                └───────────────────────────┘
//!                                              │ one complete output group column
//!                                              ▼
//!                                ┌───────────────────────────┐
//!                                │ ColumnShredder (parallel) │
//!                                └───────────────────────────┘
//!                                              │ fragments in the output layout
//!                                              ▼
//!                                ┌───────────────────────────┐
//!                                │  LeafSplitter (parallel)  │
//!                                └───────────────────────────┘
//!                                              │ one leaf and shared row order
//!                                              ▼
//!                                ┌───────────────────────────┐
//!                                │   LeafEncoder (parallel)  ├───────────────┐
//!                                └───────────────────────────┘               │
//!                                              │ page jobs                   │ leaf metadata
//!                                              ▼                             │
//!                                ┌───────────────────────────┐               │
//!                                │   PageEncoder (parallel)  │               │
//!                                └───────────────────────────┘               │
//!                                              │ pages in completion order   │
//!                                              ▼                             │
//!                                ┌───────────────────────────┐               │
//!                                │      ColumnAssembler      │◀──────────────┘
//!                                └───────────────────────────┘
//!                                              │ complete columns
//!                                              ▼
//!                                ┌───────────────────────────┐
//!                                │       PartAssembler       │
//!                                └───────────────────────────┘
//!                                              │ numbered upload parts
//!                                              ▼
//!                                ┌───────────────────────────┐
//!                                │  PartUploader (parallel)  │
//!                                └───────────────────────────┘
//!                                              │ part receipts
//!                                              ▼
//!                                ┌───────────────────────────┐
//!                                │    MultipartCompleter     │
//!                                └───────────────────────────┘
//! ```
//!
//! Before the merge, sample only variant columns to choose one output layout.
//! ColumnShredder reuses matching variant paths and converts the rest.
//!
//! The fetcher publishes each fetch's order before issuing reads. The
//! coordinator sends a column as soon as all its fragments arrive for an
//! output row group. The splitter sends one job per primitive leaf.
//! Workers follow the shared order while writing dictionary, delta or
//! PLAIN pages. Sort keys already arrive in order.
//!
//! The fetcher queues each non-key column in full without waiting for
//! encoding. Workers claim reads as their read-ahead budgets allow.
//!
//! PartAssembler sends parts in row group order. It closes each file at
//! the first complete group that brings the encoded body to the target
//! size, unless the remainder is less than half a file. In that case it
//! appends the remainder to the same file. Uploads can finish in any order.

mod column_assembler;
mod column_coordinator;
mod column_encoder;
mod column_shredder;
mod error;
mod input_file;
mod leaf_splitter;
mod multipart;
mod part_assembler;
mod positioned_column_fetcher;
mod read_scheduler;
mod shredding_plan;
mod sort_key_merge;
mod sort_key_merge_executor;

pub use error::SortKeyOrderError;
pub use multipart::{MultipartError, compact_to_object_store};

use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};

use dispatch::{
    ChannelInputSender, ChannelSourceFactory, DataFlowDispatcher, DefaultUnaryFactory,
    OperatorFactory, OperatorSpec, shared_work_queue_waking_io_waiters,
};

use crate::reading::compaction_scan;
use crate::{ParquetTable, QueryRowGroupMetadata};
use column_assembler::ColumnAssembler;
pub use column_encoder::EncodedColumn;
use column_encoder::{LeafEncoder, PageEncoder};
use input_file::InputFile;
use positioned_column_fetcher::{FetchOrderQueue, PositionedColumnFetcher};
use shredding_plan::OutputLayout;
use sort_key_merge::{SortKeyMergeJob, SortKeyMergePlanner};
use sort_key_merge_executor::{MergedRows, SortKeyMergeExecutor};

/// Keep the coordinator free to drain decoded fragments and assemble pages.
fn encoding_queue<T: Send>(
    workers: usize,
    coordinator_worker: usize,
) -> Vec<dispatch::SharedWorkQueueChannelFactory<T>> {
    // Every worker has reads and uploads in flight, so an idle one waits for
    // those and has to be woken for a job.
    let mut channels: Vec<_> = shared_work_queue_waking_io_waiters(workers)
        .into_iter()
        .collect();
    if workers > 1 {
        channels[coordinator_worker].send_only();
    }
    channels
}

/// Merge the sort keys, gather the other columns and encode each output group.
/// Without sort keys, preserve input row group order. Otherwise inputs must be
/// sorted ascending, nulls first. Equal keys may appear in any order.
/// Full output groups default to [`super::ROW_GROUP_ROWS`] rows.
pub fn encode_compaction_spec(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    sort_column_names: &[String],
    output_row_group_rows: Option<usize>,
) -> Result<
    OperatorSpec<EncodedColumn, impl OperatorFactory<EncodedColumn> + 'static>,
    SortKeyOrderError,
> {
    let output_row_group_rows = output_row_group_rows.unwrap_or(super::ROW_GROUP_ROWS);
    validate_input(table, output_row_group_rows)?;
    let layout = OutputLayout::start(table)?;
    if layout.is_unplanned() {
        layout.sample_and_plan(dispatcher, table)?;
    }
    encode_columns(
        dispatcher,
        table,
        sort_column_names,
        output_row_group_rows,
        layout,
    )
}

fn encode_columns(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    sort_column_names: &[String],
    output_row_group_rows: usize,
    layout: Arc<OutputLayout>,
) -> Result<
    OperatorSpec<EncodedColumn, impl OperatorFactory<EncodedColumn> + 'static>,
    SortKeyOrderError,
> {
    let mut sort_columns = Vec::with_capacity(sort_column_names.len());
    for name in sort_column_names {
        let index = table
            .schema()
            .index_of(name)
            .map_err(SortKeyOrderError::SortColumn)?;
        if sort_columns.contains(&index) {
            return Err(SortKeyOrderError::DuplicateSortColumn(name.clone()));
        }
        sort_columns.push(index);
    }
    let sort_columns: Arc<[usize]> = sort_columns.into();
    let sort_columns_encoded = Arc::new(AtomicUsize::new(0));
    let merge_inputs = (!sort_columns.is_empty()).then(|| InputFile::list_files_of(table));
    let fetch_count =
        PositionedColumnFetcher::count_fetches(table.total_rows() as usize, output_row_group_rows);
    let fetch_orders = Arc::new(FetchOrderQueue::new(fetch_count));

    // Reserve enough requests even if the entire merge finishes before any
    // reads are claimed. Within each file, groups contribute in order, so
    // each fetch boundary can split at most one group per file.
    // Without a merge the table is one consecutive input stream.
    let input_streams = merge_inputs.as_ref().map_or(1, |(files, _)| files.len());
    let extra_ranges = fetch_count.saturating_sub(1) * input_streams;
    let ranges_per_column = table.row_groups().len() + extra_ranges;
    let non_key_projections: Vec<_> = (0..table.schema().fields().len())
        .filter(|column_index| !sort_columns.contains(column_index))
        .map(|column_index| Arc::new(dispatch::Projection::columns([column_index])))
        .collect();
    let non_key_column_count = non_key_projections.len();
    // A column chunk of many pages is read a few pages at a time, so its
    // range becomes at most as many more requests as it has pages. Every row
    // group of a file shares the file's list of pages.
    let page_count: usize = table
        .row_groups()
        .iter()
        .filter(|group| group.file_row_group_idx == 0)
        .map(|group| group.page_locations.len())
        .sum();
    let (requests, non_key_requests) = request_channel(
        dispatcher,
        ranges_per_column * non_key_column_count + page_count,
    );

    let groups_encoded_by_column: Arc<[AtomicUsize]> = (0..table.schema().fields().len())
        .map(|_| AtomicUsize::new(0))
        .collect();
    let read_scheduler = Arc::new(Mutex::new(read_scheduler::ReadScheduler::new(
        requests,
        groups_encoded_by_column.clone(),
        // Without sort keys every read is requested before the dataflow
        // runs, with nothing yet whose progress the reads could follow.
        merge_inputs.is_some(),
    )));
    let fetcher = PositionedColumnFetcher::new(
        table.clone(),
        output_row_group_rows,
        non_key_projections,
        fetch_orders.clone(),
        read_scheduler.clone(),
    );

    let sort_keys = if let Some((files, file_index_by_row_group)) = merge_inputs {
        let merged = merge_sort_keys(
            dispatcher,
            table,
            files,
            file_index_by_row_group,
            &sort_columns,
            &layout.declared_schema,
            output_row_group_rows,
            sort_columns_encoded.clone(),
        )?;
        Some(
            merged
                .chain_on_single_worker(dispatcher.next_worker(), fetcher)
                .record_batches(),
        )
    } else {
        fetcher.request_in_input_order()?;
        None
    };
    let other_columns = compaction_scan(
        dispatcher,
        table,
        non_key_requests,
        true,
        // With sort keys each read is sent on when the scheduler allows its
        // rows to be decoded. Without, close to the order they were requested.
        sort_keys.is_none(),
    );

    let column_assembler = ColumnAssembler::new(
        sort_columns.clone(),
        sort_columns_encoded,
        groups_encoded_by_column,
        read_scheduler,
    );
    let coordinator = column_coordinator::ColumnCoordinator::new(
        table.total_rows() as usize,
        output_row_group_rows,
        layout,
        sort_columns,
        non_key_column_count,
        fetch_orders,
    );
    let coordinator_worker = dispatcher.next_worker();
    let jobs = other_columns.merge_on_single_worker(sort_keys, coordinator_worker, coordinator);
    let workers = dispatcher.worker_count();
    let aligned_columns = jobs.chain(
        encoding_queue(workers, coordinator_worker),
        DefaultUnaryFactory::<column_shredder::ColumnShredder>::create_for_workers(workers),
    );
    let leaves = aligned_columns.chain(
        encoding_queue(workers, coordinator_worker),
        DefaultUnaryFactory::<leaf_splitter::LeafSplitter>::create_for_workers(workers),
    );
    // The assembler receives metadata and encoded pages on one channel.
    // Leaf encoders finish before the page encoders, so the existing finish
    // barrier covers both senders.
    let assembler_inputs = dispatch::fan_in(workers, coordinator_worker);
    let pages = leaves.chain(
        encoding_queue(workers, coordinator_worker),
        assembler_inputs
            .iter()
            .map(|input| LeafEncoder::new(input.sender()))
            .collect(),
    );
    let encoded_pages = pages.chain(
        encoding_queue(workers, coordinator_worker),
        DefaultUnaryFactory::<PageEncoder>::create_for_workers(workers),
    );
    Ok(encoded_pages.chain(
        assembler_inputs,
        dispatch::SingleWorkerUnaryFactory::create_for_workers(
            column_assembler,
            workers,
            coordinator_worker,
        ),
    ))
}

fn merge_sort_keys(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    files: Vec<InputFile>,
    file_index_by_row_group: Vec<usize>,
    sort_columns: &[usize],
    schema: &arrow_schema::Schema,
    output_row_group_rows: usize,
    sort_columns_encoded: Arc<AtomicUsize>,
) -> Result<OperatorSpec<MergedRows, impl OperatorFactory<MergedRows> + use<>>, SortKeyOrderError> {
    let capacity = (SortKeyMergePlanner::count_key_groups_per_file(files.len()) * files.len())
        .min(table.row_groups().len());
    let (requests, source) = request_channel(dispatcher, capacity);
    let planner = SortKeyMergePlanner::start(
        table.clone(),
        files,
        file_index_by_row_group,
        sort_columns,
        crate::reading::record_batch_metadata::schema_with_positions(
            schema
                .project(sort_columns)
                .map_err(SortKeyOrderError::SortColumn)?,
        ),
        requests,
        dispatcher.topology(),
        output_row_group_rows,
        sort_columns_encoded,
    )?;

    let workers = dispatcher.worker_count();
    let planner_worker = dispatcher.next_worker();
    let keys = compaction_scan(dispatcher, table, source, false, false);
    let (dispatcher, keys) = keys.into_parts();
    Ok(OperatorSpec::new(dispatcher, keys)
        .chain_on_single_worker(planner_worker, planner)
        .chain(
            shared_work_queue_waking_io_waiters::<SortKeyMergeJob>(workers)
                .into_iter()
                .collect(),
            DefaultUnaryFactory::<SortKeyMergeExecutor>::create_for_workers(workers),
        ))
}

/// Projections use the first file's column order. Keep that logical order
/// in the decoded batch even when a file stores its columns differently.
fn input_projection(
    table: &ParquetTable,
    group: usize,
    projection: &Arc<dispatch::Projection>,
) -> Result<Arc<dispatch::Projection>, arrow_schema::ArrowError> {
    let schema = &table.row_groups()[group].schema;
    let name = |index| table.schema().field(index).name();
    if projection.indices().iter().all(|&index| {
        schema
            .fields()
            .get(index)
            .is_some_and(|field| field.name() == name(index))
    }) {
        return Ok(projection.clone());
    }
    let indices = projection
        .indices()
        .iter()
        .map(|&index| schema.index_of(name(index)))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Arc::new(dispatch::Projection::columns(indices)))
}

fn request_channel(
    dispatcher: &DataFlowDispatcher,
    capacity: usize,
) -> (
    ChannelInputSender<QueryRowGroupMetadata>,
    ChannelSourceFactory<QueryRowGroupMetadata>,
) {
    ChannelSourceFactory::new(capacity.max(1), Box::new(|| {}), dispatcher.waker_set())
}

fn validate_input(
    table: &ParquetTable,
    output_row_group_rows: usize,
) -> Result<(), SortKeyOrderError> {
    if !(1..=super::ROW_GROUP_ROWS).contains(&output_row_group_rows) {
        return Err(SortKeyOrderError::InvalidOutputRowGroupRows(
            output_row_group_rows,
        ));
    }
    for group in table.row_groups() {
        if group.deleted_rows.is_some() {
            return Err(SortKeyOrderError::DeletedRows);
        }
        if group
            .columns
            .iter()
            .any(|chunk| !chunk.absent && chunk.pages.is_empty())
        {
            return Err(SortKeyOrderError::MissingOffsetIndex);
        }
    }
    Ok(())
}
