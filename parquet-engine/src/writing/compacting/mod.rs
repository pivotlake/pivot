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
//!                                │   LeafEncoder (parallel)  │
//!                                └───────────────────────────┘
//!                                              │ leaf metadata and page jobs
//!                                              ▼
//!                                ┌───────────────────────────┐
//!                                │   PageEncoder (parallel)  │
//!                                └───────────────────────────┘
//!                                              │ pages in completion order
//!                                              ▼
//!                                ┌───────────────────────────┐
//!                                │      ColumnAssembler      │
//!                                └───────────────────────────┘
//!                                              │ complete columns
//!                                              ▼
//!                                ┌───────────────────────────┐
//!                                │       PartAssembler       │
//!                                └───────────────────────────┘
//!                                              │ numbered S3 parts
//!                                              ▼
//!                                ┌───────────────────────────┐
//!                                │  PartUploader (parallel)  │
//!                                └───────────────────────────┘
//! ```
//!
//! Before the merge, sample only variant columns to choose one output layout.
//! ColumnShredder reshreds fragments whose layout differs from the plan.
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
mod shredding_plan;
mod sort_key_merge;
mod sort_key_merge_executor;

pub use error::SortKeyOrderError;
pub use multipart::{MultipartError, compact_to_s3};

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use dispatch::{
    ChannelInputSender, ChannelSourceFactory, DataFlowDispatcher, DefaultUnaryFactory,
    OperatorFactory, OperatorSpec, shared_work_queue,
};

use crate::reading::compaction_scan;
use crate::{ParquetTable, QueryRowGroupMetadata};
use column_assembler::ColumnAssembler;
pub use column_encoder::EncodedColumn;
use column_encoder::{LeafEncoder, PageEncoder};
use input_file::InputFile;
use positioned_column_fetcher::{FetchOrderQueue, PositionedColumnFetcher, rows_per_fetch};
use sort_key_merge::{SortKeyMergeJob, SortKeyMergePlanner, sort_key_group_target};
use sort_key_merge_executor::{MergedRows, SortKeyMergeExecutor};

/// Keep the coordinator free to drain decoded fragments and assemble pages.
fn encoding_queue<T: Send>(
    workers: usize,
    coordinator_worker: usize,
) -> Vec<dispatch::SharedWorkQueueChannelFactory<T>> {
    let mut channels: Vec<_> = shared_work_queue(workers).into_iter().collect();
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
    let shredding = shredding_plan::plan_compaction_shredding(dispatcher, table)?;
    encode_columns(
        dispatcher,
        table,
        sort_column_names,
        output_row_group_rows,
        shredding,
    )
}

fn encode_columns(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    sort_column_names: &[String],
    output_row_group_rows: usize,
    shredding: Arc<super::shredding::FileShredding>,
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
    let outstanding_reads = Arc::new(AtomicUsize::new(0));
    let merge_inputs = (!sort_columns.is_empty()).then(|| InputFile::list_files_of(table));
    let fetch_count = (table.total_rows() as usize).div_ceil(rows_per_fetch(output_row_group_rows));
    let fetch_orders = Arc::new(FetchOrderQueue::new(fetch_count.max(1)));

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
    let (requests, non_key_requests) = request_channel(
        dispatcher,
        ranges_per_column * non_key_projections.len(),
        &outstanding_reads,
    );

    let fetcher = PositionedColumnFetcher::new(
        table.clone(),
        output_row_group_rows,
        non_key_projections,
        fetch_orders.clone(),
        requests,
    );

    let sort_keys = if let Some((files, file_index_by_row_group)) = merge_inputs {
        let merged = merge_sort_keys(
            dispatcher,
            table,
            files,
            file_index_by_row_group,
            &sort_columns,
            &outstanding_reads,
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
        outstanding_reads,
        true, // Release non-key reads close to their request order.
    );

    let coordinator_worker = dispatcher.next_worker();
    let jobs = column_coordinator::coordinate_columns(
        sort_keys,
        other_columns,
        coordinator_worker,
        table.total_rows() as usize,
        shredding,
        sort_columns,
        output_row_group_rows,
        fetch_orders,
    );
    let workers = dispatcher.worker_count();
    let aligned_columns = jobs.chain(
        encoding_queue(workers, coordinator_worker),
        DefaultUnaryFactory::<column_shredder::ColumnShredder>::create_for_workers(workers),
    );
    let leaves = aligned_columns.chain(
        encoding_queue(workers, coordinator_worker),
        DefaultUnaryFactory::<leaf_splitter::LeafSplitter>::create_for_workers(workers),
    );
    let pages = leaves.chain(
        encoding_queue(workers, coordinator_worker),
        DefaultUnaryFactory::<LeafEncoder>::create_for_workers(workers),
    );
    let encoded_pages = pages.chain(
        encoding_queue(workers, coordinator_worker),
        DefaultUnaryFactory::<PageEncoder>::create_for_workers(workers),
    );
    Ok(encoded_pages.chain_on_single_worker(
        coordinator_worker,
        DefaultUnaryFactory::<ColumnAssembler>::new(),
    ))
}

fn merge_sort_keys(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    files: Vec<InputFile>,
    file_index_by_row_group: Vec<usize>,
    sort_columns: &[usize],
    outstanding_reads: &Arc<AtomicUsize>,
) -> Result<OperatorSpec<MergedRows, impl OperatorFactory<MergedRows> + use<>>, SortKeyOrderError> {
    let capacity = sort_key_group_target(files.len()).min(table.row_groups().len());
    let (requests, source) = request_channel(dispatcher, capacity, outstanding_reads);
    let planner = SortKeyMergePlanner::start(
        table.clone(),
        files,
        file_index_by_row_group,
        sort_columns,
        requests,
        dispatcher.topology(),
    )?;

    let workers = dispatcher.worker_count();
    let planner_worker = dispatcher.next_worker();
    let keys = compaction_scan(dispatcher, table, source, outstanding_reads.clone(), false);
    let (dispatcher, keys) = keys.into_parts();
    Ok(OperatorSpec::new(dispatcher, keys)
        .chain_on_single_worker(planner_worker, planner)
        .chain(
            shared_work_queue::<SortKeyMergeJob>(workers)
                .into_iter()
                .collect(),
            DefaultUnaryFactory::<SortKeyMergeExecutor>::create_for_workers(workers),
        ))
}

/// The last decoded range of each request releases the count taken on claim.
fn request_channel(
    dispatcher: &DataFlowDispatcher,
    capacity: usize,
    outstanding_reads: &Arc<AtomicUsize>,
) -> (
    ChannelInputSender<QueryRowGroupMetadata>,
    ChannelSourceFactory<QueryRowGroupMetadata>,
) {
    let outstanding_reads = outstanding_reads.clone();
    ChannelSourceFactory::new(
        capacity.max(1),
        Box::new(move || {
            outstanding_reads.fetch_add(1, Ordering::Relaxed);
        }),
        dispatcher.waker_set(),
    )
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
