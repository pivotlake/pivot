//! Build the sort-key and non-key scans that feed ColumnCoordinator.
use super::column_coordinator::{ColumnCoordinator, ColumnJob};
use super::input_file::InputFile;
use super::positioned_column_fetcher::{FetchOrderQueue, PositionedColumnFetcher};
use super::shredding_plan::OutputLayout;
use super::sort_key_merge::{SortKeyMergeJob, SortKeyMergePlanner};
use super::sort_key_merge_executor::{MergedRows, SortKeyMergeExecutor};
use super::{InputOrder, SortKeyOrderError};
use crate::reading::compaction_scan;
use crate::{ParquetTable, QueryRowGroupMetadata};
use dispatch::{
    ChannelInputSender, ChannelSourceFactory, DataFlowDispatcher, DefaultUnaryFactory,
    OperatorFactory, OperatorSpec, shared_work_queue_waking_io_waiters,
};
use std::sync::Arc;

pub(super) fn gather_columns(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    order: InputOrder<'_>,
    output_row_group_rows: usize,
    layout: Arc<OutputLayout>,
    coordinator_worker: usize,
) -> Result<OperatorSpec<ColumnJob, impl OperatorFactory<ColumnJob> + 'static>, SortKeyOrderError> {
    let (sort_column_names, verify_order) = match order {
        InputOrder::Sorted(names) => (names, false),
        InputOrder::Unverified(names) => (names, true),
    };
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
    let merge_inputs =
        (!sort_columns.is_empty()).then(|| InputFile::list_files_of(table, verify_order));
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
    let (requests, non_key_requests) =
        request_channel(dispatcher, ranges_per_column * non_key_column_count);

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
            &layout.declared_schema,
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
        Some(coordinator_worker),
    );

    let coordinator = ColumnCoordinator::new(
        table.total_rows() as usize,
        output_row_group_rows,
        layout,
        sort_columns,
        non_key_column_count,
        fetch_orders,
    );
    let jobs = other_columns.merge_on_single_worker(sort_keys, coordinator_worker, coordinator);
    Ok(jobs)
}

fn merge_sort_keys(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    files: Vec<InputFile>,
    file_index_by_row_group: Vec<usize>,
    sort_columns: &[usize],
    schema: &arrow_schema::Schema,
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
    )?;

    let workers = dispatcher.worker_count();
    let planner_worker = dispatcher.next_worker();
    let keys = compaction_scan(dispatcher, table, source, None);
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
pub(super) fn input_projection(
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

pub(super) fn request_channel(
    dispatcher: &DataFlowDispatcher,
    capacity: usize,
) -> (
    ChannelInputSender<QueryRowGroupMetadata>,
    ChannelSourceFactory<QueryRowGroupMetadata>,
) {
    ChannelSourceFactory::new(capacity.max(1), Box::new(|| {}), dispatcher.waker_set())
}
