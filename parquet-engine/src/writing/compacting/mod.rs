//! Compaction of sorted files. This module decides the order of the output
//! rows and asks for the pages of the columns outside the sort key.
//!
//! Every input file is sorted. The output is all their rows, merged by
//! sort key. This module reads only the sort columns and merges them. Its
//! output is:
//!
//! - the merged rows in output order: the sort columns, and for each row
//!   which input row it is;
//! - requests for the other columns: which rows of which input row group,
//!   and the pages that hold them (see [`positioned_column_fetcher`]).
//!
//! Nothing in this module reads those pages.
//!
//! ```text
//!                 ┌──────────────────────────┐
//!   ┌ ─ ─ ─ ─ ─ ─▶│      request queue       │  source of the dataflow
//!                 └──────────────────────────┘
//!   │                          │ QueryRowGroupMetadata:
//!                              ▼   one row group of one input file
//!   │             ┌──────────────────────────┐
//!                 │         the scan         │  any worker; reads and decodes
//!   │             └──────────────────────────┘  the row group's sort columns
//!                              │ RecordBatch: sort keys
//!   │                          ▼
//!                 ┌──────────────────────────┐  one worker; holds each file's
//!   └ ─ ─ ─ ─ ─ ─ │   SortKeyMergePlanner    │  loaded keys and plans the
//!                 └──────────────────────────┘  merge one step at a time
//!                              │ SortKeyMergeJob:
//!                              ▼   one key range of a step
//!                 ┌──────────────────────────┐
//!                 │   SortKeyMergeExecutor   │  any worker; compares the keys
//!                 └──────────────────────────┘  and copies them out in order
//!                              │ MergedSortKeys: a step's keys in order,
//!                              ▼   each with the input row it is from
//!                 ┌──────────────────────────┐  one worker; puts the steps
//!                 │ PositionedColumnFetcher  │  in order and asks for the
//!                 └──────────────────────────┘  other columns
//!                    │                    │
//!                    │ MergedRows         │ ColumnPagesRequest: rows of one
//!                    ▼                    ▼   column of one input row group
//!                               ┌──────────────────────────┐
//!                               │  column pages requests   │  a queue of its own
//!                               └──────────────────────────┘
//! ```
//!
//! At most one row group of sort keys per input file is in memory. The
//! planner asks the scan for a row group only when the merge needs it
//! (see [`sort_key_merge`]).

mod column_pages_request;
mod error;
mod flushed_columns;
mod input_file;
mod positioned_column_fetcher;
mod sort_key_merge;
mod sort_key_merge_executor;
mod sort_key_merge_planner;

pub use column_pages_request::{ColumnPagesRequest, LeafPages};
pub use error::SortKeyOrderError;
pub use flushed_columns::FlushedColumns;
pub use positioned_column_fetcher::MergedRows;

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use dispatch::{
    DataFlowDispatcher, DefaultUnaryFactory, OperatorFactory, OperatorSpec, RECORD_BATCH_SIZE,
    channel_input, shared_work_queue, stealable,
};

use crate::reading::read_parquet;
use crate::types::metadata::QueryRowGroupMetadata;
use crate::{ParquetTable, RowGroupFetcherFactory};
use input_file::InputFile;
use positioned_column_fetcher::{COLUMNS_REQUESTED_AT_ONCE, PositionedColumnFetcher};
use sort_key_merge::{SortKeyMerge, SortKeyMergeJob};
use sort_key_merge_executor::SortKeyMergeExecutor;
use sort_key_merge_planner::SortKeyMergePlanner;

/// What [`order_sort_keys_spec`] builds.
pub struct SortKeyOrderSpecs<MergedRowsFactory, ColumnPagesRequests>
where
    MergedRowsFactory: OperatorFactory<MergedRows>,
    ColumnPagesRequests: OperatorFactory<ColumnPagesRequest>,
{
    /// The dataflow that merges the sort keys. Its output is all the
    /// merged rows, each batch with its place in the output.
    pub merged_rows: OperatorSpec<MergedRows, MergedRowsFactory>,
    /// The requests for the columns outside the sort key, in the order
    /// they are asked for. They are sent while `merged_rows` runs, and end
    /// when it has asked for every column.
    pub column_pages_requests: OperatorSpec<ColumnPagesRequest, ColumnPagesRequests>,
    /// The count of columns written out. Columns are asked for a few at a
    /// time, and the next is asked for when this goes up.
    pub flushed_columns: Arc<FlushedColumns>,
}

/// Builds the dataflow that merges the files of `table` by the columns
/// named `sort_column_names` (see the [module](self)).
///
/// An output row group has `output_row_group_rows` rows, except the last.
///
/// Every file of `table` must be sorted by those columns, ascending, NULLs
/// first. Rows with equal keys come out in no particular order.
///
/// Fails if the table has deleted rows, if a column chunk of it has no
/// offset index, or if two footer bounds of the first sort column cannot
/// be compared with each other.
pub fn order_sort_keys_spec(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    sort_column_names: &[String],
    output_row_group_rows: usize,
) -> Result<
    SortKeyOrderSpecs<
        impl OperatorFactory<MergedRows> + 'static,
        impl OperatorFactory<ColumnPagesRequest> + 'static,
    >,
    SortKeyOrderError,
> {
    let mut row_groups = table.row_groups().iter();
    if row_groups.any(|row_group| row_group.deleted_rows.is_some()) {
        return Err(SortKeyOrderError::DeletedRows);
    }
    let mut chunks = table
        .row_groups()
        .iter()
        .flat_map(|row_group| &row_group.columns);
    if chunks.any(|chunk| !chunk.absent && chunk.pages.is_empty()) {
        return Err(SortKeyOrderError::MissingOffsetIndex);
    }
    let worker_count = dispatcher.worker_count();
    let topology = dispatcher.topology();
    let sort_columns = sort_column_names.iter().map(|name| {
        let column = table.schema().index_of(name);
        column.expect("sort columns name columns of the table")
    });
    let sort_columns: Vec<usize> = sort_columns.collect();

    // A file has at most one row group asked for at a time, so the queue
    // needs room for one request per file.
    let files = InputFile::list_files_of(table);
    let (requests, requested_row_groups) =
        channel_input::<QueryRowGroupMetadata>(dispatcher, files.len().max(1), Box::new(|| {}));
    let merge = SortKeyMerge::start(table.clone(), files, &sort_columns, requests, topology)?;
    let planner_worker = dispatcher.next_worker();
    let fetcher_worker = dispatcher.next_worker();

    // A column asked for has one request per input row group at most, and
    // only so many columns are asked for and not yet written out.
    let (column_pages_requests_sender, column_pages_requests) = channel_input::<ColumnPagesRequest>(
        dispatcher,
        COLUMNS_REQUESTED_AT_ONCE * table.row_groups().len().max(1),
        Box::new(|| {}),
    );
    let flushed_columns = Arc::new(FlushedColumns::new(fetcher_worker, dispatcher.waker_set()));
    let fetcher = PositionedColumnFetcher::new(
        table.clone(),
        &sort_columns,
        output_row_group_rows,
        flushed_columns.clone(),
        column_pages_requests_sender,
    );

    let read_medium = table.get_read_medium();
    let fetched_row_groups = requested_row_groups.chain(
        stealable::<QueryRowGroupMetadata>(topology)
            .into_iter()
            .collect(),
        // The fetcher is built with two extra queues. A request that needs
        // a read goes to the second, which every worker's fetcher takes
        // from. Nothing is sent to the first here.
        shared_work_queue::<QueryRowGroupMetadata>(worker_count)
            .into_iter()
            .zip(shared_work_queue::<QueryRowGroupMetadata>(worker_count))
            .map(|(io_row_groups_channel, uncached_row_groups_channel)| {
                RowGroupFetcherFactory::new(
                    read_medium,
                    true,
                    io_row_groups_channel,
                    uncached_row_groups_channel,
                )
            })
            .collect(),
    );
    let sort_keys = read_parquet(
        fetched_row_groups,
        RECORD_BATCH_SIZE,
        true,
        Arc::new(Vec::new()),
        // Only a scan that picks its own row groups reads this counter.
        // Here every row group is asked for by a request.
        Arc::new(AtomicUsize::new(0)),
    );
    let (dispatcher, sort_key_heads) = sort_keys.into_parts();
    let merged_rows = OperatorSpec::new(dispatcher, sort_key_heads)
        .chain_on_single_worker(planner_worker, SortKeyMergePlanner::new(merge))
        .chain(
            shared_work_queue::<SortKeyMergeJob>(worker_count)
                .into_iter()
                .collect(),
            DefaultUnaryFactory::<SortKeyMergeExecutor>::create_for_workers(worker_count),
        )
        .chain_on_single_worker(fetcher_worker, fetcher);
    Ok(SortKeyOrderSpecs {
        merged_rows,
        column_pages_requests,
        flushed_columns,
    })
}
