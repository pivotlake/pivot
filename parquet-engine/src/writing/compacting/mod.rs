//! Compaction of sorted files. This module decides the order of the output
//! rows.
//!
//! Every input file is sorted. The output is all their rows, merged by
//! sort key. This module reads only the sort columns, merges them, and
//! cuts the result into output row groups.
//!
//! For each output row group it produces:
//!
//! - the sort columns, with their rows in output order;
//! - runs that say which input rows its rows are.
//!
//! The other columns are not read here.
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
//!                 │  SortKeysRowGroupCutter  │  in order and cuts them into
//!                 └──────────────────────────┘  output row groups
//!                              │ SortKeysRowGroup
//!                              ▼
//! ```
//!
//! At most one row group of sort keys per input file is in memory. The
//! planner asks the scan for a row group only when the merge needs it
//! (see [`sort_key_merge`]).

mod error;
mod input_file;
mod sort_key_merge;
mod sort_key_merge_executor;
mod sort_key_merge_planner;
mod sort_keys_row_group_cutter;

pub use error::SortKeyOrderError;
pub use sort_keys_row_group_cutter::{InputRun, SortKeysRowGroup};

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use arrow_array::RecordBatch;
use dispatch::{
    DataFlowDispatcher, DefaultUnaryFactory, OperatorFactory, OperatorSpec, Projection,
    RECORD_BATCH_SIZE, channel_input, shared_work_queue, stealable, to_single_worker_mpsc,
};

use crate::reading::read_parquet;
use crate::types::metadata::QueryRowGroupMetadata;
use crate::{ParquetTable, RowGroupFetcherFactory};
use input_file::InputFile;
use sort_key_merge::{SortKeyMerge, SortKeyMergeJob};
use sort_key_merge_executor::{MergedSortKeys, SortKeyMergeExecutor};
use sort_key_merge_planner::SortKeyMergePlanner;
use sort_keys_row_group_cutter::SortKeysRowGroupCutter;

/// Builds the dataflow that merges the files of `table` by the columns
/// named `sort_column_names` (see the [module](self)).
///
/// Its output is one [`SortKeysRowGroup`] per output row group. An output
/// row group has `output_row_group_rows` rows, except the last.
///
/// Every file of `table` must be sorted by those columns, ascending, NULLs
/// first. Rows with equal keys come out in no particular order.
///
/// Fails if the table has deleted rows, or if two footer bounds of the
/// first sort column cannot be compared with each other.
pub fn order_sort_keys_spec(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    sort_column_names: &[String],
    output_row_group_rows: usize,
) -> Result<
    OperatorSpec<SortKeysRowGroup, impl OperatorFactory<SortKeysRowGroup> + 'static>,
    SortKeyOrderError,
> {
    let mut row_groups = table.row_groups().iter();
    if row_groups.any(|row_group| row_group.deleted_rows.is_some()) {
        return Err(SortKeyOrderError::DeletedRows);
    }
    let worker_count = dispatcher.worker_count();
    let topology = dispatcher.topology();
    let sort_columns = sort_column_names.iter().map(|name| {
        let column = table.schema().index_of(name);
        column.expect("sort columns name columns of the table")
    });
    let sort_columns: Vec<usize> = sort_columns.collect();
    let projection = Projection::columns(sort_columns.iter().copied());
    let sort_column_count = sort_columns.len();

    // A file has at most one row group asked for at a time, so the queue
    // needs room for one request per file.
    let files = InputFile::list_files_of(table);
    let (requests, requested_row_groups) =
        channel_input::<QueryRowGroupMetadata>(dispatcher, files.len().max(1), Box::new(|| {}));
    let merge = SortKeyMerge::start(table.clone(), files, &sort_columns, requests, topology)?;
    let planner_worker = dispatcher.next_worker();
    let cutter_worker = dispatcher.next_worker();

    let shared_projection = Arc::new(projection.clone());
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
                    shared_projection.clone(),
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
        projection,
        RECORD_BATCH_SIZE,
        true,
        Arc::new(Vec::new()),
        // Only a scan that picks its own row groups reads this counter.
        // Here every row group is asked for by a request.
        Arc::new(AtomicUsize::new(0)),
    );
    let (dispatcher, sort_key_heads) = sort_keys.into_parts();
    let sort_keys_row_groups = OperatorSpec::new(dispatcher, sort_key_heads)
        .chain(
            to_single_worker_mpsc::<RecordBatch>(worker_count, planner_worker)
                .into_iter()
                .collect(),
            SortKeyMergePlanner::create_for_workers(merge, worker_count, planner_worker),
        )
        .chain(
            shared_work_queue::<SortKeyMergeJob>(worker_count)
                .into_iter()
                .collect(),
            DefaultUnaryFactory::<SortKeyMergeExecutor>::create_for_workers(worker_count),
        )
        .chain(
            to_single_worker_mpsc::<MergedSortKeys>(worker_count, cutter_worker)
                .into_iter()
                .collect(),
            (0..worker_count)
                .map(|_| SortKeysRowGroupCutter::new(output_row_group_rows, sort_column_count))
                .collect(),
        );
    Ok(sort_keys_row_groups)
}
