//! Reads tables with the operator that decodes pages itself, and with pivot's own scan.

use arrow_array::RecordBatch;
use dispatch::{
    DataFlowError, Dispatch, Projection, copy_out, return_to_worker_mpsc, stealable_fifo,
};
use parquet_engine::{
    DecodeRange, DecompressedPage, ParquetTable, QueryRowGroupMetadata, RangeCutterFactory,
    RowSelection, WorkerAllocator, table_input,
};
use planner::types::Type;
use sql_semantics::examples::read_pages::ReadPagesFactory;
use sql_semantics::pipeline::chain::BoxedChain;
use sql_semantics::scan::request_injector::RequestInjector;
use std::sync::Arc;
use vstd::prelude::Ghost;

/// Reads the pages with the rows that `selection` has of each row group.
pub fn cut_ranges(
    dispatch: &Dispatch,
    table: &Arc<ParquetTable>,
    columns: &Projection,
    selection: &RowSelection,
) -> BoxedChain<DecodeRange> {
    let dispatcher = dispatch.dispatcher();
    let columns = Arc::new(columns.clone());
    let requests = (0..table.row_groups().len()).map(|row_group| {
        QueryRowGroupMetadata::new(table, row_group, selection.clone(), columns.clone())
    });
    let (injector, mut senders) =
        RequestInjector::create(dispatcher, table, requests.collect(), Ghost::assume_new());
    for sender in &mut senders {
        sender.close();
    }
    let cutters = (0..4).map(|_| RangeCutterFactory {
        eq_predicates: Arc::new(Vec::new()),
        outstanding_row_groups: None,
        allocator: Arc::new(WorkerAllocator::new()),
        keep_dictionary_pages: true,
    });
    let ranges = injector.read_pages(dispatcher).chain(
        return_to_worker_mpsc::<DecompressedPage>(4),
        cutters.collect(),
    );
    ranges.boxed()
}

/// Reads the rows that `selection` has of each row group, with the operator that decodes pages.
/// The `columns` have these types.
pub fn read_selected_rows(
    dispatch: &Dispatch,
    table: &Arc<ParquetTable>,
    columns: &Projection,
    types: &[Type],
    selection: &RowSelection,
) -> Result<Vec<RecordBatch>, DataFlowError> {
    let ranges = cut_ranges(dispatch, table, columns, selection);
    let channels = stealable_fifo(ranges.dispatcher().topology());
    let operators = (0..4).map(|_| ReadPagesFactory {
        column_types: types.to_vec(),
    });
    let batches = ranges.chain(channels, operators.collect());
    batches.map_each(|batch| copy_out(&batch)).collect()
}

/// Reads the rows with pivot's own scan.
pub fn scan_table(
    dispatch: &Dispatch,
    table: &Arc<ParquetTable>,
    columns: &Projection,
) -> Result<Vec<RecordBatch>, DataFlowError> {
    let batches = table_input(dispatch.dispatcher(), table, columns.clone(), false).into_spec();
    batches.map_each(|batch| copy_out(&batch)).collect()
}
