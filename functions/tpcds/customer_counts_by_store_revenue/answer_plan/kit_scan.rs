//! The step of a plan that reads some columns of all rows of a table.

use super::kit_rows::sends_exactly;
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec};
use parquet_engine::ParquetTable;
use sql_semantics::examples::scan_table::{a_scan_is_a_projection, scan_table};
use sql_semantics::facts::arrivals::rows_of_workers_are_rows_of_batches;
use sql_semantics::pipeline::batch::pick_columns;
use sql_semantics::pipeline::batch_chain::BatchOrder;
use sql_semantics::pipeline::chain::{Chain, worker_count};
use sql_semantics::query::{rows_of_workers, table_rows};
use sql_semantics::scan::parquet_table::{Table, has_readable_columns};
use sql_semantics::sql::operator::{project, read_columns};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// `project(table, columns)`, where the table is one of those that the plan reads.
pub fn scan_rows(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    columns: Vec<usize>,
) -> (chain: RecordBatchOperatorSpec)
    requires
        has_readable_columns(table.column_types(), columns@),
    ensures
        chain.worker_count() == worker_count(*dispatcher),
        !chain.is_in_order(),
        sends_exactly(
            chain,
            project(table_rows(table.rows_by_row_group()), read_columns(columns@)),
            pick_columns(table.column_types(), columns@),
        ),
{
    let ghost read = columns@;
    let chain = RecordBatchOperatorSpec::from_spec(scan_table(dispatcher, table, columns));
    proof {
        a_scan_is_a_projection(table.rows_by_row_group(), read);
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            chain.can_send(sent, true) implies rows_of_workers(sent) == project(
            table_rows(table.rows_by_row_group()),
            read_columns(read),
        ) by {
            rows_of_workers_are_rows_of_batches(sent);
        }
    }
    chain
}

} // verus!
