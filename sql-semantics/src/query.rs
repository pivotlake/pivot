//! What it means that a query returns the right rows.
//!
//! The answer is what all workers send, in any order.

#[cfg(verus_only)]
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::chain::Chain;
#[cfg(verus_only)]
use crate::pipeline::operator::all_rows;
#[cfg(verus_only)]
use crate::scan::parquet_table::Table;
#[cfg(verus_only)]
use crate::sql::order::Answers;
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows};
#[cfg(verus_only)]
use arrow_array::RecordBatch;
#[cfg(verus_only)]
use parquet_engine::ParquetTable;
#[cfg(verus_only)]
use std::sync::Arc;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

/// The rows of all row groups.
pub open spec fn table_rows(table: Seq<Seq<Row>>) -> Rows
    decreases table.len(),
{
    if table.len() == 0 {
        Multiset::empty()
    } else {
        table_rows(table.drop_last()).add(table.last().to_multiset())
    }
}

/// The rows of each table.
pub open spec fn rows_of_tables(tables: Seq<Arc<ParquetTable>>) -> Seq<Rows> {
    tables.map_values(|table: Arc<ParquetTable>| table_rows(table.rows_by_row_group()))
}

/// The rows all workers sent.
pub open spec fn rows_of_workers(sent: Seq<Seq<RecordBatch>>) -> Rows
    decreases sent.len(),
{
    if sent.len() == 0 {
        Multiset::empty()
    } else {
        rows_of_workers(sent.drop_last()).add(all_rows(sent.last()).to_multiset())
    }
}

/// Whether the client gets the rows of `output`, in this order. Only the batches of one
/// worker stay in the order in which they were sent, so that worker has to send all rows.
pub open spec fn arrive_in_order(sent: Seq<Seq<RecordBatch>>, output: Seq<Row>) -> bool {
    exists|worker: int|
        0 <= worker < sent.len() && output == all_rows(#[trigger] sent[worker]) && forall|
            other: int,
        |
            0 <= other < sent.len() && other != worker ==> all_rows(#[trigger] sent[other]).len()
                == 0
}

/// Whether the client gets one of `answers`.
pub open spec fn is_an_answer(sent: Seq<Seq<RecordBatch>>, answers: Answers) -> bool {
    exists|output: Seq<Row>| #[trigger] arrive_in_order(sent, output) && answers(output)
}

} // verus!
