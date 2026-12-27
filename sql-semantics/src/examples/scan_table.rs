//! A scan of all rows of a table, for the operators of a query to be chained to.

#[cfg(verus_only)]
use crate::facts::arrivals::rows_of_workers_are_rows_of_items;
#[cfg(verus_only)]
use crate::facts::projected_rows::{project_both, project_each};
#[cfg(verus_only)]
use crate::facts::row_bags::{rows_of_items, rows_of_lists, same_rows_of_each};
#[cfg(verus_only)]
use crate::facts::whole_columns::{projection_reads_whole_columns, whole_columns_have_their_types};
#[cfg(verus_only)]
use crate::pipeline::batch::{Batch, has_columns, pick_columns};
use crate::pipeline::chain::BoxedChain;
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, sends_types, worker_count};
#[cfg(verus_only)]
use crate::pipeline::operator::all_rows;
#[cfg(verus_only)]
use crate::query::{rows_of_workers, table_rows};
#[cfg(verus_only)]
use crate::scan::parquet_table::Table;
#[cfg(verus_only)]
use crate::scan::predicate::conditions_of;
#[cfg(verus_only)]
use crate::sql::operator::{evaluate_each, filter, project, read_columns};
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, Projection};
use parquet_engine::{ParquetTable, table_input_with_filter_and_eq_predicates};
use std::sync::Arc;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The rows of a batch, which are in no order.
pub open spec fn rows_in() -> spec_fn(RecordBatch) -> Rows {
    |batch: RecordBatch| batch.rows().to_multiset()
}

pub open spec fn pick_from_each(rows: Seq<Row>, columns: Seq<usize>) -> Seq<Row> {
    rows.map_values(|row: Row| pick_columns(row, columns))
}

/// The values in `columns` of all rows of the table.
pub open spec fn rows_with_columns(table: Seq<Seq<Row>>, columns: Seq<usize>) -> Rows {
    rows_of_items(table, |rows: Seq<Row>| pick_from_each(rows, columns).to_multiset())
}

/// Every row that a scan can return is one of the table.
pub proof fn scanned_rows_are_from_the_table(
    table: Seq<Seq<Row>>,
    columns: Seq<usize>,
    row: Row,
)
    requires
        rows_with_columns(table, columns).count(row) > 0,
    ensures
        exists|row_group: int, i: int|
            0 <= row_group < table.len() && 0 <= i < table[row_group].len() && row == pick_columns(
                #[trigger] table[row_group][i],
                columns,
            ),
{
    let rows_of = |rows: Seq<Row>| pick_from_each(rows, columns).to_multiset();
    let row_group = crate::facts::row_bags::find_item_with_row(table, rows_of, row);
    let picked = pick_from_each(table[row_group], columns);
    assert(picked.contains(row));
    assert(row == pick_columns(table[row_group][picked.index_of(row)], columns));
}

/// What a scan of `columns` returns is the table with only these columns.
pub proof fn a_scan_is_a_projection(table: Seq<Seq<Row>>, columns: Seq<usize>)
    ensures
        rows_with_columns(table, columns) == project(table_rows(table), read_columns(columns)),
    decreases table.len(),
{
    let expressions = read_columns(columns);
    if table.len() == 0 {
        assert(project(Multiset::empty(), expressions) == Multiset::<Row>::empty());
    } else {
        let earlier = table.drop_last();
        let last = table.last();
        a_scan_is_a_projection(earlier, columns);
        project_both(table_rows(earlier), last.to_multiset(), expressions);
        project_each(last, expressions);
        assert forall|row: Row| #[trigger] evaluate_each(expressions, row) == pick_columns(
            row,
            columns,
        ) by {
            assert(evaluate_each(expressions, row) =~= pick_columns(row, columns));
        }
        assert(last.map_values(|row: Row| evaluate_each(expressions, row)) =~= pick_from_each(
            last,
            columns,
        ));
    }
}

/// The rows of a list of batches, as rows of a list of items.
proof fn rows_of_batches_are_rows_of_items(batches: Seq<RecordBatch>)
    ensures
        all_rows(batches).to_multiset() == rows_of_items(batches, rows_in()),
    decreases batches.len(),
{
    if batches.len() == 0 {
        assert(all_rows(batches) =~= Seq::empty());
        assert(all_rows(batches).to_multiset() =~= Multiset::empty());
    } else {
        let earlier = batches.drop_last();
        rows_of_batches_are_rows_of_items(earlier);
        let rows = |batches: Seq<RecordBatch>| batches.map_values(|batch: RecordBatch| batch.rows());
        assert(rows(batches).drop_last() =~= rows(earlier));
        assert(all_rows(batches) == all_rows(earlier) + batches.last().rows());
        vstd::seq_lib::lemma_multiset_commutative(all_rows(earlier), batches.last().rows());
    }
}

pub proof fn rows_of_workers_are_rows_of_batches(sent: Seq<Seq<RecordBatch>>)
    ensures
        rows_of_workers(sent) == rows_of_items(sent.flatten_alt(), rows_in()),
{
    rows_of_workers_are_rows_of_items(sent);
    assert forall|w: int| 0 <= w < sent.len() implies all_rows(#[trigger] sent[w]).to_multiset()
        == rows_of_items(sent[w], rows_in()) by {
        rows_of_batches_are_rows_of_items(sent[w]);
    }
    same_rows_of_each(
        sent,
        |batches: Seq<RecordBatch>| all_rows(batches).to_multiset(),
        sent,
        |batches: Seq<RecordBatch>| rows_of_items(batches, rows_in()),
    );
    rows_of_lists(sent, rows_in());
}

/// Reads `columns` of all rows of `table`.
pub fn scan_table(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    columns: Vec<usize>,
) -> (rows: BoxedChain<RecordBatch>)
    requires
        has_columns(table.column_types(), columns@),
    ensures
        rows.worker_count() == worker_count(*dispatcher),
        sends_types(rows, pick_columns(table.column_types(), columns@)),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool|
            sent.len() == rows.worker_count() && #[trigger] rows.can_send(sent, is_finished) ==> {
                let all = rows_of_items(sent.flatten_alt(), rows_in());
                &&& all.subset_of(rows_with_columns(table.rows_by_row_group(), columns@))
                &&& is_finished ==> all == rows_with_columns(table.rows_by_row_group(), columns@)
            },
{
    let ghost all = table_rows(table.rows_by_row_group());
    let ghost expected = project(all, read_columns(columns@));
    let no_conditions = Arc::new(Vec::new());
    proof {
        a_scan_is_a_projection(table.rows_by_row_group(), columns@);
        assert(filter(all, conditions_of(no_conditions@)) =~= all);
        whole_columns_have_their_types(columns@, table.column_types());
    }
    let projection = Projection { column_indices: columns, extracts: Vec::new() };
    proof {
        projection_reads_whole_columns(&projection);
    }
    let rows = table_input_with_filter_and_eq_predicates(
        dispatcher,
        table,
        projection,
        false,  // add_row_group_metadata
        None,
        None,
        no_conditions,
    ).into_spec();
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool|
            sent.len() == rows.worker_count() && #[trigger] rows.can_send(
                sent,
                is_finished,
            ) implies {
            let arrived = rows_of_items(sent.flatten_alt(), rows_in());
            &&& arrived.subset_of(expected)
            &&& is_finished ==> arrived == expected
        } by {
            rows_of_workers_are_rows_of_batches(sent);
            if is_finished {
                assert(rows_of_workers(sent) =~= expected);
            }
        }
    }
    rows
}

} // verus!
