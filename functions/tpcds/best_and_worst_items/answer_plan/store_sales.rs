//! The scan of the sales of one store. Both scans of the query only keep sales of the store
//! that is asked for, so the scan of the table only sends the sales that have the key of that
//! store, and leaves out the row groups that cannot have one.
//!
//! The scan takes its keys from a chain. Here that chain sends one row with the store that is
//! asked for: it counts the rows of a small table, which gives one row whatever the table
//! holds, and puts the store in place of the count.

use super::kit_compute::compute_rows;
use super::kit_expression::{constant, expression_views};
use super::kit_group::{GroupFunction, aggregate_all_rows, group_functions};
use super::kit_rows::sends_exactly;
use super::kit_scan::scan_rows;
use super::kit_value::ExecValue;
use super::page_key_chains::{are_equal, is_equal_to_a_key};
use super::page_select_for_plan::{has_key_of_no_row, rows_with_keys, select_rows_with_keys};
use super::profit_rows::{is_of_store, kept_of_scanned, scanned_conditions, scanned_types};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::examples::scan_table::{a_scan_is_a_projection, rows_with_columns};
use sql_semantics::facts::arrivals::{rows_in, rows_of_workers_are_rows_of_batches};
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::pick_columns;
use sql_semantics::pipeline::chain::{BoxedChain, Chain, have_types, sends_types, worker_count};
use sql_semantics::pipeline::column_value::value_or_null;
use sql_semantics::query::table_rows;
use sql_semantics::scan::parquet_table::{Table, has_readable_columns};
use sql_semantics::sql::aggregate::{aggregate, evaluate_aggregates};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The columns of a sale that are scanned: its store, its item, its address and its profit.
pub open spec fn sale_positions() -> Seq<usize> {
    seq![7usize, 2, 6, 22]
}

/// Whether both scans of the query keep the same of the sales `read` as of the sales `all`.
pub open spec fn has_all_kept_sales(read: Rows, all: Rows, store: Value) -> bool {
    &&& kept_of_scanned(read, false, store) == kept_of_scanned(all, false, store)
    &&& kept_of_scanned(read, true, store) == kept_of_scanned(all, true, store)
}

/// A chain that sends one row with the store that is asked for, or NULL if none is. The row is
/// made from the count of the first column of `table`, which has to be a small table.
fn send_store_key(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    store: Option<i32>,
) -> (result: (RecordBatchOperatorSpec, Ghost<Rows>))
    requires
        has_readable_columns(table.column_types(), seq![0usize]),
        pick_columns(table.column_types(), seq![0usize]) == seq![Type::Int32],
    ensures
        result.0.worker_count() == worker_count(*dispatcher),
        sends_exactly(result.0, result.1@, seq![Type::Int32]),
        result.1@.count(seq![value_or_null(store)]) > 0,
{
    let ghost store_value = value_or_null(store);
    let columns = vec![0];
    assert(columns@ =~= seq![0usize]);
    let scanned = scan_rows(dispatcher, table, columns);
    let ghost scanned_rows = project(
        table_rows(table.rows_by_row_group()),
        read_columns(seq![0usize]),
    );
    let types = vec![Type::Int32];
    assert(types@ =~= seq![Type::Int32]);
    let functions = vec![GroupFunction::CountStar];
    let count_types = vec![Type::Int64];
    let ghost count_functions = group_functions(functions@, types@);
    proof {
        assert(functions@.map_values(|function: GroupFunction| function.result_type(types@))
            =~= count_types@);
        assert(sends_exactly(scanned, scanned_rows, types@));
    }
    let counted = aggregate_all_rows(scanned, functions, &types);
    let ghost counted_rows = aggregate(scanned_rows, Seq::<Expression>::empty(), count_functions);
    assert(sends_exactly(counted, counted_rows, count_types@));
    let key = match store {
        Some(number) => ExecValue::Integer(number as i128),
        None => ExecValue::Null,
    };
    assert(key@ == store_value);
    let outputs = vec![constant(key)];
    let ghost only_store = seq![Expression::Constant(store_value)];
    assert(expression_views(outputs@) =~= only_store);
    let key_types = vec![Type::Int32];
    assert(key_types@ =~= seq![Type::Int32]);
    let keys = compute_rows(counted, outputs, &count_types, &key_types);
    let ghost key_rows = project(counted_rows, only_store);
    proof {
        let count_row = evaluate_aggregates(count_functions, scanned_rows);
        assert(counted_rows =~= Multiset::<Row>::empty().insert(count_row));
        project_adds_a_row(Multiset::empty(), only_store, count_row);
        assert(evaluate_each(only_store, count_row) =~= seq![store_value]);
    }
    (keys, Ghost(key_rows))
}

/// A scan of the query keeps no sale that the scan with the key of the store leaves out.
proof fn sales_of_other_stores_are_not_kept(
    all: Rows,
    keys: Rows,
    only_null_keys: bool,
    store: Value,
)
    requires
        keys.count(seq![store]) > 0,
    ensures
        kept_of_scanned(
            rows_with_keys(all, seq![keys], seq![0usize], seq![0usize]),
            only_null_keys,
            store,
        ) == kept_of_scanned(all, only_null_keys, store),
{
    let conditions = scanned_conditions(only_null_keys, store);
    let key_rows = seq![keys];
    let is_left_out = has_key_of_no_row(key_rows, seq![0usize], seq![0usize]);
    let read = rows_with_keys(all, key_rows, seq![0usize], seq![0usize]);
    assert forall|row: Row| #[trigger] passes_all(conditions, row) implies !is_left_out(row) by {
        reveal_with_fuel(evaluate, 2);
        let last = conditions.len() - 1;
        assert(conditions[last] == is_of_store(store));
        assert(evaluate(conditions[last], row) == compare(row[0], CompareType::Equal, store));
        let key = seq![store];
        assert(are_equal(key[0], row[0]));
        assert(is_equal_to_a_key(row[0], key_rows[0], 0));
        assert forall|f: int| 0 <= f < key_rows.len() implies is_equal_to_a_key(
            row[seq![0usize][f] as int],
            #[trigger] key_rows[f],
            seq![0usize][f] as int,
        ) by {
            assert(f == 0);
        }
    }
    assert(filter(read, conditions) =~= filter(all, conditions));
}

/// Scans the store, the item, the address and the profit of the sales of `table` that are of
/// the store. `key_table` is a small table whose first column is read to make the row with the
/// key of the store.
pub fn scan_sales_of_store(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    key_table: &Arc<ParquetTable>,
    store: Option<i32>,
) -> (batches: BoxedChain<RecordBatch>)
    requires
        has_readable_columns(table.column_types(), sale_positions()),
        pick_columns(table.column_types(), sale_positions()) == scanned_types(),
        has_readable_columns(key_table.column_types(), seq![0usize]),
        pick_columns(key_table.column_types(), seq![0usize]) == seq![Type::Int32],
    ensures
        batches.worker_count() == worker_count(*dispatcher),
        sends_types(batches, scanned_types()),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            batches.can_send(sent, true) ==> has_all_kept_sales(
                rows_of_items(sent.flatten_alt(), rows_in()),
                rows_with_columns(table.rows_by_row_group(), sale_positions()),
                value_or_null(store),
            ),
{
    let ghost store_value = value_or_null(store);
    let ghost all = rows_with_columns(table.rows_by_row_group(), sale_positions());
    let (keys, Ghost(key_rows)) = send_store_key(dispatcher, key_table, store);
    let columns = vec![7, 2, 6, 22];
    let types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
    ];
    proof {
        assert(columns@ =~= sale_positions());
        assert(types@ =~= scanned_types());
        a_scan_is_a_projection(table.rows_by_row_group(), sale_positions());
    }
    let ghost all_key_rows = seq![key_rows];
    let ghost key_types = seq![seq![Type::Int32]];
    let ghost key_chains = seq![keys];
    let chains_with_keys = vec![keys];
    let (key_columns, filter_columns) = (vec![0], vec![0]);
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize]);
        assert(filter_columns@ =~= seq![0usize]);
    }
    let selected = select_rows_with_keys(
        dispatcher,
        table,
        columns,
        &types,
        chains_with_keys,
        key_columns,
        filter_columns,
        Ghost(all_key_rows),
        Ghost(key_types),
    );
    let batches = selected.into_spec();
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            batches.can_send(sent, true) implies has_all_kept_sales(
            rows_of_items(sent.flatten_alt(), rows_in()),
            all,
            store_value,
        ) by {
            assert(selected.can_send(sent, true));
            rows_of_workers_are_rows_of_batches(sent);
            sales_of_other_stores_are_not_kept(all, key_rows, false, store_value);
            sales_of_other_stores_are_not_kept(all, key_rows, true, store_value);
        }
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            batches.can_send(sent, is_finished) implies have_types(sent, scanned_types()) by {
            assert(selected.can_send(sent, is_finished));
        }
    }
    batches
}

} // verus!
