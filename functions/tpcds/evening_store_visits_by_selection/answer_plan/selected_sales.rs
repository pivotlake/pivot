//! The scan of the sales: it sends only the sales whose time, household and store are joined
//! with some row, which are the only ones that count.

use super::count_visits::{KeyLookups, are_keys_of, key_sets_of, sale_types};
use super::key_counts::{keys_of_rows, null_is_no_key};
use super::keys::PassingKeys;
use super::page_select_rows::{
    SelectRows, Selection, is_allowed_key, select_rows_after, selects_rows,
};
use super::totals::{count_key, total, total_of_rows_that_count};
use super::visits::{JoinedRows, weight_of_sale};
use arrow_array::RecordBatch;
use dispatch::DataFlowDispatcher;
use parquet_engine::{DecodeRange, ParquetTable};
use planner::types::Type;
use sql_semantics::examples::scan_table::rows_with_columns;
use sql_semantics::facts::arrivals::rows_in;
use sql_semantics::facts::projected_rows::all_columns_are_the_row;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::pick_columns;
use sql_semantics::pipeline::chain::{BoxedChain, Chain, sends_types, worker_count};
use sql_semantics::pipeline::chain_after::{AllSent, can_be_all_sent, creates_after};
use sql_semantics::pipeline::column_value::{ColumnValue, is_null_or};
use sql_semantics::pipeline::operator::{Taken, UnarySpec};
use sql_semantics::scan::parquet_table::{Table, has_readable_columns};
use sql_semantics::sql::operator::{evaluate_each, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The sales of `table` whose keys are all joined: the keys of a sale are its `columns`, of its
/// time, its household and its store, and the filter of the time comes first because it lets
/// the fewest sales pass.
pub open spec fn sale_selection(
    table: &ParquetTable,
    columns: Seq<usize>,
    joined: JoinedRows,
) -> Selection {
    Selection {
        table: *table,
        columns,
        column_types: sale_types(),
        filter_columns: seq![0usize, 1, 2],
        key_sets: key_sets_of(joined),
        sent_columns: seq![0usize, 1, 2],
        pair: None,
    }
}

/// Whether the row is the keys of a sale: three values that are NULL or integers of 32 bits.
pub open spec fn is_sale(row: Row) -> bool {
    &&& row.len() == 3
    &&& is_null_or::<i32>(row, 0)
    &&& is_null_or::<i32>(row, 1)
    &&& is_null_or::<i32>(row, 2)
}

/// A key that is joined with some row is allowed.
proof fn a_joined_key_is_allowed(keys: Rows, sale: Row, column: int)
    requires
        is_null_or::<i32>(sale, column),
        count_key(keys, sale[column]) != 0,
    ensures
        is_allowed_key(keys_of_rows(keys), sale[column]),
{
    null_is_no_key(keys);
    let key = choose|key: i32| #[trigger] key.sql_value() == sale[column];
    assert(sale[column] == Value::Integer(key as int));
    assert(keys_of_rows(keys)(key as int));
}

/// A sale that the scan leaves out is joined with nothing.
proof fn a_sale_left_out_is_not_counted(selection: Selection, joined: JoinedRows, sale: Row)
    requires
        selection.filter_columns == seq![0usize, 1, 2],
        selection.key_sets == key_sets_of(joined),
        selection.pair is None,
        is_sale(sale),
        !(selection.passes())(sale),
    ensures
        weight_of_sale(joined)(sale) == 0,
{
    let of_store = count_key(joined.stores, sale[2]);
    let of_time = count_key(joined.times, sale[0]);
    let of_household = count_key(joined.households, sale[1]);
    if of_store != 0 && of_time != 0 && of_household != 0 {
        a_joined_key_is_allowed(joined.times, sale, 0);
        a_joined_key_is_allowed(joined.households, sale, 1);
        a_joined_key_is_allowed(joined.stores, sale, 2);
        assert forall|f: int| 0 <= f < 3 implies is_allowed_key(
            #[trigger] selection.key_sets[f],
            sale[selection.filter_columns[f] as int],
        ) by {}
        assert(false);
    }
    assert(of_store * of_time * of_household == 0) by (nonlinear_arith)
        requires
            of_store == 0 || of_time == 0 || of_household == 0,
    ;
}

/// The sales that the scan sends count for as much as all sales.
pub proof fn selected_sales_count_for_all(selection: Selection, joined: JoinedRows, sales: Rows)
    requires
        selection.filter_columns == seq![0usize, 1, 2],
        selection.sent_columns == seq![0usize, 1, 2],
        selection.key_sets == key_sets_of(joined),
        selection.pair is None,
        forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> is_sale(sale),
    ensures
        total(selection.selected_of(sales), weight_of_sale(joined)) == total(
            sales,
            weight_of_sale(joined),
        ),
{
    let passing = sales.filter(selection.passes());
    let expressions = read_columns(selection.sent_columns);
    assert forall|sale: Row| #[trigger] passing.count(sale) > 0 implies evaluate_each(
        expressions,
        sale,
    ) == sale by {
        assert(is_sale(sale));
        assert(evaluate_each(expressions, sale) =~= sale);
    }
    all_columns_are_the_row(passing, expressions);
    assert forall|sale: Row| #[trigger] sales.count(sale) > 0 && !(selection.passes())(
        sale,
    ) implies weight_of_sale(joined)(sale) == 0 by {
        a_sale_left_out_is_not_counted(selection, joined, sale);
    }
    total_of_rows_that_count(sales, selection.passes(), weight_of_sale(joined));
}

/// Creates the operator that selects sales, once the keys are there.
fn select_sales_with_keys(joined: Ghost<JoinedRows>, selection: Ghost<Selection>) -> (create:
    impl FnOnce(AllSent<PassingKeys>) -> SelectRows)
    requires
        selection@.is_valid(),
        selection@.column_types == sale_types(),
        selection@.filter_columns == seq![0usize, 1, 2],
        selection@.sent_columns == seq![0usize, 1, 2],
        selection@.key_sets == key_sets_of(joined@),
        selection@.pair is None,
    ensures
        forall|keys: AllSent<PassingKeys>|
            are_keys_of(keys@, joined@) ==> #[trigger] creates_after(
                create,
                keys,
                selects_rows(selection@),
            ),
{
    move |keys: AllSent<PassingKeys>| -> (operator: SelectRows)
        requires
            are_keys_of(keys@, joined@),
        ensures
            operator.invariant(),
            operator.definition() == selects_rows(selection@),
            operator.history() == Seq::<Taken<DecodeRange, RecordBatch>>::empty(),
        {
            match KeyLookups::create(keys.as_slice()) {
                Ok(lookups) => {
                    let filters = lookups.list_allowed_keys(joined);
                    let filter_columns = vec![0, 1, 2];
                    let sent_columns = vec![0, 1, 2];
                    let column_types = vec![Type::Int32, Type::Int32, Type::Int32];
                    assert(filter_columns@ =~= selection@.filter_columns);
                    assert(sent_columns@ =~= selection@.sent_columns);
                    assert(column_types@ =~= selection@.column_types);
                    SelectRows::create(
                        filters,
                        filter_columns,
                        sent_columns,
                        column_types,
                        None,
                        selection,
                    )
                },
                Err(message) => SelectRows::create_failing(message, selection),
            }
        }
}

/// Reads the sales in `table` whose keys are all joined, once `keys` are there. The `columns`
/// are the keys of a sale: of its time, its household and its store.
pub fn select_sales(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    columns: Vec<usize>,
    keys: BoxedChain<PassingKeys>,
    joined: Ghost<JoinedRows>,
) -> (sales: BoxedChain<RecordBatch>)
    requires
        columns.len() == 3,
        has_readable_columns(table.column_types(), columns@),
        pick_columns(table.column_types(), columns@) == sale_types(),
        keys.worker_count() == worker_count(*dispatcher),
        forall|items: Seq<PassingKeys>| #[trigger]
            can_be_all_sent(keys, items) ==> are_keys_of(items, joined@),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_types(sales, sale_types()),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            sales.can_send(sent, is_finished) ==> (is_finished ==> rows_of_items(
                sent.flatten_alt(),
                rows_in(),
            ) == sale_selection(&**table, columns@, joined@).selected_of(
                rows_with_columns(table.rows_by_row_group(), columns@),
            )),
{
    let ghost selection = sale_selection(&**table, columns@, joined@);
    proof {
        assert(selection.sent_types() =~= sale_types());
        assert(selection.is_valid());
    }
    let worker_count = dispatcher.worker_count();
    let mut create = Vec::new();
    for worker in 0..worker_count
        invariant
            create.len() == worker,
            selection.is_valid(),
            selection == sale_selection(&**table, columns@, joined@),
            forall|all_keys: AllSent<PassingKeys>, w: int|
                are_keys_of(all_keys@, joined@) && 0 <= w < create.len() ==> #[trigger] creates_after(
                    create[w],
                    all_keys,
                    selects_rows(selection),
                ),
    {
        create.push(select_sales_with_keys(joined, Ghost(selection)));
    }
    select_rows_after(dispatcher, table, columns, keys, create, Ghost(selection))
}

} // verus!
