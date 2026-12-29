//! The chain that runs in place of the plan.
//!
//! The query returns the first hundred ids of the items of a category with the sum of their
//! sales of a month in three tables of sales. Nearly every id has such a sale, so the chain
//! runs the plan for the items whose id is at most a bound, and the scan of each table of
//! sales is given the keys of these items and of the days of the month. If fewer ids are
//! found than the query returns, a second pass behind a gate runs the plan for all items of
//! the category. `totals_of_first_ids` says why the first rows are the same either way.

mod column_values;
mod fallback_gate;
mod first_rows;
mod group_lost_rows;
mod kit_bound;
mod kit_compute;
mod kit_conditions;
mod kit_distinct_keys;
mod kit_expression;
mod kit_fail;
mod kit_filter;
mod kit_group;
mod kit_group_columns;
mod kit_group_keys;
mod kit_join;
mod kit_join_conditions;
mod kit_join_kinds;
mod kit_join_order;
mod kit_join_sides;
mod kit_joined_keys;
mod kit_lost_rows;
mod kit_order;
mod kit_pick;
mod kit_rows;
mod kit_scalar;
mod kit_scan;
mod kit_share;
mod kit_union;
mod kit_value;
mod later_ids;
mod lost_by_column;
mod page_column_rows;
mod page_differences;
mod page_key_chains;
mod page_key_rows;
mod page_key_tables;
mod page_level_counts;
mod page_levels;
mod page_prune_row_groups;
mod page_ranges;
mod page_requested_ranges;
mod page_runs;
mod page_select_for_plan;
mod page_select_requested;
mod page_select_rows;
mod page_sparse_keys;
mod plan_parts;
mod totals_of_first_ids;

use self::column_values::{all_are_wide, all_have, projected_are_wide, projected_have};
use self::fallback_gate::{
    count_first_rows, count_of, create_gate, gate_for, let_through_gate, mark_types, with_mark,
};
use self::kit_expression::{
    cast, column, compare, constant, expression_views, read_constant, text,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, group_functions, group_rows, group_types};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_kinds::keep_rows_with_match;
use self::kit_join_order::projected_rows_have_all_columns;
use self::kit_join_sides::join_keeping_first;
use self::kit_lost_rows::{join_loses_no_other_rows, join_with_lost_misses_no_row, sends_all_but};
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::ExecNumberType;
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_union::unite_rows;
use self::kit_value::{ExecValue, read_count_constant, read_int32_constant};
use self::later_ids::{first_items, is_text_or_null, is_within};
use self::page_key_chains::is_equal_to_a_key;
use self::page_select_for_plan::{
    equal_values_have_a_key, has_key_of_no_row, select_rows_with_keys,
};
use self::plan_parts::{
    address_columns, addresses_of_zone, by_id, catalog_columns, category_and_id, day_columns,
    days_of_month, first_totals, first_two, has_listed_id, id_and_key, id_and_price,
    ids_of_category, is_address_of_sale, is_day_of_sale, is_in_month, is_in_zone,
    is_item_of_sale, is_of_category, items_of_plan, listed_items, only_first, only_second,
    plan_is_its_parts, sale_at_address, sale_on_day, sales_in_zone, sales_of_plan,
    sales_on_days, sales_with_ids, same_values_are_compared, store_columns, sum_of_prices,
    sums_of_channel, totals_of, web_columns,
};
use self::totals_of_first_ids::{
    fewer_items_are_wide, items_to_read_again, rows_to_sort, sorted_rows_give_the_answer, thrice,
};
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec, UnaryError};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::facts::table_rows::each_row_is_in_a_row_group;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, worker_count};
use sql_semantics::pipeline::shared_batches::SharedBatches;
use sql_semantics::query::{arrive_in_order, is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::{Table, has_readable_columns};
use sql_semantics::sql::expression::CompareType;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::{product, semi_join};
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// Whether these are the tables that the plan reads.
spec fn are_tables_of_plan(tables: Seq<Arc<ParquetTable>>) -> bool {
    &&& tables.len() == table_count()
    &&& forall|table: int|
        0 <= table < tables.len() ==> accepts_table_types(
            table,
            (#[trigger] tables[table]).column_types(),
        )
}

/// The types of an item: its id and its key.
spec fn item_types() -> Seq<Type> {
    seq![Type::Utf8, Type::Int32]
}

/// The type of a key.
spec fn key_types() -> Seq<Type> {
    seq![Type::Int32]
}

/// The types of a sale: its item, its day, its address and its price.
spec fn sale_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }]
}

/// The types of an id and the sum of its sales.
spec fn total_types() -> Seq<Type> {
    seq![Type::Utf8, Type::Decimal { precision: 38, scale: 2 }]
}

/// The sales of the month in the time zone in each of the three tables, with the days and the
/// addresses read from one table each.
spec fn sales_of_chain(tables: Seq<Rows>, constants: Row) -> Seq<Rows> {
    let days = days_of_month(tables[3], constants);
    let addresses = addresses_of_zone(tables[4], constants);
    seq![
        sales_in_zone(project(tables[2], store_columns()), days, addresses),
        sales_in_zone(project(tables[7], catalog_columns()), days, addresses),
        sales_in_zone(project(tables[12], web_columns()), days, addresses),
    ]
}

/// Whether each of `readers` sends `rows`.
spec fn all_send(
    readers: Seq<RecordBatchOperatorSpec>,
    rows: Rows,
    types: Seq<Type>,
    dispatcher: DataFlowDispatcher,
) -> bool {
    forall|i: int|
        0 <= i < readers.len() ==> {
            &&& (#[trigger] readers[i]).worker_count() == worker_count(dispatcher)
            &&& sends_exactly(readers[i], rows, types)
        }
}

/// Readers of a chain, which all send its rows.
fn share_with_readers(
    dispatcher: &DataFlowDispatcher,
    chain: RecordBatchOperatorSpec,
    reader_count: usize,
    Ghost(rows): Ghost<Rows>,
    Ghost(types): Ghost<Seq<Type>>,
) -> (result: (Vec<RecordBatchOperatorSpec>, SharedBatches))
    requires
        chain.worker_count() == worker_count(*dispatcher),
        sends_exactly(chain, rows, types),
    ensures
        result.0.len() == reader_count,
        all_send(result.0@, rows, types, *dispatcher),
        result.1.source() == chain,
{
    let (readers, shared) = share_rows(chain, reader_count);
    assert forall|i: int| 0 <= i < readers.len() implies (#[trigger] readers@[i]).worker_count()
        == worker_count(*dispatcher) && sends_exactly(readers@[i], rows, types) by {
        let reader = readers[i];
        assert(sends_exactly(chain, rows, types));
    }
    (readers, shared)
}

/// The last of the readers, which is taken from them.
fn take_reader(
    readers: &mut Vec<RecordBatchOperatorSpec>,
    dispatcher: &DataFlowDispatcher,
    Ghost(rows): Ghost<Rows>,
    Ghost(types): Ghost<Seq<Type>>,
) -> (reader: RecordBatchOperatorSpec)
    requires
        old(readers).len() > 0,
        all_send(old(readers)@, rows, types, *dispatcher),
    ensures
        final(readers).len() == old(readers).len() - 1,
        all_send(final(readers)@, rows, types, *dispatcher),
        reader.worker_count() == worker_count(*dispatcher),
        sends_exactly(reader, rows, types),
{
    let ghost before = readers@;
    let reader = readers.pop().unwrap();
    assert(reader == before[before.len() - 1]);
    assert forall|i: int| 0 <= i < readers.len() implies (#[trigger] readers@[i]).worker_count()
        == worker_count(*dispatcher) && sends_exactly(readers@[i], rows, types) by {
        assert(readers@[i] == before[i]);
    }
    reader
}

/// The last `count` of the readers, which are taken from them.
fn take_readers(
    readers: &mut Vec<RecordBatchOperatorSpec>,
    count: usize,
    dispatcher: &DataFlowDispatcher,
    Ghost(rows): Ghost<Rows>,
    Ghost(types): Ghost<Seq<Type>>,
) -> (taken: Vec<RecordBatchOperatorSpec>)
    requires
        old(readers).len() >= count,
        all_send(old(readers)@, rows, types, *dispatcher),
    ensures
        taken.len() == count,
        final(readers).len() == old(readers).len() - count,
        all_send(final(readers)@, rows, types, *dispatcher),
        all_send(taken@, rows, types, *dispatcher),
{
    let ghost total = readers.len();
    let mut taken: Vec<RecordBatchOperatorSpec> = Vec::new();
    while taken.len() < count
        invariant
            taken.len() <= count <= total,
            readers.len() + taken.len() == total,
            all_send(readers@, rows, types, *dispatcher),
            all_send(taken@, rows, types, *dispatcher),
        decreases count - taken.len(),
    {
        let reader = take_reader(readers, dispatcher, Ghost(rows), Ghost(types));
        let ghost before = taken@;
        taken.push(reader);
        assert forall|i: int| 0 <= i < taken.len() implies (#[trigger] taken@[i]).worker_count()
            == worker_count(*dispatcher) && sends_exactly(taken@[i], rows, types) by {
            if i < before.len() {
                assert(taken@[i] == before[i]);
            }
        }
    }
    taken
}

/// The items whose id an item of the category has: the id and the key of each.
fn find_listed_items(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        result matches Ok(listed) ==> {
            &&& listed.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                listed,
                listed_items(
                    rows_of_tables(tables@)[0],
                    rows_of_tables(tables@)[1],
                    constants.rows()[0],
                ),
                item_types(),
            )
        },
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(rows_of_tables(tables@)[0] == table_rows(tables[0].rows_by_row_group()));
        assert(rows_of_tables(tables@)[1] == table_rows(tables[1].rows_by_row_group()));
    }
    let columns = vec![1, 0];
    let types = vec![Type::Utf8, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= id_and_key());
        assert(pick_columns(tables[0].column_types(), columns@) =~= types@);
        assert(types@ =~= item_types());
    }
    let all_items = scan_rows(dispatcher, &tables[0], columns);
    let columns = vec![12, 1];
    let listing_types = vec![Type::Utf8, Type::Utf8];
    proof {
        assert(read_columns(columns@) =~= category_and_id());
        assert(pick_columns(tables[1].column_types(), columns@) =~= listing_types@);
    }
    let listing = scan_rows(dispatcher, &tables[1], columns);
    let category = read_constant(constants, 0, &Type::Utf8)?;
    let conditions = vec![compare(column(0), CompareType::Equal, category)];
    assert(expression_views(conditions@) =~= is_of_category(given));
    let of_category = keep_rows(listing, conditions, &listing_types);
    let id_type = vec![Type::Utf8];
    let columns = vec![1];
    proof {
        assert(read_columns(columns@) =~= only_second());
        assert(pick_columns(listing_types@, columns@) =~= id_type@);
    }
    let ids = pick_columns_of(of_category, columns, Ghost(listing_types@));
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_first());
        assert(pick_columns(id_type@, columns@) =~= id_type@);
    }
    let listed_ids = pick_columns_of(ids, columns, Ghost(id_type@));
    assert(sends_exactly(
        listed_ids,
        ids_of_category(rows_of_tables(tables@)[1], given),
        id_type@,
    ));
    let (keys, keys_of_ids) = (vec![0], vec![0]);
    let kept = vec![0, 1];
    proof {
        assert(equal_columns(keys@, 2, keys_of_ids@) =~= has_listed_id());
        assert(read_columns(kept@) =~= first_two());
        assert(pick_columns(types@, kept@) =~= item_types());
        assert(sends_exactly(
            all_items,
            project(rows_of_tables(tables@)[0], id_and_key()),
            types@,
        ));
    }
    Ok(keep_rows_with_match(all_items, listed_ids, (&types, &id_type), (keys, keys_of_ids), kept))
}

/// The keys of the days of the month.
fn find_days(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (days: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            days,
            days_of_month(rows_of_tables(tables@)[3], constants.rows()[0]),
            key_types(),
        ),
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(rows_of_tables(tables@)[3] == table_rows(tables[3].rows_by_row_group()));
    }
    let columns = vec![0, 6, 8];
    let types = vec![Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= day_columns());
        assert(pick_columns(tables[3].column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, &tables[3], columns);
    let conditions = vec![
        compare(column(1), CompareType::Equal, constant(read_int32_constant(constants, 1))),
        compare(column(2), CompareType::Equal, constant(read_int32_constant(constants, 2))),
    ];
    assert(expression_views(conditions@) =~= is_in_month(given));
    let of_month = keep_rows(all_days, conditions, &types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_first());
        assert(pick_columns(types@, columns@) =~= key_types());
    }
    pick_columns_of(of_month, columns, Ghost(types@))
}

/// The keys of the addresses in the time zone.
fn find_addresses(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (addresses: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        addresses.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            addresses,
            addresses_of_zone(rows_of_tables(tables@)[4], constants.rows()[0]),
            key_types(),
        ),
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(rows_of_tables(tables@)[4] == table_rows(tables[4].rows_by_row_group()));
    }
    let columns = vec![0, 11];
    let types = vec![Type::Int32, Type::Decimal { precision: 5, scale: 2 }];
    proof {
        assert(read_columns(columns@) =~= address_columns());
        assert(pick_columns(tables[4].column_types(), columns@) =~= types@);
    }
    let all_addresses = scan_rows(dispatcher, &tables[4], columns);
    let conditions = vec![
        compare(
            cast(column(1), ExecNumberType::Decimal { precision: 12, scale: 2 }),
            CompareType::Equal,
            cast(
                constant(read_int32_constant(constants, 3)),
                ExecNumberType::Decimal { precision: 12, scale: 2 },
            ),
        ),
    ];
    assert(expression_views(conditions@) =~= is_in_zone(given));
    let in_zone = keep_rows(all_addresses, conditions, &types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_first());
        assert(pick_columns(types@, columns@) =~= key_types());
    }
    pick_columns_of(in_zone, columns, Ghost(types@))
}

/// True for a sale that the scan may leave out: its item is not one of `items`, or its day is
/// not one of `days`.
spec fn is_left_out(items: Rows, days: Rows) -> spec_fn(Row) -> bool {
    has_key_of_no_row(seq![items, days], seq![1usize, 0usize], seq![0usize, 1usize])
}

/// True for a row whose first column is the key of none of `items`.
spec fn lacks_item(items: Rows) -> spec_fn(Row) -> bool {
    |row: Row| !is_equal_to_a_key(row[0], items, 1)
}

/// A sale that the scan leaves out and that is on one of the days is of none of the items.
proof fn sale_on_day_left_out_lacks_item(items: Rows, days: Rows, sale: Row, day: Row)
    requires
        sale.len() == 4,
        day.len() == 1,
        days.count(day) > 0,
        is_left_out(items, days)(sale),
        passes_all(is_day_of_sale(), sale + day),
    ensures
        lacks_item(items)(evaluate_each(sale_on_day(), sale + day)),
{
    let pair = sale + day;
    let on_day = evaluate_each(sale_on_day(), pair);
    assert(on_day =~= seq![sale[0], sale[2], sale[3], day[0]]);
    let key_rows = seq![items, days];
    let key_columns = seq![1usize, 0usize];
    let filter_columns = seq![0usize, 1usize];
    let f = choose|f: int|
        0 <= f < key_rows.len() && !is_equal_to_a_key(
            sale[filter_columns[f] as int],
            #[trigger] key_rows[f],
            key_columns[f] as int,
        );
    if f == 1 {
        same_values_are_compared(sale, day, 1, 4);
        equal_values_have_a_key(days, 0, day, sale[1]);
    } else {
        assert(!is_equal_to_a_key(sale[0], items, 1));
    }
}

/// A sale of none of the items is still of none of them with the key of its address.
proof fn sale_at_address_lacks_item(items: Rows, sale: Row, address: Row)
    requires
        sale.len() == 4,
        address.len() == 1,
        lacks_item(items)(sale),
    ensures
        lacks_item(items)(evaluate_each(sale_at_address(), sale + address)),
{
    let pair = sale + address;
    assert(evaluate_each(sale_at_address(), pair) =~= seq![sale[0], sale[2], address[0]]);
}

/// A sale of none of the items is joined with none of them.
proof fn sale_lacking_item_is_not_joined(items: Rows, item: Row, sale: Row)
    requires
        items.count(item) > 0,
        item.len() == 2,
        sale.len() == 3,
        lacks_item(items)(sale),
    ensures
        !passes_all(is_item_of_sale(), item + sale),
{
    if passes_all(is_item_of_sale(), item + sale) {
        same_values_are_compared(item, sale, 1, 2);
        equal_values_have_a_key(items, 1, item, sale[0]);
    }
}

/// The sum of the sales of each id of `items` in one table of sales. The scan of the sales is
/// given the keys of the items and of the days, and the joins of the plan follow: with the
/// days, with the addresses, and with the items for their ids.
fn find_sums_of_channel(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    columns: Vec<usize>,
    (items, item_keys): (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    (days, day_keys): (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    addresses: RecordBatchOperatorSpec,
    Ghost(item_rows): Ghost<Rows>,
    Ghost(day_rows): Ghost<Rows>,
    Ghost(address_rows): Ghost<Rows>,
) -> (sums: RecordBatchOperatorSpec)
    requires
        columns.len() == 4,
        has_readable_columns(table.column_types(), columns@),
        pick_columns(table.column_types(), columns@) == sale_types(),
        items.worker_count() == worker_count(*dispatcher),
        item_keys.worker_count() == worker_count(*dispatcher),
        days.worker_count() == worker_count(*dispatcher),
        day_keys.worker_count() == worker_count(*dispatcher),
        addresses.worker_count() == worker_count(*dispatcher),
        sends_exactly(items, item_rows, item_types()),
        sends_exactly(item_keys, item_rows, item_types()),
        sends_exactly(days, day_rows, key_types()),
        sends_exactly(day_keys, day_rows, key_types()),
        sends_exactly(addresses, address_rows, key_types()),
        all_are_wide(item_rows, 2),
        all_are_wide(day_rows, 1),
        all_are_wide(address_rows, 1),
    ensures
        sums.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sums,
            sums_of_channel(
                item_rows,
                sales_in_zone(
                    project(table_rows(table.rows_by_row_group()), read_columns(columns@)),
                    day_rows,
                    address_rows,
                ),
            ),
            total_types(),
        ),
{
    let ghost all_sales = project(table_rows(table.rows_by_row_group()), read_columns(columns@));
    let ghost on_day_rows = sales_on_days(all_sales, day_rows);
    let ghost zone_rows = sales_in_zone(all_sales, day_rows, address_rows);
    let types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
    ];
    let types_of_items = vec![Type::Utf8, Type::Int32];
    let key_type = vec![Type::Int32];
    proof {
        assert(types@ =~= sale_types());
        assert(types_of_items@ =~= item_types());
        assert(key_type@ =~= key_types());
        projected_rows_have_all_columns(
            table_rows(table.rows_by_row_group()),
            read_columns(columns@),
        );
        projected_rows_have_all_columns(
            filter(product(all_sales, day_rows), is_day_of_sale()),
            sale_on_day(),
        );
        projected_rows_have_all_columns(
            filter(product(on_day_rows, address_rows), is_address_of_sale()),
            sale_at_address(),
        );
    }

    // The sales of the items on the days.
    let ghost key_rows = seq![item_rows, day_rows];
    let ghost types_of_keys = seq![item_types(), key_types()];
    let ghost key_chains = seq![item_keys, day_keys];
    let chains_with_keys = vec![item_keys, day_keys];
    let (key_columns, filter_columns) = (vec![1, 0], vec![0, 1]);
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![1usize, 0usize]);
        assert(filter_columns@ =~= seq![0usize, 1usize]);
    }
    let selected = select_rows_with_keys(
        dispatcher,
        table,
        columns,
        &types,
        chains_with_keys,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(types_of_keys),
    );
    assert(sends_all_but(selected, all_sales, is_left_out(item_rows, day_rows), types@));

    // With the key of the day of each.
    let (keys, keys_of_days) = (vec![1], vec![0]);
    let (kept, kept_of_days) = (vec![0, 2, 3], vec![0]);
    let types_on_days = vec![
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    proof {
        assert(equal_columns(keys@, 4, keys_of_days@) =~= is_day_of_sale());
        assert(joined_columns(kept@, 4, kept_of_days@) =~= sale_on_day());
        assert(pick_columns(key_type@, kept_of_days@) =~= key_types());
        assert(pick_columns(types@, kept@) + pick_columns(key_type@, kept_of_days@)
            =~= types_on_days@);
    }
    let on_days = join_on_equal_columns(
        selected,
        days,
        (&types, &key_type),
        (keys, keys_of_days),
        (kept, kept_of_days),
    );
    proof {
        assert forall|row: Row, day: Row|
            #![trigger all_sales.count(row), day_rows.count(day)]
            all_sales.count(row) > 0 && is_left_out(item_rows, day_rows)(row) && day_rows.count(day)
                > 0 && passes_all(is_day_of_sale(), row + day) implies lacks_item(item_rows)(
            evaluate_each(sale_on_day(), row + day),
        ) by {
            sale_on_day_left_out_lacks_item(item_rows, day_rows, row, day);
        }
        join_loses_no_other_rows(
            on_days,
            (selected, all_sales, is_left_out(item_rows, day_rows), types@),
            (days, day_rows, key_type@),
            is_day_of_sale(),
            sale_on_day(),
            lacks_item(item_rows),
            types_on_days@,
        );
    }

    // With the key of the address of each. The sales stay in memory, and the addresses are
    // read past them.
    let (keys, keys_of_addresses) = (vec![1], vec![0]);
    let (kept, kept_of_addresses) = (vec![0, 2], vec![0]);
    let types_in_zone = vec![Type::Int32, Type::Decimal { precision: 7, scale: 2 }, Type::Int32];
    proof {
        assert(equal_columns(keys@, 4, keys_of_addresses@) =~= is_address_of_sale());
        assert(joined_columns(kept@, 4, kept_of_addresses@) =~= sale_at_address());
        assert(pick_columns(types_on_days@, kept@) =~= seq![
            Type::Int32,
            Type::Decimal { precision: 7, scale: 2 },
        ]);
        assert(pick_columns(key_type@, kept_of_addresses@) =~= key_types());
        assert(pick_columns(types_on_days@, kept@) + pick_columns(key_type@, kept_of_addresses@)
            =~= types_in_zone@);
    }
    let in_zone = join_keeping_first(
        on_days,
        addresses,
        (&types_on_days, &key_type),
        (keys, keys_of_addresses),
        (kept, kept_of_addresses),
    );
    proof {
        assert forall|row: Row, address: Row|
            #![trigger on_day_rows.count(row), address_rows.count(address)]
            on_day_rows.count(row) > 0 && lacks_item(item_rows)(row) && address_rows.count(address)
                > 0 && passes_all(is_address_of_sale(), row + address) implies lacks_item(
            item_rows,
        )(evaluate_each(sale_at_address(), row + address)) by {
            sale_at_address_lacks_item(item_rows, row, address);
        }
        join_loses_no_other_rows(
            in_zone,
            (on_days, on_day_rows, lacks_item(item_rows), types_on_days@),
            (addresses, address_rows, key_type@),
            is_address_of_sale(),
            sale_at_address(),
            lacks_item(item_rows),
            types_in_zone@,
        );
    }

    // With the id of the item of each. No sale that the plan joins is left out.
    let (keys, keys_of_sales) = (vec![1], vec![0]);
    let (kept, kept_of_sales) = (vec![0], vec![1]);
    let types_with_ids = vec![Type::Utf8, Type::Decimal { precision: 7, scale: 2 }];
    proof {
        assert(equal_columns(keys@, 2, keys_of_sales@) =~= is_item_of_sale());
        assert(joined_columns(kept@, 2, kept_of_sales@) =~= id_and_price());
        assert(pick_columns(types_of_items@, kept@) =~= seq![Type::Utf8]);
        assert(pick_columns(types_in_zone@, kept_of_sales@) =~= seq![
            Type::Decimal { precision: 7, scale: 2 },
        ]);
        assert(pick_columns(types_of_items@, kept@) + pick_columns(types_in_zone@, kept_of_sales@)
            =~= types_with_ids@);
    }
    let with_ids = join_keeping_first(
        items,
        in_zone,
        (&types_of_items, &types_in_zone),
        (keys, keys_of_sales),
        (kept, kept_of_sales),
    );
    proof {
        assert forall|item: Row, row: Row|
            #![trigger item_rows.count(item), zone_rows.count(row)]
            zone_rows.count(row) > 0 && lacks_item(item_rows)(row) && item_rows.count(item)
                > 0 implies !passes_all(is_item_of_sale(), item + row) by {
            sale_lacking_item_is_not_joined(item_rows, item, row);
        }
        join_with_lost_misses_no_row(
            with_ids,
            (items, item_rows, types_of_items@),
            (in_zone, zone_rows, lacks_item(item_rows), types_in_zone@),
            is_item_of_sale(),
            id_and_price(),
            types_with_ids@,
        );
    }
    assert(sends_exactly(with_ids, sales_with_ids(item_rows, zone_rows), types_with_ids@));

    // The sum of each id, through the three projections of the plan.
    let keys = vec![0];
    let functions = vec![GroupFunction::Sum(1)];
    let types_of_sums = vec![Type::Utf8, Type::Decimal { precision: 38, scale: 2 }];
    proof {
        assert(read_columns(keys@) =~= only_first());
        assert(group_functions(functions@, types_with_ids@) =~= sum_of_prices());
        assert(group_types(types_with_ids@, keys@, functions@) =~= types_of_sums@);
        assert(types_of_sums@ =~= total_types());
    }
    let sums = group_rows(with_ids, keys, functions, &types_with_ids);
    let columns = vec![0, 1];
    proof {
        assert(read_columns(columns@) =~= first_two());
        assert(pick_columns(types_of_sums@, columns@) =~= types_of_sums@);
    }
    let once = pick_columns_of(sums, columns, Ghost(types_of_sums@));
    let columns = vec![0, 1];
    proof {
        assert(read_columns(columns@) =~= first_two());
        assert(pick_columns(types_of_sums@, columns@) =~= types_of_sums@);
    }
    let twice = pick_columns_of(once, columns, Ghost(types_of_sums@));
    let columns = vec![0, 1];
    proof {
        assert(read_columns(columns@) =~= first_two());
        assert(pick_columns(types_of_sums@, columns@) =~= types_of_sums@);
    }
    pick_columns_of(twice, columns, Ghost(types_of_sums@))
}

/// The sums of one table of sales, with readers that are taken from those of the items, the
/// days and the addresses: two, two and one.
fn find_sums_with_readers(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    columns: Vec<usize>,
    item_readers: &mut Vec<RecordBatchOperatorSpec>,
    days: &mut Vec<RecordBatchOperatorSpec>,
    addresses: &mut Vec<RecordBatchOperatorSpec>,
    Ghost(item_rows): Ghost<Rows>,
    Ghost(day_rows): Ghost<Rows>,
    Ghost(address_rows): Ghost<Rows>,
) -> (sums: RecordBatchOperatorSpec)
    requires
        columns.len() == 4,
        has_readable_columns(table.column_types(), columns@),
        pick_columns(table.column_types(), columns@) == sale_types(),
        old(item_readers).len() >= 2,
        old(days).len() >= 2,
        old(addresses).len() >= 1,
        all_send(old(item_readers)@, item_rows, item_types(), *dispatcher),
        all_send(old(days)@, day_rows, key_types(), *dispatcher),
        all_send(old(addresses)@, address_rows, key_types(), *dispatcher),
        all_are_wide(item_rows, 2),
        all_are_wide(day_rows, 1),
        all_are_wide(address_rows, 1),
    ensures
        final(item_readers).len() == old(item_readers).len() - 2,
        final(days).len() == old(days).len() - 2,
        final(addresses).len() == old(addresses).len() - 1,
        all_send(final(item_readers)@, item_rows, item_types(), *dispatcher),
        all_send(final(days)@, day_rows, key_types(), *dispatcher),
        all_send(final(addresses)@, address_rows, key_types(), *dispatcher),
        sums.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sums,
            sums_of_channel(
                item_rows,
                sales_in_zone(
                    project(table_rows(table.rows_by_row_group()), read_columns(columns@)),
                    day_rows,
                    address_rows,
                ),
            ),
            total_types(),
        ),
{
    let items = take_reader(item_readers, dispatcher, Ghost(item_rows), Ghost(item_types()));
    let item_keys = take_reader(item_readers, dispatcher, Ghost(item_rows), Ghost(item_types()));
    let days_to_join = take_reader(days, dispatcher, Ghost(day_rows), Ghost(key_types()));
    let day_keys = take_reader(days, dispatcher, Ghost(day_rows), Ghost(key_types()));
    let addresses_to_join = take_reader(
        addresses,
        dispatcher,
        Ghost(address_rows),
        Ghost(key_types()),
    );
    find_sums_of_channel(
        dispatcher,
        table,
        columns,
        (items, item_keys),
        (days_to_join, day_keys),
        addresses_to_join,
        Ghost(item_rows),
        Ghost(day_rows),
        Ghost(address_rows),
    )
}

/// The sums of the three tables of sales together, and the total of each id.
fn add_up_sums(
    in_stores: RecordBatchOperatorSpec,
    by_catalog: RecordBatchOperatorSpec,
    on_web: RecordBatchOperatorSpec,
    Ghost(item_rows): Ghost<Rows>,
    Ghost(sales): Ghost<Seq<Rows>>,
) -> (totals: RecordBatchOperatorSpec)
    requires
        by_catalog.worker_count() == in_stores.worker_count(),
        on_web.worker_count() == in_stores.worker_count(),
        sends_exactly(in_stores, sums_of_channel(item_rows, sales[0]), total_types()),
        sends_exactly(by_catalog, sums_of_channel(item_rows, sales[1]), total_types()),
        sends_exactly(on_web, sums_of_channel(item_rows, sales[2]), total_types()),
    ensures
        totals.worker_count() == in_stores.worker_count(),
        sends_exactly(totals, totals_of(thrice(item_rows), sales), total_types()),
{
    let types_of_sums = vec![Type::Utf8, Type::Decimal { precision: 38, scale: 2 }];
    assert(types_of_sums@ =~= total_types());
    let two = unite_rows(in_stores, by_catalog, &types_of_sums);
    let three = unite_rows(two, on_web, &types_of_sums);
    let keys = vec![0];
    let functions = vec![GroupFunction::Sum(1)];
    proof {
        assert(read_columns(keys@) =~= only_first());
        assert(group_functions(functions@, types_of_sums@) =~= sum_of_prices());
        assert(group_types(types_of_sums@, keys@, functions@) =~= types_of_sums@);
    }
    let totals = group_rows(three, keys, functions, &types_of_sums);
    let columns = vec![0, 1];
    proof {
        assert(read_columns(columns@) =~= first_two());
        assert(pick_columns(types_of_sums@, columns@) =~= types_of_sums@);
        let all_items = thrice(item_rows);
        assert(all_items[0] == item_rows && all_items[1] == item_rows && all_items[2] == item_rows);
    }
    pick_columns_of(totals, columns, Ghost(types_of_sums@))
}

/// The total of the sales of each id of `items` in the three tables of sales.
fn find_totals(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    items: RecordBatchOperatorSpec,
    days: Vec<RecordBatchOperatorSpec>,
    addresses: Vec<RecordBatchOperatorSpec>,
    Ghost(item_rows): Ghost<Rows>,
    Ghost(given): Ghost<Row>,
) -> (totals: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        items.worker_count() == worker_count(*dispatcher),
        sends_exactly(items, item_rows, item_types()),
        all_are_wide(item_rows, 2),
        days.len() == 6,
        all_send(days@, days_of_month(rows_of_tables(tables@)[3], given), key_types(), *dispatcher),
        addresses.len() == 3,
        all_send(
            addresses@,
            addresses_of_zone(rows_of_tables(tables@)[4], given),
            key_types(),
            *dispatcher,
        ),
    ensures
        totals.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            totals,
            totals_of(thrice(item_rows), sales_of_chain(rows_of_tables(tables@), given)),
            total_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost day_rows = days_of_month(all_tables[3], given);
    let ghost address_rows = addresses_of_zone(all_tables[4], given);
    let ghost sales = sales_of_chain(all_tables, given);
    let mut days = days;
    let mut addresses = addresses;
    proof {
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(accepts_table_types(7, tables[7].column_types()));
        assert(accepts_table_types(12, tables[12].column_types()));
        assert(all_tables[2] == table_rows(tables[2].rows_by_row_group()));
        assert(all_tables[7] == table_rows(tables[7].rows_by_row_group()));
        assert(all_tables[12] == table_rows(tables[12].rows_by_row_group()));
        projected_are_wide(
            filter(project(all_tables[3], day_columns()), is_in_month(given)),
            only_first(),
        );
        projected_are_wide(
            filter(project(all_tables[4], address_columns()), is_in_zone(given)),
            only_first(),
        );
    }
    // The items have six readers: for each table of sales, its join and the keys of its scan.
    let (mut item_readers, shared_items) = share_with_readers(
        dispatcher,
        items,
        6,
        Ghost(item_rows),
        Ghost(item_types()),
    );

    let columns = vec![2, 0, 6, 15];
    proof {
        assert(read_columns(columns@) =~= store_columns());
        assert(pick_columns(tables[2].column_types(), columns@) =~= sale_types());
    }
    let in_stores = find_sums_with_readers(
        dispatcher,
        &tables[2],
        columns,
        &mut item_readers,
        &mut days,
        &mut addresses,
        Ghost(item_rows),
        Ghost(day_rows),
        Ghost(address_rows),
    );
    assert(sends_exactly(in_stores, sums_of_channel(item_rows, sales[0]), total_types()));

    let columns = vec![15, 0, 6, 23];
    proof {
        assert(read_columns(columns@) =~= catalog_columns());
        assert(pick_columns(tables[7].column_types(), columns@) =~= sale_types());
    }
    let by_catalog = find_sums_with_readers(
        dispatcher,
        &tables[7],
        columns,
        &mut item_readers,
        &mut days,
        &mut addresses,
        Ghost(item_rows),
        Ghost(day_rows),
        Ghost(address_rows),
    );
    assert(sends_exactly(by_catalog, sums_of_channel(item_rows, sales[1]), total_types()));

    let columns = vec![3, 0, 7, 23];
    proof {
        assert(read_columns(columns@) =~= web_columns());
        assert(pick_columns(tables[12].column_types(), columns@) =~= sale_types());
    }
    let on_web = find_sums_with_readers(
        dispatcher,
        &tables[12],
        columns,
        &mut item_readers,
        &mut days,
        &mut addresses,
        Ghost(item_rows),
        Ghost(day_rows),
        Ghost(address_rows),
    );
    assert(sends_exactly(on_web, sums_of_channel(item_rows, sales[2]), total_types()));

    let totals = add_up_sums(in_stores, by_catalog, on_web, Ghost(item_rows), Ghost(sales));
    run_with_source(shared_items, totals)
}

/// The listed items have their id, which is a text or NULL, and their key.
proof fn listed_items_have_text_ids(tables: &[Arc<ParquetTable>], constants: Row)
    requires
        tables.len() == table_count(),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].rows_by_row_group().len() && 0
                <= row < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].rows_by_row_group()[row_group][row],
            ),
    ensures
        all_have(
            listed_items(rows_of_tables(tables@)[0], rows_of_tables(tables@)[1], constants),
            0,
            is_text_or_null(),
        ),
        all_are_wide(
            listed_items(rows_of_tables(tables@)[0], rows_of_tables(tables@)[1], constants),
            2,
        ),
{
    let table = tables[0].rows_by_row_group();
    let holds = |row: Row| 1 < row.len() && is_text_or_null()(row[1]);
    assert forall|row_group: int, i: int|
        0 <= row_group < table.len() && 0 <= i < table[row_group].len() implies holds(
        #[trigger] table[row_group][i],
    ) by {
        assert(accepts_row(0, tables[0].rows_by_row_group()[row_group][i]));
    }
    each_row_is_in_a_row_group(table, holds);
    let rows = rows_of_tables(tables@)[0];
    assert(rows == table_rows(table));
    assert(all_have(rows, 1, is_text_or_null()));
    projected_have(rows, id_and_key(), 1, 0, is_text_or_null());
    let with_ids = project(rows, id_and_key());
    let matched = semi_join(
        with_ids,
        ids_of_category(rows_of_tables(tables@)[1], constants),
        has_listed_id(),
    );
    assert forall|row: Row| #[trigger] matched.count(row) > 0 implies 0 <= 0 < row.len()
        && is_text_or_null()(row[0]) by {
        assert(with_ids.count(row) > 0);
    }
    projected_have(matched, first_two(), 0, 0, is_text_or_null());
    projected_are_wide(matched, first_two());
}

/// A copy of some bytes.
fn copy_bytes(bytes: &Vec<u8>) -> (copy: Vec<u8>)
    ensures
        copy@ == bytes@,
{
    let mut copy: Vec<u8> = Vec::new();
    for i in 0..bytes.len()
        invariant
            copy@ == bytes@.take(i as int),
    {
        copy.push(bytes[i]);
        assert(bytes@.take(i + 1) =~= bytes@.take(i as int).push(bytes@[i as int]));
    }
    assert(bytes@.take(bytes.len() as int) =~= bytes@);
    copy
}

/// The id that the plan is first run up to, for a table of items with this many row groups.
/// Any id is right: the rows that the query returns are the same, and only the time differs.
///
/// The ids of the data that this function was written for are eight `A`s and then a number in
/// base 16, with the letters `A` to `P` as digits and the lowest digit first, and about two
/// items have each id. So the items with the first ids are those whose numbers end in the most
/// zeros. A category has a tenth of the items, and nearly every id has a sale that is asked
/// for, so the bound is chosen for about three thousand ids, of which some five hundred are
/// of one category: the query returns a hundred.
fn pick_bound(row_group_count: usize) -> (bound: Vec<u8>) {
    let groups: u64 = if row_group_count > 1_000_000 {
        1_000_000
    } else {
        row_group_count as u64
    };
    let mut with_zeros: u64 = groups * 131_072 / 2;
    let mut zeros: usize = 0;
    while zeros < 7 && with_zeros / 16 >= 2_400
        invariant
            zeros <= 7,
        decreases 7 - zeros,
    {
        with_zeros = with_zeros / 16;
        zeros += 1;
    }
    let digit: u64 = if with_zeros == 0 || 38_400 / with_zeros > 15 {
        15
    } else {
        38_400 / with_zeros
    };
    let mut bound: Vec<u8> = Vec::new();
    while bound.len() < 8 + zeros
        invariant
            zeros <= 7,
        decreases 8 + zeros - bound.len(),
    {
        bound.push(65);
    }
    bound.push(65 + digit as u8);
    while bound.len() < 16
        decreases 16 - bound.len(),
    {
        bound.push(80);
    }
    bound
}

/// The first totals by id, in order: from the items with the first ids if enough ids have a
/// sale that is asked for, and else from all items of the category.
fn find_first_totals(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    row_count: usize,
    offset: usize,
) -> (result: Result<(RecordBatchOperatorSpec, Ghost<Seq<u8>>), UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
        all_are_wide(
            listed_items(
                rows_of_tables(tables@)[0],
                rows_of_tables(tables@)[1],
                constants.rows()[0],
            ),
            2,
        ),
        row_count + offset <= i64::MAX,
    ensures
        result matches Ok((sorted, bound)) ==> sends_in_order(
            sorted,
            limit(
                sort(
                    rows_to_sort(
                        listed_items(
                            rows_of_tables(tables@)[0],
                            rows_of_tables(tables@)[1],
                            constants.rows()[0],
                        ),
                        sales_of_chain(rows_of_tables(tables@), constants.rows()[0]),
                        bound@,
                        row_count + offset,
                    ),
                    by_id(),
                ),
                Value::Integer(row_count as int),
                Value::Integer(offset as int),
            ),
            total_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let ghost listed_rows = listed_items(all_tables[0], all_tables[1], given);
    let ghost sales = sales_of_chain(all_tables, given);
    let ghost day_rows = days_of_month(all_tables[3], given);
    let ghost address_rows = addresses_of_zone(all_tables[4], given);
    let least = row_count + offset;
    assert(accepts_table_types(0, tables[0].column_types()));
    let bound = pick_bound(tables[0].row_groups().len());
    let ghost limit_id = bound@;
    let types_of_totals = vec![Type::Utf8, Type::Decimal { precision: 38, scale: 2 }];
    let types_of_items = vec![Type::Utf8, Type::Int32];
    proof {
        assert(types_of_totals@ =~= total_types());
        assert(types_of_items@ =~= item_types());
        assert(!types_of_totals@.contains(Type::Variant));
        assert(!types_of_items@.contains(Type::Variant));
    }

    // The days and the addresses that are asked for. Each is read once, for the three tables
    // of sales of both runs of the plan.
    let all_days = find_days(dispatcher, constants, tables);
    let (mut day_readers, shared_days) = share_with_readers(
        dispatcher,
        all_days,
        12,
        Ghost(day_rows),
        Ghost(key_types()),
    );
    let first_days = take_readers(
        &mut day_readers,
        6,
        dispatcher,
        Ghost(day_rows),
        Ghost(key_types()),
    );
    let all_addresses = find_addresses(dispatcher, constants, tables);
    let (mut address_readers, shared_addresses) = share_with_readers(
        dispatcher,
        all_addresses,
        6,
        Ghost(address_rows),
        Ghost(key_types()),
    );
    let first_addresses = take_readers(
        &mut address_readers,
        3,
        dispatcher,
        Ghost(address_rows),
        Ghost(key_types()),
    );

    // The items of the category, for both runs, and those with the first ids.
    let listed = find_listed_items(dispatcher, constants, tables)?;
    let (mut listed_readers, shared_listed) = share_with_readers(
        dispatcher,
        listed,
        2,
        Ghost(listed_rows),
        Ghost(item_types()),
    );
    let listed_again = take_reader(
        &mut listed_readers,
        dispatcher,
        Ghost(listed_rows),
        Ghost(item_types()),
    );
    let listed_first = take_reader(
        &mut listed_readers,
        dispatcher,
        Ghost(listed_rows),
        Ghost(item_types()),
    );
    let conditions = vec![compare(column(0), CompareType::LessEqual, text(copy_bytes(&bound)))];
    assert(expression_views(conditions@) =~= is_within(0, limit_id));
    let first = keep_rows(listed_first, conditions, &types_of_items);
    let ghost first_rows = first_items(listed_rows, limit_id);
    assert(sends_exactly(first, first_rows, types_of_items@));
    proof {
        fewer_items_are_wide(listed_rows, limit_id, Multiset::empty());
    }
    let found = find_totals(
        dispatcher,
        tables,
        first,
        first_days,
        first_addresses,
        Ghost(first_rows),
        Ghost(given),
    );
    let ghost found_rows = totals_of(thrice(first_rows), sales);
    assert(sends_exactly(found, found_rows, total_types()));

    // Whether enough of them have an id up to the bound: one gate for yes, and one for no.
    let (mut readers, shared_found) = share_rows(found, 2);
    let ghost both_readers = readers@;
    let found_to_pass = readers.pop().unwrap();
    let found_to_count = readers.pop().unwrap();
    assert(found_to_pass == both_readers[1] && found_to_count == both_readers[0]);
    let counted = count_first_rows(
        found_to_count,
        copy_bytes(&bound),
        &types_of_totals,
        Ghost(found_rows),
    );
    let ghost count_rows = count_of(filter(found_rows, is_within(0, limit_id)));
    let (mut readers, shared_count) = share_rows(counted, 2);
    let ghost both_readers = readers@;
    let count_for_too_few = readers.pop().unwrap();
    let count_for_enough = readers.pop().unwrap();
    assert(count_for_too_few == both_readers[1] && count_for_enough == both_readers[0]);
    let enough = create_gate(count_for_enough, least, true, Ghost(count_rows));
    let too_few = create_gate(count_for_too_few, least, false, Ghost(count_rows));
    let ghost enough_rows = gate_for(found_rows, limit_id, least as int, true);
    let ghost too_few_rows = gate_for(found_rows, limit_id, least as int, false);
    assert(sends_exactly(enough, enough_rows, mark_types()));
    assert(sends_exactly(too_few, too_few_rows, mark_types()));
    let (mut readers, shared_gate) = share_rows(too_few, 2);
    let ghost both_readers = readers@;
    let gate_of_rows = readers.pop().unwrap();
    let gate_of_items = readers.pop().unwrap();
    assert(gate_of_rows == both_readers[1] && gate_of_items == both_readers[0]);

    // The rows that were found, if they are enough.
    let outputs = vec![column(0), column(1), constant(ExecValue::Integer(0))];
    let kept = vec![0, 1];
    proof {
        assert(read_columns(kept@) =~= first_two());
        assert(expression_views(outputs@) =~= with_mark(first_two()));
    }
    let passed = let_through_gate(
        found_to_pass,
        enough,
        &types_of_totals,
        outputs,
        kept,
        Ghost(found_rows),
        Ghost(enough_rows),
    );

    // The plan for all items of the category, if they are too few. It reads no sale otherwise.
    let outputs = vec![column(0), column(1), constant(ExecValue::Integer(0))];
    let kept = vec![0, 1];
    proof {
        assert(read_columns(kept@) =~= first_two());
        assert(expression_views(outputs@) =~= with_mark(first_two()));
    }
    let again = let_through_gate(
        listed_again,
        gate_of_items,
        &types_of_items,
        outputs,
        kept,
        Ghost(listed_rows),
        Ghost(too_few_rows),
    );
    let ghost again_rows = items_to_read_again(listed_rows, sales, limit_id, least as int);
    assert(sends_exactly(again, again_rows, types_of_items@));
    proof {
        fewer_items_are_wide(listed_rows, limit_id, too_few_rows);
    }
    let found_again = find_totals(
        dispatcher,
        tables,
        again,
        day_readers,
        address_readers,
        Ghost(again_rows),
        Ghost(given),
    );
    let outputs = vec![column(0), column(1), constant(ExecValue::Integer(0))];
    let kept = vec![0, 1];
    proof {
        assert(read_columns(kept@) =~= first_two());
        assert(expression_views(outputs@) =~= with_mark(first_two()));
    }
    let passed_again = let_through_gate(
        found_again,
        gate_of_rows,
        &types_of_totals,
        outputs,
        kept,
        Ghost(totals_of(thrice(again_rows), sales)),
        Ghost(too_few_rows),
    );

    // Both together are the rows to sort: one of the two has no rows.
    let both = unite_rows(passed, passed_again, &types_of_totals);
    assert(sends_exactly(
        both,
        rows_to_sort(listed_rows, sales, limit_id, least as int),
        total_types(),
    ));
    let order = vec![OrderBy::new(0, false, false)];
    assert(sort_keys(order@) =~= by_id());
    let sorted = sort_and_limit_rows(both, order, row_count, offset, Ghost(total_types()));
    let with_gate = run_with_source(shared_gate, sorted);
    let with_count = run_with_source(shared_count, with_gate);
    let with_found = run_with_source(shared_found, with_count);
    let with_listed = run_with_source(shared_listed, with_found);
    let with_addresses = run_with_source(shared_addresses, with_listed);
    Ok((run_with_source(shared_days, with_addresses), Ghost(limit_id)))
}

/// Returns the rows that the plan returns.
pub fn answer_plan(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    functions: &[PivotFunction],
) -> (answer: BoxedChain<RecordBatch>)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        accepts_functions(functions@),
        tables.len() == table_count(),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].rows_by_row_group().len() && 0
                <= row < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].rows_by_row_group()[row_group][row],
            ),
        forall|table: int|
            0 <= table < tables.len() ==> accepts_table_types(
                table,
                (#[trigger] tables[table]).column_types(),
            ),
        tables[1] == tables[0],
        tables[5] == tables[0],
        tables[6] == tables[0],
        tables[8] == tables[3],
        tables[9] == tables[4],
        tables[10] == tables[0],
        tables[11] == tables[0],
        tables[13] == tables[3],
        tables[14] == tables[4],
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> is_an_answer(
                sent,
                plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
            ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let ghost listed_rows = listed_items(all_tables[0], all_tables[1], given);
    let ghost sales = sales_of_chain(all_tables, given);
    let ghost plan = plan_answers(all_tables, given, functions@);
    proof {
        plan_is_its_parts(all_tables, given, functions@);
        listed_items_have_text_ids(tables, given);
        assert forall|table: int| 0 <= table < 15 implies #[trigger] all_tables[table] == table_rows(
            tables[table].rows_by_row_group(),
        ) by {}
        assert(all_tables[1] == all_tables[0]);
        assert(all_tables[5] == all_tables[0] && all_tables[6] == all_tables[0]);
        assert(all_tables[10] == all_tables[0] && all_tables[11] == all_tables[0]);
        assert(all_tables[8] == all_tables[3] && all_tables[13] == all_tables[3]);
        assert(all_tables[9] == all_tables[4] && all_tables[14] == all_tables[4]);
        assert(items_of_plan(all_tables, given) =~= thrice(listed_rows));
        assert(sales_of_plan(all_tables, given) =~= sales);
    }
    let row_count = read_count_constant(constants, 4);
    let offset = read_count_constant(constants, 5);
    if offset > i64::MAX as usize - row_count {
        return fail_plan(dispatcher, "the limit and the offset are too large together");
    }
    let (sorted, bound) = match find_first_totals(dispatcher, constants, tables, row_count, offset) {
        Ok(found) => found,
        Err(_) => {
            return fail_plan(dispatcher, "a constant of the query cannot be read");
        },
    };
    let ghost found_answers = limit(
        sort(rows_to_sort(listed_rows, sales, bound@, row_count + offset), by_id()),
        Value::Integer(row_count as int),
        Value::Integer(offset as int),
    );
    let answer = return_in_order(sorted, Ghost(found_answers), Ghost(total_types()));
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies is_an_answer(sent, plan) by {
            let output = choose|output: Seq<Row>| #[trigger]
                arrive_in_order(sent, output) && found_answers(output);
            sorted_rows_give_the_answer(
                listed_rows,
                sales,
                bound@,
                row_count as int,
                offset as int,
                output,
            );
            assert(plan(output));
        }
    }
    answer
}

} // verus!
