//! The chain that runs in place of the plan: every step of the plan, one after the other.
//!
//! The days of the year, the groups of shoppers and the addresses that are asked for are found
//! first, each from its own table. Each of them is read once and has two readers: one for its
//! join, and one for `scan_wanted_sales`, which in place of the plan's scan of all sales only
//! sends the sales that have the key of a day, a group and an address. That is all that the
//! joins keep.
//!
//! A join of the plan that also compares a price or a profit with the range for a group or a
//! state is made of three steps: a join on the keys that keeps all columns, a filter with the
//! other condition as the plan has it, and then the columns that the plan keeps.

mod join_then_filter;
mod kit_bound;
mod kit_conditions;
mod kit_distinct_keys;
mod kit_expression;
mod kit_fail;
mod kit_filter;
mod kit_group;
mod kit_group_keys;
mod kit_join;
mod kit_join_order;
mod kit_join_sides;
mod kit_joined_keys;
mod kit_lost_rows;
mod kit_pick;
mod kit_rows;
mod kit_scalar;
mod kit_scan;
mod kit_share;
mod kit_value;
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

use self::join_then_filter::{join_then_filter_is_one_join, rows_of_two_steps};
use self::kit_expression::{
    ExecExpression, and, cast, column, compare, constant, expression_views, or, read_constant,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, aggregate_all_rows, group_functions};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_order::select_row;
use self::kit_join_sides::join_keeping_first;
use self::kit_joined_keys::{
    first_of_pair_has_a_key, projected_row_has_all_columns, second_of_pair_has_a_key,
};
use self::kit_lost_rows::{
    filter_loses_no_other_rows, join_loses_no_other_rows, join_misses_no_row,
    join_with_lost_loses_no_other_rows, projection_loses_no_other_rows, sends_all_but,
};
use self::kit_pick::pick_columns_of;
use self::kit_rows::sends_exactly;
use self::kit_scalar::ExecNumberType;
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_value::read_int32_constant;
use self::page_key_chains::is_equal_to_a_key;
use self::page_select_for_plan::{has_key_of_no_row, select_rows_with_keys};
use self::plan_parts::{
    all_sales, all_stores, group_and_sale, has_price_of_group, has_price_of_its_group,
    has_profit_of_its_state, has_profit_of_states, has_status_and_education, has_wanted_amounts,
    is_address_of_sale, is_between, is_constant, is_day_of_sale, is_group_of_shopper, is_in_year,
    is_one_of_states, is_sale_to_address, is_sale_to_group, is_store_of_sale, is_wanted_address,
    is_wanted_group, key_and_state, key_and_year, key_country_and_state, key_status_and_education,
    keys_and_amounts_of_sale, only_key, priced_sales, profit_in, quantity_and_store,
    sale_and_address, sales_in_stores, sales_of_year, sales_to_addresses, sales_to_groups,
    store_quantity_and_day, sum_of_quantities, wanted_addresses, wanted_days, wanted_groups,
    whole_quantity,
};
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_output, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec, UnaryError};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, worker_count};
use sql_semantics::query::{rows_of_tables, rows_of_workers, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::expression::{CompareType, Expression, evaluate};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The plan is the one row with the whole quantity.
proof fn plan_is_whole_quantity(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_output(tables, constants, functions) == whole_quantity(tables, constants),
{
}

/// Whether these are the tables that the plan reads.
spec fn are_tables_of_plan(tables: Seq<Arc<ParquetTable>>) -> bool {
    &&& tables.len() == table_count()
    &&& forall|table: int|
        0 <= table < tables.len() ==> accepts_table_types(
            table,
            (#[trigger] tables[table]).column_types(),
        )
}

/// Whether the constant with this number is a text of the query: a marital status, an
/// education, a state or the country.
spec fn is_text_of_query(number: int) -> bool {
    1 <= number <= 15 || number == 26
}

/// Whether column `place` is the constant with this number, which is a text.
fn compare_with_text(constants: &RecordBatch, place: usize, number: usize) -> (result: Result<
    ExecExpression,
    UnaryError,
>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        is_text_of_query(number as int),
    ensures
        result matches Ok(expression) ==> expression@ == is_constant(
            place as int,
            constants.rows()[0],
            number as int,
        ),
{
    Ok(compare(column(place), CompareType::Equal, read_constant(constants, number, &Type::Utf8)?))
}

/// Whether the price in column `place` is at least the constant `low` and at most the constant
/// after it.
fn compare_price(constants: &RecordBatch, place: usize, low: usize) -> (result: Result<
    ExecExpression,
    UnaryError,
>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        low == 16 || low == 20 || low == 22 || low == 24,
    ensures
        result matches Ok(expression) ==> expression@ == is_between(
            Expression::Column(place as int),
            constants.rows()[0],
            low as int,
        ),
{
    let price_type = Type::Decimal { precision: 7, scale: 2 };
    let bounds = vec![
        compare(
            column(place),
            CompareType::GreaterEqual,
            read_constant(constants, low, &price_type)?,
        ),
        compare(
            column(place),
            CompareType::LessEqual,
            read_constant(constants, low + 1, &price_type)?,
        ),
    ];
    assert(expression_views(bounds@) =~= is_between(
        Expression::Column(place as int),
        constants.rows()[0],
        low as int,
    )->And_0);
    Ok(and(bounds))
}

/// Whether the profit in column `place` is at least the constant `low` and at most the constant
/// after it.
fn compare_profit(constants: &RecordBatch, place: usize, low: usize) -> (result: Result<
    ExecExpression,
    UnaryError,
>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        low == 18 || low == 27 || low == 29 || low == 31,
    ensures
        result matches Ok(expression) ==> expression@ == is_between(
            profit_in(place as int),
            constants.rows()[0],
            low as int,
        ),
{
    let bound_type = Type::Decimal { precision: 12, scale: 2 };
    let bounds = vec![
        compare(
            cast(column(place), ExecNumberType::Decimal { precision: 12, scale: 2 }),
            CompareType::GreaterEqual,
            read_constant(constants, low, &bound_type)?,
        ),
        compare(
            cast(column(place), ExecNumberType::Decimal { precision: 12, scale: 2 }),
            CompareType::LessEqual,
            read_constant(constants, low + 1, &bound_type)?,
        ),
    ];
    assert(expression_views(bounds@) =~= is_between(
        profit_in(place as int),
        constants.rows()[0],
        low as int,
    )->And_0);
    Ok(and(bounds))
}

/// Whether the state in column `place` is the constant `first` or one of the two after it.
fn compare_with_states(constants: &RecordBatch, place: usize, first: usize) -> (result: Result<
    ExecExpression,
    UnaryError,
>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        first == 7 || first == 10 || first == 13,
    ensures
        result matches Ok(expression) ==> expression@ == is_one_of_states(
            place as int,
            constants.rows()[0],
            first as int,
        ),
{
    let states = vec![
        compare_with_text(constants, place, first)?,
        compare_with_text(constants, place, first + 1)?,
        compare_with_text(constants, place, first + 2)?,
    ];
    assert(expression_views(states@) =~= is_one_of_states(
        place as int,
        constants.rows()[0],
        first as int,
    )->Or_0);
    Ok(or(states))
}

/// Whether a group has the marital status of the constant `status` and the education of the
/// constant after it.
fn compare_status_and_education(constants: &RecordBatch, status: usize) -> (result: Result<
    ExecExpression,
    UnaryError,
>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        status == 1 || status == 3 || status == 5,
    ensures
        result matches Ok(expression) ==> expression@ == has_status_and_education(
            constants.rows()[0],
            status as int,
        ),
{
    let both = vec![
        compare_with_text(constants, 1, status)?,
        compare_with_text(constants, 2, status + 1)?,
    ];
    assert(expression_views(both@) =~= has_status_and_education(
        constants.rows()[0],
        status as int,
    )->And_0);
    Ok(and(both))
}

/// Whether a group, and a sale after it, have the marital status of the constant `status`, the
/// education of the constant after it, and a price between the constant `low` and the one
/// after it.
fn compare_price_of_group(constants: &RecordBatch, low: usize, status: usize) -> (result: Result<
    ExecExpression,
    UnaryError,
>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        low == 20 || low == 22 || low == 24,
        status == 1 || status == 3 || status == 5,
    ensures
        result matches Ok(expression) ==> expression@ == has_price_of_group(
            constants.rows()[0],
            low as int,
            status as int,
        ),
{
    let all = vec![
        compare_price(constants, 6, low)?,
        compare_with_text(constants, 1, status)?,
        compare_with_text(constants, 2, status + 1)?,
    ];
    assert(expression_views(all@) =~= has_price_of_group(
        constants.rows()[0],
        low as int,
        status as int,
    )->And_0);
    Ok(and(all))
}

/// Whether a sale to a group, and an address after it, have a profit between the constant `low`
/// and the one after it, and one of the three states from the constant `first` on.
fn compare_profit_of_states(constants: &RecordBatch, low: usize, first: usize) -> (result: Result<
    ExecExpression,
    UnaryError,
>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        low == 27 || low == 29 || low == 31,
        first == 7 || first == 10 || first == 13,
    ensures
        result matches Ok(expression) ==> expression@ == has_profit_of_states(
            constants.rows()[0],
            low as int,
            first as int,
        ),
{
    let both = vec![
        compare_profit(constants, 6, low)?,
        compare_with_states(constants, 9, first)?,
    ];
    assert(expression_views(both@) =~= has_profit_of_states(
        constants.rows()[0],
        low as int,
        first as int,
    )->And_0);
    Ok(and(both))
}

/// The types of the columns of a group of shoppers.
spec fn types_of_group() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8, Type::Utf8]
}

/// The types of the columns of an address.
spec fn types_of_address() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8]
}

/// The types of the columns that `scan_wanted_sales` reads.
spec fn types_of_sale() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ]
}

/// The groups of shoppers that are asked for, from the table of groups.
fn find_wanted_groups(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        result matches Ok(groups) ==> {
            &&& groups.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                groups,
                wanted_groups(rows_of_tables(tables@), constants.rows()[0]),
                types_of_group(),
            )
        },
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(rows_of_tables(tables@)[0] == table_rows(tables[0].rows_by_row_group()));
    }
    let columns = vec![0, 2, 3];
    let types = vec![Type::Int32, Type::Utf8, Type::Utf8];
    proof {
        assert(read_columns(columns@) =~= key_status_and_education());
        assert(types@ =~= types_of_group());
        assert(pick_columns(tables[0].column_types(), columns@) =~= types@);
    }
    let all_groups = scan_rows(dispatcher, &tables[0], columns);
    let educations = vec![
        compare_with_text(constants, 2, 2)?,
        compare_with_text(constants, 2, 4)?,
        compare_with_text(constants, 2, 6)?,
    ];
    let statuses = vec![
        compare_with_text(constants, 1, 1)?,
        compare_with_text(constants, 1, 3)?,
        compare_with_text(constants, 1, 5)?,
    ];
    let pairs = vec![
        compare_status_and_education(constants, 1)?,
        compare_status_and_education(constants, 3)?,
        compare_status_and_education(constants, 5)?,
    ];
    proof {
        assert(expression_views(educations@) =~= is_wanted_group(given)[0]->Or_0);
        assert(expression_views(statuses@) =~= is_wanted_group(given)[1]->Or_0);
        assert(expression_views(pairs@) =~= is_wanted_group(given)[2]->Or_0);
    }
    let conditions = vec![or(educations), or(statuses), or(pairs)];
    assert(expression_views(conditions@) =~= is_wanted_group(given));
    Ok(keep_rows(all_groups, conditions, &types))
}

/// The addresses that are asked for, from the table of addresses: key and state.
fn find_wanted_addresses(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        result matches Ok(addresses) ==> {
            &&& addresses.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                addresses,
                wanted_addresses(rows_of_tables(tables@), constants.rows()[0]),
                types_of_address(),
            )
        },
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(rows_of_tables(tables@)[2] == table_rows(tables[2].rows_by_row_group()));
    }
    let columns = vec![0, 10, 8];
    let types = vec![Type::Int32, Type::Utf8, Type::Utf8];
    proof {
        assert(read_columns(columns@) =~= key_country_and_state());
        assert(pick_columns(tables[2].column_types(), columns@) =~= types@);
    }
    let all_addresses = scan_rows(dispatcher, &tables[2], columns);
    let states = vec![
        compare_with_states(constants, 2, 7)?,
        compare_with_states(constants, 2, 10)?,
        compare_with_states(constants, 2, 13)?,
    ];
    assert(expression_views(states@) =~= is_wanted_address(given)[1]->Or_0);
    let conditions = vec![compare_with_text(constants, 1, 26)?, or(states)];
    assert(expression_views(conditions@) =~= is_wanted_address(given));
    let kept_addresses = keep_rows(all_addresses, conditions, &types);
    let columns = vec![0, 2];
    proof {
        assert(read_columns(columns@) =~= key_and_state());
        assert(pick_columns(types@, columns@) =~= types_of_address());
    }
    Ok(pick_columns_of(kept_addresses, columns, Ghost(types@)))
}

/// The keys of the days of the year that is asked for, from the table of days.
fn find_wanted_days(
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
            wanted_days(rows_of_tables(tables@), constants.rows()[0]),
            seq![Type::Int32],
        ),
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(rows_of_tables(tables@)[3] == table_rows(tables[3].rows_by_row_group()));
    }
    let columns = vec![0, 6];
    let types = vec![Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_and_year());
        assert(pick_columns(tables[3].column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, &tables[3], columns);
    let conditions = vec![
        compare(column(1), CompareType::Equal, constant(read_int32_constant(constants, 0))),
    ];
    assert(expression_views(conditions@) =~= is_in_year(given));
    let kept_days = keep_rows(all_days, conditions, &types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_key());
        assert(pick_columns(types@, columns@) =~= seq![Type::Int32]);
    }
    pick_columns_of(kept_days, columns, Ghost(types@))
}

/// The keys of all stores.
fn scan_stores(dispatcher: &DataFlowDispatcher, tables: &[Arc<ParquetTable>]) -> (stores:
    RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
    ensures
        stores.worker_count() == worker_count(*dispatcher),
        sends_exactly(stores, all_stores(rows_of_tables(tables@)), seq![Type::Int32]),
{
    proof {
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(rows_of_tables(tables@)[4] == table_rows(tables[4].rows_by_row_group()));
    }
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_key());
        assert(pick_columns(tables[4].column_types(), columns@) =~= seq![Type::Int32]);
    }
    scan_rows(dispatcher, &tables[4], columns)
}

/// Whether the scan of the sales leaves a sale out: its day, the group of its shopper or its
/// address is the key of none that is asked for.
spec fn is_left_out(tables: Seq<Rows>, constants: Row) -> spec_fn(Row) -> bool {
    has_key_of_no_row(
        seq![
            wanted_groups(tables, constants),
            wanted_addresses(tables, constants),
            wanted_days(tables, constants),
        ],
        seq![0usize, 0usize, 0usize],
        seq![2usize, 4usize, 1usize],
    )
}

/// Whether a row has in `day_column` the key of no day that is asked for, or in
/// `address_column` the key of no address that is asked for.
spec fn has_no_day_or_address(
    tables: Seq<Rows>,
    constants: Row,
    day_column: int,
    address_column: int,
) -> spec_fn(Row) -> bool {
    |row: Row|
        !is_equal_to_a_key(row[day_column], wanted_days(tables, constants), 0)
            || !is_equal_to_a_key(row[address_column], wanted_addresses(tables, constants), 0)
}

/// Whether a row has in `day_column` the key of no day that is asked for.
spec fn has_no_day(tables: Seq<Rows>, constants: Row, day_column: int) -> spec_fn(Row) -> bool {
    |row: Row| !is_equal_to_a_key(row[day_column], wanted_days(tables, constants), 0)
}

/// The sales that have the key of one of the groups, one of the addresses and one of the days:
/// store, day, group of the shopper, price, address, profit and quantity. The groups come
/// first, because the fewest sales have one of their keys, and the days last: every sale of a
/// row group of the year has one of them. The sales are stored by their day, so the row groups
/// of other years are still left out as a whole.
fn scan_wanted_sales(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    (days, groups, addresses): (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    Ghost(given): Ghost<Row>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        days.worker_count() == worker_count(*dispatcher),
        groups.worker_count() == worker_count(*dispatcher),
        addresses.worker_count() == worker_count(*dispatcher),
        sends_exactly(days, wanted_days(rows_of_tables(tables@), given), seq![Type::Int32]),
        sends_exactly(groups, wanted_groups(rows_of_tables(tables@), given), types_of_group()),
        sends_exactly(
            addresses,
            wanted_addresses(rows_of_tables(tables@), given),
            types_of_address(),
        ),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_all_but(
            sales,
            all_sales(rows_of_tables(tables@)),
            is_left_out(rows_of_tables(tables@), given),
            types_of_sale(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    proof {
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
    }
    let columns = vec![7, 0, 4, 13, 6, 22, 10];
    let types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    proof {
        assert(read_columns(columns@) =~= keys_and_amounts_of_sale());
        assert(types@ =~= types_of_sale());
        assert(pick_columns(tables[1].column_types(), columns@) =~= types@);
    }
    let ghost key_rows = seq![
        wanted_groups(all_tables, given),
        wanted_addresses(all_tables, given),
        wanted_days(all_tables, given),
    ];
    let ghost types_of_days = seq![Type::Int32];
    let ghost key_types = seq![types_of_group(), types_of_address(), types_of_days];
    let ghost key_chains = seq![groups, addresses, days];
    let chains_with_keys = vec![groups, addresses, days];
    let (key_columns, filter_columns) = (vec![0, 0, 0], vec![2, 4, 1]);
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize, 0usize, 0usize]);
        assert(filter_columns@ =~= seq![2usize, 4usize, 1usize]);
    }
    select_rows_with_keys(
        dispatcher,
        &tables[1],
        columns,
        &types,
        chains_with_keys,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    )
}

/// The ten columns of a pair of rows, in their order.
spec fn all_ten_columns() -> Seq<Expression> {
    Seq::new(10, |i: int| Expression::Column(i))
}

/// A pair of rows with ten columns passes one condition, then keeps all its columns, then
/// passes another condition, exactly if it passes both.
proof fn pair_is_selected_in_two_steps(
    pair: Row,
    first: Seq<Expression>,
    second: Seq<Expression>,
    both: Seq<Expression>,
    outputs: Seq<Expression>,
)
    requires
        pair.len() == 10,
        first.len() == 1,
        second.len() == 1,
        both == seq![first[0], second[0]],
    ensures
        rows_of_two_steps(first, all_ten_columns(), second, outputs, pair) == select_row(
            both,
            outputs,
            pair,
        ),
{
    assert(evaluate_each(all_ten_columns(), pair) =~= pair);
    if passes_all(both, pair) {
        assert(evaluate(both[0], pair) == Value::Boolean(true));
        assert(evaluate(both[1], pair) == Value::Boolean(true));
    }
    if passes_all(first, pair) && passes_all(second, pair) {
        assert(evaluate(first[0], pair) == Value::Boolean(true));
        assert(evaluate(second[0], pair) == Value::Boolean(true));
    }
    assert(passes_all(both, pair) == (passes_all(first, pair) && passes_all(second, pair)));
}

/// A group that is asked for has three columns, and a sale has seven.
proof fn group_and_sale_have_ten_columns(tables: Seq<Rows>, constants: Row, group: Row, sale: Row)
    requires
        wanted_groups(tables, constants).count(group) > 0,
        priced_sales(tables, constants).count(sale) > 0,
    ensures
        group.len() == 3,
        sale.len() == 7,
        all_sales(tables).count(sale) > 0,
{
    projected_row_has_all_columns(tables[0], key_status_and_education(), group);
    projected_row_has_all_columns(tables[1], keys_and_amounts_of_sale(), sale);
}

/// A sale to a group has eight columns, and an address that is asked for has two.
proof fn sale_and_address_have_ten_columns(
    tables: Seq<Rows>,
    constants: Row,
    sale: Row,
    address: Row,
)
    requires
        sales_to_groups(tables, constants).count(sale) > 0,
        wanted_addresses(tables, constants).count(address) > 0,
    ensures
        sale.len() == 8,
        address.len() == 2,
{
    projected_row_has_all_columns(
        filter(
            product(wanted_groups(tables, constants), priced_sales(tables, constants)),
            is_sale_to_group(constants),
        ),
        group_and_sale(),
        sale,
    );
    projected_row_has_all_columns(
        filter(project(tables[2], key_country_and_state()), is_wanted_address(constants)),
        key_and_state(),
        address,
    );
}

/// A sale that the scan leaves out, and whose shopper is in a group that is asked for, is on
/// no day or to no address that is asked for: so is the row of the group and the sale.
proof fn a_sale_left_out_of_a_group_has_no_day_or_address(
    tables: Seq<Rows>,
    constants: Row,
    group: Row,
    sale: Row,
)
    requires
        priced_sales(tables, constants).count(sale) > 0,
        is_left_out(tables, constants)(sale),
        wanted_groups(tables, constants).count(group) > 0,
        passes_all(is_group_of_shopper(), group + sale),
    ensures
        has_no_day_or_address(tables, constants, 4, 7)(
            evaluate_each(all_ten_columns(), group + sale),
        ),
{
    let key_rows = seq![
        wanted_groups(tables, constants),
        wanted_addresses(tables, constants),
        wanted_days(tables, constants),
    ];
    group_and_sale_have_ten_columns(tables, constants, group, sale);
    second_of_pair_has_a_key(
        group,
        sale,
        is_group_of_shopper(),
        0,
        2,
        wanted_groups(tables, constants),
    );
    let f = choose|f: int|
        0 <= f < key_rows.len() && !is_equal_to_a_key(
            sale[seq![2usize, 4usize, 1usize][f] as int],
            #[trigger] key_rows[f],
            seq![0usize, 0usize, 0usize][f] as int,
        );
    assert(f == 0 || f == 1 || f == 2);
    let after = evaluate_each(all_ten_columns(), group + sale);
    assert(after[4] == sale[1]);
    assert(after[7] == sale[4]);
}

/// A sale to a group that is on no day or to no address that is asked for, and that went to
/// one of the addresses, is on no day that is asked for: so is the row of the sale and the
/// address.
proof fn a_sale_to_an_address_has_no_day(tables: Seq<Rows>, constants: Row, sale: Row, address: Row)
    requires
        sales_to_groups(tables, constants).count(sale) > 0,
        has_no_day_or_address(tables, constants, 4, 5)(sale),
        wanted_addresses(tables, constants).count(address) > 0,
        passes_all(is_address_of_sale(), sale + address),
    ensures
        has_no_day(tables, constants, 4)(evaluate_each(all_ten_columns(), sale + address)),
{
    sale_and_address_have_ten_columns(tables, constants, sale, address);
    first_of_pair_has_a_key(
        sale,
        address,
        is_address_of_sale(),
        5,
        0,
        wanted_addresses(tables, constants),
    );
    let after = evaluate_each(all_ten_columns(), sale + address);
    assert(after[4] == sale[4]);
}

/// A sale to an address that is on no day that is asked for is not joined with any of the days.
proof fn a_sale_on_no_day_is_not_joined(tables: Seq<Rows>, constants: Row, sale: Row, day: Row)
    requires
        sales_to_addresses(tables, constants).count(sale) > 0,
        has_no_day(tables, constants, 1)(sale),
        wanted_days(tables, constants).count(day) > 0,
    ensures
        !passes_all(is_day_of_sale(), sale + day),
{
    if passes_all(is_day_of_sale(), sale + day) {
        projected_row_has_all_columns(
            filter(
                product(sales_to_groups(tables, constants), wanted_addresses(tables, constants)),
                is_sale_to_address(constants),
            ),
            sale_and_address(),
            sale,
        );
        projected_row_has_all_columns(
            filter(project(tables[3], key_and_year()), is_in_year(constants)),
            only_key(),
            day,
        );
        first_of_pair_has_a_key(sale, day, is_day_of_sale(), 1, 0, wanted_days(tables, constants));
    }
}

/// The types of the columns of a sale to a group.
spec fn types_of_sale_to_group() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ]
}

/// The types of the columns of a sale to an address.
spec fn types_of_sale_to_address() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32, Type::Int32, Type::Utf8]
}

/// The sales to the groups, of the sales that the scan has not left out: all columns of the
/// groups and the sales whose keys are equal, then those with a price in the range for the
/// group, then the columns of the plan. Only sales on no day or to no address that is asked
/// for are missing.
fn join_sales_to_groups(
    constants: &RecordBatch,
    groups: RecordBatchOperatorSpec,
    sales: RecordBatchOperatorSpec,
    Ghost(all_tables): Ghost<Seq<Rows>>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        groups.worker_count() == sales.worker_count(),
        sends_exactly(groups, wanted_groups(all_tables, constants.rows()[0]), types_of_group()),
        sends_all_but(
            sales,
            priced_sales(all_tables, constants.rows()[0]),
            is_left_out(all_tables, constants.rows()[0]),
            types_of_sale(),
        ),
    ensures
        result matches Ok(to_groups) ==> {
            &&& to_groups.worker_count() == sales.worker_count()
            &&& sends_all_but(
                to_groups,
                sales_to_groups(all_tables, constants.rows()[0]),
                has_no_day_or_address(all_tables, constants.rows()[0], 4, 5),
                types_of_sale_to_group(),
            )
        },
{
    let ghost given = constants.rows()[0];
    let ghost group_rows = wanted_groups(all_tables, given);
    let ghost sale_rows = priced_sales(all_tables, given);
    let ghost is_left_out = is_left_out(all_tables, given);
    let group_types = vec![Type::Int32, Type::Utf8, Type::Utf8];
    let sale_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    proof {
        assert(group_types@ =~= types_of_group());
        assert(sale_types@ =~= types_of_sale());
    }
    let (keys_of_groups, keys) = (vec![0], vec![2]);
    let (kept_of_groups, kept) = (vec![0, 1, 2], vec![0, 1, 2, 3, 4, 5, 6]);
    let wide_types = vec![
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    proof {
        assert(equal_columns(keys_of_groups@, 3, keys@) =~= is_group_of_shopper());
        assert(joined_columns(kept_of_groups@, 3, kept@) =~= all_ten_columns());
        assert(pick_columns(group_types@, kept_of_groups@) + pick_columns(sale_types@, kept@)
            =~= wide_types@);
    }
    let with_groups = join_keeping_first(
        groups,
        sales,
        (&group_types, &sale_types),
        (keys_of_groups, keys),
        (kept_of_groups, kept),
    );
    let ghost with_groups_rows = project(
        filter(product(group_rows, sale_rows), is_group_of_shopper()),
        all_ten_columns(),
    );
    let ghost has_no_day_or_address_of_ten = has_no_day_or_address(all_tables, given, 4, 7);
    proof {
        assert forall|group: Row, sale: Row|
            #![trigger group_rows.count(group), sale_rows.count(sale)]
            sale_rows.count(sale) > 0 && is_left_out(sale) && group_rows.count(group) > 0
                && passes_all(is_group_of_shopper(), group + sale) implies has_no_day_or_address_of_ten(
            evaluate_each(all_ten_columns(), group + sale),
        ) by {
            a_sale_left_out_of_a_group_has_no_day_or_address(all_tables, given, group, sale);
        }
        join_with_lost_loses_no_other_rows(
            with_groups,
            (groups, group_rows, group_types@),
            (sales, sale_rows, is_left_out, sale_types@),
            is_group_of_shopper(),
            all_ten_columns(),
            has_no_day_or_address_of_ten,
            wide_types@,
        );
    }
    assert(sends_all_but(with_groups, with_groups_rows, has_no_day_or_address_of_ten, wide_types@));
    let prices = vec![
        compare_price_of_group(constants, 20, 1)?,
        compare_price_of_group(constants, 22, 3)?,
        compare_price_of_group(constants, 24, 5)?,
    ];
    assert(expression_views(prices@) =~= has_price_of_its_group(given)[0]->Or_0);
    let conditions = vec![or(prices)];
    assert(expression_views(conditions@) =~= has_price_of_its_group(given));
    let priced = keep_rows(with_groups, conditions, &wide_types);
    let ghost priced_rows = filter(with_groups_rows, has_price_of_its_group(given));
    proof {
        filter_loses_no_other_rows(
            priced,
            with_groups,
            with_groups_rows,
            has_price_of_its_group(given),
            has_no_day_or_address_of_ten,
            wide_types@,
        );
    }
    let columns = vec![0, 1, 2, 3, 4, 7, 8, 9];
    let to_groups_types = vec![
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    proof {
        assert(read_columns(columns@) =~= group_and_sale());
        assert(pick_columns(wide_types@, columns@) =~= to_groups_types@);
    }
    let to_groups = pick_columns_of(priced, columns, Ghost(wide_types@));
    let ghost to_groups_rows = sales_to_groups(all_tables, given);
    let ghost has_no_day_or_address = has_no_day_or_address(all_tables, given, 4, 5);
    proof {
        assert forall|row: Row|
            #![trigger priced_rows.count(row)]
            priced_rows.count(row) > 0 && has_no_day_or_address_of_ten(
                row,
            ) implies has_no_day_or_address(evaluate_each(group_and_sale(), row)) by {
            let after = evaluate_each(group_and_sale(), row);
            assert(after[4] == row[4]);
            assert(after[5] == row[7]);
        }
        projection_loses_no_other_rows(
            to_groups,
            priced,
            priced_rows,
            group_and_sale(),
            has_no_day_or_address_of_ten,
            has_no_day_or_address,
            wide_types@,
            to_groups_types@,
        );
        assert forall|group: Row, sale: Row|
            #![trigger group_rows.count(group), sale_rows.count(sale)]
            group_rows.count(group) > 0 && sale_rows.count(sale) > 0 implies rows_of_two_steps(
            is_group_of_shopper(),
            all_ten_columns(),
            has_price_of_its_group(given),
            group_and_sale(),
            group + sale,
        ) == select_row(is_sale_to_group(given), group_and_sale(), group + sale) by {
            group_and_sale_have_ten_columns(all_tables, given, group, sale);
            pair_is_selected_in_two_steps(
                group + sale,
                is_group_of_shopper(),
                has_price_of_its_group(given),
                is_sale_to_group(given),
                group_and_sale(),
            );
        }
        join_then_filter_is_one_join(
            group_rows,
            sale_rows,
            (is_group_of_shopper(), all_ten_columns()),
            (has_price_of_its_group(given), group_and_sale()),
            (is_sale_to_group(given), group_and_sale()),
        );
    }
    assert(to_groups_types@ =~= types_of_sale_to_group());
    assert(sends_all_but(to_groups, to_groups_rows, has_no_day_or_address, to_groups_types@));
    Ok(to_groups)

}

/// The sales to the addresses, of the sales to the groups, in the same three steps: all columns
/// of the sales and the addresses whose keys are equal, then those with a profit in the range
/// for the state, then the columns of the plan. Only sales on no day that is asked for are
/// missing.
#[verifier::rlimit(40)]
fn join_sales_to_addresses(
    constants: &RecordBatch,
    to_groups: RecordBatchOperatorSpec,
    addresses: RecordBatchOperatorSpec,
    Ghost(all_tables): Ghost<Seq<Rows>>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        to_groups.worker_count() == addresses.worker_count(),
        sends_all_but(
            to_groups,
            sales_to_groups(all_tables, constants.rows()[0]),
            has_no_day_or_address(all_tables, constants.rows()[0], 4, 5),
            types_of_sale_to_group(),
        ),
        sends_exactly(
            addresses,
            wanted_addresses(all_tables, constants.rows()[0]),
            types_of_address(),
        ),
    ensures
        result matches Ok(to_addresses) ==> {
            &&& to_addresses.worker_count() == addresses.worker_count()
            &&& sends_all_but(
                to_addresses,
                sales_to_addresses(all_tables, constants.rows()[0]),
                has_no_day(all_tables, constants.rows()[0], 1),
                types_of_sale_to_address(),
            )
        },
{
    let ghost given = constants.rows()[0];
    let ghost to_groups_rows = sales_to_groups(all_tables, given);
    let ghost address_rows = wanted_addresses(all_tables, given);
    let ghost has_no_day_or_address = has_no_day_or_address(all_tables, given, 4, 5);
    let address_types = vec![Type::Int32, Type::Utf8];
    let to_groups_types = vec![
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    proof {
        assert(address_types@ =~= types_of_address());
        assert(to_groups_types@ =~= types_of_sale_to_group());
    }
    let (keys, keys_of_addresses) = (vec![5], vec![0]);
    let (kept, kept_of_addresses) = (vec![0, 1, 2, 3, 4, 5, 6, 7], vec![0, 1]);
    let wide_types = vec![
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Int32,
        Type::Utf8,
    ];
    proof {
        assert(equal_columns(keys@, 8, keys_of_addresses@) =~= is_address_of_sale());
        assert(joined_columns(kept@, 8, kept_of_addresses@) =~= all_ten_columns());
        assert(pick_columns(to_groups_types@, kept@) + pick_columns(
            address_types@,
            kept_of_addresses@,
        ) =~= wide_types@);
    }
    let with_addresses = join_keeping_first(
        to_groups,
        addresses,
        (&to_groups_types, &address_types),
        (keys, keys_of_addresses),
        (kept, kept_of_addresses),
    );
    let ghost with_addresses_rows = project(
        filter(product(to_groups_rows, address_rows), is_address_of_sale()),
        all_ten_columns(),
    );
    let ghost has_no_day_of_ten = has_no_day(all_tables, given, 4);
    proof {
        assert forall|sale: Row, address: Row|
            #![trigger to_groups_rows.count(sale), address_rows.count(address)]
            to_groups_rows.count(sale) > 0 && has_no_day_or_address(sale) && address_rows.count(
                address,
            ) > 0 && passes_all(is_address_of_sale(), sale + address) implies has_no_day_of_ten(
            evaluate_each(all_ten_columns(), sale + address),
        ) by {
            a_sale_to_an_address_has_no_day(all_tables, given, sale, address);
        }
        join_loses_no_other_rows(
            with_addresses,
            (to_groups, to_groups_rows, has_no_day_or_address, to_groups_types@),
            (addresses, address_rows, address_types@),
            is_address_of_sale(),
            all_ten_columns(),
            has_no_day_of_ten,
            wide_types@,
        );
    }
    assert(sends_all_but(with_addresses, with_addresses_rows, has_no_day_of_ten, wide_types@));
    let profits = vec![
        compare_profit_of_states(constants, 27, 7)?,
        compare_profit_of_states(constants, 29, 10)?,
        compare_profit_of_states(constants, 31, 13)?,
    ];
    assert(expression_views(profits@) =~= has_profit_of_its_state(given)[0]->Or_0);
    let conditions = vec![or(profits)];
    assert(expression_views(conditions@) =~= has_profit_of_its_state(given));
    let in_states = keep_rows(with_addresses, conditions, &wide_types);
    let ghost in_states_rows = filter(with_addresses_rows, has_profit_of_its_state(given));
    proof {
        filter_loses_no_other_rows(
            in_states,
            with_addresses,
            with_addresses_rows,
            has_profit_of_its_state(given),
            has_no_day_of_ten,
            wide_types@,
        );
    }
    let columns = vec![3, 4, 7, 8, 9];
    let to_addresses_types = vec![Type::Int32, Type::Int32, Type::Int32, Type::Int32, Type::Utf8];
    proof {
        assert(read_columns(columns@) =~= sale_and_address());
        assert(pick_columns(wide_types@, columns@) =~= to_addresses_types@);
    }
    let to_addresses = pick_columns_of(in_states, columns, Ghost(wide_types@));
    let ghost to_addresses_rows = sales_to_addresses(all_tables, given);
    let ghost has_no_day = has_no_day(all_tables, given, 1);
    proof {
        assert forall|row: Row|
            #![trigger in_states_rows.count(row)]
            in_states_rows.count(row) > 0 && has_no_day_of_ten(row) implies has_no_day(
            evaluate_each(sale_and_address(), row),
        ) by {
            let after = evaluate_each(sale_and_address(), row);
            assert(after[1] == row[4]);
        }
        projection_loses_no_other_rows(
            to_addresses,
            in_states,
            in_states_rows,
            sale_and_address(),
            has_no_day_of_ten,
            has_no_day,
            wide_types@,
            to_addresses_types@,
        );
        assert forall|sale: Row, address: Row|
            #![trigger to_groups_rows.count(sale), address_rows.count(address)]
            to_groups_rows.count(sale) > 0 && address_rows.count(address)
                > 0 implies rows_of_two_steps(
            is_address_of_sale(),
            all_ten_columns(),
            has_profit_of_its_state(given),
            sale_and_address(),
            sale + address,
        ) == select_row(is_sale_to_address(given), sale_and_address(), sale + address) by {
            sale_and_address_have_ten_columns(all_tables, given, sale, address);
            pair_is_selected_in_two_steps(
                sale + address,
                is_address_of_sale(),
                has_profit_of_its_state(given),
                is_sale_to_address(given),
                sale_and_address(),
            );
        }
        join_then_filter_is_one_join(
            to_groups_rows,
            address_rows,
            (is_address_of_sale(), all_ten_columns()),
            (has_profit_of_its_state(given), sale_and_address()),
            (is_sale_to_address(given), sale_and_address()),
        );
    }
    assert(to_addresses_types@ =~= types_of_sale_to_address());
    assert(sends_all_but(to_addresses, to_addresses_rows, has_no_day, to_addresses_types@));
    Ok(to_addresses)

}

/// The chain that sends the one row of the plan, or an error if a constant of the query cannot
/// be read.
fn add_up_quantities(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        result matches Ok(chain) ==> sends_exactly(
            chain,
            whole_quantity(rows_of_tables(tables@), constants.rows()[0]),
            seq![Type::Int128],
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let key_type = vec![Type::Int32];
    let group_types = vec![Type::Int32, Type::Utf8, Type::Utf8];
    let address_types = vec![Type::Int32, Type::Utf8];
    proof {
        assert(key_type@ =~= seq![Type::Int32]);
        assert(group_types@ =~= types_of_group());
        assert(address_types@ =~= types_of_address());
    }

    // The days, the groups and the addresses that are asked for. Each has two readers: one for
    // the scan of the sales, and one for its join.
    let ghost day_rows = wanted_days(all_tables, given);
    let ghost group_rows = wanted_groups(all_tables, given);
    let ghost address_rows = wanted_addresses(all_tables, given);
    let all_days = find_wanted_days(dispatcher, constants, tables);
    let (mut day_readers, shared_days) = share_rows(all_days, 2);
    let ghost both_day_readers = day_readers@;
    let day_keys = day_readers.pop().unwrap();
    let days = day_readers.pop().unwrap();
    assert(day_keys == both_day_readers[1] && days == both_day_readers[0]);
    assert(sends_exactly(days, day_rows, key_type@));
    assert(sends_exactly(day_keys, day_rows, key_type@));
    let all_groups = find_wanted_groups(dispatcher, constants, tables)?;
    let (mut group_readers, shared_groups) = share_rows(all_groups, 2);
    let ghost both_group_readers = group_readers@;
    let group_keys = group_readers.pop().unwrap();
    let groups = group_readers.pop().unwrap();
    assert(group_keys == both_group_readers[1] && groups == both_group_readers[0]);
    assert(sends_exactly(groups, group_rows, group_types@));
    assert(sends_exactly(group_keys, group_rows, group_types@));
    let all_addresses = find_wanted_addresses(dispatcher, constants, tables)?;
    let (mut address_readers, shared_addresses) = share_rows(all_addresses, 2);
    let ghost both_address_readers = address_readers@;
    let address_keys = address_readers.pop().unwrap();
    let addresses = address_readers.pop().unwrap();
    assert(address_keys == both_address_readers[1] && addresses == both_address_readers[0]);
    assert(sends_exactly(addresses, address_rows, address_types@));
    assert(sends_exactly(address_keys, address_rows, address_types@));

    // The sales with a price and a profit that are asked for.
    let scanned = scan_wanted_sales(
        dispatcher,
        tables,
        (day_keys, group_keys, address_keys),
        Ghost(given),
    );
    let sale_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    let ghost is_left_out = is_left_out(all_tables, given);
    assert(sale_types@ =~= types_of_sale());
    assert(sends_all_but(scanned, all_sales(all_tables), is_left_out, sale_types@));
    let conditions = vec![compare_price(constants, 3, 16)?, compare_profit(constants, 5, 18)?];
    assert(expression_views(conditions@) =~= has_wanted_amounts(given));
    let sales = keep_rows(scanned, conditions, &sale_types);
    let ghost sale_rows = priced_sales(all_tables, given);
    proof {
        filter_loses_no_other_rows(
            sales,
            scanned,
            all_sales(all_tables),
            has_wanted_amounts(given),
            is_left_out,
            sale_types@,
        );
    }
    assert(sends_all_but(sales, sale_rows, is_left_out, sale_types@));

    // The sales to the groups, and of those the sales to the addresses.
    let to_groups = join_sales_to_groups(constants, groups, sales, Ghost(all_tables))?;
    let to_addresses = join_sales_to_addresses(constants, to_groups, addresses, Ghost(all_tables))?;
    let to_addresses_types = vec![Type::Int32, Type::Int32, Type::Int32, Type::Int32, Type::Utf8];
    let ghost to_addresses_rows = sales_to_addresses(all_tables, given);
    let ghost has_no_day = has_no_day(all_tables, given, 1);
    assert(to_addresses_types@ =~= types_of_sale_to_address());
    assert(sends_all_but(to_addresses, to_addresses_rows, has_no_day, to_addresses_types@));

    // The sales of the year.
    let (keys, keys_of_days) = (vec![1], vec![0]);
    let (kept, kept_of_days) = (vec![0, 2], vec![0]);
    let of_year_types = vec![Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(equal_columns(keys@, 5, keys_of_days@) =~= is_day_of_sale());
        assert(joined_columns(kept@, 5, kept_of_days@) =~= store_quantity_and_day());
        assert(pick_columns(to_addresses_types@, kept@) + pick_columns(key_type@, kept_of_days@)
            =~= of_year_types@);
    }
    let of_year = join_on_equal_columns(
        to_addresses,
        days,
        (&to_addresses_types, &key_type),
        (keys, keys_of_days),
        (kept, kept_of_days),
    );
    proof {
        assert forall|sale: Row, day: Row|
            #![trigger to_addresses_rows.count(sale), day_rows.count(day)]
            to_addresses_rows.count(sale) > 0 && has_no_day(sale) && day_rows.count(day)
                > 0 implies !passes_all(is_day_of_sale(), sale + day) by {
            a_sale_on_no_day_is_not_joined(all_tables, given, sale, day);
        }
        join_misses_no_row(
            of_year,
            (to_addresses, to_addresses_rows, has_no_day, to_addresses_types@),
            (days, day_rows, key_type@),
            is_day_of_sale(),
            store_quantity_and_day(),
            of_year_types@,
        );
    }
    assert(sends_exactly(of_year, sales_of_year(all_tables, given), of_year_types@));

    // The sales in a store.
    let stores = scan_stores(dispatcher, tables);
    let (keys, keys_of_stores) = (vec![0], vec![0]);
    let (kept, kept_of_stores) = (vec![1], vec![0]);
    let in_stores_types = vec![Type::Int32, Type::Int32];
    proof {
        assert(equal_columns(keys@, 3, keys_of_stores@) =~= is_store_of_sale());
        assert(joined_columns(kept@, 3, kept_of_stores@) =~= quantity_and_store());
        assert(pick_columns(of_year_types@, kept@) + pick_columns(key_type@, kept_of_stores@)
            =~= in_stores_types@);
    }
    let in_stores = join_on_equal_columns(
        of_year,
        stores,
        (&of_year_types, &key_type),
        (keys, keys_of_stores),
        (kept, kept_of_stores),
    );
    assert(sends_exactly(in_stores, sales_in_stores(all_tables, given), in_stores_types@));

    // The sum of their quantities.
    let functions = vec![GroupFunction::Sum(0)];
    let sum_type = vec![Type::Int128];
    proof {
        assert(group_functions(functions@, in_stores_types@) =~= sum_of_quantities());
        assert(functions@.map_values(
            |function: GroupFunction| function.result_type(in_stores_types@),
        ) =~= sum_type@);
        assert(Seq::<Expression>::empty() =~= seq![]);
    }
    let sums = aggregate_all_rows(in_stores, functions, &in_stores_types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_key());
        assert(pick_columns(sum_type@, columns@) =~= seq![Type::Int128]);
    }
    let whole = pick_columns_of(sums, columns, Ghost(sum_type@));
    assert(sends_exactly(whole, whole_quantity(all_tables, given), seq![Type::Int128]));

    // The whole plan runs with the days, groups and addresses that its readers take their rows
    // from.
    let with_days = run_with_source(shared_days, whole);
    let with_groups = run_with_source(shared_groups, with_days);
    Ok(run_with_source(shared_addresses, with_groups))
}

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
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> rows_of_workers(sent) == plan_output(
                rows_of_tables(tables@),
                constants.rows()[0],
                functions@,
            ),
{
    proof {
        plan_is_whole_quantity(rows_of_tables(tables@), constants.rows()[0], functions@);
    }
    match add_up_quantities(dispatcher, constants, tables) {
        Ok(chain) => chain.into_spec(),
        Err(_) => fail_plan(dispatcher, "a constant of the query cannot be read"),
    }
}

} // verus!
