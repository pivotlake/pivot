//! The chain that runs in place of the plan: every step of the plan, one after the other.
//!
//! The households, the groups of shoppers, the addresses and the days of the year that are
//! asked for are found first, each from its own table. Each of them is read once and has two
//! readers: one for its join, and one for `scan_wanted_sales`, which in place of the plan's
//! scan of all sales only sends the sales that have the key of a household, a group, an address
//! and a day. That is all that the joins keep.
//!
//! A join of the plan that also compares amounts with what the query asks for with a state or
//! a group is made of three steps: a join on the keys that keeps all columns, a filter with the
//! other condition as the plan has it, and then the columns that the plan keeps.

mod join_then_filter;
mod kit_bound;
mod kit_compute;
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
use self::kit_compute::compute_rows;
use self::kit_expression::{
    ExecExpression, and, arithmetic, cast, column, compare, constant, expression_views, or,
    read_constant,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, aggregate_all_rows, group_functions};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_order::select_row;
use self::kit_join_sides::join_keeping_first;
use self::kit_joined_keys::{first_of_pair_has_a_key, projected_row_has_all_columns};
use self::kit_lost_rows::{
    filter_loses_no_other_rows, join_loses_no_other_rows, join_misses_no_row,
    projection_loses_no_other_rows, sends_all_but,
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
    all_four_columns, all_sales, all_stores, amounts_and_day, amounts_and_store, average_of,
    averages_and_sum, has_amounts_of_group, has_amounts_of_its_group, has_profit_of_its_state,
    has_profit_of_states, has_status_and_education, has_wanted_amounts, is_address_of_sale,
    is_between, is_constant, is_day_of_sale, is_group_of_shopper, is_household_of_sale,
    is_in_year, is_one_of_states, is_sale_to_address, is_sale_to_household, is_store_of_sale,
    is_wanted_address, is_wanted_group, is_wanted_household, key_and_dependents, key_and_state,
    key_and_year, key_country_and_state, key_status_and_education, keys_and_amounts_of_sale,
    only_key, priced_sales, profit_in, sale_and_address, sale_and_group, sale_and_household,
    sales_in_stores, sales_of_year, sales_to_addresses, sales_to_groups, sales_to_households,
    sums_and_counts, wanted_addresses, wanted_days, wanted_groups, wanted_households,
    whole_averages,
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
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The plan is the one row with the averages.
proof fn plan_is_whole_averages(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_output(tables, constants, functions) == whole_averages(tables, constants),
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
    1 <= number <= 15 || number == 20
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
        low == 16 || low == 31 || low == 34 || low == 37,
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
        low == 18 || low == 21 || low == 23 || low == 25,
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

/// Whether a sale, and an address after it, have a profit between the constant `low`
/// and the one after it, and one of the three states from the constant `first` on.
fn compare_profit_of_states(constants: &RecordBatch, low: usize, first: usize) -> (result: Result<
    ExecExpression,
    UnaryError,
>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        low == 21 || low == 23 || low == 25,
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
        compare_with_states(constants, 11, first)?,
    ];
    assert(expression_views(both@) =~= has_profit_of_states(
        constants.rows()[0],
        low as int,
        first as int,
    )->And_0);
    Ok(and(both))
}

/// Whether column `place` is the constant with this number, which is a count of dependents.
fn compare_with_count(constants: &RecordBatch, place: usize, number: usize) -> (expression:
    ExecExpression)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        27 <= number <= 30 || number == 33 || number == 36,
    ensures
        expression@ == is_constant(place as int, constants.rows()[0], number as int),
{
    compare(column(place), CompareType::Equal, constant(read_int32_constant(constants, number)))
}

/// Whether a sale to a group, and a household after it, have as many dependents as the constant
/// `dependents`, a price between the constant after that one and the next, the marital status
/// of the constant `status` and the education of the constant after it.
fn compare_amounts_of_group(constants: &RecordBatch, dependents: usize, status: usize) -> (result:
    Result<ExecExpression, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        dependents == 30 || dependents == 33 || dependents == 36,
        status == 1 || status == 3 || status == 5,
    ensures
        result matches Ok(expression) ==> expression@ == has_amounts_of_group(
            constants.rows()[0],
            dependents as int,
            status as int,
        ),
{
    let all = vec![
        compare_with_count(constants, 10, dependents),
        compare_price(constants, 3, dependents + 1)?,
        compare_with_text(constants, 7, status)?,
        compare_with_text(constants, 8, status + 1)?,
    ];
    assert(expression_views(all@) =~= has_amounts_of_group(
        constants.rows()[0],
        dependents as int,
        status as int,
    )->And_0);
    Ok(and(all))
}

/// The types of the columns of a group of shoppers.
spec fn types_of_group() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8, Type::Utf8]
}

/// The types of the columns of an address.
spec fn types_of_address() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8]
}

/// The types of the columns of a household.
spec fn types_of_household() -> Seq<Type> {
    seq![Type::Int32, Type::Int32]
}

/// The types of the columns that `scan_wanted_sales` reads.
spec fn types_of_sale() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ]
}

/// The types of the columns of a sale to an address.
spec fn types_of_sale_to_address() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Utf8,
    ]
}

/// The types of the columns of a sale to a group.
spec fn types_of_sale_to_group() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Utf8,
    ]
}

/// The types of the columns of a sale to a household.
spec fn types_of_sale_to_household() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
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
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(rows_of_tables(tables@)[2] == table_rows(tables[2].rows_by_row_group()));
    }
    let columns = vec![0, 2, 3];
    let types = vec![Type::Int32, Type::Utf8, Type::Utf8];
    proof {
        assert(read_columns(columns@) =~= key_status_and_education());
        assert(types@ =~= types_of_group());
        assert(pick_columns(tables[2].column_types(), columns@) =~= types@);
    }
    let all_groups = scan_rows(dispatcher, &tables[2], columns);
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
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(rows_of_tables(tables@)[1] == table_rows(tables[1].rows_by_row_group()));
    }
    let columns = vec![0, 10, 8];
    let types = vec![Type::Int32, Type::Utf8, Type::Utf8];
    proof {
        assert(read_columns(columns@) =~= key_country_and_state());
        assert(pick_columns(tables[1].column_types(), columns@) =~= types@);
    }
    let all_addresses = scan_rows(dispatcher, &tables[1], columns);
    let states = vec![
        compare_with_states(constants, 2, 7)?,
        compare_with_states(constants, 2, 10)?,
        compare_with_states(constants, 2, 13)?,
    ];
    assert(expression_views(states@) =~= is_wanted_address(given)[1]->Or_0);
    let conditions = vec![compare_with_text(constants, 1, 20)?, or(states)];
    assert(expression_views(conditions@) =~= is_wanted_address(given));
    let kept_addresses = keep_rows(all_addresses, conditions, &types);
    let columns = vec![0, 2];
    proof {
        assert(read_columns(columns@) =~= key_and_state());
        assert(pick_columns(types@, columns@) =~= types_of_address());
    }
    Ok(pick_columns_of(kept_addresses, columns, Ghost(types@)))
}

/// The households that are asked for, from the table of households: key and how many depend on
/// it.
fn find_wanted_households(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (households: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        households.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            households,
            wanted_households(rows_of_tables(tables@), constants.rows()[0]),
            types_of_household(),
        ),
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(rows_of_tables(tables@)[3] == table_rows(tables[3].rows_by_row_group()));
    }
    let columns = vec![0, 3];
    let types = vec![Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_and_dependents());
        assert(types@ =~= types_of_household());
        assert(pick_columns(tables[3].column_types(), columns@) =~= types@);
    }
    let all_households = scan_rows(dispatcher, &tables[3], columns);
    let counts = vec![
        compare_with_count(constants, 1, 27),
        compare_with_count(constants, 1, 28),
        compare_with_count(constants, 1, 29),
    ];
    assert(expression_views(counts@) =~= is_wanted_household(given)[0]->Or_0);
    let conditions = vec![or(counts)];
    assert(expression_views(conditions@) =~= is_wanted_household(given));
    keep_rows(all_households, conditions, &types)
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
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(rows_of_tables(tables@)[4] == table_rows(tables[4].rows_by_row_group()));
    }
    let columns = vec![0, 6];
    let types = vec![Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_and_year());
        assert(pick_columns(tables[4].column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, &tables[4], columns);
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
        assert(accepts_table_types(5, tables[5].column_types()));
        assert(rows_of_tables(tables@)[5] == table_rows(tables[5].rows_by_row_group()));
    }
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_key());
        assert(pick_columns(tables[5].column_types(), columns@) =~= seq![Type::Int32]);
    }
    scan_rows(dispatcher, &tables[5], columns)
}

/// Whether the scan of the sales leaves a sale out: its household, the group of its shopper,
/// its address or its day is the key of none that is asked for.
spec fn is_left_out(tables: Seq<Rows>, constants: Row) -> spec_fn(Row) -> bool {
    has_key_of_no_row(
        seq![
            wanted_groups(tables, constants),
            wanted_households(tables, constants),
            wanted_addresses(tables, constants),
            wanted_days(tables, constants),
        ],
        seq![0usize, 0usize, 0usize, 0usize],
        seq![3usize, 2usize, 5usize, 1usize],
    )
}

/// Whether a row, which starts with a store, a day, a household and a group, is on no day, to
/// no group or to no household that is asked for.
spec fn has_no_day_group_or_household(tables: Seq<Rows>, constants: Row) -> spec_fn(Row) -> bool {
    |row: Row|
        !is_equal_to_a_key(row[1], wanted_days(tables, constants), 0) || !is_equal_to_a_key(
            row[3],
            wanted_groups(tables, constants),
            0,
        ) || !is_equal_to_a_key(row[2], wanted_households(tables, constants), 0)
}

/// Whether a row, which starts with a store, a day and a household, is on no day or to no
/// household that is asked for.
spec fn has_no_day_or_household(tables: Seq<Rows>, constants: Row) -> spec_fn(Row) -> bool {
    |row: Row|
        !is_equal_to_a_key(row[1], wanted_days(tables, constants), 0) || !is_equal_to_a_key(
            row[2],
            wanted_households(tables, constants),
            0,
        )
}

/// Whether a row, which starts with a store and a day, is on no day that is asked for.
spec fn has_no_day(tables: Seq<Rows>, constants: Row) -> spec_fn(Row) -> bool {
    |row: Row| !is_equal_to_a_key(row[1], wanted_days(tables, constants), 0)
}

/// The sales that have the key of one of the households, one of the groups, one of the
/// addresses and one of the days: store, day, household, group of the shopper, price, address,
/// profit, quantity, whole price and whole cost. The filters that the fewest sales pass come
/// first, and the days last: every sale of a row group of the year has one of them. The sales
/// are stored by their day, so the row groups of other years are still left out as a whole.
fn scan_wanted_sales(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    (households, groups, addresses, days): (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    Ghost(given): Ghost<Row>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        households.worker_count() == worker_count(*dispatcher),
        groups.worker_count() == worker_count(*dispatcher),
        addresses.worker_count() == worker_count(*dispatcher),
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            households,
            wanted_households(rows_of_tables(tables@), given),
            types_of_household(),
        ),
        sends_exactly(groups, wanted_groups(rows_of_tables(tables@), given), types_of_group()),
        sends_exactly(
            addresses,
            wanted_addresses(rows_of_tables(tables@), given),
            types_of_address(),
        ),
        sends_exactly(days, wanted_days(rows_of_tables(tables@), given), seq![Type::Int32]),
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
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(all_tables[0] == table_rows(tables[0].rows_by_row_group()));
    }
    let columns = vec![7, 0, 5, 4, 13, 6, 22, 10, 15, 16];
    let types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ];
    proof {
        assert(read_columns(columns@) =~= keys_and_amounts_of_sale());
        assert(types@ =~= types_of_sale());
        assert(pick_columns(tables[0].column_types(), columns@) =~= types@);
    }
    let ghost key_rows = seq![
        wanted_groups(all_tables, given),
        wanted_households(all_tables, given),
        wanted_addresses(all_tables, given),
        wanted_days(all_tables, given),
    ];
    let ghost types_of_days = seq![Type::Int32];
    let ghost key_types = seq![types_of_group(), types_of_household(), types_of_address(), types_of_days];
    let ghost key_chains = seq![groups, households, addresses, days];
    let chains_with_keys = vec![groups, households, addresses, days];
    let (key_columns, filter_columns) = (vec![0, 0, 0, 0], vec![3, 2, 5, 1]);
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize, 0usize, 0usize, 0usize]);
        assert(filter_columns@ =~= seq![3usize, 2usize, 5usize, 1usize]);
    }
    select_rows_with_keys(
        dispatcher,
        &tables[0],
        columns,
        &types,
        chains_with_keys,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    )
}

/// The first `count` columns of a row, in their order.
spec fn all_columns(count: nat) -> Seq<Expression> {
    Seq::new(count, |i: int| Expression::Column(i))
}

/// A pair of rows passes one condition, then keeps all its columns, then passes another
/// condition, exactly if it passes both.
proof fn pair_is_selected_in_two_steps(
    pair: Row,
    first: Seq<Expression>,
    second: Seq<Expression>,
    both: Seq<Expression>,
    outputs: Seq<Expression>,
)
    requires
        first.len() == 1,
        second.len() == 1,
        both == seq![first[0], second[0]],
    ensures
        rows_of_two_steps(first, all_columns(pair.len()), second, outputs, pair) == select_row(
            both,
            outputs,
            pair,
        ),
{
    assert(evaluate_each(all_columns(pair.len()), pair) =~= pair);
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

/// A sale has ten columns, and an address that is asked for has two.
proof fn sale_and_address_have_twelve_columns(
    tables: Seq<Rows>,
    constants: Row,
    sale: Row,
    address: Row,
)
    requires
        priced_sales(tables, constants).count(sale) > 0,
        wanted_addresses(tables, constants).count(address) > 0,
    ensures
        sale.len() == 10,
        address.len() == 2,
        all_sales(tables).count(sale) > 0,
{
    projected_row_has_all_columns(tables[0], keys_and_amounts_of_sale(), sale);
    projected_row_has_all_columns(
        filter(project(tables[1], key_country_and_state()), is_wanted_address(constants)),
        key_and_state(),
        address,
    );
}

/// A sale to a group has nine columns, and a household that is asked for has two.
proof fn sale_and_household_have_eleven_columns(
    tables: Seq<Rows>,
    constants: Row,
    sale: Row,
    household: Row,
)
    requires
        sales_to_groups(tables, constants).count(sale) > 0,
        wanted_households(tables, constants).count(household) > 0,
    ensures
        sale.len() == 9,
        household.len() == 2,
{
    projected_row_has_all_columns(
        filter(
            product(sales_to_addresses(tables, constants), wanted_groups(tables, constants)),
            is_group_of_shopper(),
        ),
        sale_and_group(),
        sale,
    );
    projected_row_has_all_columns(tables[3], key_and_dependents(), household);
}

/// A sale that the scan leaves out, and that went to an address that is asked for, is on no
/// day, to no group or to no household that is asked for: so is the row of the sale and the
/// address.
proof fn a_sale_left_out_at_an_address_has_no_other_key(
    tables: Seq<Rows>,
    constants: Row,
    sale: Row,
    address: Row,
)
    requires
        priced_sales(tables, constants).count(sale) > 0,
        is_left_out(tables, constants)(sale),
        wanted_addresses(tables, constants).count(address) > 0,
        passes_all(is_address_of_sale(), sale + address),
    ensures
        has_no_day_group_or_household(tables, constants)(
            evaluate_each(all_columns(12), sale + address),
        ),
{
    let key_rows = seq![
        wanted_groups(tables, constants),
        wanted_households(tables, constants),
        wanted_addresses(tables, constants),
        wanted_days(tables, constants),
    ];
    sale_and_address_have_twelve_columns(tables, constants, sale, address);
    first_of_pair_has_a_key(
        sale,
        address,
        is_address_of_sale(),
        5,
        0,
        wanted_addresses(tables, constants),
    );
    let f = choose|f: int|
        0 <= f < key_rows.len() && !is_equal_to_a_key(
            sale[seq![3usize, 2usize, 5usize, 1usize][f] as int],
            #[trigger] key_rows[f],
            seq![0usize, 0usize, 0usize, 0usize][f] as int,
        );
    assert(f == 0 || f == 1 || f == 2 || f == 3);
    let after = evaluate_each(all_columns(12), sale + address);
    assert(after[1] == sale[1]);
    assert(after[2] == sale[2]);
    assert(after[3] == sale[3]);
}

/// A sale to an address that is on no day, to no group or to no household that is asked for,
/// and whose shopper is in one of the groups, is on no day or to no household that is asked
/// for: so is the row that the join with the groups makes of it.
proof fn a_sale_to_a_group_has_no_day_or_household(
    tables: Seq<Rows>,
    constants: Row,
    sale: Row,
    group: Row,
)
    requires
        sales_to_addresses(tables, constants).count(sale) > 0,
        has_no_day_group_or_household(tables, constants)(sale),
        wanted_groups(tables, constants).count(group) > 0,
        passes_all(is_group_of_shopper(), sale + group),
    ensures
        has_no_day_or_household(tables, constants)(evaluate_each(sale_and_group(), sale + group)),
{
    projected_row_has_all_columns(
        filter(
            product(priced_sales(tables, constants), wanted_addresses(tables, constants)),
            is_sale_to_address(constants),
        ),
        sale_and_address(),
        sale,
    );
    projected_row_has_all_columns(tables[2], key_status_and_education(), group);
    first_of_pair_has_a_key(sale, group, is_group_of_shopper(), 3, 0, wanted_groups(tables, constants));
    let after = evaluate_each(sale_and_group(), sale + group);
    assert(after[1] == sale[1]);
    assert(after[2] == sale[2]);
}

/// A sale to a group that is on no day or to no household that is asked for, and that went to
/// one of the households, is on no day that is asked for: so is the row of the sale and the
/// household.
proof fn a_sale_to_a_household_has_no_day(
    tables: Seq<Rows>,
    constants: Row,
    sale: Row,
    household: Row,
)
    requires
        sales_to_groups(tables, constants).count(sale) > 0,
        has_no_day_or_household(tables, constants)(sale),
        wanted_households(tables, constants).count(household) > 0,
        passes_all(is_household_of_sale(), sale + household),
    ensures
        has_no_day(tables, constants)(evaluate_each(all_columns(11), sale + household)),
{
    sale_and_household_have_eleven_columns(tables, constants, sale, household);
    first_of_pair_has_a_key(
        sale,
        household,
        is_household_of_sale(),
        2,
        0,
        wanted_households(tables, constants),
    );
    let after = evaluate_each(all_columns(11), sale + household);
    assert(after[1] == sale[1]);
}

/// A sale to a household that is on no day that is asked for is not joined with any of the
/// days.
proof fn a_sale_on_no_day_is_not_joined(tables: Seq<Rows>, constants: Row, sale: Row, day: Row)
    requires
        sales_to_households(tables, constants).count(sale) > 0,
        has_no_day(tables, constants)(sale),
        wanted_days(tables, constants).count(day) > 0,
    ensures
        !passes_all(is_day_of_sale(), sale + day),
{
    if passes_all(is_day_of_sale(), sale + day) {
        projected_row_has_all_columns(
            filter(
                product(sales_to_groups(tables, constants), wanted_households(tables, constants)),
                is_sale_to_household(constants),
            ),
            sale_and_household(),
            sale,
        );
        projected_row_has_all_columns(
            filter(project(tables[4], key_and_year()), is_in_year(constants)),
            only_key(),
            day,
        );
        first_of_pair_has_a_key(sale, day, is_day_of_sale(), 1, 0, wanted_days(tables, constants));
    }
}

/// The sales to the addresses, of the sales that the scan has not left out: all columns of the
/// sales and the addresses whose keys are equal, then those with a profit in the range for the
/// state, then the columns of the plan. Only sales on no day, to no group or to no household
/// that is asked for are missing.
fn join_sales_to_addresses(
    constants: &RecordBatch,
    sales: RecordBatchOperatorSpec,
    addresses: RecordBatchOperatorSpec,
    Ghost(all_tables): Ghost<Seq<Rows>>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        sales.worker_count() == addresses.worker_count(),
        sends_all_but(
            sales,
            priced_sales(all_tables, constants.rows()[0]),
            is_left_out(all_tables, constants.rows()[0]),
            types_of_sale(),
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
                has_no_day_group_or_household(all_tables, constants.rows()[0]),
                types_of_sale_to_address(),
            )
        },
{
    let ghost given = constants.rows()[0];
    let ghost sale_rows = priced_sales(all_tables, given);
    let ghost address_rows = wanted_addresses(all_tables, given);
    let ghost is_left_out = is_left_out(all_tables, given);
    let ghost has_no_other_key = has_no_day_group_or_household(all_tables, given);
    let address_types = vec![Type::Int32, Type::Utf8];
    let sale_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ];
    proof {
        assert(address_types@ =~= types_of_address());
        assert(sale_types@ =~= types_of_sale());
    }
    let (keys, keys_of_addresses) = (vec![5], vec![0]);
    let (kept, kept_of_addresses) = (vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9], vec![0, 1]);
    let wide_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Utf8,
    ];
    proof {
        assert(equal_columns(keys@, 10, keys_of_addresses@) =~= is_address_of_sale());
        assert(joined_columns(kept@, 10, kept_of_addresses@) =~= all_columns(12));
        assert(pick_columns(sale_types@, kept@) + pick_columns(address_types@, kept_of_addresses@)
            =~= wide_types@);
    }
    let with_addresses = join_keeping_first(
        sales,
        addresses,
        (&sale_types, &address_types),
        (keys, keys_of_addresses),
        (kept, kept_of_addresses),
    );
    let ghost with_addresses_rows = project(
        filter(product(sale_rows, address_rows), is_address_of_sale()),
        all_columns(12),
    );
    proof {
        assert forall|sale: Row, address: Row|
            #![trigger sale_rows.count(sale), address_rows.count(address)]
            sale_rows.count(sale) > 0 && is_left_out(sale) && address_rows.count(address) > 0
                && passes_all(is_address_of_sale(), sale + address) implies has_no_other_key(
            evaluate_each(all_columns(12), sale + address),
        ) by {
            a_sale_left_out_at_an_address_has_no_other_key(all_tables, given, sale, address);
        }
        join_loses_no_other_rows(
            with_addresses,
            (sales, sale_rows, is_left_out, sale_types@),
            (addresses, address_rows, address_types@),
            is_address_of_sale(),
            all_columns(12),
            has_no_other_key,
            wide_types@,
        );
    }
    assert(sends_all_but(with_addresses, with_addresses_rows, has_no_other_key, wide_types@));
    let profits = vec![
        compare_profit_of_states(constants, 21, 7)?,
        compare_profit_of_states(constants, 23, 10)?,
        compare_profit_of_states(constants, 25, 13)?,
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
            has_no_other_key,
            wide_types@,
        );
    }
    let columns = vec![0, 1, 2, 3, 4, 7, 8, 9, 10, 11];
    let to_addresses_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Utf8,
    ];
    proof {
        assert(read_columns(columns@) =~= sale_and_address());
        assert(pick_columns(wide_types@, columns@) =~= to_addresses_types@);
    }
    let to_addresses = pick_columns_of(in_states, columns, Ghost(wide_types@));
    let ghost to_addresses_rows = sales_to_addresses(all_tables, given);
    proof {
        assert forall|row: Row|
            #![trigger in_states_rows.count(row)]
            in_states_rows.count(row) > 0 && has_no_other_key(row) implies has_no_other_key(
            evaluate_each(sale_and_address(), row),
        ) by {
            let after = evaluate_each(sale_and_address(), row);
            assert(after[1] == row[1]);
            assert(after[2] == row[2]);
            assert(after[3] == row[3]);
        }
        projection_loses_no_other_rows(
            to_addresses,
            in_states,
            in_states_rows,
            sale_and_address(),
            has_no_other_key,
            has_no_other_key,
            wide_types@,
            to_addresses_types@,
        );
        assert forall|sale: Row, address: Row|
            #![trigger sale_rows.count(sale), address_rows.count(address)]
            sale_rows.count(sale) > 0 && address_rows.count(address) > 0 implies rows_of_two_steps(
            is_address_of_sale(),
            all_columns(12),
            has_profit_of_its_state(given),
            sale_and_address(),
            sale + address,
        ) == select_row(is_sale_to_address(given), sale_and_address(), sale + address) by {
            sale_and_address_have_twelve_columns(all_tables, given, sale, address);
            assert((sale + address).len() == 12);
            pair_is_selected_in_two_steps(
                sale + address,
                is_address_of_sale(),
                has_profit_of_its_state(given),
                is_sale_to_address(given),
                sale_and_address(),
            );
        }
        join_then_filter_is_one_join(
            sale_rows,
            address_rows,
            (is_address_of_sale(), all_columns(12)),
            (has_profit_of_its_state(given), sale_and_address()),
            (is_sale_to_address(given), sale_and_address()),
        );
    }
    assert(to_addresses_types@ =~= types_of_sale_to_address());
    assert(sends_all_but(to_addresses, to_addresses_rows, has_no_other_key, to_addresses_types@));
    Ok(to_addresses)
}

/// The three steps that join the sales to the groups with the households return the rows of
/// the plan's join.
proof fn households_are_joined_in_three_steps(tables: Seq<Rows>, constants: Row)
    ensures
        project(
            filter(
                project(
                    filter(
                        product(
                            sales_to_groups(tables, constants),
                            wanted_households(tables, constants),
                        ),
                        is_household_of_sale(),
                    ),
                    all_columns(11),
                ),
                has_amounts_of_its_group(constants),
            ),
            sale_and_household(),
        ) == sales_to_households(tables, constants),
{
    let to_groups_rows = sales_to_groups(tables, constants);
    let household_rows = wanted_households(tables, constants);
    assert forall|sale: Row, household: Row|
        #![trigger to_groups_rows.count(sale), household_rows.count(household)]
        to_groups_rows.count(sale) > 0 && household_rows.count(household)
            > 0 implies rows_of_two_steps(
        is_household_of_sale(),
        all_columns(11),
        has_amounts_of_its_group(constants),
        sale_and_household(),
        sale + household,
    ) == select_row(is_sale_to_household(constants), sale_and_household(), sale + household) by {
        sale_and_household_have_eleven_columns(tables, constants, sale, household);
        assert((sale + household).len() == 11);
        pair_is_selected_in_two_steps(
            sale + household,
            is_household_of_sale(),
            has_amounts_of_its_group(constants),
            is_sale_to_household(constants),
            sale_and_household(),
        );
    }
    join_then_filter_is_one_join(
        to_groups_rows,
        household_rows,
        (is_household_of_sale(), all_columns(11)),
        (has_amounts_of_its_group(constants), sale_and_household()),
        (is_sale_to_household(constants), sale_and_household()),
    );
}

/// The types of all columns of a sale to a group and a household.
spec fn types_of_sale_and_household() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
    ]
}

/// The sales to the groups with the households whose keys are equal, all columns of both. Only
/// sales on no day that is asked for are missing.
fn join_all_columns_with_households(
    to_groups: RecordBatchOperatorSpec,
    households: RecordBatchOperatorSpec,
    Ghost(all_tables): Ghost<Seq<Rows>>,
    Ghost(given): Ghost<Row>,
) -> (with_households: RecordBatchOperatorSpec)
    requires
        to_groups.worker_count() == households.worker_count(),
        sends_all_but(
            to_groups,
            sales_to_groups(all_tables, given),
            has_no_day_or_household(all_tables, given),
            types_of_sale_to_group(),
        ),
        sends_exactly(households, wanted_households(all_tables, given), types_of_household()),
    ensures
        with_households.worker_count() == to_groups.worker_count(),
        sends_all_but(
            with_households,
            project(
                filter(
                    product(sales_to_groups(all_tables, given), wanted_households(all_tables, given)),
                    is_household_of_sale(),
                ),
                all_columns(11),
            ),
            has_no_day(all_tables, given),
            types_of_sale_and_household(),
        ),
{
    let ghost to_groups_rows = sales_to_groups(all_tables, given);
    let ghost household_rows = wanted_households(all_tables, given);
    let ghost has_no_day_or_household = has_no_day_or_household(all_tables, given);
    let ghost has_no_day = has_no_day(all_tables, given);
    let household_types = vec![Type::Int32, Type::Int32];
    let to_groups_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Utf8,
    ];
    proof {
        assert(household_types@ =~= types_of_household());
        assert(to_groups_types@ =~= types_of_sale_to_group());
    }
    let (keys, keys_of_households) = (vec![2], vec![0]);
    let (kept, kept_of_households) = (vec![0, 1, 2, 3, 4, 5, 6, 7, 8], vec![0, 1]);
    let wide_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
    ];
    proof {
        assert(equal_columns(keys@, 9, keys_of_households@) =~= is_household_of_sale());
        assert(joined_columns(kept@, 9, kept_of_households@) =~= all_columns(11));
        assert(pick_columns(to_groups_types@, kept@) + pick_columns(
            household_types@,
            kept_of_households@,
        ) =~= wide_types@);
    }
    let with_households = join_on_equal_columns(
        to_groups,
        households,
        (&to_groups_types, &household_types),
        (keys, keys_of_households),
        (kept, kept_of_households),
    );
    let ghost with_households_rows = project(
        filter(product(to_groups_rows, household_rows), is_household_of_sale()),
        all_columns(11),
    );
    proof {
        assert forall|sale: Row, household: Row|
            #![trigger to_groups_rows.count(sale), household_rows.count(household)]
            to_groups_rows.count(sale) > 0 && has_no_day_or_household(sale) && household_rows.count(
                household,
            ) > 0 && passes_all(is_household_of_sale(), sale + household) implies has_no_day(
            evaluate_each(all_columns(11), sale + household),
        ) by {
            a_sale_to_a_household_has_no_day(all_tables, given, sale, household);
        }
        join_loses_no_other_rows(
            with_households,
            (to_groups, to_groups_rows, has_no_day_or_household, to_groups_types@),
            (households, household_rows, household_types@),
            is_household_of_sale(),
            all_columns(11),
            has_no_day,
            wide_types@,
        );
    }
    assert(wide_types@ =~= types_of_sale_and_household());
    assert(sends_all_but(with_households, with_households_rows, has_no_day, wide_types@));
    with_households
}

/// The sales to the households, of the sales to the groups, in the same three steps: all
/// columns of the sales and the households whose keys are equal, then those with the price and
/// the dependents that the query asks for with the group, then the columns of the plan. Only
/// sales on no day that is asked for are missing.
fn join_sales_to_households(
    constants: &RecordBatch,
    to_groups: RecordBatchOperatorSpec,
    households: RecordBatchOperatorSpec,
    Ghost(all_tables): Ghost<Seq<Rows>>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        to_groups.worker_count() == households.worker_count(),
        sends_all_but(
            to_groups,
            sales_to_groups(all_tables, constants.rows()[0]),
            has_no_day_or_household(all_tables, constants.rows()[0]),
            types_of_sale_to_group(),
        ),
        sends_exactly(
            households,
            wanted_households(all_tables, constants.rows()[0]),
            types_of_household(),
        ),
    ensures
        result matches Ok(to_households) ==> {
            &&& to_households.worker_count() == to_groups.worker_count()
            &&& sends_all_but(
                to_households,
                sales_to_households(all_tables, constants.rows()[0]),
                has_no_day(all_tables, constants.rows()[0]),
                types_of_sale_to_household(),
            )
        },
{
    let ghost given = constants.rows()[0];
    let ghost to_groups_rows = sales_to_groups(all_tables, given);
    let ghost household_rows = wanted_households(all_tables, given);
    let ghost has_no_day_or_household = has_no_day_or_household(all_tables, given);
    let ghost has_no_day = has_no_day(all_tables, given);
    let with_households = join_all_columns_with_households(
        to_groups,
        households,
        Ghost(all_tables),
        Ghost(given),
    );
    let wide_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
    ];
    let ghost with_households_rows = project(
        filter(product(to_groups_rows, household_rows), is_household_of_sale()),
        all_columns(11),
    );
    assert(wide_types@ =~= types_of_sale_and_household());
    assert(sends_all_but(with_households, with_households_rows, has_no_day, wide_types@));
    let amounts = vec![
        compare_amounts_of_group(constants, 30, 1)?,
        compare_amounts_of_group(constants, 33, 3)?,
        compare_amounts_of_group(constants, 36, 5)?,
    ];
    assert(expression_views(amounts@) =~= has_amounts_of_its_group(given)[0]->Or_0);
    let conditions = vec![or(amounts)];
    assert(expression_views(conditions@) =~= has_amounts_of_its_group(given));
    let with_amounts = keep_rows(with_households, conditions, &wide_types);
    let ghost with_amounts_rows = filter(with_households_rows, has_amounts_of_its_group(given));
    proof {
        filter_loses_no_other_rows(
            with_amounts,
            with_households,
            with_households_rows,
            has_amounts_of_its_group(given),
            has_no_day,
            wide_types@,
        );
    }
    let columns = vec![0, 1, 4, 5, 6, 9, 10];
    let to_households_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Int32,
    ];
    proof {
        assert(read_columns(columns@) =~= sale_and_household());
        assert(pick_columns(wide_types@, columns@) =~= to_households_types@);
    }
    let to_households = pick_columns_of(with_amounts, columns, Ghost(wide_types@));
    let ghost to_households_rows = sales_to_households(all_tables, given);
    proof {
        assert forall|row: Row|
            #![trigger with_amounts_rows.count(row)]
            with_amounts_rows.count(row) > 0 && has_no_day(row) implies has_no_day(
            evaluate_each(sale_and_household(), row),
        ) by {
            let after = evaluate_each(sale_and_household(), row);
            assert(after[1] == row[1]);
        }
        projection_loses_no_other_rows(
            to_households,
            with_amounts,
            with_amounts_rows,
            sale_and_household(),
            has_no_day,
            has_no_day,
            wide_types@,
            to_households_types@,
        );
        households_are_joined_in_three_steps(all_tables, given);
    }
    assert(to_households_types@ =~= types_of_sale_to_household());
    assert(sends_all_but(to_households, to_households_rows, has_no_day, to_households_types@));
    Ok(to_households)
}

/// The sum in column `sum` divided by the count in column `count`.
fn divide_sum_by_count(sum: usize, count: usize) -> (expression: ExecExpression)
    ensures
        expression@ == average_of(sum as int, count as int),
{
    arithmetic(
        cast(column(sum), ExecNumberType::Double),
        ArithmeticOperator::Divide,
        cast(column(count), ExecNumberType::Double),
        ExecNumberType::Double,
    )
}

/// The types of the columns of the answer.
spec fn types_of_answer() -> Seq<Type> {
    seq![Type::Float64, Type::Float64, Type::Float64, Type::Decimal { precision: 38, scale: 2 }]
}

/// The one row of the plan, of the sales to the households that the scan has not left out: the
/// sales of the year, of those the sales in a store, and their averages and sum.
fn average_sales_of_year(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    to_households: RecordBatchOperatorSpec,
    days: RecordBatchOperatorSpec,
    Ghost(given): Ghost<Row>,
) -> (averages: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        to_households.worker_count() == worker_count(*dispatcher),
        days.worker_count() == worker_count(*dispatcher),
        sends_all_but(
            to_households,
            sales_to_households(rows_of_tables(tables@), given),
            has_no_day(rows_of_tables(tables@), given),
            types_of_sale_to_household(),
        ),
        sends_exactly(days, wanted_days(rows_of_tables(tables@), given), seq![Type::Int32]),
    ensures
        averages.worker_count() == worker_count(*dispatcher),
        sends_exactly(averages, whole_averages(rows_of_tables(tables@), given), types_of_answer()),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost to_households_rows = sales_to_households(all_tables, given);
    let ghost day_rows = wanted_days(all_tables, given);
    let ghost has_no_day = has_no_day(all_tables, given);
    let key_type = vec![Type::Int32];
    let to_households_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Int32,
    ];
    proof {
        assert(key_type@ =~= seq![Type::Int32]);
        assert(to_households_types@ =~= types_of_sale_to_household());
    }

    // The sales of the year.
    let (keys, keys_of_days) = (vec![1], vec![0]);
    let (kept, kept_of_days) = (vec![0, 2, 3, 4], vec![0]);
    let of_year_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    proof {
        assert(equal_columns(keys@, 7, keys_of_days@) =~= is_day_of_sale());
        assert(joined_columns(kept@, 7, kept_of_days@) =~= amounts_and_day());
        assert(pick_columns(to_households_types@, kept@) + pick_columns(key_type@, kept_of_days@)
            =~= of_year_types@);
    }
    let of_year = join_on_equal_columns(
        to_households,
        days,
        (&to_households_types, &key_type),
        (keys, keys_of_days),
        (kept, kept_of_days),
    );
    proof {
        assert forall|sale: Row, day: Row|
            #![trigger to_households_rows.count(sale), day_rows.count(day)]
            to_households_rows.count(sale) > 0 && has_no_day(sale) && day_rows.count(day)
                > 0 implies !passes_all(is_day_of_sale(), sale + day) by {
            a_sale_on_no_day_is_not_joined(all_tables, given, sale, day);
        }
        join_misses_no_row(
            of_year,
            (to_households, to_households_rows, has_no_day, to_households_types@),
            (days, day_rows, key_type@),
            is_day_of_sale(),
            amounts_and_day(),
            of_year_types@,
        );
    }
    assert(sends_exactly(of_year, sales_of_year(all_tables, given), of_year_types@));

    // The sales in a store.
    let stores = scan_stores(dispatcher, tables);
    let (keys, keys_of_stores) = (vec![0], vec![0]);
    let (kept, kept_of_stores) = (vec![1, 2, 3], vec![0]);
    let in_stores_types = vec![
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    proof {
        assert(equal_columns(keys@, 5, keys_of_stores@) =~= is_store_of_sale());
        assert(joined_columns(kept@, 5, kept_of_stores@) =~= amounts_and_store());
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

    // The sums and the counts of the three amounts, and the averages of them.
    let functions = vec![
        GroupFunction::Sum(0),
        GroupFunction::Sum(1),
        GroupFunction::Sum(2),
        GroupFunction::Count(0),
        GroupFunction::Count(1),
        GroupFunction::Count(2),
    ];
    let sum_types = vec![
        Type::Int128,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Int64,
        Type::Int64,
        Type::Int64,
    ];
    proof {
        assert(group_functions(functions@, in_stores_types@) =~= sums_and_counts());
        assert(functions@.map_values(
            |function: GroupFunction| function.result_type(in_stores_types@),
        ) =~= sum_types@);
        assert(Seq::<Expression>::empty() =~= seq![]);
    }
    let sums = aggregate_all_rows(in_stores, functions, &in_stores_types);
    let outputs = vec![
        divide_sum_by_count(0, 3),
        divide_sum_by_count(1, 4),
        divide_sum_by_count(2, 5),
        column(2),
    ];
    assert(expression_views(outputs@) =~= averages_and_sum());
    let answer_types = vec![
        Type::Float64,
        Type::Float64,
        Type::Float64,
        Type::Decimal { precision: 38, scale: 2 },
    ];
    assert(answer_types@ =~= types_of_answer());
    let averages = compute_rows(sums, outputs, &sum_types, &answer_types);
    let columns = vec![0, 1, 2, 3];
    proof {
        assert(read_columns(columns@) =~= all_four_columns());
        assert(pick_columns(answer_types@, columns@) =~= types_of_answer());
    }
    let whole = pick_columns_of(averages, columns, Ghost(answer_types@));
    assert(sends_exactly(whole, whole_averages(all_tables, given), types_of_answer()));
    whole
}

/// The chain that sends the one row of the plan, or an error if a constant of the query cannot
/// be read.
fn average_amounts(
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
            whole_averages(rows_of_tables(tables@), constants.rows()[0]),
            types_of_answer(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let key_type = vec![Type::Int32];
    let group_types = vec![Type::Int32, Type::Utf8, Type::Utf8];
    let address_types = vec![Type::Int32, Type::Utf8];
    let household_types = vec![Type::Int32, Type::Int32];
    proof {
        assert(key_type@ =~= seq![Type::Int32]);
        assert(group_types@ =~= types_of_group());
        assert(address_types@ =~= types_of_address());
        assert(household_types@ =~= types_of_household());
    }

    // The households, the groups, the addresses and the days that are asked for. Each has two
    // readers: one for the scan of the sales, and one for its join.
    let ghost household_rows = wanted_households(all_tables, given);
    let ghost group_rows = wanted_groups(all_tables, given);
    let ghost address_rows = wanted_addresses(all_tables, given);
    let ghost day_rows = wanted_days(all_tables, given);
    let all_households = find_wanted_households(dispatcher, constants, tables);
    let (mut household_readers, shared_households) = share_rows(all_households, 2);
    let ghost both_household_readers = household_readers@;
    let household_keys = household_readers.pop().unwrap();
    let households = household_readers.pop().unwrap();
    assert(household_keys == both_household_readers[1] && households
        == both_household_readers[0]);
    assert(sends_exactly(households, household_rows, household_types@));
    assert(sends_exactly(household_keys, household_rows, household_types@));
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
    let all_days = find_wanted_days(dispatcher, constants, tables);
    let (mut day_readers, shared_days) = share_rows(all_days, 2);
    let ghost both_day_readers = day_readers@;
    let day_keys = day_readers.pop().unwrap();
    let days = day_readers.pop().unwrap();
    assert(day_keys == both_day_readers[1] && days == both_day_readers[0]);
    assert(sends_exactly(days, day_rows, key_type@));
    assert(sends_exactly(day_keys, day_rows, key_type@));

    // The sales with a price and a profit that are asked for.
    let scanned = scan_wanted_sales(
        dispatcher,
        tables,
        (household_keys, group_keys, address_keys, day_keys),
        Ghost(given),
    );
    let sale_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ];
    let ghost is_left_out = is_left_out(all_tables, given);
    assert(sale_types@ =~= types_of_sale());
    assert(sends_all_but(scanned, all_sales(all_tables), is_left_out, sale_types@));
    let conditions = vec![compare_price(constants, 4, 16)?, compare_profit(constants, 6, 18)?];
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

    // The sales to the addresses, and of those the sales to the groups.
    let to_addresses = join_sales_to_addresses(constants, sales, addresses, Ghost(all_tables))?;
    let to_addresses_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Utf8,
    ];
    let ghost to_addresses_rows = sales_to_addresses(all_tables, given);
    let ghost has_no_other_key = has_no_day_group_or_household(all_tables, given);
    assert(to_addresses_types@ =~= types_of_sale_to_address());
    assert(sends_all_but(to_addresses, to_addresses_rows, has_no_other_key, to_addresses_types@));
    let (keys, keys_of_groups) = (vec![3], vec![0]);
    let (kept, kept_of_groups) = (vec![0, 1, 2, 4, 5, 6, 7], vec![1, 2]);
    let to_groups_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Utf8,
    ];
    proof {
        assert(equal_columns(keys@, 10, keys_of_groups@) =~= is_group_of_shopper());
        assert(joined_columns(kept@, 10, kept_of_groups@) =~= sale_and_group());
        assert(pick_columns(to_addresses_types@, kept@) + pick_columns(group_types@, kept_of_groups@)
            =~= to_groups_types@);
    }
    let to_groups = join_on_equal_columns(
        to_addresses,
        groups,
        (&to_addresses_types, &group_types),
        (keys, keys_of_groups),
        (kept, kept_of_groups),
    );
    let ghost to_groups_rows = sales_to_groups(all_tables, given);
    let ghost has_no_day_or_household = has_no_day_or_household(all_tables, given);
    proof {
        assert forall|sale: Row, group: Row|
            #![trigger to_addresses_rows.count(sale), group_rows.count(group)]
            to_addresses_rows.count(sale) > 0 && has_no_other_key(sale) && group_rows.count(group)
                > 0 && passes_all(is_group_of_shopper(), sale + group) implies has_no_day_or_household(
            evaluate_each(sale_and_group(), sale + group),
        ) by {
            a_sale_to_a_group_has_no_day_or_household(all_tables, given, sale, group);
        }
        join_loses_no_other_rows(
            to_groups,
            (to_addresses, to_addresses_rows, has_no_other_key, to_addresses_types@),
            (groups, group_rows, group_types@),
            is_group_of_shopper(),
            sale_and_group(),
            has_no_day_or_household,
            to_groups_types@,
        );
    }
    assert(to_groups_types@ =~= types_of_sale_to_group());
    assert(sends_all_but(to_groups, to_groups_rows, has_no_day_or_household, to_groups_types@));

    // The sales to the households, and their averages over the year.
    let to_households = join_sales_to_households(constants, to_groups, households, Ghost(all_tables))?;
    let whole = average_sales_of_year(dispatcher, tables, to_households, days, Ghost(given));

    // The whole plan runs with the households, groups, addresses and days that its readers take
    // their rows from.
    let with_days = run_with_source(shared_days, whole);
    let with_addresses = run_with_source(shared_addresses, with_days);
    let with_groups = run_with_source(shared_groups, with_addresses);
    Ok(run_with_source(shared_households, with_groups))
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
        plan_is_whole_averages(rows_of_tables(tables@), constants.rows()[0], functions@);
    }
    match average_amounts(dispatcher, constants, tables) {
        Ok(chain) => chain.into_spec(),
        Err(_) => fail_plan(dispatcher, "a constant of the query cannot be read"),
    }
}

} // verus!
