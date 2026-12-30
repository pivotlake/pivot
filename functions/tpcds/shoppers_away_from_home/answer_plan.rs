//! The chain that runs in place of the plan. The query returns the first hundred rows by the
//! names of the customer, with NULL first, so the plan is first run for the customers without
//! names alone. If they have enough rows, those are the answer (`no_names.rs`). If not, the plan
//! runs for all customers.
//!
//! In both runs the scan of the sales only sends the sales that have the key of a day, a store
//! and a household that are asked for, and in the first run also of one of the customers. The
//! rest of the plan adds the city of each sale, adds up the amounts of each ticket, adds the
//! customers and their current city, and keeps the tickets that were bought in another city.
//! The addresses are read by the keys that the sales and the customers have.

mod column_values;
mod fallback_gate;
mod found_answer;
mod group_lost_rows;
mod kit_bound;
mod kit_compute;
mod kit_conditions;
mod kit_distinct_keys;
mod kit_dropped_joins;
mod kit_expression;
mod kit_fail;
mod kit_filter;
mod kit_group;
mod kit_group_keys;
mod kit_join;
mod kit_join_conditions;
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
mod lost_by_column;
mod no_names;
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
mod plan_for_customers;
mod plan_parts;
mod scanned_sales;
mod share_with_two;
mod sort_columns;

use self::column_values::{all_are_wide, projected_are_wide, projected_have};
use self::fallback_gate::{
    count_found_rows, count_of, create_gate, gate_for, let_through_gate, rows_through_gate,
    with_mark,
};
use self::found_answer::{
    days_go_through_gate_if_needed, found_again, found_first, is_second_run_needed, one_column,
    rows_to_sort, seven_columns, sorted_rows_give_the_answer,
};
use self::kit_distinct_keys::{has_each_key_once, scanned_numbers_are_numbers};
use self::kit_expression::{
    arithmetic, column, compare, constant, expression_views, is_null, or, read_constant,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, group_functions, group_rows, group_types};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_conditions::other_conditions_can_come_after;
use self::kit_lost_rows::{
    all_rows_are_sent, join_misses_no_row, join_with_lost_misses_no_row, sends_all_but,
};
use self::kit_join_sides::join_keeping_first;
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::int32_numbers;
use self::kit_scan::scan_rows;
use self::kit_share::run_with_source;
use self::kit_union::unite_rows;
use self::kit_value::{ExecValue, read_count_constant, read_int32_constant};
use self::no_names::{customers_without_names, has_no_names};
use self::page_select_for_plan::{
    equal_values_have_a_key, has_key_of_no_row, select_rows_with_distinct_keys,
    select_rows_with_keys,
};
use self::plan_for_customers::{
    away_from_home, keys_of_pair_are_equal, keys_of_scan_for, keys_of_second_scan,
    sales_of_second_scan_are_wanted, sales_to, sales_to_customers_are_wanted, sales_with_keys_if,
    shoppers_from, tickets_are_wide, tickets_from, wanted_days_if, wanted_sales_are_wide, wanted_sales_if,
    wanted_sales_to, with_city,
    with_customers,
};
use self::plan_parts::{
    all_addresses, all_customers, all_sales, by_names_cities_and_ticket, city_and_sale, compares,
    customer_and_ticket, first_shoppers, is_address_of_sale, is_current_address_elsewhere,
    is_customer_of_ticket, is_equal, is_in_city, is_wanted_day, is_wanted_household,
    key_address_and_names, key_and_city_of_address, key_and_city_of_store,
    key_dependents_and_vehicles, key_weekday_and_year, keys_and_amounts_of_sale,
    names_cities_ticket_and_sums, only_key, sums_of_amounts, ticket_and_current_city,
    ticket_customer_address_and_city, wanted_days, wanted_households, wanted_sales, wanted_stores,
};
use self::scanned_sales::{columns_of_wanted_sale, is_read_sale};
use self::share_with_two::share_with_two;
use self::sort_columns::{can_sort_columns_be_compared, is_integer_or_null, is_text_or_null};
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
use sql_semantics::pipeline::column_value::is_null_or;
use sql_semantics::pipeline::sort::can_be_sorted;
use sql_semantics::query::{is_an_answer, rows_of_tables, rows_of_workers, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::expression::{CompareType, Expression, evaluate};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The plan is the first shoppers in their order.
proof fn plan_is_first_shoppers(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == first_shoppers(tables, constants),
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

/// The keys of the days that are asked for, from the table of days.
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
    let first_year = read_int32_constant(constants, 2);
    let columns = vec![0, 7, 6];
    let types = vec![Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_weekday_and_year());
        assert(pick_columns(tables[3].column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, &tables[3], columns);
    let weekdays = vec![
        compare(column(1), CompareType::Equal, constant(read_int32_constant(constants, 5))),
        compare(column(1), CompareType::Equal, constant(read_int32_constant(constants, 6))),
    ];
    let second_year = arithmetic(
        constant(first_year),
        ArithmeticOperator::Add,
        constant(read_int32_constant(constants, 7)),
        int32_numbers(),
    );
    let third_year = arithmetic(
        constant(first_year),
        ArithmeticOperator::Add,
        constant(read_int32_constant(constants, 8)),
        int32_numbers(),
    );
    let years = vec![
        compare(column(2), CompareType::Equal, constant(first_year)),
        compare(column(2), CompareType::Equal, second_year),
        compare(column(2), CompareType::Equal, third_year),
    ];
    proof {
        assert(expression_views(weekdays@) =~= is_wanted_day(given)[0]->Or_0);
        assert(expression_views(years@) =~= is_wanted_day(given)[1]->Or_0);
    }
    let conditions = vec![or(weekdays), or(years)];
    assert(expression_views(conditions@) =~= is_wanted_day(given));
    let kept_days = keep_rows(all_days, conditions, &types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_key());
        assert(pick_columns(types@, columns@) =~= seq![Type::Int32]);
    }
    pick_columns_of(kept_days, columns, Ghost(types@))
}

/// The keys of the stores in the two cities that are asked for, from the table of stores.
fn find_wanted_stores(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        result matches Ok(stores) ==> {
            &&& stores.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                stores,
                wanted_stores(rows_of_tables(tables@), constants.rows()[0]),
                seq![Type::Int32],
            )
        },
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(rows_of_tables(tables@)[4] == table_rows(tables[4].rows_by_row_group()));
    }
    let columns = vec![0, 22];
    let types = vec![Type::Int32, Type::Utf8];
    proof {
        assert(read_columns(columns@) =~= key_and_city_of_store());
        assert(pick_columns(tables[4].column_types(), columns@) =~= types@);
    }
    let all_stores = scan_rows(dispatcher, &tables[4], columns);
    let cities = vec![
        compare(column(1), CompareType::Equal, read_constant(constants, 3, &Type::Utf8)?),
        compare(column(1), CompareType::Equal, read_constant(constants, 4, &Type::Utf8)?),
    ];
    assert(expression_views(cities@) =~= is_in_city(given)[0]->Or_0);
    let conditions = vec![or(cities)];
    assert(expression_views(conditions@) =~= is_in_city(given));
    let kept_stores = keep_rows(all_stores, conditions, &types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_key());
        assert(pick_columns(types@, columns@) =~= seq![Type::Int32]);
    }
    Ok(pick_columns_of(kept_stores, columns, Ghost(types@)))
}

/// The keys of the households that are asked for, from the table of households.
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
            seq![Type::Int32],
        ),
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(5, tables[5].column_types()));
        assert(rows_of_tables(tables@)[5] == table_rows(tables[5].rows_by_row_group()));
    }
    let columns = vec![0, 3, 4];
    let types = vec![Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_dependents_and_vehicles());
        assert(pick_columns(tables[5].column_types(), columns@) =~= types@);
    }
    let all_households = scan_rows(dispatcher, &tables[5], columns);
    let either = vec![
        compare(column(1), CompareType::Equal, constant(read_int32_constant(constants, 0))),
        compare(column(2), CompareType::Equal, constant(read_int32_constant(constants, 1))),
    ];
    assert(expression_views(either@) =~= is_wanted_household(given)[0]->Or_0);
    let conditions = vec![or(either)];
    assert(expression_views(conditions@) =~= is_wanted_household(given));
    let kept_households = keep_rows(all_households, conditions, &types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_key());
        assert(pick_columns(types@, columns@) =~= seq![Type::Int32]);
    }
    pick_columns_of(kept_households, columns, Ghost(types@))
}

/// The types of the columns that `scan_wanted_sales` reads.
spec fn types_of_sale() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ]
}

/// Every customer: key, current address, last name and first name.
fn scan_customers(dispatcher: &DataFlowDispatcher, tables: &[Arc<ParquetTable>]) -> (customers:
    RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
    ensures
        customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            customers,
            all_customers(rows_of_tables(tables@)),
            seq![Type::Int32, Type::Int32, Type::Utf8, Type::Utf8],
        ),
{
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(rows_of_tables(tables@)[0] == table_rows(tables[0].rows_by_row_group()));
    }
    let columns = vec![0, 4, 9, 8];
    proof {
        assert(read_columns(columns@) =~= key_address_and_names());
        assert(pick_columns(tables[0].column_types(), columns@) =~= seq![
            Type::Int32,
            Type::Int32,
            Type::Utf8,
            Type::Utf8,
        ]);
    }
    scan_rows(dispatcher, &tables[0], columns)
}

/// Whether the address after a ticket of a customer, which has seven columns, is the current
/// address of the customer.
spec fn is_current_address() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(7))]
}

/// Whether a ticket with the current city of its customer was bought in another city.
spec fn is_bought_elsewhere() -> Seq<Expression> {
    seq![compares(3, CompareType::NotEqual, Expression::Column(6))]
}

/// A ticket of a customer and an address pass the conditions of the plan exactly if the address
/// is the current one, and the row that the join keeps of the two has two different cities.
proof fn cities_can_be_compared_after_the_join(pair: Row)
    ensures
        passes_all(is_current_address_elsewhere(), pair) == (passes_all(is_current_address(), pair)
            && passes_all(is_bought_elsewhere(), evaluate_each(ticket_and_current_city(), pair))),
{
    reveal_with_fuel(evaluate, 2);
    let both = is_current_address_elsewhere();
    let after = evaluate_each(ticket_and_current_city(), pair);
    assert(after[3] == pair[4]);
    assert(after[6] == pair[8]);
    assert(evaluate(is_current_address()[0], pair) == evaluate(both[0], pair));
    assert(evaluate(is_bought_elsewhere()[0], after) == evaluate(both[1], pair));
    if passes_all(both, pair) {
        assert(evaluate(both[0], pair) == Value::Boolean(true));
        assert(evaluate(both[1], pair) == Value::Boolean(true));
    }
}

/// The types of a customer: key, current address, last name and first name.
spec fn types_of_customer() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Utf8, Type::Utf8]
}

/// The types of a ticket: ticket, customer, address, city and the two sums.
spec fn types_of_ticket() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ]
}

/// The types of a row of the answer.
spec fn types_of_shopper() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ]
}

/// The types of the columns of a sale that the plan asks for.
spec fn types_of_wanted_sale() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ]
}

/// The columns and the types of a sale that a scan reads.
fn create_sale_columns(table: &ParquetTable) -> (read: (Vec<usize>, Vec<Type>))
    requires
        accepts_table_types(2, table.column_types()),
    ensures
        read_columns(read.0@) == keys_and_amounts_of_sale(),
        read.0.len() == 8,
        read.1@ == types_of_sale(),
        pick_columns(table.column_types(), read.0@) == types_of_sale(),
        forall|i: int| 0 <= i < read.0.len() ==> read.0[i] < table.column_types().len(),
{
    let columns = vec![0, 7, 5, 6, 9, 3, 19, 22];
    let types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ];
    proof {
        assert(read_columns(columns@) =~= keys_and_amounts_of_sale());
        assert(types@ =~= types_of_sale());
        assert(pick_columns(table.column_types(), columns@) =~= types@);
    }
    (columns, types)
}

/// The keys of a sale that is read are numbers of 32 bits or NULL.
proof fn sales_are_read(tables: Seq<Arc<ParquetTable>>)
    requires
        are_tables_of_plan(tables),
    ensures
        forall|sale: Row| #[trigger]
            all_sales(rows_of_tables(tables)).count(sale) > 0 ==> is_read_sale(sale),
{
    let all_tables = rows_of_tables(tables);
    assert forall|sale: Row| #[trigger] all_sales(all_tables).count(sale) > 0 implies is_read_sale(
        sale,
    ) by {
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(all_tables[2] == table_rows(tables[2].rows_by_row_group()));
        let read = seq![0usize, 7usize, 5usize, 6usize, 9usize, 3usize, 19usize, 22usize];
        assert(read_columns(read) =~= keys_and_amounts_of_sale());
        scanned_numbers_are_numbers(&*tables[2], read, sale);
        assert(read[0] == 0 && read[1] == 7 && read[2] == 5);
    }
}

/// The sales of the first run: those that the plan asks for, of these only the ones to one of
/// `customers`. The plan joins the sales with the days, the stores and the households, and keeps
/// nothing of them but their keys. The scan leaves out every other sale, and fails the query if
/// two of them have the same key, so the sales that it sends are those of the plan. The stores
/// come first, and then the customers: the fewest sales have the key of one of them.
fn find_sales_to(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    (days, stores, households, customers): (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    Ghost(given): Ghost<Row>,
    Ghost(customer_rows): Ghost<Rows>,
) -> (wanted: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        days.worker_count() == worker_count(*dispatcher),
        stores.worker_count() == worker_count(*dispatcher),
        households.worker_count() == worker_count(*dispatcher),
        customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(days, wanted_days(rows_of_tables(tables@), given), seq![Type::Int32]),
        sends_exactly(stores, wanted_stores(rows_of_tables(tables@), given), seq![Type::Int32]),
        sends_exactly(
            households,
            wanted_households(rows_of_tables(tables@), given),
            seq![Type::Int32],
        ),
        sends_exactly(customers, customer_rows, types_of_customer()),
    ensures
        wanted.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            wanted,
            wanted_sales_to(rows_of_tables(tables@), given, customer_rows),
            types_of_wanted_sale(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    proof {
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(all_tables[2] == table_rows(tables[2].rows_by_row_group()));
        sales_are_read(tables@);
    }
    let (columns, types) = create_sale_columns(&tables[2]);
    let ghost key_rows = seq![
        wanted_stores(all_tables, given),
        customer_rows,
        wanted_days(all_tables, given),
        wanted_households(all_tables, given),
    ];
    let ghost key_types = seq![
        seq![Type::Int32],
        types_of_customer(),
        seq![Type::Int32],
        seq![Type::Int32],
    ];
    let ghost key_chains = seq![stores, customers, days, households];
    let chains_with_keys = vec![stores, customers, days, households];
    let (key_columns, filter_columns) = (vec![0, 0, 0, 0], vec![1, 5, 0, 2]);
    let distinct_keys = vec![true, false, true, true];
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize, 0usize, 0usize, 0usize]);
        assert(filter_columns@ =~= seq![1usize, 5usize, 0usize, 2usize]);
        assert(key_rows =~= keys_of_scan_for(all_tables, given, customer_rows));
    }
    let sales = select_rows_with_distinct_keys(
        dispatcher,
        &tables[2],
        columns,
        &types,
        chains_with_keys,
        key_columns,
        filter_columns,
        distinct_keys,
        Ghost(key_rows),
        Ghost(key_types),
    );
    let ghost sale_rows = sales_to(all_tables, given, customer_rows);
    assert(sends_exactly(sales, sale_rows, types_of_sale()));
    let columns = vec![3, 4, 5, 6, 7, 2];
    proof {
        assert(columns@ =~= columns_of_wanted_sale());
        assert(pick_columns(types_of_sale(), columns@) =~= types_of_wanted_sale());
    }
    let wanted = pick_columns_of(sales, columns, Ghost(types_of_sale()));
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            wanted.can_send(sent, true) implies rows_of_workers(sent) == wanted_sales_to(
            all_tables,
            given,
            customer_rows,
        ) by {
            let taken = choose|taken: Seq<Seq<RecordBatch>>| #[trigger]
                sales.can_send(taken, true) && rows_of_workers(sent) == project(
                    rows_of_workers(taken),
                    read_columns(columns_of_wanted_sale()),
                );
            assert(rows_of_workers(taken) == sale_rows);
            assert(has_each_key_once(key_rows[0], 0));
            assert(has_each_key_once(key_rows[2], 0));
            assert(has_each_key_once(key_rows[3], 0));
            sales_to_customers_are_wanted(all_tables, given, customer_rows);
        }
    }
    wanted
}

/// The sales of the second run: those that the plan asks for if it is needed. If it is not,
/// there is no day, and no sale is read.
fn find_sales_again(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    (days, stores, households): (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    Ghost(given): Ghost<Row>,
    Ghost(is_needed): Ghost<bool>,
) -> (wanted: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        days.worker_count() == worker_count(*dispatcher),
        stores.worker_count() == worker_count(*dispatcher),
        households.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            days,
            wanted_days_if(rows_of_tables(tables@), given, is_needed),
            seq![Type::Int32],
        ),
        sends_exactly(stores, wanted_stores(rows_of_tables(tables@), given), seq![Type::Int32]),
        sends_exactly(
            households,
            wanted_households(rows_of_tables(tables@), given),
            seq![Type::Int32],
        ),
    ensures
        wanted.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            wanted,
            wanted_sales_if(rows_of_tables(tables@), given, is_needed),
            types_of_wanted_sale(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    proof {
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(all_tables[2] == table_rows(tables[2].rows_by_row_group()));
        sales_are_read(tables@);
    }
    let (columns, types) = create_sale_columns(&tables[2]);
    let ghost key_rows = seq![
        wanted_stores(all_tables, given),
        wanted_days_if(all_tables, given, is_needed),
        wanted_households(all_tables, given),
    ];
    let ghost key_types = seq![seq![Type::Int32], seq![Type::Int32], seq![Type::Int32]];
    let ghost key_chains = seq![stores, days, households];
    let chains_with_keys = vec![stores, days, households];
    let (key_columns, filter_columns) = (vec![0, 0, 0], vec![1, 0, 2]);
    let distinct_keys = vec![true, true, true];
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize, 0usize, 0usize]);
        assert(filter_columns@ =~= seq![1usize, 0usize, 2usize]);
        assert(key_rows =~= keys_of_second_scan(all_tables, given, is_needed));
    }
    let sales = select_rows_with_distinct_keys(
        dispatcher,
        &tables[2],
        columns,
        &types,
        chains_with_keys,
        key_columns,
        filter_columns,
        distinct_keys,
        Ghost(key_rows),
        Ghost(key_types),
    );
    let ghost sale_rows = sales_with_keys_if(all_tables, given, is_needed);
    assert(sends_exactly(sales, sale_rows, types_of_sale()));
    let columns = vec![3, 4, 5, 6, 7, 2];
    proof {
        assert(columns@ =~= columns_of_wanted_sale());
        assert(pick_columns(types_of_sale(), columns@) =~= types_of_wanted_sale());
    }
    let wanted = pick_columns_of(sales, columns, Ghost(types_of_sale()));
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            wanted.can_send(sent, true) implies rows_of_workers(sent) == wanted_sales_if(
            all_tables,
            given,
            is_needed,
        ) by {
            let taken = choose|taken: Seq<Seq<RecordBatch>>| #[trigger]
                sales.can_send(taken, true) && rows_of_workers(sent) == project(
                    rows_of_workers(taken),
                    read_columns(columns_of_wanted_sale()),
                );
            assert(rows_of_workers(taken) == sale_rows);
            assert(has_each_key_once(key_rows[0], 0));
            assert(has_each_key_once(key_rows[1], 0));
            assert(has_each_key_once(key_rows[2], 0));
            sales_of_second_scan_are_wanted(all_tables, given, is_needed);
        }
    }
    wanted
}

/// The addresses, from the table with this number, whose key is in the first column of a row of
/// `keyed`: key and city.
fn select_addresses(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    table: usize,
    keyed: RecordBatchOperatorSpec,
    Ghost(keyed_rows): Ghost<Rows>,
    Ghost(keyed_types): Ghost<Seq<Type>>,
) -> (addresses: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        table == 1 || table == 6,
        keyed.worker_count() == worker_count(*dispatcher),
        sends_exactly(keyed, keyed_rows, keyed_types),
        keyed_types.len() > 0,
        keyed_types[0] == Type::Int32,
    ensures
        addresses.worker_count() == worker_count(*dispatcher),
        sends_all_but(
            addresses,
            all_addresses(rows_of_tables(tables@), table as int),
            has_key_of_no_row(seq![keyed_rows], seq![0usize], seq![0usize]),
            seq![Type::Int32, Type::Utf8],
        ),
{
    proof {
        assert(accepts_table_types(table as int, tables[table as int].column_types()));
        assert(rows_of_tables(tables@)[table as int] == table_rows(
            tables[table as int].rows_by_row_group(),
        ));
    }
    let columns = vec![0, 6];
    let types = vec![Type::Int32, Type::Utf8];
    let (key_columns, filter_columns) = (vec![0], vec![0]);
    let ghost key_rows = seq![keyed_rows];
    let ghost key_types = seq![keyed_types];
    proof {
        assert(read_columns(columns@) =~= key_and_city_of_address());
        assert(types@ =~= seq![Type::Int32, Type::Utf8]);
        assert(pick_columns(tables[table as int].column_types(), columns@) =~= types@);
        assert(key_columns@ =~= seq![0usize]);
        assert(filter_columns@ =~= seq![0usize]);
    }
    select_rows_with_keys(
        dispatcher,
        &tables[table],
        columns,
        &types,
        vec![keyed],
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    )
}

/// The tickets of the plan if it is given only the sales that `sales` sends.
fn find_tickets(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    sales: RecordBatchOperatorSpec,
    Ghost(sale_rows): Ghost<Rows>,
) -> (tickets: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(sales, sale_rows, types_of_wanted_sale()),
        all_are_wide(sale_rows, 6),
    ensures
        tickets.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            tickets,
            tickets_from(rows_of_tables(tables@), sale_rows),
            types_of_ticket(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost address_rows = all_addresses(all_tables, 1);
    let (address_keys, sales_to_join, shared_sales) = share_with_two(sales);
    let addresses = select_addresses(
        dispatcher,
        tables,
        1,
        address_keys,
        Ghost(sale_rows),
        Ghost(types_of_wanted_sale()),
    );
    let address_types = vec![Type::Int32, Type::Utf8];
    let wanted_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    let (keys, keys_of_sales) = (vec![0], vec![0]);
    let (kept, kept_of_sales) = (vec![1], vec![0, 1, 2, 3, 4]);
    let with_city_types = vec![
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ];
    proof {
        assert(address_types@ =~= seq![Type::Int32, Type::Utf8]);
        assert(wanted_types@ =~= types_of_wanted_sale());
        assert(equal_columns(keys@, 2, keys_of_sales@) =~= is_address_of_sale());
        assert(joined_columns(kept@, 2, kept_of_sales@) =~= city_and_sale());
        assert(pick_columns(address_types@, kept@) + pick_columns(wanted_types@, kept_of_sales@)
            =~= with_city_types@);
    }
    let sales_with_city = join_keeping_first(
        addresses,
        sales_to_join,
        (&address_types, &wanted_types),
        (keys, keys_of_sales),
        (kept, kept_of_sales),
    );
    proof {
        let is_lost = has_key_of_no_row(seq![sale_rows], seq![0usize], seq![0usize]);
        projected_are_wide(all_tables[1], key_and_city_of_address());
        assert forall|address: Row, sale: Row|
            #![trigger address_rows.count(address), sale_rows.count(sale)]
            address_rows.count(address) > 0 && is_lost(address) && sale_rows.count(sale)
                > 0 implies !passes_all(is_address_of_sale(), address + sale) by {
            let pair = address + sale;
            if passes_all(is_address_of_sale(), pair) {
                assert(address.len() == 2 && sale.len() == 6);
                assert(pair[0] == address[0] && pair[2] == sale[0]);
                assert(evaluate(is_address_of_sale()[0], pair) == Value::Boolean(true));
                keys_of_pair_are_equal(Expression::Column(0), Expression::Column(2), pair);
                equal_values_have_a_key(sale_rows, 0, sale, address[0]);
                assert(seq![sale_rows][0] == sale_rows);
            }
        }
        join_misses_no_row(
            sales_with_city,
            (addresses, address_rows, is_lost, address_types@),
            (sales_to_join, sale_rows, wanted_types@),
            is_address_of_sale(),
            city_and_sale(),
            with_city_types@,
        );
    }
    assert(sends_exactly(sales_with_city, with_city(all_tables, sale_rows), with_city_types@));

    // The sums of the amounts of each ticket.
    let keys = vec![2, 3, 1, 0];
    let sums = vec![GroupFunction::Sum(4), GroupFunction::Sum(5)];
    proof {
        assert(read_columns(keys@) =~= ticket_customer_address_and_city());
        assert(group_functions(sums@, with_city_types@) =~= sums_of_amounts());
        assert(group_types(with_city_types@, keys@, sums@) =~= types_of_ticket());
    }
    let summed = group_rows(sales_with_city, keys, sums, &with_city_types);
    run_with_source(shared_sales, summed)
}

/// Whether a customer has the key of none of these tickets.
spec fn is_of_no_ticket(tickets: Rows) -> spec_fn(Row) -> bool {
    has_key_of_no_row(seq![tickets], seq![1usize], seq![0usize])
}

/// The rows of the plan before they are sorted, if it is given only the tickets that `tickets`
/// sends and `customer_rows`. The chain of the customers can leave out those without a ticket.
fn find_shoppers(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    tickets: RecordBatchOperatorSpec,
    customers: RecordBatchOperatorSpec,
    Ghost(ticket_rows): Ghost<Rows>,
    Ghost(customer_rows): Ghost<Rows>,
) -> (found: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        tickets.worker_count() == worker_count(*dispatcher),
        customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(tickets, ticket_rows, types_of_ticket()),
        sends_all_but(
            customers,
            customer_rows,
            is_of_no_ticket(ticket_rows),
            types_of_customer(),
        ),
        all_are_wide(customer_rows, 4),
        all_are_wide(ticket_rows, 6),
    ensures
        found.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            found,
            shoppers_from(rows_of_tables(tables@), ticket_rows, customer_rows),
            types_of_shopper(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);

    // The customers of the tickets. The tickets are the side that is kept in memory.
    let customer_types = vec![Type::Int32, Type::Int32, Type::Utf8, Type::Utf8];
    let ticket_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    let (keys, keys_of_tickets) = (vec![0], vec![1]);
    let (kept, kept_of_tickets) = (vec![1, 2, 3], vec![0, 3, 4, 5]);
    let of_customers_types = vec![
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    proof {
        assert(customer_types@ =~= types_of_customer());
        assert(ticket_types@ =~= types_of_ticket());
        assert(equal_columns(keys@, 4, keys_of_tickets@) =~= is_customer_of_ticket());
        assert(joined_columns(kept@, 4, kept_of_tickets@) =~= customer_and_ticket());
        assert(pick_columns(customer_types@, kept@) + pick_columns(
            ticket_types@,
            kept_of_tickets@,
        ) =~= of_customers_types@);
    }
    let of_customers = join_on_equal_columns(
        customers,
        tickets,
        (&customer_types, &ticket_types),
        (keys, keys_of_tickets),
        (kept, kept_of_tickets),
    );
    let ghost of_customers_rows = with_customers(ticket_rows, customer_rows);
    proof {
        let is_lost = is_of_no_ticket(ticket_rows);
        assert forall|customer: Row, ticket: Row|
            #![trigger customer_rows.count(customer), ticket_rows.count(ticket)]
            customer_rows.count(customer) > 0 && is_lost(customer) && ticket_rows.count(ticket)
                > 0 implies !passes_all(is_customer_of_ticket(), customer + ticket) by {
            let pair = customer + ticket;
            if passes_all(is_customer_of_ticket(), pair) {
                assert(customer.len() == 4 && ticket.len() == 6);
                assert(pair[0] == customer[0] && pair[5] == ticket[1]);
                assert(evaluate(is_customer_of_ticket()[0], pair) == Value::Boolean(true));
                keys_of_pair_are_equal(Expression::Column(0), Expression::Column(5), pair);
                equal_values_have_a_key(ticket_rows, 1, ticket, customer[0]);
                assert(seq![ticket_rows][0] == ticket_rows);
            }
        }
        join_misses_no_row(
            of_customers,
            (customers, customer_rows, is_lost, customer_types@),
            (tickets, ticket_rows, ticket_types@),
            is_customer_of_ticket(),
            customer_and_ticket(),
            of_customers_types@,
        );
    }
    assert(sends_exactly(of_customers, of_customers_rows, of_customers_types@));

    // The current city of each customer, and of these the tickets that were bought in another
    // city: the join on the address first, and then the two cities of the rows that it keeps.
    let (address_keys, customers_to_join, shared_customers) = share_with_two(of_customers);
    let current_addresses = select_addresses(
        dispatcher,
        tables,
        6,
        address_keys,
        Ghost(of_customers_rows),
        Ghost(of_customers_types@),
    );
    let ghost address_rows = all_addresses(all_tables, 6);
    let address_types = vec![Type::Int32, Type::Utf8];
    assert(address_types@ =~= seq![Type::Int32, Type::Utf8]);
    let (keys, keys_of_addresses) = (vec![0], vec![0]);
    let (kept, kept_of_addresses) = (vec![1, 2, 3, 4, 5, 6], vec![1]);
    let away_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Utf8,
    ];
    proof {
        assert(equal_columns(keys@, 7, keys_of_addresses@) =~= is_current_address());
        assert(joined_columns(kept@, 7, kept_of_addresses@) =~= ticket_and_current_city());
        assert(pick_columns(of_customers_types@, kept@) + pick_columns(
            address_types@,
            kept_of_addresses@,
        ) =~= away_types@);
    }
    let with_current_city = join_on_equal_columns(
        customers_to_join,
        current_addresses,
        (&of_customers_types, &address_types),
        (keys, keys_of_addresses),
        (kept, kept_of_addresses),
    );
    let ghost with_current_rows = project(
        filter(product(of_customers_rows, address_rows), is_current_address()),
        ticket_and_current_city(),
    );
    proof {
        let is_lost = has_key_of_no_row(seq![of_customers_rows], seq![0usize], seq![0usize]);
        projected_are_wide(
            filter(product(customer_rows, ticket_rows), is_customer_of_ticket()),
            customer_and_ticket(),
        );
        projected_are_wide(all_tables[6], key_and_city_of_address());
        assert forall|ticket: Row, address: Row|
            #![trigger of_customers_rows.count(ticket), address_rows.count(address)]
            address_rows.count(address) > 0 && is_lost(address) && of_customers_rows.count(ticket)
                > 0 implies !passes_all(is_current_address(), ticket + address) by {
            let pair = ticket + address;
            if passes_all(is_current_address(), pair) {
                assert(ticket.len() == 7 && address.len() == 2);
                assert(pair[0] == ticket[0] && pair[7] == address[0]);
                assert(evaluate(is_current_address()[0], pair) == Value::Boolean(true));
                keys_of_pair_are_equal(Expression::Column(0), Expression::Column(7), pair);
                equal_values_have_a_key(of_customers_rows, 0, ticket, address[0]);
                assert(seq![of_customers_rows][0] == of_customers_rows);
            }
        }
        join_with_lost_misses_no_row(
            with_current_city,
            (customers_to_join, of_customers_rows, of_customers_types@),
            (current_addresses, address_rows, is_lost, address_types@),
            is_current_address(),
            ticket_and_current_city(),
            away_types@,
        );
    }
    assert(sends_exactly(with_current_city, with_current_rows, away_types@));
    let conditions = vec![compare(column(3), CompareType::NotEqual, column(6))];
    assert(expression_views(conditions@) =~= is_bought_elsewhere());
    let away = keep_rows(with_current_city, conditions, &away_types);
    let ghost away_rows = away_from_home(all_tables, ticket_rows, customer_rows);
    proof {
        assert forall|pair: Row| #[trigger]
            passes_all(is_current_address_elsewhere(), pair) == (passes_all(
                is_current_address(),
                pair,
            ) && passes_all(
                is_bought_elsewhere(),
                evaluate_each(ticket_and_current_city(), pair),
            )) by {
            cities_can_be_compared_after_the_join(pair);
        }
        other_conditions_can_come_after(
            product(of_customers_rows, address_rows),
            is_current_address(),
            ticket_and_current_city(),
            is_bought_elsewhere(),
            is_current_address_elsewhere(),
        );
    }
    assert(sends_exactly(away, away_rows, away_types@));

    // The columns of the answer.
    let columns = vec![0, 1, 6, 3, 2, 4, 5];
    proof {
        assert(read_columns(columns@) =~= names_cities_ticket_and_sums());
        assert(pick_columns(away_types@, columns@) =~= types_of_shopper());
    }
    let shoppers = pick_columns_of(away, columns, Ghost(away_types@));
    run_with_source(shared_customers, shoppers)
}

/// The customers without names, from the table of customers.
fn find_customers_without_names(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
) -> (customers: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
    ensures
        customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            customers,
            customers_without_names(all_customers(rows_of_tables(tables@))),
            types_of_customer(),
        ),
{
    let customers = scan_customers(dispatcher, tables);
    let types = vec![Type::Int32, Type::Int32, Type::Utf8, Type::Utf8];
    assert(types@ =~= types_of_customer());
    let conditions = vec![is_null(column(2)), is_null(column(3))];
    assert(expression_views(conditions@) =~= has_no_names());
    keep_rows(customers, conditions, &types)
}

/// The customers of these tickets, from the table of customers.
fn select_customers(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    tickets: RecordBatchOperatorSpec,
    Ghost(ticket_rows): Ghost<Rows>,
) -> (customers: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        tickets.worker_count() == worker_count(*dispatcher),
        sends_exactly(tickets, ticket_rows, types_of_ticket()),
    ensures
        customers.worker_count() == worker_count(*dispatcher),
        sends_all_but(
            customers,
            all_customers(rows_of_tables(tables@)),
            is_of_no_ticket(ticket_rows),
            types_of_customer(),
        ),
{
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(rows_of_tables(tables@)[0] == table_rows(tables[0].rows_by_row_group()));
    }
    let columns = vec![0, 4, 9, 8];
    let types = vec![Type::Int32, Type::Int32, Type::Utf8, Type::Utf8];
    let (key_columns, filter_columns) = (vec![1], vec![0]);
    let ghost key_rows = seq![ticket_rows];
    let ghost key_types = seq![types_of_ticket()];
    proof {
        assert(read_columns(columns@) =~= key_address_and_names());
        assert(types@ =~= types_of_customer());
        assert(pick_columns(tables[0].column_types(), columns@) =~= types@);
        assert(key_columns@ =~= seq![1usize]);
        assert(filter_columns@ =~= seq![0usize]);
    }
    select_rows_with_keys(
        dispatcher,
        &tables[0],
        columns,
        &types,
        vec![tickets],
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    )
}

/// The rows of the first run if there are enough, from the count of them.
fn let_first_through(
    found: RecordBatchOperatorSpec,
    counted: RecordBatchOperatorSpec,
    least: usize,
    types: &Vec<Type>,
    Ghost(found_rows): Ghost<Rows>,
) -> (passed: RecordBatchOperatorSpec)
    requires
        counted.worker_count() == found.worker_count(),
        types@ == types_of_shopper(),
        sends_exactly(found, found_rows, types_of_shopper()),
        sends_exactly(counted, count_of(found_rows), seq![Type::Int64]),
        least <= i64::MAX,
    ensures
        passed.worker_count() == found.worker_count(),
        sends_exactly(
            passed,
            rows_through_gate(
                found_rows,
                seven_columns(),
                gate_for(found_rows, least as int, true),
            ),
            types_of_shopper(),
        ),
{
    let gate = create_gate(counted, least, true, Ghost(count_of(found_rows)));
    let outputs = vec![
        column(0),
        column(1),
        column(2),
        column(3),
        column(4),
        column(5),
        column(6),
        constant(ExecValue::Integer(0)),
    ];
    let kept = vec![0, 1, 2, 3, 4, 5, 6];
    proof {
        assert(!types@.contains(Type::Variant));
        assert(read_columns(kept@) =~= seven_columns());
        assert(expression_views(outputs@) =~= with_mark(seven_columns()));
    }
    let_through_gate(
        found,
        gate,
        types,
        outputs,
        kept,
        Ghost(found_rows),
        Ghost(gate_for(found_rows, least as int, true)),
    )
}

/// All of `days` if the first run has too few rows, and else none.
fn let_days_through(
    days: RecordBatchOperatorSpec,
    counted: RecordBatchOperatorSpec,
    least: usize,
    Ghost(day_rows): Ghost<Rows>,
    Ghost(found_rows): Ghost<Rows>,
) -> (passed: RecordBatchOperatorSpec)
    requires
        counted.worker_count() == days.worker_count(),
        sends_exactly(days, day_rows, seq![Type::Int32]),
        sends_exactly(counted, count_of(found_rows), seq![Type::Int64]),
        least <= i64::MAX,
    ensures
        passed.worker_count() == days.worker_count(),
        sends_exactly(
            passed,
            rows_through_gate(day_rows, one_column(), gate_for(found_rows, least as int, false)),
            seq![Type::Int32],
        ),
{
    let gate = create_gate(counted, least, false, Ghost(count_of(found_rows)));
    let types = vec![Type::Int32];
    let outputs = vec![column(0), constant(ExecValue::Integer(0))];
    let kept = vec![0];
    proof {
        assert(types@ =~= seq![Type::Int32]);
        assert(!types@.contains(Type::Variant));
        assert(read_columns(kept@) =~= one_column());
        assert(expression_views(outputs@) =~= with_mark(one_column()));
    }
    let_through_gate(
        days,
        gate,
        &types,
        outputs,
        kept,
        Ghost(day_rows),
        Ghost(gate_for(found_rows, least as int, false)),
    )
}

/// The rows to sort: those of the customers without names if they are enough, and else all rows
/// of the plan.
fn find_rows_to_sort(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    least: usize,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
        least <= i64::MAX,
    ensures
        result matches Ok(rows) ==> {
            &&& rows.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                rows,
                rows_to_sort(rows_of_tables(tables@), constants.rows()[0], least as int),
                types_of_shopper(),
            )
        },
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let all_stores = find_wanted_stores(dispatcher, constants, tables)?;
    let (stores, stores_again, shared_stores) = share_with_two(all_stores);
    let all_days = find_wanted_days(dispatcher, constants, tables);
    let (days, days_again, shared_days) = share_with_two(all_days);
    let all_households = find_wanted_households(dispatcher, constants, tables);
    let (households, households_again, shared_households) = share_with_two(all_households);

    // The first run, for the customers without names.
    let nameless = find_customers_without_names(dispatcher, tables);
    let ghost nameless_rows = customers_without_names(all_customers(all_tables));
    let (customer_keys, customers_to_join, shared_customers) = share_with_two(nameless);
    let sales = find_sales_to(
        dispatcher,
        tables,
        (days, stores, households, customer_keys),
        Ghost(given),
        Ghost(nameless_rows),
    );
    let ghost sale_rows = wanted_sales_to(all_tables, given, nameless_rows);
    proof {
        wanted_sales_are_wide(all_tables, given);
        assert forall|row: Row| #[trigger] sale_rows.count(row) > 0 implies row.len() == 6 by {
            assert(wanted_sales(all_tables, given).count(row) > 0);
        }
        assert(all_are_wide(sale_rows, 6));
        tickets_are_wide(all_tables, sale_rows);
    }
    let tickets = find_tickets(dispatcher, tables, sales, Ghost(sale_rows));
    let ghost ticket_rows = tickets_from(all_tables, sale_rows);
    proof {
        projected_are_wide(all_tables[0], key_address_and_names());
        assert(all_are_wide(all_customers(all_tables), 4));
        assert forall|row: Row| #[trigger] nameless_rows.count(row) > 0 implies row.len() == 4 by {
            assert(all_customers(all_tables).count(row) > 0);
        }
        all_rows_are_sent(
            customers_to_join,
            nameless_rows,
            is_of_no_ticket(ticket_rows),
            types_of_customer(),
        );
    }
    let found = find_shoppers(
        dispatcher,
        tables,
        tickets,
        customers_to_join,
        Ghost(ticket_rows),
        Ghost(nameless_rows),
    );
    let ghost found_rows = found_first(all_tables, given);
    assert(sends_exactly(found, found_rows, types_of_shopper()));
    let types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    assert(types@ =~= types_of_shopper());
    let (found_to_pass, found_to_count, shared_found) = share_with_two(found);
    let counted = count_found_rows(found_to_count, &types, Ghost(found_rows));
    let (count_for_first, count_for_days, shared_count) = share_with_two(counted);
    let passed = let_first_through(
        found_to_pass,
        count_for_first,
        least,
        &types,
        Ghost(found_rows),
    );

    // The second run, which has no day and so reads no sale if the first one is enough.
    let ghost is_needed = is_second_run_needed(all_tables, given, least as int);
    let days_left = let_days_through(
        days_again,
        count_for_days,
        least,
        Ghost(wanted_days(all_tables, given)),
        Ghost(found_rows),
    );
    proof {
        days_go_through_gate_if_needed(all_tables, given, least as int);
    }
    let all_sales_again = find_sales_again(
        dispatcher,
        tables,
        (days_left, stores_again, households_again),
        Ghost(given),
        Ghost(is_needed),
    );
    let ghost sale_rows_again = wanted_sales_if(all_tables, given, is_needed);
    proof {
        wanted_sales_are_wide(all_tables, given);
        assert(all_are_wide(sale_rows_again, 6));
        tickets_are_wide(all_tables, sale_rows_again);
    }
    let all_tickets = find_tickets(dispatcher, tables, all_sales_again, Ghost(sale_rows_again));
    let ghost ticket_rows_again = tickets_from(all_tables, sale_rows_again);
    let (ticket_keys, tickets_to_join, shared_tickets) = share_with_two(all_tickets);
    let customers_again = select_customers(
        dispatcher,
        tables,
        ticket_keys,
        Ghost(ticket_rows_again),
    );
    let shoppers_again = find_shoppers(
        dispatcher,
        tables,
        tickets_to_join,
        customers_again,
        Ghost(ticket_rows_again),
        Ghost(all_customers(all_tables)),
    );
    assert(sends_exactly(
        shoppers_again,
        found_again(all_tables, given, least as int),
        types_of_shopper(),
    ));

    // Both together: one of the two has no rows.
    let both = unite_rows(passed, shoppers_again, &types);
    let with_tickets = run_with_source(shared_tickets, both);
    let with_count = run_with_source(shared_count, with_tickets);
    let with_found = run_with_source(shared_found, with_count);
    let with_customers = run_with_source(shared_customers, with_found);
    let with_households = run_with_source(shared_households, with_customers);
    let with_days = run_with_source(shared_days, with_households);
    Ok(run_with_source(shared_stores, with_days))
}

/// The columns that the query sorts by are texts, numbers or NULL.
proof fn sort_columns_can_be_compared(tables: &[Arc<ParquetTable>])
    requires
        tables.len() == table_count(),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].rows_by_row_group().len() && 0
                <= row < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].rows_by_row_group()[row_group][row],
            ),
    ensures
        can_sort_columns_be_compared(
            rows_of_tables(tables@),
            all_customers(rows_of_tables(tables@)),
        ),
{
    let all_tables = rows_of_tables(tables@);
    let (is_number, is_text) = (is_integer_or_null(), is_text_or_null());
    let sales = tables[2].rows_by_row_group();
    assert(all_tables[2] == table_rows(sales));
    let has_ticket = |row: Row| 9 < row.len() && is_number(row[9]);
    assert forall|row_group: int, i: int|
        0 <= row_group < sales.len() && 0 <= i < sales[row_group].len() implies has_ticket(
        #[trigger] sales[row_group][i],
    ) by {
        assert(accepts_row(2, tables[2].rows_by_row_group()[row_group][i]));
        assert(is_null_or::<i32>(sales[row_group][i], 9));
    }
    each_row_is_in_a_row_group(sales, has_ticket);
    assert(column_values::all_have(all_tables[2], 9, is_number));
    projected_have(all_tables[2], keys_and_amounts_of_sale(), 9, 4, is_number);
    let customers = tables[0].rows_by_row_group();
    assert(all_tables[0] == table_rows(customers));
    let has_names = |row: Row| 9 < row.len() && is_text(row[9]) && is_text(row[8]);
    assert forall|row_group: int, i: int|
        0 <= row_group < customers.len() && 0 <= i < customers[row_group].len() implies has_names(
        #[trigger] customers[row_group][i],
    ) by {
        assert(accepts_row(0, tables[0].rows_by_row_group()[row_group][i]));
        assert(is_null_or::<&[u8]>(customers[row_group][i], 9));
        assert(is_null_or::<&[u8]>(customers[row_group][i], 8));
    }
    each_row_is_in_a_row_group(customers, has_names);
    assert(column_values::all_have(all_tables[0], 9, is_text));
    assert(column_values::all_have(all_tables[0], 8, is_text));
    projected_have(all_tables[0], key_address_and_names(), 9, 2, is_text);
    projected_have(all_tables[0], key_address_and_names(), 8, 3, is_text);
    projected_are_wide(all_tables[0], key_address_and_names());
    addresses_have_cities(tables, 1);
    addresses_have_cities(tables, 6);
}

/// The city of an address is a text or NULL.
proof fn addresses_have_cities(tables: &[Arc<ParquetTable>], table: int)
    requires
        tables.len() == table_count(),
        table == 1 || table == 6,
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].rows_by_row_group().len() && 0
                <= row < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].rows_by_row_group()[row_group][row],
            ),
    ensures
        all_are_wide(all_addresses(rows_of_tables(tables@), table), 2),
        column_values::all_have(
            all_addresses(rows_of_tables(tables@), table),
            1,
            is_text_or_null(),
        ),
{
    let rows = rows_of_tables(tables@)[table];
    let is_text = is_text_or_null();
    let addresses = tables[table].rows_by_row_group();
    assert(rows == table_rows(addresses));
    let has_city = |row: Row| 6 < row.len() && is_text(row[6]);
    assert forall|row_group: int, i: int|
        0 <= row_group < addresses.len() && 0 <= i < addresses[row_group].len() implies has_city(
        #[trigger] addresses[row_group][i],
    ) by {
        assert(accepts_row(table, tables[table].rows_by_row_group()[row_group][i]));
        assert(is_null_or::<&[u8]>(addresses[row_group][i], 6));
    }
    each_row_is_in_a_row_group(addresses, has_city);
    assert(column_values::all_have(rows, 6, is_text));
    projected_have(rows, key_and_city_of_address(), 6, 1, is_text);
    projected_are_wide(rows, key_and_city_of_address());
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
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> is_an_answer(
                sent,
                plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
            ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let row_count = read_count_constant(constants, 9);
    let offset = read_count_constant(constants, 10);
    if offset > i64::MAX as usize - row_count {
        return fail_plan(dispatcher, "the limit and the offset are too large together");
    }
    let rows = match find_rows_to_sort(dispatcher, constants, tables, row_count + offset) {
        Ok(rows) => rows,
        Err(_) => {
            return fail_plan(dispatcher, "a city of the query cannot be read");
        },
    };
    let ghost rows_sent = rows_to_sort(all_tables, given, row_count + offset);
    let order = vec![
        OrderBy::new(0, false, true),
        OrderBy::new(1, false, true),
        OrderBy::new(2, false, true),
        OrderBy::new(3, false, true),
        OrderBy::new(4, false, true),
    ];
    proof {
        assert(can_be_sorted(types_of_shopper(), order@));
        assert(sort_keys(order@) =~= by_names_cities_and_ticket());
    }
    let sorted = sort_and_limit_rows(rows, order, row_count, offset, Ghost(types_of_shopper()));
    let ghost sent_answers = limit(
        sort(rows_sent, by_names_cities_and_ticket()),
        Value::Integer(row_count as int),
        Value::Integer(offset as int),
    );
    let ghost answers = plan_answers(all_tables, given, functions@);
    assert(sends_in_order(sorted, sent_answers, types_of_shopper()));
    proof {
        plan_is_first_shoppers(all_tables, given, functions@);
        sort_columns_can_be_compared(tables);
        assert forall|output: Seq<Row>| #[trigger] sent_answers(output) implies answers(output) by {
            sorted_rows_give_the_answer(
                all_tables,
                given,
                (row_count as int, offset as int),
                output,
            );
        }
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            sorted.can_send(sent, true) implies is_an_answer(sent, answers) by {
            assert(is_an_answer(sent, sent_answers));
        }
    }
    return_in_order(sorted, Ghost(answers), Ghost(types_of_shopper()))
}

} // verus!
