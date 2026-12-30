//! The chain that runs in place of the plan. The query returns the first hundred rows by the
//! last name, the first name and the short city, with NULL first, so the plan is first run for
//! the stores without a short city and the customers without names alone. If they have enough
//! rows, those are the answer (`no_names_or_city.rs`). If not, it is run for the customers
//! without a last name in all stores (`no_last_name.rs`), and if these have too few rows as well,
//! for all customers. A run that is not needed is given no day, and so reads no sale.
//!
//! The scan of the sales only sends the sales that have the key of a day, a store and a
//! household that are asked for, and in the first two runs also of one of the customers. The
//! rest joins the sales with the stores, adds up the amounts of each ticket and adds the names
//! of the customers.

mod column_values;
mod fallback_gate;
mod found_answer;
mod group_lost_rows;
mod kit_bound;
mod kit_call;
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
mod kit_order;
mod kit_pick;
mod kit_rows;
mod kit_scalar;
mod kit_scan;
mod kit_share;
mod kit_union;
mod kit_value;
mod lost_by_column;
mod no_last_name;
mod no_names_or_city;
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
mod sales_joined_once;
mod share_with_two;
mod sort_columns;

use self::kit_call::{
    call_function, columns_and_call, columns_with_call, picked_columns_have_the_call,
};
use self::column_values::{
    aggregated_are_wide, all_are_wide, all_have, projected_are_wide, projected_have,
};
use self::fallback_gate::{
    count_found_rows, count_of, create_gate, gate_for, let_through_gate, rows_through_gate,
    with_mark,
};
use self::found_answer::{
    days_go_through_gate_if_needed, found_early, found_first, found_last, found_second,
    one_column, rows_to_sort, six_columns, sorted_rows_give_the_answer, tables_if,
};
use self::kit_expression::{
    and, arithmetic, column, compare, constant, expression_views, is_null, or,
};
use self::kit_fail::fail_plan;
use self::kit_share::run_with_source;
use self::kit_lost_rows::{all_rows_are_sent, join_with_lost_misses_no_row, sends_all_but};
use self::share_with_two::share_with_two;
use self::kit_union::unite_rows;
use self::kit_value::ExecValue;
use self::no_last_name::{customers_without_last_name, has_no_last_name};
use self::no_names_or_city::{
    customers_without_names, has_no_third, nameless_stores, nameless_stores_are_wanted,
    tables_of_nameless_stores, two_columns,
};
use self::plan_for_customers::{
    keys_of_scan_for, keys_with_stores_first, sales_to, sales_to_customers_in_stores_are_wanted,
    shoppers_among, stores_can_come_first, tickets_of, tickets_of_customers_get_the_same_names,
    wanted_sales_to,
};
use self::sort_columns::{can_sort_columns_be_compared, is_integer_or_null, is_text_or_null};
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, group_functions, group_rows, group_types};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_sides::join_keeping_first;
use self::kit_distinct_keys::{has_each_key_once, scanned_numbers_are_numbers};
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::int32_numbers;
use self::kit_scan::scan_rows;
use self::kit_value::{read_count_constant, read_int32_constant};
use self::page_key_chains::are_equal;
use self::page_select_for_plan::{
    equal_values_have_a_key, has_key_of_no_row, select_rows_with_distinct_keys,
    select_rows_with_keys,
};
use self::plan_parts::{
    all_customers, all_sales, by_names_city_and_profit, first_shoppers, has_wanted_employees,
    is_customer_of_ticket, is_wanted_day, is_wanted_household, key_and_city, key_and_names,
    key_dependents_and_vehicles, key_employees_and_city, key_weekday_and_year,
    keys_and_amounts_of_sale, names_city_and_sums, only_key, shoppers, sums_of_amounts,
    ticket_and_names, ticket_customer_address_and_city, tickets, tickets_with_names, wanted_days,
    wanted_households, wanted_sales, wanted_stores,
};
use self::sales_joined_once::{
    city_and_scanned_sale, is_read_sale, is_store_of_scanned_sale, keys_of_scan, sales_with_keys,
    sales_with_keys_in_stores_are_wanted,
};
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::facts::table_rows::each_row_is_in_a_row_group;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, worker_count};
use sql_semantics::query::{
    arrive_in_order, is_an_answer, rows_of_tables, rows_of_workers, table_rows,
};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::expression::{CompareType, Expression, evaluate};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{filter, passes_all, project, read_columns};
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// The plan is the first shoppers in their order.
proof fn plan_is_first_shoppers(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == first_shoppers(tables, constants, functions),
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

/// The stores with a number of employees that is asked for, from the table of stores: key and
/// city.
fn find_wanted_stores(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (stores: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        stores.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            stores,
            wanted_stores(rows_of_tables(tables@), constants.rows()[0]),
            seq![Type::Int32, Type::Utf8],
        ),
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(rows_of_tables(tables@)[0] == table_rows(tables[0].rows_by_row_group()));
    }
    let columns = vec![0, 6, 22];
    let types = vec![Type::Int32, Type::Int32, Type::Utf8];
    proof {
        assert(read_columns(columns@) =~= key_employees_and_city());
        assert(pick_columns(tables[0].column_types(), columns@) =~= types@);
    }
    let all_stores = scan_rows(dispatcher, &tables[0], columns);
    let employees = vec![
        compare(column(1), CompareType::GreaterEqual, constant(read_int32_constant(constants, 3))),
        compare(column(1), CompareType::LessEqual, constant(read_int32_constant(constants, 4))),
    ];
    assert(expression_views(employees@) =~= has_wanted_employees(given)[0]->And_0);
    let conditions = vec![and(employees)];
    assert(expression_views(conditions@) =~= has_wanted_employees(given));
    let kept_stores = keep_rows(all_stores, conditions, &types);
    let columns = vec![0, 2];
    proof {
        assert(read_columns(columns@) =~= key_and_city());
        assert(pick_columns(types@, columns@) =~= seq![Type::Int32, Type::Utf8]);
    }
    pick_columns_of(kept_stores, columns, Ghost(types@))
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
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(rows_of_tables(tables@)[2] == table_rows(tables[2].rows_by_row_group()));
    }
    let first_year = read_int32_constant(constants, 2);
    let columns = vec![0, 7, 6];
    let types = vec![Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_weekday_and_year());
        assert(pick_columns(tables[2].column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, &tables[2], columns);
    let second_year = arithmetic(
        constant(first_year),
        ArithmeticOperator::Add,
        constant(read_int32_constant(constants, 5)),
        int32_numbers(),
    );
    let third_year = arithmetic(
        constant(first_year),
        ArithmeticOperator::Add,
        constant(read_int32_constant(constants, 6)),
        int32_numbers(),
    );
    let years = vec![
        compare(column(2), CompareType::Equal, constant(first_year)),
        compare(column(2), CompareType::Equal, second_year),
        compare(column(2), CompareType::Equal, third_year),
    ];
    assert(expression_views(years@) =~= is_wanted_day(given)[0]->Or_0);
    let conditions = vec![
        or(years),
        compare(column(1), CompareType::Equal, constant(read_int32_constant(constants, 7))),
    ];
    assert(expression_views(conditions@) =~= is_wanted_day(given));
    let kept_days = keep_rows(all_days, conditions, &types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_key());
        assert(pick_columns(types@, columns@) =~= seq![Type::Int32]);
    }
    pick_columns_of(kept_days, columns, Ghost(types@))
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
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(rows_of_tables(tables@)[3] == table_rows(tables[3].rows_by_row_group()));
    }
    let columns = vec![0, 3, 4];
    let types = vec![Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_dependents_and_vehicles());
        assert(pick_columns(tables[3].column_types(), columns@) =~= types@);
    }
    let all_households = scan_rows(dispatcher, &tables[3], columns);
    let either = vec![
        compare(column(1), CompareType::Equal, constant(read_int32_constant(constants, 0))),
        compare(column(2), CompareType::Greater, constant(read_int32_constant(constants, 1))),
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

/// The types of a customer: key, last name and first name.
spec fn customer_types() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8, Type::Utf8]
}

/// The types of a row of the answer: the names, the city, the ticket and the two sums.
spec fn shopper_types() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ]
}

/// Every customer: key, last name and first name.
fn scan_customers(dispatcher: &DataFlowDispatcher, tables: &[Arc<ParquetTable>]) -> (customers:
    RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
    ensures
        customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(customers, all_customers(rows_of_tables(tables@)), customer_types()),
{
    proof {
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(rows_of_tables(tables@)[4] == table_rows(tables[4].rows_by_row_group()));
    }
    let columns = vec![0, 9, 8];
    proof {
        assert(read_columns(columns@) =~= key_and_names());
        assert(pick_columns(tables[4].column_types(), columns@) =~= customer_types());
    }
    scan_rows(dispatcher, &tables[4], columns)
}

/// The types of the wanted sales: city, ticket, customer, address, the two amounts and the
/// household.
spec fn types_of_wanted_sale() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ]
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

/// The sales with their stores.
spec fn scanned_in_stores(stores: Rows, sales: Rows) -> Rows {
    project(filter(product(stores, sales), is_store_of_scanned_sale()), city_and_scanned_sale())
}

/// The tickets of these sales.
spec fn tickets_from(sales: Rows) -> Rows {
    aggregate(sales, ticket_customer_address_and_city(), sums_of_amounts())
}

/// Whether the sales of `plan_tables` are the table of sales.
spec fn have_the_sales(plan_tables: Seq<Rows>, tables: Seq<Arc<ParquetTable>>) -> bool {
    &&& plan_tables.len() == 5
    &&& plan_tables[1] == rows_of_tables(tables)[1]
}

/// The columns and the types of a sale that a scan reads: day, store, household, ticket,
/// customer, address, coupon amount and profit.
fn create_sale_columns(table: &ParquetTable) -> (read: (Vec<usize>, Vec<Type>))
    requires
        accepts_table_types(1, table.column_types()),
    ensures
        read_columns(read.0@) == keys_and_amounts_of_sale(),
        read.0.len() == 8,
        read.1@ == types_of_sale(),
        pick_columns(table.column_types(), read.0@) == types_of_sale(),
        forall|i: int| 0 <= i < read.0.len() ==> read.0[i] < table.column_types().len(),
{
    let columns = vec![0, 7, 5, 9, 3, 6, 19, 22];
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

/// The day and the household of a sale that is read are numbers of 32 bits or NULL.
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
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
        let read = seq![0usize, 7usize, 5usize, 9usize, 3usize, 6usize, 19usize, 22usize];
        assert(read_columns(read) =~= keys_and_amounts_of_sale());
        scanned_numbers_are_numbers(&*tables[1], read, sale);
        assert(read[0] == 0 && read[2] == 5);
    }
}

/// The sales that have the key of one of the days, one of the stores, one of the households and
/// one of the customers. The stores or the customers come first, whichever fewer sales have the
/// key of. The sales are stored by their day, so the row groups without a day that is asked for
/// are left out as a whole either way. The scan fails the query if two days or two households
/// have the same key, so once it has finished each of them is there once.
fn scan_sales_to(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    (days, stores, households): (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    customers: RecordBatchOperatorSpec,
    are_stores_first: bool,
    Ghost(plan_tables): Ghost<Seq<Rows>>,
    Ghost(given): Ghost<Row>,
    Ghost(customer_rows): Ghost<Rows>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        have_the_sales(plan_tables, tables@),
        days.worker_count() == worker_count(*dispatcher),
        stores.worker_count() == worker_count(*dispatcher),
        households.worker_count() == worker_count(*dispatcher),
        customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(days, wanted_days(plan_tables, given), seq![Type::Int32]),
        sends_exactly(stores, wanted_stores(plan_tables, given), seq![Type::Int32, Type::Utf8]),
        sends_exactly(households, wanted_households(plan_tables, given), seq![Type::Int32]),
        sends_exactly(customers, customer_rows, customer_types()),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(sales, sales_to(plan_tables, given, customer_rows), types_of_sale()),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            sales.can_send(sent, true) ==> scanned_in_stores(
                wanted_stores(plan_tables, given),
                sales_to(plan_tables, given, customer_rows),
            ) == wanted_sales_to(plan_tables, given, customer_rows),
{
    proof {
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(plan_tables[1] == table_rows(tables[1].rows_by_row_group()));
        sales_are_read(tables@);
        assert(all_sales(plan_tables) == all_sales(rows_of_tables(tables@)));
    }
    let (columns, types) = create_sale_columns(&tables[1]);
    let ghost (day_rows, store_rows, household_rows) = (
        wanted_days(plan_tables, given),
        wanted_stores(plan_tables, given),
        wanted_households(plan_tables, given),
    );
    let ghost one_key = seq![Type::Int32];
    let ghost key_and_city_types = seq![Type::Int32, Type::Utf8];
    let sales = if are_stores_first {
        let ghost key_rows = seq![store_rows, customer_rows, day_rows, household_rows];
        let ghost key_types = seq![key_and_city_types, customer_types(), one_key, one_key];
        let ghost key_chains = seq![stores, customers, days, households];
        let chains_with_keys = vec![stores, customers, days, households];
        let (key_columns, filter_columns) = (vec![0, 0, 0, 0], vec![1, 4, 0, 2]);
        let distinct_keys = vec![false, false, true, true];
        proof {
            assert(chains_with_keys@ =~= key_chains);
            assert(key_columns@ =~= seq![0usize, 0usize, 0usize, 0usize]);
            assert(filter_columns@ =~= seq![1usize, 4usize, 0usize, 2usize]);
            assert(key_rows =~= keys_with_stores_first(plan_tables, given, customer_rows));
            stores_can_come_first(plan_tables, given, customer_rows);
        }
        let sales = select_rows_with_distinct_keys(
            dispatcher,
            &tables[1],
            columns,
            &types,
            chains_with_keys,
            key_columns,
            filter_columns,
            distinct_keys,
            Ghost(key_rows),
            Ghost(key_types),
        );
        proof {
            assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger] sales.can_send(sent, true) implies {
                &&& has_each_key_once(day_rows, 0)
                &&& has_each_key_once(household_rows, 0)
            } by {
                assert(has_each_key_once(key_rows[2], 0));
                assert(has_each_key_once(key_rows[3], 0));
            }
        }
        sales
    } else {
        let ghost key_rows = seq![customer_rows, day_rows, household_rows, store_rows];
        let ghost key_types = seq![customer_types(), one_key, one_key, key_and_city_types];
        let ghost key_chains = seq![customers, days, households, stores];
        let chains_with_keys = vec![customers, days, households, stores];
        let (key_columns, filter_columns) = (vec![0, 0, 0, 0], vec![4, 0, 2, 1]);
        let distinct_keys = vec![false, true, true, false];
        proof {
            assert(chains_with_keys@ =~= key_chains);
            assert(key_columns@ =~= seq![0usize, 0usize, 0usize, 0usize]);
            assert(filter_columns@ =~= seq![4usize, 0usize, 2usize, 1usize]);
            assert(key_rows =~= keys_of_scan_for(plan_tables, given, customer_rows));
        }
        let sales = select_rows_with_distinct_keys(
            dispatcher,
            &tables[1],
            columns,
            &types,
            chains_with_keys,
            key_columns,
            filter_columns,
            distinct_keys,
            Ghost(key_rows),
            Ghost(key_types),
        );
        proof {
            assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger] sales.can_send(sent, true) implies {
                &&& has_each_key_once(day_rows, 0)
                &&& has_each_key_once(household_rows, 0)
            } by {
                assert(has_each_key_once(key_rows[1], 0));
                assert(has_each_key_once(key_rows[2], 0));
            }
        }
        sales
    };
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            sales.can_send(sent, true) implies scanned_in_stores(
            store_rows,
            sales_to(plan_tables, given, customer_rows),
        ) == wanted_sales_to(plan_tables, given, customer_rows) by {
            assert(has_each_key_once(day_rows, 0) && has_each_key_once(household_rows, 0));
            sales_to_customers_in_stores_are_wanted(plan_tables, given, customer_rows);
        }
    }
    sales
}

/// The sales that have the key of one of the days, one of the households and one of the stores,
/// to any customer.
fn scan_sales_to_all(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    (days, stores, households): (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    Ghost(plan_tables): Ghost<Seq<Rows>>,
    Ghost(given): Ghost<Row>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        have_the_sales(plan_tables, tables@),
        days.worker_count() == worker_count(*dispatcher),
        stores.worker_count() == worker_count(*dispatcher),
        households.worker_count() == worker_count(*dispatcher),
        sends_exactly(days, wanted_days(plan_tables, given), seq![Type::Int32]),
        sends_exactly(stores, wanted_stores(plan_tables, given), seq![Type::Int32, Type::Utf8]),
        sends_exactly(households, wanted_households(plan_tables, given), seq![Type::Int32]),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(sales, sales_with_keys(plan_tables, given), types_of_sale()),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            sales.can_send(sent, true) ==> scanned_in_stores(
                wanted_stores(plan_tables, given),
                sales_with_keys(plan_tables, given),
            ) == wanted_sales(plan_tables, given),
{
    proof {
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(plan_tables[1] == table_rows(tables[1].rows_by_row_group()));
        sales_are_read(tables@);
        assert(all_sales(plan_tables) == all_sales(rows_of_tables(tables@)));
    }
    let (columns, types) = create_sale_columns(&tables[1]);
    let ghost key_rows = seq![
        wanted_days(plan_tables, given),
        wanted_households(plan_tables, given),
        wanted_stores(plan_tables, given),
    ];
    let ghost one_key = seq![Type::Int32];
    let ghost key_and_city_types = seq![Type::Int32, Type::Utf8];
    let ghost key_types = seq![one_key, one_key, key_and_city_types];
    let ghost key_chains = seq![days, households, stores];
    let chains_with_keys = vec![days, households, stores];
    let (key_columns, filter_columns) = (vec![0, 0, 0], vec![0, 2, 1]);
    let distinct_keys = vec![true, true, false];
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize, 0usize, 0usize]);
        assert(filter_columns@ =~= seq![0usize, 2usize, 1usize]);
        assert(key_rows =~= keys_of_scan(plan_tables, given));
    }
    let sales = select_rows_with_distinct_keys(
        dispatcher,
        &tables[1],
        columns,
        &types,
        chains_with_keys,
        key_columns,
        filter_columns,
        distinct_keys,
        Ghost(key_rows),
        Ghost(key_types),
    );
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            sales.can_send(sent, true) implies scanned_in_stores(
            wanted_stores(plan_tables, given),
            sales_with_keys(plan_tables, given),
        ) == wanted_sales(plan_tables, given) by {
            assert(has_each_key_once(key_rows[0], 0));
            assert(has_each_key_once(key_rows[1], 0));
            sales_with_keys_in_stores_are_wanted(plan_tables, given);
        }
    }
    sales
}

/// The tickets of the sales that `sales` sends, with the city of their stores. The stores are
/// the side of the join that is kept in memory. Whenever the scan of the sales has finished,
/// the join returns `wanted_rows`: each day and each household is there once then.
fn add_up_tickets(
    stores: RecordBatchOperatorSpec,
    sales: RecordBatchOperatorSpec,
    Ghost(store_rows): Ghost<Rows>,
    Ghost(sale_rows): Ghost<Rows>,
    Ghost(wanted_rows): Ghost<Rows>,
) -> (tickets: RecordBatchOperatorSpec)
    requires
        stores.worker_count() == sales.worker_count(),
        sends_exactly(stores, store_rows, seq![Type::Int32, Type::Utf8]),
        sends_exactly(sales, sale_rows, types_of_sale()),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            sales.can_send(sent, true) ==> scanned_in_stores(store_rows, sale_rows) == wanted_rows,
    ensures
        tickets.worker_count() == sales.worker_count(),
        sends_exactly(tickets, tickets_from(wanted_rows), types_of_ticket()),
{
    let store_types = vec![Type::Int32, Type::Utf8];
    let sale_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ];
    let wanted_types = vec![
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    let (keys, keys_of_sales) = (vec![0], vec![1]);
    let (kept, kept_of_sales) = (vec![1], vec![3, 4, 5, 6, 7, 2]);
    proof {
        assert(store_types@ =~= seq![Type::Int32, Type::Utf8]);
        assert(sale_types@ =~= types_of_sale());
        assert(wanted_types@ =~= types_of_wanted_sale());
        assert(equal_columns(keys@, 2, keys_of_sales@) =~= is_store_of_scanned_sale());
        assert(joined_columns(kept@, 2, kept_of_sales@) =~= city_and_scanned_sale());
        assert(pick_columns(store_types@, kept@) + pick_columns(sale_types@, kept_of_sales@)
            =~= wanted_types@);
    }
    let wanted = join_keeping_first(
        stores,
        sales,
        (&store_types, &sale_types),
        (keys, keys_of_sales),
        (kept, kept_of_sales),
    );
    proof {
        assert(sends_exactly(wanted, scanned_in_stores(store_rows, sale_rows), wanted_types@));
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            wanted.can_send(sent, true) implies rows_of_workers(sent) == wanted_rows by {
            let (from_stores, from_sales) = choose|
                from_stores: Seq<Seq<RecordBatch>>,
                from_sales: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& #[trigger] stores.can_send(from_stores, true)
                    &&& #[trigger] sales.can_send(from_sales, true)
                };
            assert(sales.can_send(from_sales, true));
        }
    }
    assert(sends_exactly(wanted, wanted_rows, wanted_types@));
    let keys = vec![1, 2, 3, 0];
    let sums = vec![GroupFunction::Sum(4), GroupFunction::Sum(5)];
    proof {
        assert(read_columns(keys@) =~= ticket_customer_address_and_city());
        assert(group_functions(sums@, wanted_types@) =~= sums_of_amounts());
        assert(group_types(wanted_types@, keys@, sums@) =~= types_of_ticket());
    }
    group_rows(wanted, keys, sums, &wanted_types)
}

/// Whether a customer has the key of none of these tickets.
spec fn is_of_no_ticket(tickets: Rows) -> spec_fn(Row) -> bool {
    has_key_of_no_row(seq![tickets], seq![1usize], seq![0usize])
}

/// The types of a ticket with the names of its customer.
spec fn types_of_named_ticket() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Utf8,
        Type::Utf8,
    ]
}

/// The join of these tickets with these customers.
spec fn with_names(tickets: Rows, customers: Rows) -> Rows {
    project(filter(product(tickets, customers), is_customer_of_ticket()), ticket_and_names())
}

/// The join has nothing for a customer with the key of no ticket.
proof fn customers_without_ticket_do_not_match(tickets: Rows, customers: Rows)
    requires
        all_are_wide(tickets, 6),
        all_are_wide(customers, 3),
    ensures
        forall|ticket: Row, customer: Row|
            #![trigger tickets.count(ticket), customers.count(customer)]
            customers.count(customer) > 0 && is_of_no_ticket(tickets)(customer) && tickets.count(
                ticket,
            ) > 0 ==> !passes_all(is_customer_of_ticket(), ticket + customer),
{
    assert forall|ticket: Row, customer: Row|
        #![trigger tickets.count(ticket), customers.count(customer)]
        customers.count(customer) > 0 && is_of_no_ticket(tickets)(customer) && tickets.count(
            ticket,
        ) > 0 implies !passes_all(is_customer_of_ticket(), ticket + customer) by {
        let pair = ticket + customer;
        if passes_all(is_customer_of_ticket(), pair) {
            assert(ticket.len() == 6 && customer.len() == 3);
            assert(pair[1] == ticket[1] && pair[6] == customer[0]);
            reveal_with_fuel(evaluate, 2);
            assert(evaluate(is_customer_of_ticket()[0], pair) == Value::Boolean(true));
            assert(are_equal(ticket[1], customer[0]));
            equal_values_have_a_key(tickets, 1, ticket, customer[0]);
            assert(seq![tickets][0] == tickets);
        }
    }
}

/// These tickets with the names of these customers. The chain of the customers can leave out
/// those without a ticket.
fn add_names(
    tickets: RecordBatchOperatorSpec,
    customers: RecordBatchOperatorSpec,
    Ghost(ticket_rows): Ghost<Rows>,
    Ghost(customer_rows): Ghost<Rows>,
) -> (named: RecordBatchOperatorSpec)
    requires
        tickets.worker_count() == customers.worker_count(),
        sends_exactly(tickets, ticket_rows, types_of_ticket()),
        sends_all_but(customers, customer_rows, is_of_no_ticket(ticket_rows), customer_types()),
        all_are_wide(ticket_rows, 6),
        all_are_wide(customer_rows, 3),
    ensures
        named.worker_count() == tickets.worker_count(),
        sends_exactly(named, with_names(ticket_rows, customer_rows), types_of_named_ticket()),
{
    let ticket_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    let customer_types = vec![Type::Int32, Type::Utf8, Type::Utf8];
    let (keys, keys_of_customers) = (vec![1], vec![0]);
    let (kept, kept_of_customers) = (vec![0, 3, 4, 5], vec![1, 2]);
    let ghost named_types = types_of_named_ticket();
    proof {
        assert(ticket_types@ =~= types_of_ticket());
        assert(customer_types@ =~= self::customer_types());
        assert(equal_columns(keys@, 6, keys_of_customers@) =~= is_customer_of_ticket());
        assert(joined_columns(kept@, 6, kept_of_customers@) =~= ticket_and_names());
        assert(pick_columns(ticket_types@, kept@) + pick_columns(
            customer_types@,
            kept_of_customers@,
        ) =~= named_types);
    }
    let named = join_on_equal_columns(
        tickets,
        customers,
        (&ticket_types, &customer_types),
        (keys, keys_of_customers),
        (kept, kept_of_customers),
    );
    let ghost named_rows = with_names(ticket_rows, customer_rows);
    proof {
        let is_lost = is_of_no_ticket(ticket_rows);
        customers_without_ticket_do_not_match(ticket_rows, customer_rows);
        join_with_lost_misses_no_row(
            named,
            (tickets, ticket_rows, ticket_types@),
            (customers, customer_rows, is_lost, customer_types@),
            is_customer_of_ticket(),
            ticket_and_names(),
            named_types,
        );
    }
    assert(sends_exactly(named, named_rows, named_types));
    named
}

/// The rows of the answer from tickets with the names of their customers: the names, what the
/// function of the query makes of the city, the ticket and the sums.
fn add_short_cities(
    functions: &[PivotFunction],
    named: RecordBatchOperatorSpec,
    Ghost(named_rows): Ghost<Rows>,
) -> (found: RecordBatchOperatorSpec)
    requires
        accepts_functions(functions@),
        sends_exactly(named, named_rows, types_of_named_ticket()),
    ensures
        found.worker_count() == named.worker_count(),
        sends_exactly(
            found,
            project(named_rows, names_city_and_sums(functions@)),
            shopper_types(),
        ),
{
    let ghost named_types = types_of_named_ticket();
    let arguments = vec![1];
    let ghost city = arguments@;
    assert(functions[0].argument_types() =~= pick_columns(named_types, arguments@));
    let called = call_function(named, &functions[0], arguments, Ghost(named_types));
    let ghost called_types = named_types.push(Type::Utf8);
    let columns = vec![4, 5, 6, 0, 2, 3];
    proof {
        picked_columns_have_the_call(named_rows, columns@, 6, functions[0], city);
        assert(read_columns(city) =~= seq![Expression::Column(1)]);
        assert(columns_with_call(columns@, 6, functions[0], city) =~= names_city_and_sums(
            functions@,
        ));
        assert(pick_columns(called_types, columns@) =~= shopper_types());
    }
    pick_columns_of(called, columns, Ghost(called_types))
}

/// The tickets of any sales have six columns.
proof fn tickets_are_wide(sales: Rows)
    ensures
        all_are_wide(tickets_from(sales), 6),
{
    aggregated_are_wide(sales, ticket_customer_address_and_city(), sums_of_amounts());
}

/// The rows of the plan on `plan_tables`, before they are sorted, for the customers that
/// `customers` sends. The scan of the sales is given these customers too.
fn find_shoppers_among(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    functions: &[PivotFunction],
    (days, all_stores, households): (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    customers: RecordBatchOperatorSpec,
    are_stores_first: bool,
    Ghost(plan_tables): Ghost<Seq<Rows>>,
    Ghost(given): Ghost<Row>,
    Ghost(customer_rows): Ghost<Rows>,
) -> (found: RecordBatchOperatorSpec)
    requires
        accepts_functions(functions@),
        are_tables_of_plan(tables@),
        have_the_sales(plan_tables, tables@),
        days.worker_count() == worker_count(*dispatcher),
        all_stores.worker_count() == worker_count(*dispatcher),
        households.worker_count() == worker_count(*dispatcher),
        customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(days, wanted_days(plan_tables, given), seq![Type::Int32]),
        sends_exactly(
            all_stores,
            wanted_stores(plan_tables, given),
            seq![Type::Int32, Type::Utf8],
        ),
        sends_exactly(households, wanted_households(plan_tables, given), seq![Type::Int32]),
        sends_exactly(customers, customer_rows, customer_types()),
        all_are_wide(customer_rows, 3),
    ensures
        found.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            found,
            shoppers_among(plan_tables, given, functions@, customer_rows),
            shopper_types(),
        ),
{
    let (store_keys, stores, shared_stores) = share_with_two(all_stores);
    let (customer_keys, customers_to_join, shared_customers) = share_with_two(customers);
    let sales = scan_sales_to(
        dispatcher,
        tables,
        (days, store_keys, households),
        customer_keys,
        are_stores_first,
        Ghost(plan_tables),
        Ghost(given),
        Ghost(customer_rows),
    );
    let ghost wanted_rows = wanted_sales_to(plan_tables, given, customer_rows);
    let tickets = add_up_tickets(
        stores,
        sales,
        Ghost(wanted_stores(plan_tables, given)),
        Ghost(sales_to(plan_tables, given, customer_rows)),
        Ghost(wanted_rows),
    );
    proof {
        tickets_are_wide(wanted_rows);
        all_rows_are_sent(
            customers_to_join,
            customer_rows,
            is_of_no_ticket(tickets_from(wanted_rows)),
            customer_types(),
        );
        // The tickets of the plan that are missing are of customers that the join is not given.
        tickets_of_customers_get_the_same_names(plan_tables, given, customer_rows);
    }
    let named = add_names(
        tickets,
        customers_to_join,
        Ghost(tickets_from(wanted_rows)),
        Ghost(customer_rows),
    );
    let ghost named_rows = tickets_of(plan_tables, given, customer_rows);
    let found = add_short_cities(functions, named, Ghost(named_rows));
    let with_customers = run_with_source(shared_customers, found);
    run_with_source(shared_stores, with_customers)
}

/// The rows of the plan on `plan_tables`, before they are sorted, for all customers. The
/// customers are read by the keys that the tickets have.
fn find_all_shoppers(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    functions: &[PivotFunction],
    (days, all_stores, households): (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    Ghost(plan_tables): Ghost<Seq<Rows>>,
    Ghost(given): Ghost<Row>,
) -> (found: RecordBatchOperatorSpec)
    requires
        accepts_functions(functions@),
        are_tables_of_plan(tables@),
        have_the_sales(plan_tables, tables@),
        days.worker_count() == worker_count(*dispatcher),
        all_stores.worker_count() == worker_count(*dispatcher),
        households.worker_count() == worker_count(*dispatcher),
        sends_exactly(days, wanted_days(plan_tables, given), seq![Type::Int32]),
        sends_exactly(
            all_stores,
            wanted_stores(plan_tables, given),
            seq![Type::Int32, Type::Utf8],
        ),
        sends_exactly(households, wanted_households(plan_tables, given), seq![Type::Int32]),
    ensures
        found.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            found,
            shoppers_among(
                plan_tables,
                given,
                functions@,
                all_customers(rows_of_tables(tables@)),
            ),
            shopper_types(),
        ),
{
    let ghost customer_rows = all_customers(rows_of_tables(tables@));
    let (store_keys, stores, shared_stores) = share_with_two(all_stores);
    let sales = scan_sales_to_all(
        dispatcher,
        tables,
        (days, store_keys, households),
        Ghost(plan_tables),
        Ghost(given),
    );
    let ghost wanted_rows = wanted_sales(plan_tables, given);
    let tickets = add_up_tickets(
        stores,
        sales,
        Ghost(wanted_stores(plan_tables, given)),
        Ghost(sales_with_keys(plan_tables, given)),
        Ghost(wanted_rows),
    );
    let ghost ticket_rows = tickets_from(wanted_rows);
    let (ticket_keys, tickets_to_join, shared_tickets) = share_with_two(tickets);
    let customers = select_customers(dispatcher, tables, ticket_keys, Ghost(ticket_rows));
    proof {
        tickets_are_wide(wanted_rows);
        projected_are_wide(rows_of_tables(tables@)[4], key_and_names());
        assert(ticket_rows == self::plan_parts::tickets(plan_tables, given));
    }
    let named = add_names(tickets_to_join, customers, Ghost(ticket_rows), Ghost(customer_rows));
    let ghost named_rows = tickets_of(plan_tables, given, customer_rows);
    let found = add_short_cities(functions, named, Ghost(named_rows));
    let with_tickets = run_with_source(shared_tickets, found);
    run_with_source(shared_stores, with_tickets)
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
            customer_types(),
        ),
{
    proof {
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(rows_of_tables(tables@)[4] == table_rows(tables[4].rows_by_row_group()));
    }
    let columns = vec![0, 9, 8];
    let types = vec![Type::Int32, Type::Utf8, Type::Utf8];
    let (key_columns, filter_columns) = (vec![1], vec![0]);
    let ghost key_rows = seq![ticket_rows];
    let ghost key_types = seq![types_of_ticket()];
    proof {
        assert(read_columns(columns@) =~= key_and_names());
        assert(types@ =~= customer_types());
        assert(pick_columns(tables[4].column_types(), columns@) =~= types@);
        assert(key_columns@ =~= seq![1usize]);
        assert(filter_columns@ =~= seq![0usize]);
    }
    select_rows_with_keys(
        dispatcher,
        &tables[4],
        columns,
        &types,
        vec![tickets],
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    )
}

/// The stores that are asked for and have a city of which the function of the query makes NULL.
fn find_nameless_stores(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    functions: &[PivotFunction],
) -> (stores: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        accepts_functions(functions@),
        are_tables_of_plan(tables@),
    ensures
        stores.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            stores,
            wanted_stores(
                tables_of_nameless_stores(rows_of_tables(tables@), functions[0]),
                constants.rows()[0],
            ),
            seq![Type::Int32, Type::Utf8],
        ),
{
    let ghost store_rows = wanted_stores(rows_of_tables(tables@), constants.rows()[0]);
    let stores = find_wanted_stores(dispatcher, constants, tables);
    let ghost store_types = seq![Type::Int32, Type::Utf8];
    let arguments = vec![1];
    proof {
        assert(arguments@ =~= seq![1usize]);
        assert(functions[0].argument_types() =~= pick_columns(store_types, arguments@));
    }
    let called = call_function(stores, &functions[0], arguments, Ghost(store_types));
    let called_types = vec![Type::Int32, Type::Utf8, Type::Utf8];
    assert(called_types@ =~= store_types.push(Type::Utf8));
    let conditions = vec![is_null(column(2))];
    assert(expression_views(conditions@) =~= has_no_third());
    let kept = keep_rows(called, conditions, &called_types);
    let columns = vec![0, 1];
    proof {
        assert(read_columns(columns@) =~= two_columns());
        assert(pick_columns(called_types@, columns@) =~= store_types);
        nameless_stores_are_wanted(
            rows_of_tables(tables@),
            constants.rows()[0],
            functions[0],
        );
    }
    let found = pick_columns_of(kept, columns, Ghost(called_types@));
    assert(sends_exactly(found, nameless_stores(store_rows, functions[0]), store_types));
    found
}

/// The rows that were found if there are enough, from the count of them.
fn let_rows_through(
    found: RecordBatchOperatorSpec,
    counted: RecordBatchOperatorSpec,
    least: usize,
    types: &Vec<Type>,
    Ghost(found_rows): Ghost<Rows>,
) -> (passed: RecordBatchOperatorSpec)
    requires
        counted.worker_count() == found.worker_count(),
        types@ == shopper_types(),
        sends_exactly(found, found_rows, shopper_types()),
        sends_exactly(counted, count_of(found_rows), seq![Type::Int64]),
        least <= i64::MAX,
    ensures
        passed.worker_count() == found.worker_count(),
        sends_exactly(
            passed,
            rows_through_gate(found_rows, six_columns(), gate_for(found_rows, least as int, true)),
            shopper_types(),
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
        constant(ExecValue::Integer(0)),
    ];
    let kept = vec![0, 1, 2, 3, 4, 5];
    proof {
        assert(!types@.contains(Type::Variant));
        assert(read_columns(kept@) =~= six_columns());
        assert(expression_views(outputs@) =~= with_mark(six_columns()));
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

/// The rows to sort: those of the first run that finds enough, and else all rows of the plan.
fn find_rows_to_sort(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    functions: &[PivotFunction],
    least: usize,
) -> (rows: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        accepts_functions(functions@),
        are_tables_of_plan(tables@),
        least <= i64::MAX,
    ensures
        rows.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            rows,
            rows_to_sort(
                rows_of_tables(tables@),
                constants.rows()[0],
                functions@,
                least as int,
            ),
            shopper_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let ghost all_rows = all_customers(all_tables);
    let types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    let types_of_customers = vec![Type::Int32, Type::Utf8, Type::Utf8];
    proof {
        assert(types@ =~= shopper_types());
        assert(types_of_customers@ =~= customer_types());
    }

    // The customers without a last name, and those of them without a first name either.
    let every_customer = scan_customers(dispatcher, tables);
    let conditions = vec![is_null(column(1))];
    assert(expression_views(conditions@) =~= has_no_last_name());
    let without_last_name = keep_rows(every_customer, conditions, &types_of_customers);
    let ghost second_rows = customers_without_last_name(all_rows);
    let (to_filter, second_customers, shared_customers) = share_with_two(without_last_name);
    let conditions = vec![is_null(column(2))];
    assert(expression_views(conditions@) =~= has_no_third());
    let first_customers = keep_rows(to_filter, conditions, &types_of_customers);
    let ghost first_rows = customers_without_names(all_rows);
    proof {
        projected_are_wide(all_tables[4], key_and_names());
        assert forall|row: Row| #[trigger] second_rows.count(row) > 0 implies row.len() == 3 by {
            assert(all_rows.count(row) > 0);
        }
        assert forall|row: Row| #[trigger] first_rows.count(row) > 0 implies row.len() == 3 by {
            assert(second_rows.count(row) > 0);
        }
    }

    // The first run, for the customers without names in the stores without a short city.
    let ghost first_tables = tables_of_nameless_stores(all_tables, functions[0]);
    let keys = (
        find_wanted_days(dispatcher, constants, tables),
        find_nameless_stores(dispatcher, constants, tables, functions),
        find_wanted_households(dispatcher, constants, tables),
    );
    let first_found = find_shoppers_among(
        dispatcher,
        tables,
        functions,
        keys,
        first_customers,
        true,
        Ghost(first_tables),
        Ghost(given),
        Ghost(first_rows),
    );
    let ghost found_rows = found_first(all_tables, given, functions@);
    assert(sends_exactly(first_found, found_rows, shopper_types()));
    let (found_to_pass, found_to_count, shared_found) = share_with_two(first_found);
    let counted = count_found_rows(found_to_count, &types, Ghost(found_rows));
    let (count_of_rows, count_for_days, shared_count) = share_with_two(counted);
    let passed = let_rows_through(found_to_pass, count_of_rows, least, &types, Ghost(found_rows));

    // The second run, for the customers without a last name in all stores.
    let ghost second_tables = tables_if(all_tables, found_rows.len() < least);
    let all_days = find_wanted_days(dispatcher, constants, tables);
    let days_left = let_days_through(
        all_days,
        count_for_days,
        least,
        Ghost(wanted_days(all_tables, given)),
        Ghost(found_rows),
    );
    proof {
        days_go_through_gate_if_needed(all_tables, given, found_rows, least as int);
    }
    let keys = (
        days_left,
        find_wanted_stores(dispatcher, constants, tables),
        find_wanted_households(dispatcher, constants, tables),
    );
    let second_found = find_shoppers_among(
        dispatcher,
        tables,
        functions,
        keys,
        second_customers,
        false,
        Ghost(second_tables),
        Ghost(given),
        Ghost(second_rows),
    );
    assert(sends_exactly(
        second_found,
        found_second(all_tables, given, functions@, least as int),
        shopper_types(),
    ));
    let early = unite_rows(passed, second_found, &types);
    let ghost early_rows = found_early(all_tables, given, functions@, least as int);
    assert(sends_exactly(early, early_rows, shopper_types()));

    // The last run, for all customers.
    let (early_to_pass, early_to_count, shared_early) = share_with_two(early);
    let counted = count_found_rows(early_to_count, &types, Ghost(early_rows));
    let (count_of_early, count_for_last, shared_early_count) = share_with_two(counted);
    let passed = let_rows_through(early_to_pass, count_of_early, least, &types, Ghost(early_rows));
    let ghost last_tables = tables_if(all_tables, early_rows.len() < least);
    let all_days = find_wanted_days(dispatcher, constants, tables);
    let days_left = let_days_through(
        all_days,
        count_for_last,
        least,
        Ghost(wanted_days(all_tables, given)),
        Ghost(early_rows),
    );
    proof {
        days_go_through_gate_if_needed(all_tables, given, early_rows, least as int);
    }
    let keys = (
        days_left,
        find_wanted_stores(dispatcher, constants, tables),
        find_wanted_households(dispatcher, constants, tables),
    );
    let last_found = find_all_shoppers(
        dispatcher,
        tables,
        functions,
        keys,
        Ghost(last_tables),
        Ghost(given),
    );
    assert(sends_exactly(
        last_found,
        found_last(all_tables, given, functions@, least as int),
        shopper_types(),
    ));
    let rows = unite_rows(passed, last_found, &types);
    let with_early_count = run_with_source(shared_early_count, rows);
    let with_early = run_with_source(shared_early, with_early_count);
    let with_count = run_with_source(shared_count, with_early);
    let with_found = run_with_source(shared_found, with_count);
    run_with_source(shared_customers, with_found)
}

/// The columns that the query sorts by can be compared, where the tables have them.
proof fn sort_columns_can_be_compared(tables: &[Arc<ParquetTable>], functions: Seq<PivotFunction>)
    requires
        tables.len() == table_count(),
        accepts_functions(functions),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].rows_by_row_group().len() && 0
                <= row < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].rows_by_row_group()[row_group][row],
            ),
    ensures
        can_sort_columns_be_compared(
            rows_of_tables(tables@),
            functions,
            all_customers(rows_of_tables(tables@)),
        ),
{
    let all_tables = rows_of_tables(tables@);
    let (is_number, is_text) = (is_integer_or_null(), is_text_or_null());
    let sales = tables[1].rows_by_row_group();
    assert(all_tables[1] == table_rows(sales));
    let has_ticket = |row: Row| 9 < row.len() && is_number(row[9]);
    assert forall|row_group: int, i: int|
        0 <= row_group < sales.len() && 0 <= i < sales[row_group].len() implies has_ticket(
        #[trigger] sales[row_group][i],
    ) by {
        assert(accepts_row(1, tables[1].rows_by_row_group()[row_group][i]));
    }
    each_row_is_in_a_row_group(sales, has_ticket);
    assert(all_have(all_tables[1], 9, is_number));
    assert(keys_and_amounts_of_sale()[3] == Expression::Column(9));
    projected_have(all_tables[1], keys_and_amounts_of_sale(), 9, 3, is_number);
    let customers = tables[4].rows_by_row_group();
    assert(all_tables[4] == table_rows(customers));
    let has_names = |row: Row| 9 < row.len() && is_text(row[9]) && is_text(row[8]);
    assert forall|row_group: int, i: int|
        0 <= row_group < customers.len() && 0 <= i < customers[row_group].len() implies has_names(
        #[trigger] customers[row_group][i],
    ) by {
        assert(accepts_row(4, tables[4].rows_by_row_group()[row_group][i]));
    }
    each_row_is_in_a_row_group(customers, has_names);
    assert(all_have(all_tables[4], 9, is_text));
    assert(all_have(all_tables[4], 8, is_text));
    assert(key_and_names()[1] == Expression::Column(9));
    assert(key_and_names()[2] == Expression::Column(8));
    projected_have(all_tables[4], key_and_names(), 9, 1, is_text);
    projected_have(all_tables[4], key_and_names(), 8, 2, is_text);
    projected_are_wide(all_tables[4], key_and_names());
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
            answer.can_send(sent, true) ==> is_an_answer(
                sent,
                plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
            ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let ghost plan = plan_answers(all_tables, given, functions@);
    proof {
        plan_is_first_shoppers(all_tables, given, functions@);
        sort_columns_can_be_compared(tables, functions@);
    }
    let row_count = read_count_constant(constants, 8);
    let offset = read_count_constant(constants, 9);
    if offset > i64::MAX as usize - row_count {
        return fail_plan(dispatcher, "the limit and the offset are too large together");
    }
    let rows = find_rows_to_sort(dispatcher, constants, tables, functions, row_count + offset);
    let order = vec![
        OrderBy::new(0, false, true),
        OrderBy::new(1, false, true),
        OrderBy::new(2, false, true),
        OrderBy::new(5, false, true),
        OrderBy::new(3, false, false),
    ];
    assert(sort_keys(order@) =~= by_names_city_and_profit());
    let sorted = sort_and_limit_rows(rows, order, row_count, offset, Ghost(shopper_types()));
    let ghost found_answers = limit(
        sort(
            rows_to_sort(all_tables, given, functions@, row_count + offset),
            by_names_city_and_profit(),
        ),
        Value::Integer(row_count as int),
        Value::Integer(offset as int),
    );
    let answer = return_in_order(sorted, Ghost(found_answers), Ghost(shopper_types()));
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies is_an_answer(sent, plan) by {
            let output = choose|output: Seq<Row>| #[trigger]
                arrive_in_order(sent, output) && found_answers(output);
            sorted_rows_give_the_answer(
                all_tables,
                given,
                functions@,
                (row_count as int, offset as int),
                output,
            );
            assert(plan(output));
        }
    }
    answer
}

} // verus!
