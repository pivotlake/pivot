//! The chain that runs in place of the plan. The query returns the first hundred rows by the
//! last name of the customer, with NULL first, so the plan is first run for the customers
//! without a last name alone. If they have enough rows, those are the answer. If not, the plan
//! runs for all customers.
//!
//! The plan for some customers: the stores, days and households that are asked for are found
//! first, each from its own small table, and each of them twice: once for its join, and once
//! for `scan_wanted_sales`, which in place of the plan's scan of all sales only sends the sales
//! that have the key of a day, a store, a household and one of the customers. The rest joins the
//! sales with the stores, adds up the amounts of each ticket and adds the names of the customers.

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
mod sort_columns;

use self::kit_call::{
    call_function, columns_and_call, columns_with_call, picked_columns_have_the_call,
};
use self::column_values::{all_are_wide, all_have, projected_are_wide, projected_have};
use self::fallback_gate::{
    count_found_rows, count_of, create_gate, gate_for, has_mark_of_gate, let_through_gate,
    mark_types, with_mark,
};
use self::found_answer::{
    customers_to_read_again, found_first, rows_to_sort, six_columns, sorted_rows_give_the_answer,
    three_columns,
};
use self::kit_expression::{
    and, arithmetic, column, compare, constant, expression_views, is_null, or,
};
use self::kit_fail::fail_plan;
use self::kit_share::{run_with_source, share_rows};
use self::kit_union::unite_rows;
use self::kit_value::ExecValue;
use self::no_last_name::{customers_without_last_name, has_no_last_name};
use self::plan_for_customers::{
    keys_of_scan_for, sales_to, sales_to_customers_in_stores_are_wanted, shoppers_among,
    tickets_of, tickets_of_customers_get_the_same_names, wanted_sales_to,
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
use self::page_select_for_plan::select_rows_with_distinct_keys;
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
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{filter, project, read_columns};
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

/// The sales that have the key of one of the days, one of the stores, one of the households and
/// one of the customers: day, store, household, ticket, customer, address, coupon amount and
/// profit. The customers come first, because the fewest sales have the key of one of them. The
/// sales are stored by their day, so the row groups without a day that is asked for are still
/// left out as a whole. The scan fails the query if two days or two households have the same
/// key, so once it has finished each of them is there once.
fn scan_wanted_sales(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    (days, stores, households): (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    customers: RecordBatchOperatorSpec,
    Ghost(given): Ghost<Row>,
    Ghost(customer_rows): Ghost<Rows>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        days.worker_count() == worker_count(*dispatcher),
        stores.worker_count() == worker_count(*dispatcher),
        households.worker_count() == worker_count(*dispatcher),
        customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(days, wanted_days(rows_of_tables(tables@), given), seq![Type::Int32]),
        sends_exactly(
            stores,
            wanted_stores(rows_of_tables(tables@), given),
            seq![Type::Int32, Type::Utf8],
        ),
        sends_exactly(
            households,
            wanted_households(rows_of_tables(tables@), given),
            seq![Type::Int32],
        ),
        sends_exactly(customers, customer_rows, customer_types()),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sales,
            sales_to(rows_of_tables(tables@), given, customer_rows),
            types_of_sale(),
        ),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            sales.can_send(sent, true) ==> {
                &&& has_each_key_once(wanted_days(rows_of_tables(tables@), given), 0)
                &&& has_each_key_once(wanted_households(rows_of_tables(tables@), given), 0)
            },
{
    let ghost all_tables = rows_of_tables(tables@);
    proof {
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
    }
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
        assert(pick_columns(tables[1].column_types(), columns@) =~= types@);
    }
    let ghost key_rows = seq![
        customer_rows,
        wanted_days(all_tables, given),
        wanted_households(all_tables, given),
        wanted_stores(all_tables, given),
    ];
    let ghost types_of_days = seq![Type::Int32];
    let ghost types_of_stores = seq![Type::Int32, Type::Utf8];
    let ghost types_of_households = seq![Type::Int32];
    let ghost key_types = seq![
        customer_types(),
        types_of_days,
        types_of_households,
        types_of_stores,
    ];
    let ghost key_chains = seq![customers, days, households, stores];
    let chains_with_keys = vec![customers, days, households, stores];
    let (key_columns, filter_columns) = (vec![0, 0, 0, 0], vec![4, 0, 2, 1]);
    let distinct_keys = vec![false, true, true, false];
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize, 0usize, 0usize, 0usize]);
        assert(filter_columns@ =~= seq![4usize, 0usize, 2usize, 1usize]);
        assert(key_rows =~= keys_of_scan_for(all_tables, given, customer_rows));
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
            &&& has_each_key_once(wanted_days(all_tables, given), 0)
            &&& has_each_key_once(wanted_households(all_tables, given), 0)
        } by {
            assert(has_each_key_once(key_rows[1], 0));
            assert(has_each_key_once(key_rows[2], 0));
        }
    }
    sales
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

/// The rows of the plan, before they are sorted, for the customers that `customers` sends.
/// The scan of the sales is given these customers too, so it only sends their sales.
fn find_shoppers_among(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    functions: &[PivotFunction],
    customers: RecordBatchOperatorSpec,
    Ghost(customer_rows): Ghost<Rows>,
) -> (found: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        accepts_functions(functions@),
        are_tables_of_plan(tables@),
        customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(customers, customer_rows, customer_types()),
        all_are_wide(customer_rows, 3),
    ensures
        found.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            found,
            shoppers_among(
                rows_of_tables(tables@),
                constants.rows()[0],
                functions@,
                customer_rows,
            ),
            shopper_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let (mut readers, shared_customers) = share_rows(customers, 2);
    let ghost both_readers = readers@;
    let customers_to_join = readers.pop().unwrap();
    let customer_keys = readers.pop().unwrap();
    assert(customers_to_join == both_readers[1] && customer_keys == both_readers[0]);
    let stores = find_wanted_stores(dispatcher, constants, tables);
    let store_types = vec![Type::Int32, Type::Utf8];
    assert(store_types@ =~= seq![Type::Int32, Type::Utf8]);

    // The sales, of which the scan only sends those with the key of a day, a store, a household
    // and a customer: for that the stores are found a second time.
    let keys_of_sales = (
        find_wanted_days(dispatcher, constants, tables),
        find_wanted_stores(dispatcher, constants, tables),
        find_wanted_households(dispatcher, constants, tables),
    );
    let ghost store_rows = wanted_stores(all_tables, given);
    let sales = scan_wanted_sales(
        dispatcher,
        tables,
        keys_of_sales,
        customer_keys,
        Ghost(given),
        Ghost(customer_rows),
    );
    let ghost sale_rows = sales_to(all_tables, given, customer_rows);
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
    assert(sale_types@ =~= types_of_sale());

    // Of these, the sales in the stores, which are the sales to the customers that the plan
    // joins with the days, the stores and the households: the scan has left out the others, and
    // each day and each household is there once. The stores are the side that is kept in memory.
    let (keys, keys_of_sales) = (vec![0], vec![1]);
    let (kept, kept_of_sales) = (vec![1], vec![3, 4, 5, 6, 7, 2]);
    let wanted_types = vec![
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    proof {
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
    let ghost wanted_rows = wanted_sales_to(all_tables, given, customer_rows);
    proof {
        let joined_rows = project(
            filter(product(store_rows, sale_rows), is_store_of_scanned_sale()),
            city_and_scanned_sale(),
        );
        assert(sends_exactly(wanted, joined_rows, wanted_types@));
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
            assert(has_each_key_once(wanted_days(all_tables, given), 0));
            assert(has_each_key_once(wanted_households(all_tables, given), 0));
            assert forall|sale: Row| #[trigger] all_sales(all_tables).count(sale) > 0 implies
                is_read_sale(sale) by {
                assert(accepts_table_types(1, tables[1].column_types()));
                assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
                let columns = seq![0usize, 7usize, 5usize, 9usize, 3usize, 6usize, 19usize, 22usize];
                assert(read_columns(columns) =~= keys_and_amounts_of_sale());
                scanned_numbers_are_numbers(&*tables[1], columns, sale);
                assert(columns[0] == 0 && columns[2] == 5);
            }
            sales_to_customers_in_stores_are_wanted(all_tables, given, customer_rows);
        }
    }
    assert(sends_exactly(wanted, wanted_rows, wanted_types@));

    // The sums of the amounts of each of their tickets.
    let keys = vec![1, 2, 3, 0];
    let sums = vec![GroupFunction::Sum(4), GroupFunction::Sum(5)];
    let ticket_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    proof {
        assert(read_columns(keys@) =~= ticket_customer_address_and_city());
        assert(group_functions(sums@, wanted_types@) =~= sums_of_amounts());
        assert(group_types(wanted_types@, keys@, sums@) =~= ticket_types@);
    }
    let summed = group_rows(wanted, keys, sums, &wanted_types);
    let ghost ticket_rows = aggregate(
        wanted_rows,
        ticket_customer_address_and_city(),
        sums_of_amounts(),
    );
    assert(sends_exactly(summed, ticket_rows, ticket_types@));

    // The names of their customers. The tickets of the plan that are missing here are of
    // customers that this join is not given.
    let customer_types = vec![Type::Int32, Type::Utf8, Type::Utf8];
    assert(customer_types@ =~= self::customer_types());
    let (keys, keys_of_customers) = (vec![1], vec![0]);
    let (kept, kept_of_customers) = (vec![0, 3, 4, 5], vec![1, 2]);
    let ghost named_types = seq![
        Type::Int32,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Utf8,
        Type::Utf8,
    ];
    proof {
        assert(equal_columns(keys@, 6, keys_of_customers@) =~= is_customer_of_ticket());
        assert(joined_columns(kept@, 6, kept_of_customers@) =~= ticket_and_names());
        assert(pick_columns(ticket_types@, kept@) + pick_columns(
            customer_types@,
            kept_of_customers@,
        ) =~= named_types);
    }
    let named = join_on_equal_columns(
        summed,
        customers_to_join,
        (&ticket_types, &customer_types),
        (keys, keys_of_customers),
        (kept, kept_of_customers),
    );
    let ghost named_rows = tickets_of(all_tables, given, customer_rows);
    proof {
        tickets_of_customers_get_the_same_names(all_tables, given, customer_rows);
    }
    assert(sends_exactly(named, named_rows, named_types));

    // What the function of the query makes of the city, between the names and the rest.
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
    let found = pick_columns_of(called, columns, Ghost(called_types));
    assert(sends_exactly(
        found,
        shoppers_among(all_tables, given, functions@, customer_rows),
        shopper_types(),
    ));
    run_with_source(shared_customers, found)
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

/// The first rows of what the chain sorts: the rows of the plan for the customers without a
/// last name if they are at least as many as the query returns, and else the rows of the plan
/// for all customers, which a second pass behind a gate finds.
fn find_first_shoppers(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    functions: &[PivotFunction],
    row_count: usize,
    offset: usize,
) -> (sorted: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        accepts_functions(functions@),
        are_tables_of_plan(tables@),
        row_count + offset <= i64::MAX,
    ensures
        sends_in_order(
            sorted,
            limit(
                sort(
                    rows_to_sort(
                        rows_of_tables(tables@),
                        constants.rows()[0],
                        functions@,
                        row_count + offset,
                    ),
                    by_names_city_and_profit(),
                ),
                Value::Integer(row_count as int),
                Value::Integer(offset as int),
            ),
            shopper_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let ghost all_rows = all_customers(all_tables);
    let least = row_count + offset;
    let types_of_shoppers = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    let types_of_customers = vec![Type::Int32, Type::Utf8, Type::Utf8];
    proof {
        assert(types_of_shoppers@ =~= shopper_types());
        assert(types_of_customers@ =~= customer_types());
        assert(!types_of_shoppers@.contains(Type::Variant));
        assert(!types_of_customers@.contains(Type::Variant));
    }

    // The customers without a last name, and the rows of the plan for them.
    let customers = scan_customers(dispatcher, tables);
    let conditions = vec![is_null(column(1))];
    assert(expression_views(conditions@) =~= has_no_last_name());
    let first = keep_rows(customers, conditions, &types_of_customers);
    let ghost first_rows = customers_without_last_name(all_rows);
    assert(sends_exactly(first, first_rows, customer_types()));
    proof {
        projected_are_wide(all_tables[4], key_and_names());
        assert forall|row: Row| #[trigger] first_rows.count(row) > 0 implies row.len() == 3 by {
            assert(all_rows.count(row) > 0);
        }
    }
    let found = find_shoppers_among(
        dispatcher,
        constants,
        tables,
        functions,
        first,
        Ghost(first_rows),
    );
    let ghost found_rows = found_first(all_tables, given, functions@);
    assert(sends_exactly(found, found_rows, shopper_types()));

    // Whether they are enough: one gate for yes, and one for no.
    let (mut readers, shared_found) = share_rows(found, 2);
    let ghost both_readers = readers@;
    let found_to_pass = readers.pop().unwrap();
    let found_to_count = readers.pop().unwrap();
    assert(found_to_pass == both_readers[1] && found_to_count == both_readers[0]);
    let counted = count_found_rows(found_to_count, &types_of_shoppers, Ghost(found_rows));
    let ghost count_rows = count_of(found_rows);
    let (mut readers, shared_count) = share_rows(counted, 2);
    let ghost both_readers = readers@;
    let count_for_too_few = readers.pop().unwrap();
    let count_for_enough = readers.pop().unwrap();
    assert(count_for_too_few == both_readers[1] && count_for_enough == both_readers[0]);
    let enough = create_gate(count_for_enough, least, true, Ghost(count_rows));
    let too_few = create_gate(count_for_too_few, least, false, Ghost(count_rows));
    let ghost enough_rows = gate_for(found_rows, least as int, true);
    let ghost too_few_rows = gate_for(found_rows, least as int, false);
    assert(sends_exactly(enough, enough_rows, mark_types()));
    assert(sends_exactly(too_few, too_few_rows, mark_types()));
    let (mut readers, shared_gate) = share_rows(too_few, 2);
    let ghost both_readers = readers@;
    let gate_of_rows = readers.pop().unwrap();
    let gate_of_customers = readers.pop().unwrap();
    assert(gate_of_rows == both_readers[1] && gate_of_customers == both_readers[0]);

    // The rows that were found, if they are enough.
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
        assert(read_columns(kept@) =~= six_columns());
        assert(expression_views(outputs@) =~= with_mark(six_columns()));
    }
    let passed = let_through_gate(
        found_to_pass,
        enough,
        &types_of_shoppers,
        outputs,
        kept,
        Ghost(found_rows),
        Ghost(enough_rows),
    );

    // The plan for all customers, if they are too few. It reads no sale otherwise.
    let every_customer = scan_customers(dispatcher, tables);
    let outputs = vec![column(0), column(1), column(2), constant(ExecValue::Integer(0))];
    let kept = vec![0, 1, 2];
    proof {
        assert(read_columns(kept@) =~= three_columns());
        assert(expression_views(outputs@) =~= with_mark(three_columns()));
    }
    let again = let_through_gate(
        every_customer,
        gate_of_customers,
        &types_of_customers,
        outputs,
        kept,
        Ghost(all_rows),
        Ghost(too_few_rows),
    );
    let ghost again_rows = customers_to_read_again(all_tables, given, functions@, least as int);
    assert(sends_exactly(again, again_rows, customer_types()));
    proof {
        projected_are_wide(
            filter(
                product(project(all_rows, with_mark(three_columns())), too_few_rows),
                has_mark_of_gate(3),
            ),
            three_columns(),
        );
    }
    let found_again = find_shoppers_among(
        dispatcher,
        constants,
        tables,
        functions,
        again,
        Ghost(again_rows),
    );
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
        assert(read_columns(kept@) =~= six_columns());
        assert(expression_views(outputs@) =~= with_mark(six_columns()));
    }
    let passed_again = let_through_gate(
        found_again,
        gate_of_rows,
        &types_of_shoppers,
        outputs,
        kept,
        Ghost(shoppers_among(all_tables, given, functions@, again_rows)),
        Ghost(too_few_rows),
    );

    // Both together are the rows to sort: one of the two has no rows.
    let both = unite_rows(passed, passed_again, &types_of_shoppers);
    assert(sends_exactly(
        both,
        rows_to_sort(all_tables, given, functions@, least as int),
        shopper_types(),
    ));
    let order = vec![
        OrderBy::new(0, false, true),
        OrderBy::new(1, false, true),
        OrderBy::new(2, false, true),
        OrderBy::new(5, false, true),
        OrderBy::new(3, false, false),
    ];
    assert(sort_keys(order@) =~= by_names_city_and_profit());
    let sorted = sort_and_limit_rows(both, order, row_count, offset, Ghost(shopper_types()));
    let with_gate = run_with_source(shared_gate, sorted);
    let with_count = run_with_source(shared_count, with_gate);
    run_with_source(shared_found, with_count)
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
    let sorted = find_first_shoppers(dispatcher, constants, tables, functions, row_count, offset);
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
