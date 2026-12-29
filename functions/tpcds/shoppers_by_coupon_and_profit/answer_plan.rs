//! The chain that runs in place of the plan: every step of the plan, one after the other.
//!
//! The stores, days and households that are asked for are found first, each from its own small
//! table. `scan_sales` reads the sales, and the rest of the plan joins them with the three, adds
//! up the amounts of each ticket and adds the names of the customers.

mod kit_bound;
mod kit_call;
mod kit_expression;
mod kit_filter;
mod kit_group;
mod kit_group_keys;
mod kit_join;
mod kit_join_order;
mod kit_join_sides;
mod kit_order;
mod kit_pick;
mod kit_rows;
mod kit_scalar;
mod kit_scan;
mod kit_value;
mod plan_parts;

use self::kit_call::{
    call_function, columns_and_call, columns_with_call, picked_columns_have_the_call,
};
use self::kit_expression::{and, arithmetic, column, compare, constant, expression_views, or};
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, group_functions, group_rows, group_types};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_sides::join_keeping_first;
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::int32_numbers;
use self::kit_scan::scan_rows;
use self::kit_value::{read_count_constant, read_int32_constant};
use self::plan_parts::{
    all_customers, all_sales, by_names_city_and_profit, city_and_sale, first_shoppers,
    has_wanted_employees, is_customer_of_ticket, is_day_of_sale, is_household_of_sale,
    is_store_of_sale, is_wanted_day, is_wanted_household, key_and_city, key_and_names,
    key_dependents_and_vehicles, key_employees_and_city, key_weekday_and_year,
    keys_and_amounts_of_sale, names_city_and_sums, only_key, sale_after_day,
    sale_after_household, sales_in_stores, sales_on_days, shoppers, sums_of_amounts,
    ticket_and_names, ticket_customer_address_and_city, tickets, tickets_with_names, wanted_days,
    wanted_households, wanted_sales, wanted_stores,
};
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, worker_count};
use sql_semantics::query::{is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{project, read_columns};
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows};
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

/// The types of the columns that `scan_sales` reads.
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

/// Every sale: its day, store, household, ticket, customer, address, coupon amount and profit.
fn scan_sales(dispatcher: &DataFlowDispatcher, tables: &[Arc<ParquetTable>]) -> (sales:
    RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(sales, all_sales(rows_of_tables(tables@)), types_of_sale()),
{
    proof {
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(rows_of_tables(tables@)[1] == table_rows(tables[1].rows_by_row_group()));
    }
    let columns = vec![0, 7, 5, 9, 3, 6, 19, 22];
    proof {
        assert(read_columns(columns@) =~= keys_and_amounts_of_sale());
        assert(pick_columns(tables[1].column_types(), columns@) =~= types_of_sale());
    }
    scan_rows(dispatcher, &tables[1], columns)
}

/// Every customer: key, last name and first name.
fn scan_customers(dispatcher: &DataFlowDispatcher, tables: &[Arc<ParquetTable>]) -> (customers:
    RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
    ensures
        customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            customers,
            all_customers(rows_of_tables(tables@)),
            seq![Type::Int32, Type::Utf8, Type::Utf8],
        ),
{
    proof {
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(rows_of_tables(tables@)[4] == table_rows(tables[4].rows_by_row_group()));
    }
    let columns = vec![0, 9, 8];
    proof {
        assert(read_columns(columns@) =~= key_and_names());
        assert(pick_columns(tables[4].column_types(), columns@) =~= seq![
            Type::Int32,
            Type::Utf8,
            Type::Utf8,
        ]);
    }
    scan_rows(dispatcher, &tables[4], columns)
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
    proof {
        plan_is_first_shoppers(all_tables, given, functions@);
    }
    let row_count = read_count_constant(constants, 8);
    let offset = read_count_constant(constants, 9);
    let key_type = vec![Type::Int32];
    assert(key_type@ =~= seq![Type::Int32]);
    let stores = find_wanted_stores(dispatcher, constants, tables);
    let store_types = vec![Type::Int32, Type::Utf8];
    assert(store_types@ =~= seq![Type::Int32, Type::Utf8]);
    let days = find_wanted_days(dispatcher, constants, tables);
    let households = find_wanted_households(dispatcher, constants, tables);
    let sales = scan_sales(dispatcher, tables);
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

    // The sales on the days.
    let (keys, keys_of_days) = (vec![0], vec![0]);
    let (kept, kept_of_days) = (vec![1, 2, 3, 4, 5, 6, 7], vec![0]);
    let on_days_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    proof {
        assert(equal_columns(keys@, 8, keys_of_days@) =~= is_day_of_sale());
        assert(joined_columns(kept@, 8, kept_of_days@) =~= sale_after_day());
        assert(pick_columns(sale_types@, kept@) + pick_columns(key_type@, kept_of_days@)
            =~= on_days_types@);
    }
    let on_days = join_on_equal_columns(
        sales,
        days,
        (&sale_types, &key_type),
        (keys, keys_of_days),
        (kept, kept_of_days),
    );
    assert(sends_exactly(on_days, sales_on_days(all_tables, given), on_days_types@));

    // Of these, the sales in the stores. The plan has the stores first: they are the side that
    // is kept in memory.
    let (keys, keys_of_sales) = (vec![0], vec![0]);
    let (kept, kept_of_sales) = (vec![1], vec![1, 2, 3, 4, 5, 6]);
    let in_stores_types = vec![
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ];
    proof {
        assert(equal_columns(keys@, 2, keys_of_sales@) =~= is_store_of_sale());
        assert(joined_columns(kept@, 2, kept_of_sales@) =~= city_and_sale());
        assert(pick_columns(store_types@, kept@) + pick_columns(on_days_types@, kept_of_sales@)
            =~= in_stores_types@);
    }
    let in_stores = join_keeping_first(
        stores,
        on_days,
        (&store_types, &on_days_types),
        (keys, keys_of_sales),
        (kept, kept_of_sales),
    );
    assert(sends_exactly(in_stores, sales_in_stores(all_tables, given), in_stores_types@));

    // Of these, the sales to the households.
    let (keys, keys_of_households) = (vec![1], vec![0]);
    let (kept, kept_of_households) = (vec![0, 2, 3, 4, 5, 6], vec![0]);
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
        assert(equal_columns(keys@, 7, keys_of_households@) =~= is_household_of_sale());
        assert(joined_columns(kept@, 7, kept_of_households@) =~= sale_after_household());
        assert(pick_columns(in_stores_types@, kept@) + pick_columns(
            key_type@,
            kept_of_households@,
        ) =~= wanted_types@);
    }
    let wanted = join_on_equal_columns(
        in_stores,
        households,
        (&in_stores_types, &key_type),
        (keys, keys_of_households),
        (kept, kept_of_households),
    );
    assert(sends_exactly(wanted, wanted_sales(all_tables, given), wanted_types@));

    // The sums of the amounts of each ticket.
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
    assert(sends_exactly(summed, tickets(all_tables, given), ticket_types@));

    // The names of their customers.
    let customers = scan_customers(dispatcher, tables);
    let customer_types = vec![Type::Int32, Type::Utf8, Type::Utf8];
    assert(customer_types@ =~= seq![Type::Int32, Type::Utf8, Type::Utf8]);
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
        customers,
        (&ticket_types, &customer_types),
        (keys, keys_of_customers),
        (kept, kept_of_customers),
    );
    let ghost named_rows = tickets_with_names(all_tables, given);
    assert(sends_exactly(named, named_rows, named_types));

    // What the function of the query makes of the city, between the names and the rest.
    let arguments = vec![1];
    let ghost city = arguments@;
    assert(functions[0].argument_types() =~= pick_columns(named_types, arguments@));
    let called = call_function(named, &functions[0], arguments, Ghost(named_types));
    let ghost called_types = named_types.push(Type::Utf8);
    let columns = vec![4, 5, 6, 0, 2, 3];
    let ghost shopper_types = seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    proof {
        picked_columns_have_the_call(named_rows, columns@, 6, functions[0], city);
        assert(read_columns(city) =~= seq![Expression::Column(1)]);
        assert(columns_with_call(columns@, 6, functions[0], city) =~= names_city_and_sums(
            functions@,
        ));
        assert(pick_columns(called_types, columns@) =~= shopper_types);
    }
    let found = pick_columns_of(called, columns, Ghost(called_types));
    let ghost shopper_rows = shoppers(all_tables, given, functions@);
    assert(sends_exactly(found, shopper_rows, shopper_types));

    // The first of them in their order.
    let order = vec![
        OrderBy::new(0, false, true),
        OrderBy::new(1, false, true),
        OrderBy::new(2, false, true),
        OrderBy::new(5, false, true),
        OrderBy::new(3, false, false),
    ];
    assert(sort_keys(order@) =~= by_names_city_and_profit());
    let sorted = sort_and_limit_rows(found, order, row_count, offset, Ghost(shopper_types));
    let ghost answers = limit(sort(shopper_rows, by_names_city_and_profit()), given[8], given[9]);
    assert(sends_in_order(sorted, answers, shopper_types));
    return_in_order(sorted, Ghost(answers), Ghost(shopper_types))
}

} // verus!
