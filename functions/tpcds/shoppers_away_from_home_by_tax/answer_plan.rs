//! The chain that runs in place of the plan: every step of the plan, one after the other.
//!
//! The days, stores and households that are asked for are found first, each from its own small
//! table, and each of them twice: once for its join, and once for `scan_wanted_sales`, which in
//! place of the plan's scan of all sales only sends the sales that have the key of a day, a
//! store and a household. That is all that the three joins keep. The rest of the plan adds the
//! city of each sale, adds up the amounts of each ticket, adds the customers and their current
//! city, and keeps the tickets that were bought in another city.

mod kit_bound;
mod kit_conditions;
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
mod kit_value;
mod page_column_rows;
mod page_key_chains;
mod page_key_rows;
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

use self::kit_expression::{
    and, arithmetic, column, compare, constant, expression_views, or, read_constant,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, group_functions, group_rows, group_types};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_conditions::other_conditions_can_come_after;
use self::kit_join_sides::join_keeping_first;
use self::kit_joined_keys::{first_of_pair_has_a_key, projected_row_has_all_columns};
use self::kit_lost_rows::{join_loses_no_other_rows, join_misses_no_row, sends_all_but};
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::int32_numbers;
use self::kit_scan::scan_rows;
use self::kit_value::{read_count_constant, read_int32_constant};
use self::page_key_chains::is_equal_to_a_key;
use self::page_select_for_plan::{has_key_of_no_row, select_rows_with_keys};
use self::plan_parts::{
    all_addresses, all_customers, all_sales, by_name_and_ticket, city_and_sale, compares,
    first_shoppers, is_address_of_sale, is_current_address_elsewhere, is_customer_of_ticket,
    is_day_of_sale, is_equal, is_household_of_sale, is_in_city, is_store_of_sale, is_wanted_day,
    is_wanted_household, key_address_and_names, key_and_city_of_address, key_and_city_of_store,
    key_day_and_year, key_dependents_and_vehicles, keys_and_amounts_of_sale,
    names_cities_ticket_and_sums, only_key, sale_after_day, sale_after_household,
    sale_after_store, sales_in_stores, sales_on_days, sales_with_city, shoppers, sums_of_amounts,
    ticket_and_current_city, ticket_and_customer, ticket_customer_address_and_city, tickets,
    tickets_away_from_home, tickets_of_customers, wanted_days, wanted_households, wanted_sales,
    wanted_stores,
};
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec, UnaryError};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, worker_count};
use sql_semantics::query::{is_an_answer, rows_of_tables, table_rows};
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
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(rows_of_tables(tables@)[2] == table_rows(tables[2].rows_by_row_group()));
    }
    let first_year = read_int32_constant(constants, 2);
    let columns = vec![0, 9, 6];
    let types = vec![Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_day_and_year());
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
    let days_of_month = vec![
        compare(column(1), CompareType::GreaterEqual, constant(read_int32_constant(constants, 7))),
        compare(column(1), CompareType::LessEqual, constant(read_int32_constant(constants, 8))),
    ];
    proof {
        assert(expression_views(years@) =~= is_wanted_day(given)[0]->Or_0);
        assert(expression_views(days_of_month@) =~= is_wanted_day(given)[1]->And_0);
    }
    let conditions = vec![or(years), and(days_of_month)];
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
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(rows_of_tables(tables@)[3] == table_rows(tables[3].rows_by_row_group()));
    }
    let columns = vec![0, 22];
    let types = vec![Type::Int32, Type::Utf8];
    proof {
        assert(read_columns(columns@) =~= key_and_city_of_store());
        assert(pick_columns(tables[3].column_types(), columns@) =~= types@);
    }
    let all_stores = scan_rows(dispatcher, &tables[3], columns);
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
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(rows_of_tables(tables@)[4] == table_rows(tables[4].rows_by_row_group()));
    }
    let columns = vec![0, 3, 4];
    let types = vec![Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_dependents_and_vehicles());
        assert(pick_columns(tables[4].column_types(), columns@) =~= types@);
    }
    let all_households = scan_rows(dispatcher, &tables[4], columns);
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

/// The chains of the keys that a sale has to have: of the days, of the stores and of the
/// households that are asked for.
fn find_wanted_keys(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: Result<
    (RecordBatchOperatorSpec, RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    UnaryError,
>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        result matches Ok((days, stores, households)) ==> {
            &&& days.worker_count() == worker_count(*dispatcher)
            &&& stores.worker_count() == worker_count(*dispatcher)
            &&& households.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                days,
                wanted_days(rows_of_tables(tables@), constants.rows()[0]),
                seq![Type::Int32],
            )
            &&& sends_exactly(
                stores,
                wanted_stores(rows_of_tables(tables@), constants.rows()[0]),
                seq![Type::Int32],
            )
            &&& sends_exactly(
                households,
                wanted_households(rows_of_tables(tables@), constants.rows()[0]),
                seq![Type::Int32],
            )
        },
{
    let days = find_wanted_days(dispatcher, constants, tables);
    let stores = find_wanted_stores(dispatcher, constants, tables)?;
    let households = find_wanted_households(dispatcher, constants, tables);
    Ok((days, stores, households))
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
        Type::Decimal { precision: 7, scale: 2 },
    ]
}

/// Whether the scan of the sales leaves a sale out: its day, its store or its household is the
/// key of none that is asked for.
spec fn is_left_out(tables: Seq<Rows>, constants: Row) -> spec_fn(Row) -> bool {
    has_key_of_no_row(
        seq![
            wanted_days(tables, constants),
            wanted_stores(tables, constants),
            wanted_households(tables, constants),
        ],
        seq![0usize, 0usize, 0usize],
        seq![0usize, 1usize, 2usize],
    )
}

/// Whether a sale on a day, which starts with its store and its household, is in no store or to
/// no household that is asked for.
spec fn has_no_store_or_household(tables: Seq<Rows>, constants: Row) -> spec_fn(Row) -> bool {
    |row: Row|
        !is_equal_to_a_key(row[0], wanted_stores(tables, constants), 0) || !is_equal_to_a_key(
            row[1],
            wanted_households(tables, constants),
            0,
        )
}

/// Whether a sale in a store, which starts with its household, is to no household that is asked
/// for.
spec fn has_no_household(tables: Seq<Rows>, constants: Row) -> spec_fn(Row) -> bool {
    |row: Row| !is_equal_to_a_key(row[0], wanted_households(tables, constants), 0)
}

/// The sales that have the key of one of the days, one of the stores and one of the households:
/// day, store, household, address, ticket, customer and the three amounts. The days come
/// first: the sales are stored by their day, so the row groups without a day that is asked for
/// are left out as a whole.
fn scan_wanted_sales(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    (days, stores, households): (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    Ghost(given): Ghost<Row>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        days.worker_count() == worker_count(*dispatcher),
        stores.worker_count() == worker_count(*dispatcher),
        households.worker_count() == worker_count(*dispatcher),
        sends_exactly(days, wanted_days(rows_of_tables(tables@), given), seq![Type::Int32]),
        sends_exactly(stores, wanted_stores(rows_of_tables(tables@), given), seq![Type::Int32]),
        sends_exactly(
            households,
            wanted_households(rows_of_tables(tables@), given),
            seq![Type::Int32],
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
    let columns = vec![0, 7, 5, 6, 9, 3, 15, 17, 18];
    let types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ];
    proof {
        assert(read_columns(columns@) =~= keys_and_amounts_of_sale());
        assert(types@ =~= types_of_sale());
        assert(pick_columns(tables[1].column_types(), columns@) =~= types@);
    }
    let ghost key_rows = seq![
        wanted_days(all_tables, given),
        wanted_stores(all_tables, given),
        wanted_households(all_tables, given),
    ];
    let ghost key_types = seq![seq![Type::Int32], seq![Type::Int32], seq![Type::Int32]];
    let ghost key_chains = seq![days, stores, households];
    let chains_with_keys = vec![days, stores, households];
    let (key_columns, filter_columns) = (vec![0, 0, 0], vec![0, 1, 2]);
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize, 0usize, 0usize]);
        assert(filter_columns@ =~= seq![0usize, 1usize, 2usize]);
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

/// A sale that the scan leaves out, and that is on one of the days, is in no store or to no
/// household that is asked for: so is the row that the join with the days makes of it.
proof fn a_sale_left_out_on_a_day_has_no_store_or_household(
    tables: Seq<Rows>,
    constants: Row,
    sale: Row,
    day: Row,
)
    requires
        all_sales(tables).count(sale) > 0,
        is_left_out(tables, constants)(sale),
        wanted_days(tables, constants).count(day) > 0,
        passes_all(is_day_of_sale(), sale + day),
    ensures
        has_no_store_or_household(tables, constants)(evaluate_each(sale_after_day(), sale + day)),
{
    let key_rows = seq![
        wanted_days(tables, constants),
        wanted_stores(tables, constants),
        wanted_households(tables, constants),
    ];
    projected_row_has_all_columns(tables[1], keys_and_amounts_of_sale(), sale);
    projected_row_has_all_columns(
        filter(project(tables[2], key_day_and_year()), is_wanted_day(constants)),
        only_key(),
        day,
    );
    first_of_pair_has_a_key(sale, day, is_day_of_sale(), 0, 0, wanted_days(tables, constants));
    let f = choose|f: int|
        0 <= f < key_rows.len() && !is_equal_to_a_key(
            sale[seq![0usize, 1usize, 2usize][f] as int],
            #[trigger] key_rows[f],
            seq![0usize, 0usize, 0usize][f] as int,
        );
    assert(f == 0 || f == 1 || f == 2);
    let after = evaluate_each(sale_after_day(), sale + day);
    assert(after[0] == sale[1]);
    assert(after[1] == sale[2]);
}

/// A sale on a day that is in no store or to no household that is asked for, and that is in one
/// of the stores, is to no household that is asked for: so is the row that the join with the
/// stores makes of it.
proof fn a_sale_in_a_store_has_no_household(tables: Seq<Rows>, constants: Row, sale: Row, store: Row)
    requires
        sales_on_days(tables, constants).count(sale) > 0,
        has_no_store_or_household(tables, constants)(sale),
        wanted_stores(tables, constants).count(store) > 0,
        passes_all(is_store_of_sale(), sale + store),
    ensures
        has_no_household(tables, constants)(evaluate_each(sale_after_store(), sale + store)),
{
    projected_row_has_all_columns(
        filter(product(all_sales(tables), wanted_days(tables, constants)), is_day_of_sale()),
        sale_after_day(),
        sale,
    );
    projected_row_has_all_columns(
        filter(project(tables[3], key_and_city_of_store()), is_in_city(constants)),
        only_key(),
        store,
    );
    first_of_pair_has_a_key(sale, store, is_store_of_sale(), 0, 0, wanted_stores(tables, constants));
    let after = evaluate_each(sale_after_store(), sale + store);
    assert(after[0] == sale[1]);
}

/// A sale in a store that is to no household that is asked for is not joined with any of the
/// households.
proof fn a_sale_with_no_household_is_not_joined(
    tables: Seq<Rows>,
    constants: Row,
    sale: Row,
    household: Row,
)
    requires
        sales_in_stores(tables, constants).count(sale) > 0,
        has_no_household(tables, constants)(sale),
        wanted_households(tables, constants).count(household) > 0,
    ensures
        !passes_all(is_household_of_sale(), sale + household),
{
    if passes_all(is_household_of_sale(), sale + household) {
        projected_row_has_all_columns(
            filter(
                product(sales_on_days(tables, constants), wanted_stores(tables, constants)),
                is_store_of_sale(),
            ),
            sale_after_store(),
            sale,
        );
        projected_row_has_all_columns(
            filter(
                project(tables[4], key_dependents_and_vehicles()),
                is_wanted_household(constants),
            ),
            only_key(),
            household,
        );
        first_of_pair_has_a_key(
            sale,
            household,
            is_household_of_sale(),
            0,
            0,
            wanted_households(tables, constants),
        );
    }
}

/// Every address, from the table with this number: key and city.
fn scan_addresses(dispatcher: &DataFlowDispatcher, tables: &[Arc<ParquetTable>], table: usize) -> (addresses:
    RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        table == 0 || table == 6,
    ensures
        addresses.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            addresses,
            all_addresses(rows_of_tables(tables@), table as int),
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
    proof {
        assert(read_columns(columns@) =~= key_and_city_of_address());
        assert(pick_columns(tables[table as int].column_types(), columns@) =~= seq![
            Type::Int32,
            Type::Utf8,
        ]);
    }
    scan_rows(dispatcher, &tables[table], columns)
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
        assert(accepts_table_types(5, tables[5].column_types()));
        assert(rows_of_tables(tables@)[5] == table_rows(tables[5].rows_by_row_group()));
    }
    let columns = vec![0, 4, 9, 8];
    proof {
        assert(read_columns(columns@) =~= key_address_and_names());
        assert(pick_columns(tables[5].column_types(), columns@) =~= seq![
            Type::Int32,
            Type::Int32,
            Type::Utf8,
            Type::Utf8,
        ]);
    }
    scan_rows(dispatcher, &tables[5], columns)
}

/// Whether the address after a ticket of a customer, which has eight columns, is the current
/// address of the customer.
spec fn is_current_address() -> Seq<Expression> {
    seq![is_equal(5, Expression::Column(8))]
}

/// Whether a ticket with the current city of its customer was bought in another city.
spec fn is_bought_elsewhere() -> Seq<Expression> {
    seq![compares(1, CompareType::NotEqual, Expression::Column(7))]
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
    assert(after[1] == pair[1]);
    assert(after[7] == pair[9]);
    assert(evaluate(is_current_address()[0], pair) == evaluate(both[0], pair));
    assert(evaluate(is_bought_elsewhere()[0], after) == evaluate(both[1], pair));
    if passes_all(both, pair) {
        assert(evaluate(both[0], pair) == Value::Boolean(true));
        assert(evaluate(both[1], pair) == Value::Boolean(true));
    }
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
    let row_count = read_count_constant(constants, 9);
    let offset = read_count_constant(constants, 10);
    let key_type = vec![Type::Int32];
    assert(key_type@ =~= seq![Type::Int32]);

    // The days, stores and households that are asked for: once for the joins, and once for the
    // scan of the sales.
    let (days, stores, households) = match find_wanted_keys(dispatcher, constants, tables) {
        Ok(found) => found,
        Err(_) => {
            return fail_plan(dispatcher, "a city of the query cannot be read");
        },
    };
    let keys_of_sales = match find_wanted_keys(dispatcher, constants, tables) {
        Ok(found) => found,
        Err(_) => {
            return fail_plan(dispatcher, "a city of the query cannot be read");
        },
    };
    let ghost day_rows = wanted_days(all_tables, given);
    let ghost store_rows = wanted_stores(all_tables, given);
    let ghost household_rows = wanted_households(all_tables, given);
    let sales = scan_wanted_sales(dispatcher, tables, keys_of_sales, Ghost(given));
    let sale_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ];
    let ghost sale_rows = all_sales(all_tables);
    let ghost is_left_out = is_left_out(all_tables, given);
    assert(sale_types@ =~= types_of_sale());
    assert(sends_all_but(sales, sale_rows, is_left_out, sale_types@));

    // The sales on the days.
    let (keys, keys_of_days) = (vec![0], vec![0]);
    let (kept, kept_of_days) = (vec![1, 2, 3, 4, 5, 6, 7, 8], vec![0]);
    let on_days_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    proof {
        assert(equal_columns(keys@, 9, keys_of_days@) =~= is_day_of_sale());
        assert(joined_columns(kept@, 9, kept_of_days@) =~= sale_after_day());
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
    let ghost on_days_rows = sales_on_days(all_tables, given);
    let ghost has_no_store_or_household = has_no_store_or_household(all_tables, given);
    proof {
        assert forall|sale: Row, day: Row|
            #![trigger sale_rows.count(sale), day_rows.count(day)]
            sale_rows.count(sale) > 0 && is_left_out(sale) && day_rows.count(day) > 0 && passes_all(
                is_day_of_sale(),
                sale + day,
            ) implies has_no_store_or_household(evaluate_each(sale_after_day(), sale + day)) by {
            a_sale_left_out_on_a_day_has_no_store_or_household(all_tables, given, sale, day);
        }
        join_loses_no_other_rows(
            on_days,
            (sales, sale_rows, is_left_out, sale_types@),
            (days, day_rows, key_type@),
            is_day_of_sale(),
            sale_after_day(),
            has_no_store_or_household,
            on_days_types@,
        );
    }
    assert(sends_all_but(on_days, on_days_rows, has_no_store_or_household, on_days_types@));

    // Of these, the sales in the stores.
    let (keys, keys_of_stores) = (vec![0], vec![0]);
    let (kept, kept_of_stores) = (vec![1, 2, 3, 4, 5, 6, 7], vec![0]);
    let in_stores_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    proof {
        assert(equal_columns(keys@, 9, keys_of_stores@) =~= is_store_of_sale());
        assert(joined_columns(kept@, 9, kept_of_stores@) =~= sale_after_store());
        assert(pick_columns(on_days_types@, kept@) + pick_columns(key_type@, kept_of_stores@)
            =~= in_stores_types@);
    }
    let in_stores = join_on_equal_columns(
        on_days,
        stores,
        (&on_days_types, &key_type),
        (keys, keys_of_stores),
        (kept, kept_of_stores),
    );
    let ghost in_stores_rows = sales_in_stores(all_tables, given);
    let ghost has_no_household = has_no_household(all_tables, given);
    proof {
        assert forall|sale: Row, store: Row|
            #![trigger on_days_rows.count(sale), store_rows.count(store)]
            on_days_rows.count(sale) > 0 && has_no_store_or_household(sale) && store_rows.count(store)
                > 0 && passes_all(is_store_of_sale(), sale + store) implies has_no_household(
            evaluate_each(sale_after_store(), sale + store),
        ) by {
            a_sale_in_a_store_has_no_household(all_tables, given, sale, store);
        }
        join_loses_no_other_rows(
            in_stores,
            (on_days, on_days_rows, has_no_store_or_household, on_days_types@),
            (stores, store_rows, key_type@),
            is_store_of_sale(),
            sale_after_store(),
            has_no_household,
            in_stores_types@,
        );
    }
    assert(sends_all_but(in_stores, in_stores_rows, has_no_household, in_stores_types@));

    // Of these, the sales to the households.
    let (keys, keys_of_households) = (vec![0], vec![0]);
    let (kept, kept_of_households) = (vec![1, 2, 3, 4, 5, 6], vec![0]);
    let wanted_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    proof {
        assert(equal_columns(keys@, 8, keys_of_households@) =~= is_household_of_sale());
        assert(joined_columns(kept@, 8, kept_of_households@) =~= sale_after_household());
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
    proof {
        assert forall|sale: Row, household: Row|
            #![trigger in_stores_rows.count(sale), household_rows.count(household)]
            in_stores_rows.count(sale) > 0 && has_no_household(sale) && household_rows.count(household)
                > 0 implies !passes_all(is_household_of_sale(), sale + household) by {
            a_sale_with_no_household_is_not_joined(all_tables, given, sale, household);
        }
        join_misses_no_row(
            wanted,
            (in_stores, in_stores_rows, has_no_household, in_stores_types@),
            (households, household_rows, key_type@),
            is_household_of_sale(),
            sale_after_household(),
            wanted_types@,
        );
    }
    assert(sends_exactly(wanted, wanted_sales(all_tables, given), wanted_types@));

    // The city of each sale, from its address. The plan has the addresses first: they are the
    // side that is kept in memory.
    let addresses = scan_addresses(dispatcher, tables, 0);
    let address_types = vec![Type::Int32, Type::Utf8];
    assert(address_types@ =~= seq![Type::Int32, Type::Utf8]);
    let (keys, keys_of_sales) = (vec![0], vec![0]);
    let (kept, kept_of_sales) = (vec![1], vec![0, 1, 2, 3, 4, 5]);
    let with_city_types = vec![
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ];
    proof {
        assert(equal_columns(keys@, 2, keys_of_sales@) =~= is_address_of_sale());
        assert(joined_columns(kept@, 2, kept_of_sales@) =~= city_and_sale());
        assert(pick_columns(address_types@, kept@) + pick_columns(wanted_types@, kept_of_sales@)
            =~= with_city_types@);
    }
    let with_city = join_keeping_first(
        addresses,
        wanted,
        (&address_types, &wanted_types),
        (keys, keys_of_sales),
        (kept, kept_of_sales),
    );
    assert(sends_exactly(with_city, sales_with_city(all_tables, given), with_city_types@));

    // The sums of the amounts of each ticket.
    let keys = vec![2, 3, 1, 0];
    let sums = vec![GroupFunction::Sum(4), GroupFunction::Sum(5), GroupFunction::Sum(6)];
    let ticket_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    proof {
        assert(read_columns(keys@) =~= ticket_customer_address_and_city());
        assert(group_functions(sums@, with_city_types@) =~= sums_of_amounts());
        assert(group_types(with_city_types@, keys@, sums@) =~= ticket_types@);
    }
    let summed = group_rows(with_city, keys, sums, &with_city_types);
    assert(sends_exactly(summed, tickets(all_tables, given), ticket_types@));

    // The customers of the tickets. The plan has the tickets first: they are the side that is
    // kept in memory.
    let customers = scan_customers(dispatcher, tables);
    let customer_types = vec![Type::Int32, Type::Int32, Type::Utf8, Type::Utf8];
    assert(customer_types@ =~= seq![Type::Int32, Type::Int32, Type::Utf8, Type::Utf8]);
    let (keys, keys_of_customers) = (vec![1], vec![0]);
    let (kept, kept_of_customers) = (vec![0, 3, 4, 5, 6], vec![1, 2, 3]);
    let of_customers_types = vec![
        Type::Int32,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
    ];
    proof {
        assert(equal_columns(keys@, 7, keys_of_customers@) =~= is_customer_of_ticket());
        assert(joined_columns(kept@, 7, kept_of_customers@) =~= ticket_and_customer());
        assert(pick_columns(ticket_types@, kept@) + pick_columns(
            customer_types@,
            kept_of_customers@,
        ) =~= of_customers_types@);
    }
    let of_customers = join_keeping_first(
        summed,
        customers,
        (&ticket_types, &customer_types),
        (keys, keys_of_customers),
        (kept, kept_of_customers),
    );
    let ghost of_customers_rows = tickets_of_customers(all_tables, given);
    assert(sends_exactly(of_customers, of_customers_rows, of_customers_types@));

    // The current city of each customer, and of these the tickets that were bought in another
    // city: the join on the address first, and then the two cities of the rows that it keeps.
    let current_addresses = scan_addresses(dispatcher, tables, 6);
    let (keys, keys_of_addresses) = (vec![5], vec![0]);
    let (kept, kept_of_addresses) = (vec![0, 1, 2, 3, 4, 6, 7], vec![1]);
    let away_types = vec![
        Type::Int32,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
    ];
    proof {
        assert(equal_columns(keys@, 8, keys_of_addresses@) =~= is_current_address());
        assert(joined_columns(kept@, 8, kept_of_addresses@) =~= ticket_and_current_city());
        assert(pick_columns(of_customers_types@, kept@) + pick_columns(
            address_types@,
            kept_of_addresses@,
        ) =~= away_types@);
    }
    let with_current_city = join_on_equal_columns(
        of_customers,
        current_addresses,
        (&of_customers_types, &address_types),
        (keys, keys_of_addresses),
        (kept, kept_of_addresses),
    );
    let conditions = vec![compare(column(1), CompareType::NotEqual, column(7))];
    assert(expression_views(conditions@) =~= is_bought_elsewhere());
    let away = keep_rows(with_current_city, conditions, &away_types);
    let ghost away_rows = tickets_away_from_home(all_tables, given);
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
            product(of_customers_rows, all_addresses(all_tables, 6)),
            is_current_address(),
            ticket_and_current_city(),
            is_bought_elsewhere(),
            is_current_address_elsewhere(),
        );
    }
    assert(sends_exactly(away, away_rows, away_types@));

    // The columns of the answer, and the first rows in their order.
    let columns = vec![5, 6, 7, 1, 0, 2, 4, 3];
    let ghost shopper_types = seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    proof {
        assert(read_columns(columns@) =~= names_cities_ticket_and_sums());
        assert(pick_columns(away_types@, columns@) =~= shopper_types);
    }
    let found = pick_columns_of(away, columns, Ghost(away_types@));
    let ghost shopper_rows = shoppers(all_tables, given);
    assert(sends_exactly(found, shopper_rows, shopper_types));
    let order = vec![OrderBy::new(0, false, true), OrderBy::new(4, false, true)];
    assert(sort_keys(order@) =~= by_name_and_ticket());
    let sorted = sort_and_limit_rows(found, order, row_count, offset, Ghost(shopper_types));
    let ghost answers = limit(sort(shopper_rows, by_name_and_ticket()), given[9], given[10]);
    assert(sends_in_order(sorted, answers, shopper_types));
    return_in_order(sorted, Ghost(answers), Ghost(shopper_types))
}

} // verus!
