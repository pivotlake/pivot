//! The chain that runs in place of the plan: every step of the plan, one after the other.
//!
//! The days, stores and households that are asked for are found first, each from its own small
//! table, and each of them twice: once for its join, and once for `scan_wanted_sales`, which in
//! place of the plan's scan of all sales only sends the sales that have the key of a day, a
//! store and a household. That is all that the three joins keep. The rest of the plan joins the
//! sales with the three, counts the sales of each ticket and adds the names of the customers.

mod kit_bound;
mod kit_conditions;
mod kit_distinct_keys;
mod kit_dropped_joins;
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
mod scanned_sales;

use self::kit_distinct_keys::{has_each_key_once, scanned_numbers_are_numbers};
use self::kit_expression::{
    ExecExpression, and, arithmetic, case, cast, column, compare, constant, expression_views, or,
    read_constant,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, group_functions, group_rows, group_types};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_order::{sort_keys, sort_rows};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::{ExecNumberType, int32_numbers};
use self::kit_scan::scan_rows;
use self::kit_value::{ExecValue, read_int32_constant, read_int64_constant};
use self::page_select_for_plan::select_rows_with_distinct_keys;
use self::plan_parts::{
    all_customers, all_sales, by_count_and_name, count_before_customer, count_of_sales,
    has_wanted_count, is_customer_of_ticket, is_in_county, is_wanted_day, is_wanted_household,
    key_and_county, key_and_names, key_day_and_year, key_potential_and_counts, keys_of_sale,
    names_and_ticket, names_ticket_and_count, only_key, shoppers, shoppers_in_order,
    ticket_and_customer, wanted_days, wanted_households, wanted_sales, wanted_stores,
    wanted_tickets,
};
use self::scanned_sales::{
    columns_of_wanted_sale, is_read_sale, keys_of_scan, sales_with_keys, sales_with_keys_are_wanted,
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
use sql_semantics::query::{is_an_answer, rows_of_tables, rows_of_workers, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::expression::CompareType;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{project, read_columns};
use sql_semantics::sql::order::{project_in_order, sort};
use sql_semantics::sql::value::{Row, Rows};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// The plan is the shoppers in their order.
proof fn plan_is_shoppers_in_order(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == shoppers_in_order(tables, constants),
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
    let first_year = read_int32_constant(constants, 0);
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
    let days_of_month = vec![
        compare(column(1), CompareType::GreaterEqual, constant(read_int32_constant(constants, 9))),
        compare(column(1), CompareType::LessEqual, constant(read_int32_constant(constants, 10))),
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

/// The keys of the stores in the counties that are asked for, from the table of stores.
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
    let columns = vec![0, 23];
    let types = vec![Type::Int32, Type::Utf8];
    proof {
        assert(read_columns(columns@) =~= key_and_county());
        assert(pick_columns(tables[3].column_types(), columns@) =~= types@);
    }
    let all_stores = scan_rows(dispatcher, &tables[3], columns);
    let counties = vec![
        compare(column(1), CompareType::Equal, read_constant(constants, 3, &Type::Utf8)?),
        compare(column(1), CompareType::Equal, read_constant(constants, 4, &Type::Utf8)?),
        compare(column(1), CompareType::Equal, read_constant(constants, 5, &Type::Utf8)?),
        compare(column(1), CompareType::Equal, read_constant(constants, 6, &Type::Utf8)?),
    ];
    assert(expression_views(counties@) =~= is_in_county(given)[0]->Or_0);
    let conditions = vec![or(counties)];
    assert(expression_views(conditions@) =~= is_in_county(given));
    let kept_stores = keep_rows(all_stores, conditions, &types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_key());
        assert(pick_columns(types@, columns@) =~= seq![Type::Int32]);
    }
    Ok(pick_columns_of(kept_stores, columns, Ghost(types@)))
}

/// The dependents of a household for each of its vehicles, as the plan calculates them.
fn divide_dependents_by_vehicles(constants: &RecordBatch) -> (result: Result<
    ExecExpression,
    UnaryError,
>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
    ensures
        result matches Ok(quotient) ==> quotient@ == plan_parts::dependents_for_each_vehicle(
            constants.rows()[0],
        ),
{
    let ghost given = constants.rows()[0];
    let has_vehicles = vec![
        compare(column(2), CompareType::Greater, constant(read_int32_constant(constants, 12))),
    ];
    let dependents = arithmetic(
        cast(column(3), ExecNumberType::Decimal { precision: 14, scale: 0 }),
        ArithmeticOperator::Multiply,
        read_constant(constants, 13, &Type::Decimal { precision: 14, scale: 3 })?,
        ExecNumberType::Decimal { precision: 14, scale: 3 },
    );
    let quotients = vec![
        arithmetic(
            cast(dependents, ExecNumberType::Double),
            ArithmeticOperator::Divide,
            cast(column(2), ExecNumberType::Double),
            ExecNumberType::Double,
        ),
    ];
    proof {
        let parts = plan_parts::dependents_for_each_vehicle(given);
        assert(expression_views(has_vehicles@) =~= parts->Case_conditions);
        assert(expression_views(quotients@) =~= parts->Case_results);
    }
    Ok(case(has_vehicles, quotients, constant(ExecValue::Null)))
}

/// The keys of the households that are asked for, from the table of households.
fn find_wanted_households(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        result matches Ok(households) ==> {
            &&& households.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                households,
                wanted_households(rows_of_tables(tables@), constants.rows()[0]),
                seq![Type::Int32],
            )
        },
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(rows_of_tables(tables@)[4] == table_rows(tables[4].rows_by_row_group()));
    }
    let columns = vec![0, 2, 4, 3];
    let types = vec![Type::Int32, Type::Utf8, Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_potential_and_counts());
        assert(pick_columns(tables[4].column_types(), columns@) =~= types@);
    }
    let all_households = scan_rows(dispatcher, &tables[4], columns);
    let potentials = vec![
        compare(column(1), CompareType::Equal, read_constant(constants, 1, &Type::Utf8)?),
        compare(column(1), CompareType::Equal, read_constant(constants, 2, &Type::Utf8)?),
    ];
    assert(expression_views(potentials@) =~= is_wanted_household(given)[2]->Or_0);
    let conditions = vec![
        compare(column(2), CompareType::Greater, constant(read_int32_constant(constants, 11))),
        compare(
            divide_dependents_by_vehicles(constants)?,
            CompareType::Greater,
            read_constant(constants, 14, &Type::Float64)?,
        ),
        or(potentials),
    ];
    assert(expression_views(conditions@) =~= is_wanted_household(given));
    let kept_households = keep_rows(all_households, conditions, &types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_key());
        assert(pick_columns(types@, columns@) =~= seq![Type::Int32]);
    }
    Ok(pick_columns_of(kept_households, columns, Ghost(types@)))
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
    let households = find_wanted_households(dispatcher, constants, tables)?;
    Ok((days, stores, households))
}

/// The sales that have the key of one of the days, one of the stores and one of the households:
/// day, store, household, ticket and customer. The days come first: the sales are stored by
/// their day, so the row groups without a day that is asked for are left out as a whole.
/// The scan fails the query if two days, two stores or two households have the same key, so
/// once it has finished each of them is there once.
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
        sends_exactly(sales, sales_with_keys(rows_of_tables(tables@), given), seq![Type::Int32, Type::Int32, Type::Int32, Type::Int32, Type::Int32]),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            sales.can_send(sent, true) ==> {
                &&& has_each_key_once(wanted_days(rows_of_tables(tables@), given), 0)
                &&& has_each_key_once(wanted_stores(rows_of_tables(tables@), given), 0)
                &&& has_each_key_once(wanted_households(rows_of_tables(tables@), given), 0)
            },
{
    let ghost all_tables = rows_of_tables(tables@);
    proof {
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
    }
    let columns = vec![0, 7, 5, 9, 3];
    let types = vec![Type::Int32, Type::Int32, Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= keys_of_sale());
        assert(pick_columns(tables[1].column_types(), columns@) =~= types@);
        assert(types@ =~= seq![Type::Int32, Type::Int32, Type::Int32, Type::Int32, Type::Int32]);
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
    let distinct_keys = vec![true, true, true];
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize, 0usize, 0usize]);
        assert(filter_columns@ =~= seq![0usize, 1usize, 2usize]);
        assert(key_rows =~= keys_of_scan(all_tables, given));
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
            &&& has_each_key_once(wanted_stores(all_tables, given), 0)
            &&& has_each_key_once(wanted_households(all_tables, given), 0)
        } by {
            assert(has_each_key_once(key_rows[0], 0));
            assert(has_each_key_once(key_rows[1], 0));
            assert(has_each_key_once(key_rows[2], 0));
        }
    }
    sales
}

/// The types of the columns of a sale that the plan asks for.
spec fn types_of_wanted_sale() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32]
}

/// The sales that the plan asks for. The plan joins the sales with the days, the stores and the
/// households, and keeps nothing of them but their keys. The scan has left out every other sale
/// and has seen each key once, so the sales that it sends are those of the plan: only their
/// columns are picked.
fn find_wanted_sales(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    (days, stores, households): (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    Ghost(given): Ghost<Row>,
) -> (wanted: RecordBatchOperatorSpec)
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
        wanted.worker_count() == worker_count(*dispatcher),
        sends_exactly(wanted, wanted_sales(rows_of_tables(tables@), given), types_of_wanted_sale()),
{
    let ghost all_tables = rows_of_tables(tables@);
    let sales = scan_wanted_sales(dispatcher, tables, (days, stores, households), Ghost(given));
    let sale_types = vec![Type::Int32, Type::Int32, Type::Int32, Type::Int32, Type::Int32];
    assert(sends_exactly(sales, sales_with_keys(all_tables, given), sale_types@));
    let columns = vec![3, 4, 2];
    proof {
        assert(columns@ =~= columns_of_wanted_sale());
        assert(pick_columns(sale_types@, columns@) =~= types_of_wanted_sale());
    }
    let wanted = pick_columns_of(sales, columns, Ghost(sale_types@));
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            wanted.can_send(sent, true) implies rows_of_workers(sent) == wanted_sales(
            all_tables,
            given,
        ) by {
            let taken = choose|taken: Seq<Seq<RecordBatch>>| #[trigger]
                sales.can_send(taken, true) && rows_of_workers(sent) == project(
                    rows_of_workers(taken),
                    read_columns(columns_of_wanted_sale()),
                );
            assert(rows_of_workers(taken) == sales_with_keys(all_tables, given));
            assert forall|sale: Row| #[trigger] all_sales(all_tables).count(sale) > 0 implies
                is_read_sale(sale) by {
                assert(accepts_table_types(1, tables[1].column_types()));
                assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
                let read = seq![0usize, 7usize, 5usize, 9usize, 3usize];
                assert(read_columns(read) =~= keys_of_sale());
                scanned_numbers_are_numbers(&*tables[1], read, sale);
                assert(read[0] == 0 && read[1] == 7 && read[2] == 5);
            }
            sales_with_keys_are_wanted(all_tables, given);
        }
    }
    wanted
}

/// Every customer: key, last name, first name, salutation and preferred flag.
fn scan_customers(dispatcher: &DataFlowDispatcher, tables: &[Arc<ParquetTable>]) -> (customers:
    RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
    ensures
        customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            customers,
            all_customers(rows_of_tables(tables@)),
            seq![Type::Int32, Type::Utf8, Type::Utf8, Type::Utf8, Type::Utf8],
        ),
{
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(rows_of_tables(tables@)[0] == table_rows(tables[0].rows_by_row_group()));
    }
    let columns = vec![0, 9, 8, 7, 10];
    proof {
        assert(read_columns(columns@) =~= key_and_names());
        assert(pick_columns(tables[0].column_types(), columns@) =~= seq![
            Type::Int32,
            Type::Utf8,
            Type::Utf8,
            Type::Utf8,
            Type::Utf8,
        ]);
    }
    scan_rows(dispatcher, &tables[0], columns)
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
        plan_is_shoppers_in_order(all_tables, given, functions@);
    }
    // The sales that the plan asks for, from a scan that is given the days, stores and households
    // that are asked for.
    let keys_of_sales = match find_wanted_keys(dispatcher, constants, tables) {
        Ok(found) => found,
        Err(_) => {
            return fail_plan(dispatcher, "a constant of the query cannot be read");
        },
    };
    let wanted = find_wanted_sales(dispatcher, tables, keys_of_sales, Ghost(given));
    let wanted_types = vec![Type::Int32, Type::Int32, Type::Int32];
    assert(wanted_types@ =~= types_of_wanted_sale());
    assert(sends_exactly(wanted, wanted_sales(all_tables, given), wanted_types@));
    let ghost wanted_rows = wanted_sales(all_tables, given);

    // The count of the sales of each ticket, and the tickets with a count that is asked for.
    let keys = vec![0, 1];
    let counts = vec![GroupFunction::CountStar];
    let ticket_types = vec![Type::Int32, Type::Int32, Type::Int64];
    proof {
        assert(read_columns(keys@) =~= ticket_and_customer());
        assert(group_functions(counts@, wanted_types@) =~= count_of_sales());
        assert(group_types(wanted_types@, keys@, counts@) =~= ticket_types@);
    }
    let tickets = group_rows(wanted, keys, counts, &wanted_types);
    let ghost ticket_rows = aggregate(wanted_rows, ticket_and_customer(), count_of_sales());
    assert(sends_exactly(tickets, ticket_rows, ticket_types@));
    let wanted_counts = vec![
        compare(column(2), CompareType::GreaterEqual, constant(read_int64_constant(constants, 15))),
        compare(column(2), CompareType::LessEqual, constant(read_int64_constant(constants, 16))),
    ];
    assert(expression_views(wanted_counts@) =~= has_wanted_count(given)[0]->And_0);
    let conditions = vec![and(wanted_counts)];
    assert(expression_views(conditions@) =~= has_wanted_count(given));
    let kept_tickets = keep_rows(tickets, conditions, &ticket_types);
    assert(sends_exactly(kept_tickets, wanted_tickets(all_tables, given), ticket_types@));

    // The customers of these tickets. The tickets are the side that is kept in memory.
    let customers = scan_customers(dispatcher, tables);
    let customer_types = vec![Type::Int32, Type::Utf8, Type::Utf8, Type::Utf8, Type::Utf8];
    let (keys, keys_of_tickets) = (vec![0], vec![1]);
    let (kept, kept_of_tickets) = (vec![1, 2, 3, 4], vec![0, 1, 2]);
    let ghost named_types = seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int64,
    ];
    proof {
        assert(equal_columns(keys@, 5, keys_of_tickets@) =~= is_customer_of_ticket());
        assert(joined_columns(kept@, 5, kept_of_tickets@) =~= names_and_ticket());
        assert(pick_columns(customer_types@, kept@) + pick_columns(
            ticket_types@,
            kept_of_tickets@,
        ) =~= named_types);
    }
    let named = join_on_equal_columns(
        customers,
        kept_tickets,
        (&customer_types, &ticket_types),
        (keys, keys_of_tickets),
        (kept, kept_of_tickets),
    );
    let columns = vec![0, 1, 2, 3, 4, 6, 5];
    let ghost shopper_types = seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int64,
        Type::Int32,
    ];
    proof {
        assert(read_columns(columns@) =~= count_before_customer());
        assert(pick_columns(named_types, columns@) =~= shopper_types);
    }
    let found = pick_columns_of(named, columns, Ghost(named_types));
    let ghost shopper_rows = shoppers(all_tables, given);
    assert(sends_exactly(found, shopper_rows, shopper_types));

    // In their order, without the customer.
    let order = vec![
        OrderBy::new(5, true, false),
        OrderBy::new(0, false, false),
        OrderBy::new(4, false, false),
        OrderBy::new(6, false, false),
    ];
    assert(sort_keys(order@) =~= by_count_and_name());
    let sorted = sort_rows(found, order, Ghost(shopper_types));
    assert(sends_in_order(sorted, sort(shopper_rows, by_count_and_name()), shopper_types));
    let columns = vec![0, 1, 2, 3, 4, 5];
    let ghost answer_types = seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int64,
    ];
    proof {
        assert(read_columns(columns@) =~= names_ticket_and_count());
        assert(pick_columns(shopper_types, columns@) =~= answer_types);
    }
    let in_order = pick_columns_of(sorted, columns, Ghost(shopper_types));
    let ghost answers = shoppers_in_order(all_tables, given);
    assert(sends_in_order(in_order, answers, answer_types));
    return_in_order(in_order, Ghost(answers), Ghost(answer_types))
}

} // verus!
