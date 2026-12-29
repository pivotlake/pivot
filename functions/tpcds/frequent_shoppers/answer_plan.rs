//! The chain that runs in place of the plan: every step of the plan, one after the other.
//!
//! The days, stores and households that are asked for are found first, each from its own small
//! table, and each of them twice: once for its join, and once for `scan_wanted_sales`, which in
//! place of the plan's scan of all sales only sends the sales that have the key of a day, a
//! store and a household. That is all that the three joins keep. The rest of the plan joins the
//! sales with the three, counts the sales of each ticket and adds the names of the customers.

mod kit_bound;
mod kit_conditions;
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
    ExecExpression, and, arithmetic, case, cast, column, compare, constant, expression_views, or,
    read_constant,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, group_functions, group_rows, group_types};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_joined_keys::{first_of_pair_has_a_key, projected_row_has_all_columns};
use self::kit_lost_rows::{join_loses_no_other_rows, join_misses_no_row, sends_all_but};
use self::kit_order::{sort_keys, sort_rows};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::{ExecNumberType, int32_numbers};
use self::kit_scan::scan_rows;
use self::kit_value::{ExecValue, read_int32_constant, read_int64_constant};
use self::page_key_chains::is_equal_to_a_key;
use self::page_select_for_plan::{has_key_of_no_row, select_rows_with_keys};
use self::plan_parts::{
    all_customers, all_sales, by_count_and_name, count_before_customer, count_of_sales,
    has_wanted_count, is_customer_of_ticket, is_day_of_sale, is_household_of_sale, is_in_county,
    is_store_of_sale, is_wanted_day, is_wanted_household, key_and_county, key_and_names,
    key_day_and_year, key_potential_and_counts, keys_of_sale, names_and_ticket,
    names_ticket_and_count, only_key, sale_after_day, sale_after_household, sale_after_store,
    sales_in_stores, sales_on_days, shoppers, shoppers_in_order, ticket_and_customer, wanted_days,
    wanted_households, wanted_sales, wanted_stores, wanted_tickets,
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
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::expression::CompareType;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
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
/// day, store, household, ticket and customer. The days come first: the sales are stored by
/// their day, so the row groups without a day that is asked for are left out as a whole.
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
            seq![Type::Int32, Type::Int32, Type::Int32, Type::Int32, Type::Int32],
        ),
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
    projected_row_has_all_columns(tables[1], keys_of_sale(), sale);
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
        filter(project(tables[3], key_and_county()), is_in_county(constants)),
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
                project(tables[4], key_potential_and_counts()),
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
    let key_type = vec![Type::Int32];
    assert(key_type@ =~= seq![Type::Int32]);

    // The days, stores and households that are asked for: once for the joins, and once for the
    // scan of the sales.
    let (days, stores, households) = match find_wanted_keys(dispatcher, constants, tables) {
        Ok(found) => found,
        Err(_) => {
            return fail_plan(dispatcher, "a constant of the query cannot be read");
        },
    };
    let keys_of_sales = match find_wanted_keys(dispatcher, constants, tables) {
        Ok(found) => found,
        Err(_) => {
            return fail_plan(dispatcher, "a constant of the query cannot be read");
        },
    };
    let ghost day_rows = wanted_days(all_tables, given);
    let ghost store_rows = wanted_stores(all_tables, given);
    let ghost household_rows = wanted_households(all_tables, given);
    let sales = scan_wanted_sales(dispatcher, tables, keys_of_sales, Ghost(given));
    let sale_types = vec![Type::Int32, Type::Int32, Type::Int32, Type::Int32, Type::Int32];
    let ghost sale_rows = all_sales(all_tables);
    let ghost is_left_out = is_left_out(all_tables, given);
    assert(sends_all_but(sales, sale_rows, is_left_out, sale_types@));

    // The sales on the days.
    let (keys, keys_of_days) = (vec![0], vec![0]);
    let (kept, kept_of_days) = (vec![1, 2, 3, 4], vec![0]);
    let on_days_types = vec![Type::Int32, Type::Int32, Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(equal_columns(keys@, 5, keys_of_days@) =~= is_day_of_sale());
        assert(joined_columns(kept@, 5, kept_of_days@) =~= sale_after_day());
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
    let (kept, kept_of_stores) = (vec![1, 2, 3], vec![0]);
    let in_stores_types = vec![Type::Int32, Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(equal_columns(keys@, 5, keys_of_stores@) =~= is_store_of_sale());
        assert(joined_columns(kept@, 5, kept_of_stores@) =~= sale_after_store());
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
    let (kept, kept_of_households) = (vec![1, 2], vec![0]);
    let wanted_types = vec![Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(equal_columns(keys@, 4, keys_of_households@) =~= is_household_of_sale());
        assert(joined_columns(kept@, 4, kept_of_households@) =~= sale_after_household());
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
    let ghost wanted_rows = wanted_sales(all_tables, given);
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
    assert(sends_exactly(wanted, wanted_rows, wanted_types@));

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
