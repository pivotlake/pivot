//! The chain that runs in place of the plan. The scan of the returns only sends the returns on a
//! day of the year, and the scan of the customers only those who live at an address in the state.
//!
//! The plan adds up all returns of the year for each customer and state, although it needs these
//! sums for two things only: the sums of the customers in the state, and the average of each
//! state. Here two operators of this function do both at once. The first (`split_returns`) looks
//! up the state of each return and sends it to the worker of its customer. The second
//! (`sum_returns`) adds up what comes, and sends the sums of the customers in the state and, for
//! each state, the total and the number of its sums. All steps after that are pivot's own.

mod address_states;
mod address_table;
mod averaged_totals;
mod chain_lists;
mod customer_lists;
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
mod range_sums;
mod return_sums;
mod returned_rows;
mod split_returns;
mod state_parts;
mod state_totals;
mod sum_batches;
mod sum_columns;
mod sum_returns;
mod sums_of_workers;
mod worker_sums;

use self::averaged_totals::{
    are_states, is_state, is_state_after, totals_of_states_are_those_of_the_sums,
};
use self::kit_compute::compute_rows;
use self::kit_distinct_keys::{
    has_each_key_once, join_with_distinct_keys_reads_the_rows, rows_with_a_key,
    scanned_numbers_are_numbers,
};
use self::kit_expression::{
    ExecExpression, arithmetic, cast, column, compare, constant, expression_views, is_null, not,
    read_constant,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, distinct_rows, group_functions, group_rows, group_types};
use self::kit_group_columns::distinct_is_an_aggregate;
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_kinds::left_join_on_equal_columns;
use self::kit_join_sides::join_keeping_first;
use self::kit_joined_keys::{
    has_equal_columns, first_of_pair_has_a_key, projected_row_has_all_columns, second_of_pair_has_a_key,
};
use self::kit_lost_rows::{
    has_all_but, join_misses_no_row, join_with_lost_misses_no_row, sends_all_but,
};
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::ExecNumberType;
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_value::{read_count_constant, read_int32_constant};
use self::page_key_chains::is_equal_to_a_key;
use self::page_select_for_plan::{
    has_key_of_no_row, rows_with_keys, select_rows_with_distinct_keys, select_rows_with_keys,
};
use self::plan_parts::{
    addresses_in_state, all_customers, all_returns, answers_of_parts, averaged_states,
    by_all_columns, columns_of_customer, columns_of_return, customer_and_address,
    customer_state_and_sum, customer_sum_and_most, customers_above_most, customers_in_state,
    days_of_year, first_thirteen, first_three, is_address_of_customer, is_customer_of_sum,
    is_day_of_return, is_in_state, is_in_year, is_more_than_most, is_state_of_most, key_and_state,
    key_and_year, most_and_state, most_of_averaged_states, most_of_states, only_first,
    only_state_of_sum, return_after_day, returns_of_year, returns_with_states, state_and_average,
    states_of_addresses, states_with_sums, sum_and_count, sums_of_customers, sums_of_year,
    sums_to_average,
};
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use self::return_sums::{rows_of_first, send_return_sums};
use self::split_returns::return_types;
use self::state_totals::{stand_for, total_and_counts};
use self::state_parts::address_types;
use self::sum_batches::sent_types;
use self::sum_columns::{
    a_sum_left_out_is_of_no_customer, addresses_have_keys, are_customer_rows, are_sum_rows, averaged_states_are_states,
    customers_have_keys, is_sum_left_out, only_key_of_customer, sums_have_customers_and_states,
    sums_of_year_are_sums, totals_have_states, wanted_sums_are_all_but_those_left_out,
};
use self::sums_of_workers::{
    has_a_count, has_no_count, kept_of, last_three, parts_of, workers_send_both,
};
use self::worker_sums::state_and_sum;
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec, UnaryError};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, worker_count};
use sql_semantics::pipeline::column_value::is_null_or;
use sql_semantics::query::{is_an_answer, rows_of_tables, rows_of_workers, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::{left_join, product};
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{distinct, evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::order::{limit, project_in_order, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The plan is made of its parts.
proof fn plan_is_its_parts(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == answers_of_parts(tables, constants),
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

/// The types of a return as the scan sends it: its day, address and customer, and its amount.
spec fn types_of_returns() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }]
}

/// The types of a customer as the scan sends it: the keys of the address and of the customer,
/// and the twelve columns that the query returns.
spec fn types_of_customers() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
    ]
}

/// The types of a customer in the state: the key, the twelve columns that the query returns,
/// and the key of the address.
spec fn types_of_customers_in_state() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
    ]
}

/// The types of the twelve columns that the query returns.
spec fn types_of_named_customers() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
    ]
}

/// The types of a sum of a customer: the twelve columns of the customer, the state and the sum.
spec fn types_of_customer_sums() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
    ]
}

/// The types of a sum of a customer without its state, and the most of that state.
spec fn types_of_compared_sums() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Float64,
    ]
}

/// The types of a sum of a customer without its state.
spec fn types_of_sums_above() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
    ]
}

/// The types of the answer.
spec fn types_of_answer() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
    ]
}

/// The types of a customer in the state.
fn create_types_of_customers_in_state() -> (types: Vec<Type>)
    ensures
        types@ == types_of_customers_in_state(),
{
    let types = vec![
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
    ];
    assert(types@ =~= types_of_customers_in_state());
    types
}

/// The types of a sum of a customer.
fn create_types_of_customer_sums() -> (types: Vec<Type>)
    ensures
        types@ == types_of_customer_sums(),
{
    let types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
    ];
    assert(types@ =~= types_of_customer_sums());
    types
}

/// The types of a sum of a customer with the most of its state.
fn create_types_of_compared_sums() -> (types: Vec<Type>)
    ensures
        types@ == types_of_compared_sums(),
{
    let types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Float64,
    ];
    assert(types@ =~= types_of_compared_sums());
    types
}

/// The types of a sum of a customer that is above the most.
fn create_types_of_sums_above() -> (types: Vec<Type>)
    ensures
        types@ == types_of_sums_above(),
{
    let types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
    ];
    assert(types@ =~= types_of_sums_above());
    types
}

/// The types of the answer.
fn create_types_of_answer() -> (types: Vec<Type>)
    ensures
        types@ == types_of_answer(),
{
    let types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
    ];
    assert(types@ =~= types_of_answer());
    types
}

/// The keys of the days of the year, from the table of days.
fn find_days_of_year(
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
            days_of_year(rows_of_tables(tables@), constants.rows()[0]),
            seq![Type::Int32],
        ),
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(rows_of_tables(tables@)[2] == table_rows(tables[2].rows_by_row_group()));
    }
    let columns = vec![0, 6];
    let types = vec![Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_and_year());
        assert(pick_columns(tables[2].column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, &tables[2], columns);
    let conditions = vec![
        compare(column(1), CompareType::Equal, constant(read_int32_constant(constants, 0))),
    ];
    assert(expression_views(conditions@) =~= is_in_year(given));
    let kept_days = keep_rows(all_days, conditions, &types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_first());
        assert(pick_columns(types@, columns@) =~= seq![Type::Int32]);
    }
    pick_columns_of(kept_days, columns, Ghost(types@))
}

/// The keys of the addresses in the state that is asked for, from the table of addresses.
fn find_addresses_in_state(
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
                addresses_in_state(rows_of_tables(tables@), constants.rows()[0]),
                seq![Type::Int32],
            )
        },
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(rows_of_tables(tables@)[4] == table_rows(tables[4].rows_by_row_group()));
    }
    let columns = vec![0, 8];
    let types = vec![Type::Int32, Type::Utf8];
    proof {
        assert(read_columns(columns@) =~= key_and_state());
        assert(pick_columns(tables[4].column_types(), columns@) =~= types@);
    }
    let all_addresses = scan_rows(dispatcher, &tables[4], columns);
    let conditions = vec![
        compare(column(1), CompareType::Equal, read_constant(constants, 1, &Type::Utf8)?),
    ];
    assert(expression_views(conditions@) =~= is_in_state(given));
    let in_state = keep_rows(all_addresses, conditions, &types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_first());
        assert(pick_columns(types@, columns@) =~= seq![Type::Int32]);
    }
    Ok(pick_columns_of(in_state, columns, Ghost(types@)))
}

/// The address, the customer and the amount of a return, and its own day.
spec fn return_and_its_day() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(0),
    ]
}

/// If each day is there once, the plan's join of the returns with the days has the returns on
/// one of them, each once.
proof fn returns_with_a_day_are_joined(all_rows: Rows, days: Rows)
    requires
        has_each_key_once(days, 0),
        forall|row: Row| #[trigger]
            all_rows.count(row) > 0 ==> row.len() == 4 && is_null_or::<i32>(row, 0),
    ensures
        project(filter(product(all_rows, days), is_day_of_return()), return_after_day())
            == project(rows_with_a_key(all_rows, 0, days, 0), return_and_its_day()),
{
    assert(is_day_of_return() =~= seq![has_equal_columns(0, 4, 0)]);
    assert forall|row: Row, day: Row|
        #![trigger all_rows.count(row), days.count(day)]
        all_rows.count(row) > 0 && days.count(day) > 0 && day[0] == row[0] implies evaluate_each(
        return_after_day(),
        row + day,
    ) == evaluate_each(return_and_its_day(), row) by {
        assert(is_null_or::<i32>(day, 0));
        assert(evaluate_each(return_after_day(), row + day) =~= evaluate_each(
            return_and_its_day(),
            row,
        ));
    }
    join_with_distinct_keys_reads_the_rows(
        all_rows,
        days,
        (0, 0),
        4,
        is_day_of_return(),
        return_after_day(),
        return_and_its_day(),
    );
}

/// The returns on a day of the year. The returns are stored by their day, so the row groups
/// without a day of the year are left out as a whole. The scan also checks that each day is
/// there once, so the plan's join with the days would change nothing.
fn find_returns_of_year(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    days: RecordBatchOperatorSpec,
    Ghost(given): Ghost<Row>,
) -> (returned: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(days, days_of_year(rows_of_tables(tables@), given), seq![Type::Int32]),
    ensures
        returned.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            returned,
            returns_of_year(rows_of_tables(tables@), given),
            return_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    proof {
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
    }
    let columns = vec![0, 10, 7, 15];
    let types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
    ];
    proof {
        assert(read_columns(columns@) =~= columns_of_return());
        assert(pick_columns(tables[1].column_types(), columns@) =~= types@);
        assert(types@ =~= types_of_returns());
    }
    let ghost key_rows = seq![days_of_year(all_tables, given)];
    let ghost key_types = seq![seq![Type::Int32]];
    let ghost key_chains = seq![days];
    let chains_with_keys = vec![days];
    let (key_columns, filter_columns) = (vec![0], vec![0]);
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize]);
        assert(filter_columns@ =~= seq![0usize]);
    }
    let distinct_keys = vec![true];
    let ghost table_types = tables[1].column_types();
    let ghost read = columns@;
    let on_days = select_rows_with_distinct_keys(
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
    let columns = vec![1, 2, 3, 0];
    proof {
        assert(read_columns(columns@) =~= return_and_its_day());
        assert(pick_columns(types@, columns@) =~= return_types());
    }
    let returned = pick_columns_of(on_days, columns, Ghost(types@));
    proof {
        let day_rows = days_of_year(all_tables, given);
        let all = all_returns(all_tables);
        let kept = rows_with_keys(all, key_rows, seq![0usize], seq![0usize]);
        assert(sends_exactly(returned, project(kept, return_and_its_day()), return_types()));
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            returned.can_send(sent, true) implies rows_of_workers(sent) == returns_of_year(
            all_tables,
            given,
        ) by {
            let scanned = choose|scanned: Seq<Seq<RecordBatch>>| #[trigger]
                on_days.can_send(scanned, true);
            assert(on_days.can_send(scanned, true));
            assert(has_each_key_once(key_rows[0], 0));
            assert forall|row: Row| #[trigger] all.count(row) > 0 implies row.len() == 4
                && is_null_or::<i32>(row, 0) by {
                scanned_numbers_are_numbers(&*tables[1], read, row);
                assert(table_types[read[0] as int] == Type::Int32);
            }
            returns_with_a_day_are_joined(all, day_rows);
            assert(kept =~= rows_with_a_key(all, 0, day_rows, 0)) by {
                assert forall|row: Row| kept.count(row) == rows_with_a_key(
                    all,
                    0,
                    day_rows,
                    0,
                ).count(row) by {
                    let is_left_out = has_key_of_no_row(key_rows, seq![0usize], seq![0usize]);
                    if !is_equal_to_a_key(row[0], day_rows, 0) {
                        assert(!is_equal_to_a_key(row[0], key_rows[0], 0));
                        assert(is_left_out(row));
                    }
                }
            }
        }
    }
    returned
}

/// The sum of the sums of a state divided by their count, as floats.
fn divide_sum_by_count() -> (average: ExecExpression)
    ensures
        average@ == state_and_average()[1],
{
    arithmetic(
        cast(column(1), ExecNumberType::Double),
        ArithmeticOperator::Divide,
        cast(column(2), ExecNumberType::Double),
        ExecNumberType::Double,
    )
}

/// For each state of the sums `to_average`, the average of its sums times the factor of the
/// query, and then the state. What is read are totals that add up to those of these sums.
fn find_most_of_states(
    totals: RecordBatchOperatorSpec,
    constants: &RecordBatch,
    Ghost(total_rows): Ghost<Rows>,
    Ghost(to_average): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        sends_exactly(totals, total_rows, types_of_totals()),
        aggregate(total_rows, only_first(), total_and_counts()) == aggregate(
            to_average,
            only_first(),
            sum_and_count(),
        ),
    ensures
        result matches Ok(most) ==> {
            &&& most.worker_count() == totals.worker_count()
            &&& sends_exactly(
                most,
                most_of_states(to_average, constants.rows()[0]),
                seq![Type::Float64, Type::Utf8],
            )
        },
{
    let ghost given = constants.rows()[0];
    let types = vec![Type::Utf8, Type::Decimal { precision: 38, scale: 2 }, Type::Int64];
    assert(types@ =~= types_of_totals());
    let keys = vec![0];
    let functions = vec![GroupFunction::Sum(1), GroupFunction::Sum(2)];
    let sum_types = vec![Type::Utf8, Type::Decimal { precision: 38, scale: 2 }, Type::Int128];
    proof {
        assert(read_columns(keys@) =~= only_first());
        assert(group_functions(functions@, types@) =~= total_and_counts());
        assert(group_types(types@, keys@, functions@) =~= sum_types@);
    }
    let summed = group_rows(totals, keys, functions, &types);
    assert(sends_exactly(summed, aggregate(to_average, only_first(), sum_and_count()), sum_types@));
    let outputs = vec![column(0), divide_sum_by_count()];
    assert(expression_views(outputs@) =~= state_and_average());
    let average_types = vec![Type::Utf8, Type::Float64];
    let averages = compute_rows(summed, outputs, &sum_types, &average_types);
    let factor = read_constant(constants, 2, &Type::Float64)?;
    let outputs = vec![
        arithmetic(column(1), ArithmeticOperator::Multiply, factor, ExecNumberType::Double),
        column(0),
    ];
    assert(expression_views(outputs@) =~= most_and_state(given));
    let most_types = vec![Type::Float64, Type::Utf8];
    assert(most_types@ =~= seq![Type::Float64, Type::Utf8]);
    Ok(compute_rows(averages, outputs, &average_types, &most_types))
}

/// The types of a sum: customer, state and sum.
spec fn types_of_sums() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8, Type::Decimal { precision: 38, scale: 2 }]
}

/// Everything that the workers send of the returns of the year: the sums of the customers who
/// live in the state, and the totals of the states.
spec fn sent_sums(tables: Seq<Rows>, constants: Row, worker_count: int) -> Rows {
    rows_of_first(
        project(customers_in_state(tables, constants), only_key_of_customer()),
        returns_with_states(tables, constants),
        worker_count,
        worker_count,
    )
}

/// Adds up the returns of the year.
fn sum_returns_of_year(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    days: RecordBatchOperatorSpec,
    in_state: RecordBatchOperatorSpec,
    Ghost(given): Ghost<Row>,
) -> (sums: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(days, days_of_year(rows_of_tables(tables@), given), seq![Type::Int32]),
        in_state.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            in_state,
            customers_in_state(rows_of_tables(tables@), given),
            types_of_customers_in_state(),
        ),
    ensures
        sums.worker_count() == worker_count(*dispatcher),
        worker_count(*dispatcher) > 0,
        sends_exactly(
            sums,
            sent_sums(rows_of_tables(tables@), given, worker_count(*dispatcher) as int),
            sent_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let returned = find_returns_of_year(dispatcher, tables, days, Ghost(given));
    let ghost returned_rows = returns_of_year(all_tables, given);

    // The addresses with their states, and the keys of the customers whose sums are wanted.
    let columns = vec![0, 8];
    let address_state_types = vec![Type::Int32, Type::Utf8];
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(all_tables[0] == table_rows(tables[0].rows_by_row_group()));
        assert(read_columns(columns@) =~= key_and_state());
        assert(pick_columns(tables[0].column_types(), columns@) =~= address_state_types@);
    }
    let address_states = scan_rows(dispatcher, &tables[0], columns);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_key_of_customer());
        assert(pick_columns(types_of_customers_in_state(), columns@) =~= seq![Type::Int32]);
        sums_of_year_are_sums(all_tables, given);
        addresses_have_keys(&*tables[0], all_tables);
        assert(address_state_types@ =~= address_types());
    }
    let wanted = pick_columns_of(in_state, columns, Ghost(types_of_customers_in_state()));
    send_return_sums(
        dispatcher,
        returned,
        address_states,
        wanted,
        Ghost(returned_rows),
        Ghost(states_of_addresses(all_tables)),
        Ghost(project(customers_in_state(all_tables, given), only_key_of_customer())),
    )
}

/// The types of the totals of states: state, total and count.
spec fn types_of_totals() -> Seq<Type> {
    seq![Type::Utf8, Type::Decimal { precision: 38, scale: 2 }, Type::Int64]
}

fn create_sent_types() -> (types: Vec<Type>)
    ensures
        types@ == sent_types(),
{
    let types = vec![
        Type::Int32,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Int64,
    ];
    assert(types@ =~= sent_types());
    types
}

/// The sums of customers among what the workers sent.
fn keep_customer_sums(sent: RecordBatchOperatorSpec, Ghost(rows): Ghost<Rows>) -> (sums:
    RecordBatchOperatorSpec)
    requires
        sends_exactly(sent, rows, sent_types()),
    ensures
        sums.worker_count() == sent.worker_count(),
        sends_exactly(sums, kept_of(rows), types_of_sums()),
{
    let types = create_sent_types();
    let conditions = vec![is_null(column(3))];
    assert(expression_views(conditions@) =~= has_no_count());
    let kept = keep_rows(sent, conditions, &types);
    let columns = vec![0, 1, 2];
    proof {
        assert(read_columns(columns@) =~= first_three());
        assert(pick_columns(types@, columns@) =~= types_of_sums());
    }
    pick_columns_of(kept, columns, Ghost(types@))
}

/// The totals of states among what the workers sent.
fn keep_state_totals(sent: RecordBatchOperatorSpec, Ghost(rows): Ghost<Rows>) -> (totals:
    RecordBatchOperatorSpec)
    requires
        sends_exactly(sent, rows, sent_types()),
    ensures
        totals.worker_count() == sent.worker_count(),
        sends_exactly(totals, parts_of(rows), types_of_totals()),
{
    let types = create_sent_types();
    let conditions = vec![not(is_null(column(3)))];
    assert(expression_views(conditions@) =~= has_a_count());
    let kept = keep_rows(sent, conditions, &types);
    let columns = vec![1, 2, 3];
    proof {
        assert(read_columns(columns@) =~= last_three());
        assert(pick_columns(types@, columns@) =~= types_of_totals());
    }
    pick_columns_of(kept, columns, Ghost(types@))
}

/// A customer without the address, and then the address.
spec fn customer_and_own_address() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(0),
    ]
}

/// If each address is there once, the plan's join of the customers with the addresses has the
/// customers at one of them, each once.
proof fn customers_with_an_address_are_joined(customers: Rows, addresses: Rows)
    requires
        has_each_key_once(addresses, 0),
        forall|row: Row| #[trigger]
            customers.count(row) > 0 ==> row.len() == 14 && is_null_or::<i32>(row, 0),
    ensures
        project(filter(product(customers, addresses), is_address_of_customer()), customer_and_address())
            == project(rows_with_a_key(customers, 0, addresses, 0), customer_and_own_address()),
{
    assert(is_address_of_customer() =~= seq![has_equal_columns(0, 14, 0)]);
    assert forall|row: Row, address: Row|
        #![trigger customers.count(row), addresses.count(address)]
        customers.count(row) > 0 && addresses.count(address) > 0 && address[0]
            == row[0] implies evaluate_each(customer_and_address(), row + address)
        == evaluate_each(customer_and_own_address(), row) by {
        assert(is_null_or::<i32>(address, 0));
        assert(evaluate_each(customer_and_address(), row + address) =~= evaluate_each(
            customer_and_own_address(),
            row,
        ));
    }
    join_with_distinct_keys_reads_the_rows(
        customers,
        addresses,
        (0, 0),
        14,
        is_address_of_customer(),
        customer_and_address(),
        customer_and_own_address(),
    );
}

/// The customers who live at one of the addresses. The scan also checks that each address is
/// there once, so the plan's join with the addresses would change nothing.
fn find_customers_in_state(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    addresses: RecordBatchOperatorSpec,
    Ghost(given): Ghost<Row>,
) -> (in_state: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        addresses.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            addresses,
            addresses_in_state(rows_of_tables(tables@), given),
            seq![Type::Int32],
        ),
    ensures
        in_state.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            in_state,
            customers_in_state(rows_of_tables(tables@), given),
            types_of_customers_in_state(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    proof {
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(all_tables[3] == table_rows(tables[3].rows_by_row_group()));
    }
    let columns = vec![4, 0, 1, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17];
    let types = vec![
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
    ];
    proof {
        assert(read_columns(columns@) =~= columns_of_customer());
        assert(pick_columns(tables[3].column_types(), columns@) =~= types@);
        assert(types@ =~= types_of_customers());
    }
    let ghost key_rows = seq![addresses_in_state(all_tables, given)];
    let ghost key_types = seq![seq![Type::Int32]];
    let ghost key_chains = seq![addresses];
    let chains_with_keys = vec![addresses];
    let (key_columns, filter_columns) = (vec![0], vec![0]);
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize]);
        assert(filter_columns@ =~= seq![0usize]);
    }
    let distinct_keys = vec![true];
    let ghost table_types = tables[3].column_types();
    let ghost read = columns@;
    let at_addresses = select_rows_with_distinct_keys(
        dispatcher,
        &tables[3],
        columns,
        &types,
        chains_with_keys,
        key_columns,
        filter_columns,
        distinct_keys,
        Ghost(key_rows),
        Ghost(key_types),
    );
    let columns = vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 0];
    proof {
        assert(read_columns(columns@) =~= customer_and_own_address());
        assert(pick_columns(types@, columns@) =~= types_of_customers_in_state());
    }
    let in_state = pick_columns_of(at_addresses, columns, Ghost(types@));
    proof {
        let address_rows = addresses_in_state(all_tables, given);
        let all = all_customers(all_tables);
        let kept = rows_with_keys(all, key_rows, seq![0usize], seq![0usize]);
        assert(sends_exactly(
            in_state,
            project(kept, customer_and_own_address()),
            types_of_customers_in_state(),
        ));
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            in_state.can_send(sent, true) implies rows_of_workers(sent) == customers_in_state(
            all_tables,
            given,
        ) by {
            let scanned = choose|scanned: Seq<Seq<RecordBatch>>| #[trigger]
                at_addresses.can_send(scanned, true);
            assert(at_addresses.can_send(scanned, true));
            assert(has_each_key_once(key_rows[0], 0));
            assert forall|row: Row| #[trigger] all.count(row) > 0 implies row.len() == 14
                && is_null_or::<i32>(row, 0) by {
                scanned_numbers_are_numbers(&*tables[3], read, row);
                assert(table_types[read[0] as int] == Type::Int32);
            }
            customers_with_an_address_are_joined(all, address_rows);
            assert(kept =~= rows_with_a_key(all, 0, address_rows, 0)) by {
                assert forall|row: Row| kept.count(row) == rows_with_a_key(
                    all,
                    0,
                    address_rows,
                    0,
                ).count(row) by {
                    let is_left_out = has_key_of_no_row(key_rows, seq![0usize], seq![0usize]);
                    if !is_equal_to_a_key(row[0], address_rows, 0) {
                        assert(!is_equal_to_a_key(row[0], key_rows[0], 0));
                        assert(is_left_out(row));
                    }
                }
            }
        }
    }
    in_state
}

/// The sums of the customers that `in_state` sends, out of the sums that `sums` sends. The
/// customers are the side that is kept in memory.
fn join_sums_of_customers(
    in_state: RecordBatchOperatorSpec,
    sums: RecordBatchOperatorSpec,
    Ghost(in_state_rows): Ghost<Rows>,
    Ghost(sum_rows): Ghost<Rows>,
) -> (of_customers: RecordBatchOperatorSpec)
    requires
        in_state.worker_count() == sums.worker_count(),
        sends_exactly(in_state, in_state_rows, types_of_customers_in_state()),
        sends_all_but(sums, sum_rows, is_sum_left_out(in_state_rows), types_of_sums()),
        are_customer_rows(in_state_rows),
        are_sum_rows(sum_rows),
    ensures
        of_customers.worker_count() == sums.worker_count(),
        sends_exactly(
            of_customers,
            project(
                filter(product(in_state_rows, sum_rows), is_customer_of_sum()),
                customer_state_and_sum(),
            ),
            types_of_customer_sums(),
        ),
{
    let in_state_types = create_types_of_customers_in_state();
    let sum_types = vec![Type::Int32, Type::Utf8, Type::Decimal { precision: 38, scale: 2 }];
    assert(sum_types@ =~= types_of_sums());
    let (keys, keys_of_sums) = (vec![0], vec![0]);
    let (kept, kept_of_sums) = (
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12],
        vec![1, 2],
    );
    let of_customer_types = create_types_of_customer_sums();
    proof {
        assert(equal_columns(keys@, 14, keys_of_sums@) =~= is_customer_of_sum());
        assert(joined_columns(kept@, 14, kept_of_sums@) =~= customer_state_and_sum());
        assert(pick_columns(in_state_types@, kept@) =~= types_of_named_customers());
        assert(pick_columns(in_state_types@, kept@) + pick_columns(sum_types@, kept_of_sums@)
            =~= of_customer_types@);
    }
    let of_customers = join_keeping_first(
        in_state,
        sums,
        (&in_state_types, &sum_types),
        (keys, keys_of_sums),
        (kept, kept_of_sums),
    );
    proof {
        assert forall|customer: Row, sum: Row|
            #![trigger in_state_rows.count(customer), sum_rows.count(sum)]
            sum_rows.count(sum) > 0 && is_sum_left_out(in_state_rows)(sum) && in_state_rows.count(
                customer,
            ) > 0 implies !passes_all(is_customer_of_sum(), customer + sum) by {
            a_sum_left_out_is_of_no_customer(in_state_rows, sum_rows, customer, sum);
        }
        join_with_lost_misses_no_row(
            of_customers,
            (in_state, in_state_rows, in_state_types@),
            (sums, sum_rows, is_sum_left_out(in_state_rows), sum_types@),
            is_customer_of_sum(),
            customer_state_and_sum(),
            of_customer_types@,
        );
    }
    of_customers
}

/// For each state that a sum of `of_customers` is of, the most that a customer can have
/// returned from it without being in the answer, out of the sums that `sums` sends.
fn find_most_of_their_states(
    of_customers: RecordBatchOperatorSpec,
    totals: RecordBatchOperatorSpec,
    constants: &RecordBatch,
    Ghost(of_customer_rows): Ghost<Rows>,
    Ghost(total_rows): Ghost<Rows>,
    Ghost(sum_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        of_customers.worker_count() == totals.worker_count(),
        sends_exactly(of_customers, of_customer_rows, types_of_customer_sums()),
        sends_exactly(totals, total_rows, types_of_totals()),
        stand_for(total_rows, project(sum_rows, state_and_sum())),
        are_sum_rows(sum_rows),
        are_states(states_with_sums(of_customer_rows)),
        forall|total: Row| #[trigger]
            total_rows.count(total) > 0 ==> total.len() == 3 && is_state(total[0]),
    ensures
        result matches Ok(most) ==> {
            &&& most.worker_count() == totals.worker_count()
            &&& sends_exactly(
                most,
                most_of_states(
                    sums_to_average(sum_rows, states_with_sums(of_customer_rows)),
                    constants.rows()[0],
                ),
                seq![Type::Float64, Type::Utf8],
            )
        },
{
    let ghost given = constants.rows()[0];
    let of_customer_types = create_types_of_customer_sums();
    let total_types = vec![Type::Utf8, Type::Decimal { precision: 38, scale: 2 }, Type::Int64];
    assert(total_types@ =~= types_of_totals());
    let columns = vec![12];
    let state_type = vec![Type::Utf8];
    proof {
        assert(read_columns(columns@) =~= only_state_of_sum());
        assert(pick_columns(of_customer_types@, columns@) =~= state_type@);
    }
    let states_of_sums = pick_columns_of(of_customers, columns, Ghost(of_customer_types@));
    let ghost states_of_sum_rows = project(of_customer_rows, only_state_of_sum());
    let keys = vec![0];
    proof {
        assert(pick_columns(state_type@, keys@) =~= state_type@);
        assert forall|row: Row| #[trigger] states_of_sum_rows.count(row) > 0 implies row.len()
            == keys@.len() by {
            projected_row_has_all_columns(of_customer_rows, only_state_of_sum(), row);
        }
        distinct_is_an_aggregate(states_of_sum_rows, keys@);
    }
    let rated_states = distinct_rows(states_of_sums, keys, &state_type);
    let ghost rated_state_rows = states_with_sums(of_customer_rows);
    assert(sends_exactly(rated_states, rated_state_rows, state_type@));
    let (keys, keys_of_rated) = (vec![0], vec![0]);
    let (kept, kept_of_rated) = (vec![0, 1, 2], vec![]);
    proof {
        assert(equal_columns(keys@, 3, keys_of_rated@) =~= is_state_after(0, 3));
        assert(joined_columns(kept@, 3, kept_of_rated@) =~= first_three());
        assert(pick_columns(total_types@, kept@) + pick_columns(state_type@, kept_of_rated@)
            =~= total_types@);
    }
    let rated_totals = join_on_equal_columns(
        totals,
        rated_states,
        (&total_types, &state_type),
        (keys, keys_of_rated),
        (kept, kept_of_rated),
    );
    let ghost rated_total_rows = project(
        filter(product(total_rows, rated_state_rows), is_state_after(0, 3)),
        first_three(),
    );
    assert(sends_exactly(rated_totals, rated_total_rows, total_types@));
    proof {
        totals_of_states_are_those_of_the_sums(total_rows, sum_rows, rated_state_rows);
    }
    find_most_of_states(
        rated_totals,
        constants,
        Ghost(rated_total_rows),
        Ghost(sums_to_average(sum_rows, rated_state_rows)),
    )
}

/// The customers whose sum is more than the most of its state, with the columns of the answer.
fn keep_customers_above_most(
    of_customers: RecordBatchOperatorSpec,
    most: RecordBatchOperatorSpec,
    Ghost(of_customer_rows): Ghost<Rows>,
    Ghost(most_rows): Ghost<Rows>,
) -> (above: RecordBatchOperatorSpec)
    requires
        of_customers.worker_count() == most.worker_count(),
        sends_exactly(of_customers, of_customer_rows, types_of_customer_sums()),
        sends_exactly(most, most_rows, seq![Type::Float64, Type::Utf8]),
    ensures
        above.worker_count() == of_customers.worker_count(),
        sends_exactly(
            above,
            customers_above_most(of_customer_rows, most_rows),
            types_of_answer(),
        ),
{
    let of_customer_types = create_types_of_customer_sums();
    let most_types = vec![Type::Float64, Type::Utf8];
    assert(most_types@ =~= seq![Type::Float64, Type::Utf8]);
    let (keys, keys_of_most) = (vec![12], vec![1]);
    let (kept, kept_of_most) = (
        vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 13],
        vec![0],
    );
    let compared_types = create_types_of_compared_sums();
    proof {
        assert(equal_columns(keys@, 14, keys_of_most@) =~= is_state_of_most());
        assert(joined_columns(kept@, 14, kept_of_most@) =~= customer_sum_and_most());
        assert(pick_columns(most_types@, kept_of_most@) =~= seq![Type::Float64]);
        assert(pick_columns(of_customer_types@, kept@) + pick_columns(most_types@, kept_of_most@)
            =~= compared_types@);
    }
    let compared = left_join_on_equal_columns(
        of_customers,
        most,
        (&of_customer_types, &most_types),
        (keys, keys_of_most),
        (kept, kept_of_most),
    );
    let ghost compared_rows = project(
        left_join(of_customer_rows, most_rows, is_state_of_most(), 2),
        customer_sum_and_most(),
    );
    assert(sends_exactly(compared, compared_rows, compared_types@));
    let conditions = vec![
        compare(cast(column(12), ExecNumberType::Double), CompareType::Greater, column(13)),
    ];
    assert(expression_views(conditions@) =~= is_more_than_most());
    let above = keep_rows(compared, conditions, &compared_types);
    let columns = vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12];
    let above_types = create_types_of_sums_above();
    proof {
        assert(read_columns(columns@) =~= first_thirteen());
        assert(pick_columns(compared_types@, columns@) =~= above_types@);
    }
    let sums_above = pick_columns_of(above, columns, Ghost(compared_types@));
    let columns = vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12];
    let answer_types = create_types_of_answer();
    proof {
        assert(read_columns(columns@) =~= first_thirteen());
        assert(pick_columns(above_types@, columns@) =~= answer_types@);
    }
    pick_columns_of(sums_above, columns, Ghost(above_types@))
}

/// The first rows of `customers` in the order of all their columns.
fn sort_customers(
    customers: RecordBatchOperatorSpec,
    row_count: usize,
    offset: usize,
    Ghost(rows): Ghost<Rows>,
) -> (in_order: RecordBatchOperatorSpec)
    requires
        sends_exactly(customers, rows, types_of_answer()),
        row_count + offset <= usize::MAX,
    ensures
        in_order.worker_count() == customers.worker_count(),
        sends_in_order(
            in_order,
            project_in_order(
                limit(
                    sort(rows, by_all_columns()),
                    Value::Integer(row_count as int),
                    Value::Integer(offset as int),
                ),
                first_thirteen(),
            ),
            types_of_answer(),
        ),
{
    let answer_types = create_types_of_answer();
    let order = vec![
        OrderBy::new(0, false, true),
        OrderBy::new(1, false, true),
        OrderBy::new(2, false, true),
        OrderBy::new(3, false, true),
        OrderBy::new(4, false, true),
        OrderBy::new(5, false, true),
        OrderBy::new(6, false, true),
        OrderBy::new(7, false, true),
        OrderBy::new(8, false, true),
        OrderBy::new(9, false, true),
        OrderBy::new(10, false, true),
        OrderBy::new(11, false, true),
        OrderBy::new(12, false, true),
    ];
    assert(sort_keys(order@) =~= by_all_columns());
    let sorted = sort_and_limit_rows(customers, order, row_count, offset, Ghost(answer_types@));
    let columns = vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12];
    proof {
        assert(read_columns(columns@) =~= first_thirteen());
        assert(pick_columns(answer_types@, columns@) =~= answer_types@);
    }
    pick_columns_of(sorted, columns, Ghost(answer_types@))
}

/// What the workers send are the sums of the plan that its other steps need.
proof fn sums_are_sent(tables: Seq<Arc<ParquetTable>>, constants: Row, worker_count: int)
    requires
        are_tables_of_plan(tables),
        worker_count > 0,
    ensures
        ({
            let all_tables = rows_of_tables(tables);
            let sums = sums_of_year(all_tables, constants);
            let in_state = customers_in_state(all_tables, constants);
            let sent = sent_sums(all_tables, constants, worker_count);
            &&& are_sum_rows(sums)
            &&& are_customer_rows(in_state)
            &&& has_all_but(kept_of(sent), sums, is_sum_left_out(in_state))
            &&& stand_for(parts_of(sent), project(sums, state_and_sum()))
            &&& forall|total: Row| #[trigger]
                parts_of(sent).count(total) > 0 ==> total.len() == 3 && is_state(total[0])
            &&& are_states(averaged_states(all_tables, constants))
        }),
{
    let all_tables = rows_of_tables(tables);
    let sums = sums_of_year(all_tables, constants);
    let in_state = customers_in_state(all_tables, constants);
    let keys = project(in_state, only_key_of_customer());
    let sent = sent_sums(all_tables, constants, worker_count);
    sums_of_year_are_sums(all_tables, constants);
    workers_send_both(keys, returns_with_states(all_tables, constants), worker_count);
    assert(accepts_table_types(0, tables[0].column_types()));
    assert(accepts_table_types(1, tables[1].column_types()));
    assert(accepts_table_types(3, tables[3].column_types()));
    assert(all_tables[0] == table_rows(tables[0].rows_by_row_group()));
    assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
    assert(all_tables[3] == table_rows(tables[3].rows_by_row_group()));
    sums_have_customers_and_states((&*tables[0], &*tables[1]), all_tables, constants);
    customers_have_keys(&*tables[3], all_tables, constants);
    wanted_sums_are_all_but_those_left_out(sums, in_state);
    totals_have_states(sent, sums);
    averaged_states_are_states(in_state, sums);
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
    proof {
        plan_is_its_parts(all_tables, given, functions@);
    }
    let row_count = read_count_constant(constants, 3);
    let offset = read_count_constant(constants, 4);

    let days = find_days_of_year(dispatcher, constants, tables);
    let addresses = match find_addresses_in_state(dispatcher, constants, tables) {
        Ok(found) => found,
        Err(_) => {
            return fail_plan(dispatcher, "a constant of the query cannot be read");
        },
    };
    // The customers who live in the state. They have two readers: what adds up the returns, to
    // know whose sums are wanted, and the join with these sums.
    let all_in_state = find_customers_in_state(
        dispatcher,
        tables,
        addresses,
        Ghost(given),
    );
    let ghost in_state_rows = customers_in_state(all_tables, given);
    let (mut in_state_readers, shared_in_state) = share_rows(all_in_state, 2);
    let ghost both_in_state_readers = in_state_readers@;
    let wanted = in_state_readers.pop().unwrap();
    let in_state = in_state_readers.pop().unwrap();
    assert(wanted == both_in_state_readers[1] && in_state == both_in_state_readers[0]);
    assert(sends_exactly(in_state, in_state_rows, types_of_customers_in_state()));
    assert(sends_exactly(wanted, in_state_rows, types_of_customers_in_state()));

    // The sums of these customers in the year and the totals of the states, which come out of
    // the same step.
    let all_sent = sum_returns_of_year(dispatcher, tables, days, wanted, Ghost(given));
    let ghost sum_rows = sums_of_year(all_tables, given);
    let ghost sent_rows = sent_sums(all_tables, given, worker_count(*dispatcher) as int);
    let (mut sent_readers, shared_sent) = share_rows(all_sent, 2);
    let ghost both_sent_readers = sent_readers@;
    let sent_totals = sent_readers.pop().unwrap();
    let sent_customer_sums = sent_readers.pop().unwrap();
    assert(sent_totals == both_sent_readers[1] && sent_customer_sums == both_sent_readers[0]);
    assert(sends_exactly(sent_customer_sums, sent_rows, sent_types()));
    assert(sends_exactly(sent_totals, sent_rows, sent_types()));
    let sums = keep_customer_sums(sent_customer_sums, Ghost(sent_rows));
    let totals = keep_state_totals(sent_totals, Ghost(sent_rows));
    proof {
        sums_are_sent(tables@, given, worker_count(*dispatcher) as int);
    }
    assert(sends_all_but(sums, sum_rows, is_sum_left_out(in_state_rows), types_of_sums()));

    // The sums with their customers, which have two readers.
    let all_of_customers = join_sums_of_customers(
        in_state,
        sums,
        Ghost(in_state_rows),
        Ghost(sum_rows),
    );
    let ghost of_customer_rows = sums_of_customers(all_tables, given);
    assert(sends_exactly(all_of_customers, of_customer_rows, types_of_customer_sums()));
    let (mut of_customer_readers, shared_of_customers) = share_rows(all_of_customers, 2);
    let ghost both_of_customer_readers = of_customer_readers@;
    let of_customers_to_rate = of_customer_readers.pop().unwrap();
    let of_customers = of_customer_readers.pop().unwrap();
    assert(of_customers_to_rate == both_of_customer_readers[1] && of_customers
        == both_of_customer_readers[0]);
    assert(sends_exactly(of_customers, of_customer_rows, types_of_customer_sums()));
    assert(sends_exactly(of_customers_to_rate, of_customer_rows, types_of_customer_sums()));

    // The most of each state that these sums are of, and the customers whose sum is more.
    let most = match find_most_of_their_states(
        of_customers_to_rate,
        totals,
        constants,
        Ghost(of_customer_rows),
        Ghost(parts_of(sent_rows)),
        Ghost(sum_rows),
    ) {
        Ok(found) => found,
        Err(_) => {
            return fail_plan(dispatcher, "a constant of the query cannot be read");
        },
    };
    let ghost most_rows = most_of_averaged_states(all_tables, given);
    assert(sends_exactly(most, most_rows, seq![Type::Float64, Type::Utf8]));
    let unordered = keep_customers_above_most(
        of_customers,
        most,
        Ghost(of_customer_rows),
        Ghost(most_rows),
    );
    let ghost unordered_rows = customers_above_most(of_customer_rows, most_rows);
    let in_order = sort_customers(unordered, row_count, offset, Ghost(unordered_rows));
    let ghost answers = answers_of_parts(all_tables, given);
    assert(sends_in_order(in_order, answers, types_of_answer()));
    // The whole plan runs with the three sources that its readers take their rows from.
    let with_shared_customers = run_with_source(shared_of_customers, in_order);
    let with_sent = run_with_source(shared_sent, with_shared_customers);
    let whole = run_with_source(shared_in_state, with_sent);
    return_in_order(whole, Ghost(answers), Ghost(types_of_answer()))
}

} // verus!
