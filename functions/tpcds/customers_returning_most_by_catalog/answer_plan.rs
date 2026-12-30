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
    first_of_pair_has_a_key, projected_row_has_all_columns, second_of_pair_has_a_key,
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
use self::page_select_for_plan::{has_key_of_no_row, select_rows_with_keys};
use self::plan_parts::{
    address_and_customer, addresses_in_state, all_customers, all_returns, answers_of_parts,
    averaged_states, by_all_columns, columns_of_address, columns_of_answer, columns_of_customer,
    columns_of_return, customer_and_state, customer_state_and_sum, customer_sum_and_most,
    customers_above_most, customers_in_state, days_of_year, first_customers, first_sixteen,
    first_three, is_address_of_customer, is_address_of_return, is_customer_of_sum, is_day_of_return,
    is_in_state, is_in_year, is_more_than_most, is_state_of_most, is_state_of_sum, key_and_state,
    key_and_year, most_and_state, most_of_averaged_states, most_of_states, only_first,
    only_state_of_sum, return_after_day, returns_of_year, returns_with_states, state_and_average,
    state_customer_and_amount, state_sum_and_state, states_of_addresses, states_with_sums,
    sum_and_count, sum_of_amounts, sums_of_customers, sums_of_year, sums_to_average,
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
use sql_semantics::query::{is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::{left_join, product};
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{distinct, filter, passes_all, project, read_columns};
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
/// the id, the salutation and the two names.
spec fn types_of_customers() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Utf8, Type::Utf8, Type::Utf8, Type::Utf8]
}

/// The types of an address: its key, its state, and the ten columns that the query returns.
spec fn types_of_addresses() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 5, scale: 2 },
        Type::Utf8,
    ]
}

/// The types of an address without its key.
spec fn types_of_address_columns() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 5, scale: 2 },
        Type::Utf8,
    ]
}

/// The types of a customer in the state: the address, and the key, the id, the salutation and
/// the two names of the customer.
spec fn types_of_customers_in_state() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 5, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
    ]
}

/// The same without the key of the customer.
spec fn types_of_named_customers() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 5, scale: 2 },
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
    ]
}

/// The types of a sum of a customer: the address, the id, the salutation and the two names,
/// and then the state and the sum.
spec fn types_of_customer_sums() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 5, scale: 2 },
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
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
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 5, scale: 2 },
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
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
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 5, scale: 2 },
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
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
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 5, scale: 2 },
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
    ]
}

/// The types of an address.
fn create_types_of_addresses() -> (types: Vec<Type>)
    ensures
        types@ == types_of_addresses(),
{
    let types = vec![
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 5, scale: 2 },
        Type::Utf8,
    ];
    assert(types@ =~= types_of_addresses());
    types
}

/// The types of a customer in the state.
fn create_types_of_customers_in_state() -> (types: Vec<Type>)
    ensures
        types@ == types_of_customers_in_state(),
{
    let types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 5, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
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
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 5, scale: 2 },
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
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
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 5, scale: 2 },
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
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
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 5, scale: 2 },
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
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
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 5, scale: 2 },
        Type::Utf8,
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

/// The addresses in the state that is asked for, from the table of addresses.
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
                types_of_addresses(),
            )
        },
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(rows_of_tables(tables@)[3] == table_rows(tables[3].rows_by_row_group()));
    }
    let columns = vec![0, 8, 2, 3, 4, 5, 6, 7, 9, 10, 11, 12];
    let types = create_types_of_addresses();
    proof {
        assert(read_columns(columns@) =~= columns_of_address());
        assert(pick_columns(tables[3].column_types(), columns@) =~= types@);
    }
    let all_addresses = scan_rows(dispatcher, &tables[3], columns);
    let conditions = vec![
        compare(column(1), CompareType::Equal, read_constant(constants, 1, &Type::Utf8)?),
    ];
    assert(expression_views(conditions@) =~= is_in_state(given));
    Ok(keep_rows(all_addresses, conditions, &types))
}

/// Whether the scan of the returns leaves a return out: its day is the key of no day of the
/// year.
spec fn is_return_left_out(tables: Seq<Rows>, constants: Row) -> spec_fn(Row) -> bool {
    has_key_of_no_row(seq![days_of_year(tables, constants)], seq![0usize], seq![0usize])
}

/// Whether the scan of the customers leaves a customer out: the address is the key of no
/// address in the state.
spec fn is_customer_left_out(tables: Seq<Rows>, constants: Row) -> spec_fn(Row) -> bool {
    has_key_of_no_row(seq![addresses_in_state(tables, constants)], seq![0usize], seq![0usize])
}

/// The returns that have the key of a day of the year. The returns are stored by their day, so
/// the row groups without a day of the year are left out as a whole.
fn scan_returns_on_days(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    days: RecordBatchOperatorSpec,
    Ghost(given): Ghost<Row>,
) -> (some_returns: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(days, days_of_year(rows_of_tables(tables@), given), seq![Type::Int32]),
    ensures
        some_returns.worker_count() == worker_count(*dispatcher),
        sends_all_but(
            some_returns,
            all_returns(rows_of_tables(tables@)),
            is_return_left_out(rows_of_tables(tables@), given),
            types_of_returns(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    proof {
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
    }
    let columns = vec![0, 10, 7, 20];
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

/// The customers who have the key of an address in the state as their address.
fn scan_customers_at(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    addresses: RecordBatchOperatorSpec,
    Ghost(given): Ghost<Row>,
) -> (some_customers: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        addresses.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            addresses,
            addresses_in_state(rows_of_tables(tables@), given),
            types_of_addresses(),
        ),
    ensures
        some_customers.worker_count() == worker_count(*dispatcher),
        sends_all_but(
            some_customers,
            all_customers(rows_of_tables(tables@)),
            is_customer_left_out(rows_of_tables(tables@), given),
            types_of_customers(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    proof {
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(all_tables[4] == table_rows(tables[4].rows_by_row_group()));
    }
    let columns = vec![4, 0, 1, 7, 8, 9];
    let types = vec![Type::Int32, Type::Int32, Type::Utf8, Type::Utf8, Type::Utf8, Type::Utf8];
    proof {
        assert(read_columns(columns@) =~= columns_of_customer());
        assert(pick_columns(tables[4].column_types(), columns@) =~= types@);
        assert(types@ =~= types_of_customers());
    }
    let ghost key_rows = seq![addresses_in_state(all_tables, given)];
    let ghost key_types = seq![types_of_addresses()];
    let ghost key_chains = seq![addresses];
    let chains_with_keys = vec![addresses];
    let (key_columns, filter_columns) = (vec![0], vec![0]);
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize]);
        assert(filter_columns@ =~= seq![0usize]);
    }
    select_rows_with_keys(
        dispatcher,
        &tables[4],
        columns,
        &types,
        chains_with_keys,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    )
}

/// A return that the scan leaves out is joined with no day of the year.
proof fn a_return_left_out_is_on_no_day(
    tables: Seq<Rows>,
    constants: Row,
    some_return: Row,
    day: Row,
)
    requires
        all_returns(tables).count(some_return) > 0,
        is_return_left_out(tables, constants)(some_return),
        days_of_year(tables, constants).count(day) > 0,
    ensures
        !passes_all(is_day_of_return(), some_return + day),
{
    if passes_all(is_day_of_return(), some_return + day) {
        let key_rows = seq![days_of_year(tables, constants)];
        projected_row_has_all_columns(tables[1], columns_of_return(), some_return);
        projected_row_has_all_columns(
            filter(project(tables[2], key_and_year()), is_in_year(constants)),
            only_first(),
            day,
        );
        first_of_pair_has_a_key(
            some_return,
            day,
            is_day_of_return(),
            0,
            0,
            days_of_year(tables, constants),
        );
        let f = choose|f: int|
            0 <= f < key_rows.len() && !is_equal_to_a_key(
                some_return[seq![0usize][f] as int],
                #[trigger] key_rows[f],
                seq![0usize][f] as int,
            );
        assert(f == 0);
    }
}

/// A customer whom the scan leaves out is joined with no address in the state.
proof fn a_customer_left_out_has_no_address(
    tables: Seq<Rows>,
    constants: Row,
    address: Row,
    customer: Row,
)
    requires
        all_customers(tables).count(customer) > 0,
        is_customer_left_out(tables, constants)(customer),
        addresses_in_state(tables, constants).count(address) > 0,
    ensures
        !passes_all(is_address_of_customer(), address + customer),
{
    if passes_all(is_address_of_customer(), address + customer) {
        let key_rows = seq![addresses_in_state(tables, constants)];
        projected_row_has_all_columns(tables[4], columns_of_customer(), customer);
        assert(project(tables[3], columns_of_address()).count(address) > 0);
        projected_row_has_all_columns(tables[3], columns_of_address(), address);
        second_of_pair_has_a_key(
            address,
            customer,
            is_address_of_customer(),
            0,
            0,
            addresses_in_state(tables, constants),
        );
        let f = choose|f: int|
            0 <= f < key_rows.len() && !is_equal_to_a_key(
                customer[seq![0usize][f] as int],
                #[trigger] key_rows[f],
                seq![0usize][f] as int,
            );
        assert(f == 0);
    }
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
    (day_keys, days): (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    in_state: RecordBatchOperatorSpec,
    Ghost(given): Ghost<Row>,
) -> (sums: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        day_keys.worker_count() == worker_count(*dispatcher),
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(day_keys, days_of_year(rows_of_tables(tables@), given), seq![Type::Int32]),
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
    let ghost day_rows = days_of_year(all_tables, given);
    let key_type = vec![Type::Int32];
    assert(key_type@ =~= seq![Type::Int32]);

    // The returns of the year.
    let some_returns = scan_returns_on_days(dispatcher, tables, day_keys, Ghost(given));
    let scanned_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
    ];
    assert(scanned_types@ =~= types_of_returns());
    let ghost return_rows = all_returns(all_tables);
    let ghost is_return_left_out = is_return_left_out(all_tables, given);
    assert(sends_all_but(some_returns, return_rows, is_return_left_out, scanned_types@));
    let (keys, keys_of_days) = (vec![0], vec![0]);
    let (kept, kept_of_days) = (vec![1, 2, 3], vec![0]);
    let returned_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    proof {
        assert(equal_columns(keys@, 4, keys_of_days@) =~= is_day_of_return());
        assert(joined_columns(kept@, 4, kept_of_days@) =~= return_after_day());
        assert(pick_columns(scanned_types@, kept@) + pick_columns(key_type@, kept_of_days@)
            =~= returned_types@);
    }
    let returned = join_on_equal_columns(
        some_returns,
        days,
        (&scanned_types, &key_type),
        (keys, keys_of_days),
        (kept, kept_of_days),
    );
    let ghost returned_rows = returns_of_year(all_tables, given);
    proof {
        assert forall|some_return: Row, day: Row|
            #![trigger return_rows.count(some_return), day_rows.count(day)]
            return_rows.count(some_return) > 0 && is_return_left_out(some_return) && day_rows.count(
                day,
            ) > 0 implies !passes_all(is_day_of_return(), some_return + day) by {
            a_return_left_out_is_on_no_day(all_tables, given, some_return, day);
        }
        join_misses_no_row(
            returned,
            (some_returns, return_rows, is_return_left_out, scanned_types@),
            (days, day_rows, key_type@),
            is_day_of_return(),
            return_after_day(),
            returned_types@,
        );
    }
    assert(sends_exactly(returned, returned_rows, returned_types@));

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
    let columns = vec![11];
    proof {
        assert(read_columns(columns@) =~= only_key_of_customer());
        assert(pick_columns(types_of_customers_in_state(), columns@) =~= seq![Type::Int32]);
        assert(returned_types@ =~= return_types());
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

/// The customers who live at an address in the state. `address_keys` and `addresses` both send
/// these addresses: the first for the scan of the customers, and the second for its join.
fn find_customers_in_state(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    (address_keys, addresses): (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    Ghost(given): Ghost<Row>,
) -> (in_state: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        address_keys.worker_count() == worker_count(*dispatcher),
        addresses.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            address_keys,
            addresses_in_state(rows_of_tables(tables@), given),
            types_of_addresses(),
        ),
        sends_exactly(
            addresses,
            addresses_in_state(rows_of_tables(tables@), given),
            types_of_addresses(),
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
    let ghost address_rows = addresses_in_state(all_tables, given);
    let address_types = create_types_of_addresses();
    let some_customers = scan_customers_at(dispatcher, tables, address_keys, Ghost(given));
    let customer_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
    ];
    assert(customer_types@ =~= types_of_customers());
    let ghost customer_rows = all_customers(all_tables);
    let ghost is_customer_left_out = is_customer_left_out(all_tables, given);
    assert(sends_all_but(some_customers, customer_rows, is_customer_left_out, customer_types@));
    let (keys, keys_of_customers) = (vec![0], vec![0]);
    let (kept, kept_of_customers) = (vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], vec![1, 2, 3, 4, 5]);
    let in_state_types = create_types_of_customers_in_state();
    proof {
        assert(equal_columns(keys@, 12, keys_of_customers@) =~= is_address_of_customer());
        assert(joined_columns(kept@, 12, kept_of_customers@) =~= address_and_customer());
        assert(pick_columns(address_types@, kept@) =~= types_of_address_columns());
        assert(pick_columns(address_types@, kept@) + pick_columns(
            customer_types@,
            kept_of_customers@,
        ) =~= in_state_types@);
    }
    let in_state = join_keeping_first(
        addresses,
        some_customers,
        (&address_types, &customer_types),
        (keys, keys_of_customers),
        (kept, kept_of_customers),
    );
    proof {
        assert forall|address: Row, customer: Row|
            #![trigger address_rows.count(address), customer_rows.count(customer)]
            customer_rows.count(customer) > 0 && is_customer_left_out(customer) && address_rows.count(
                address,
            ) > 0 implies !passes_all(is_address_of_customer(), address + customer) by {
            a_customer_left_out_has_no_address(all_tables, given, address, customer);
        }
        join_with_lost_misses_no_row(
            in_state,
            (addresses, address_rows, address_types@),
            (some_customers, customer_rows, is_customer_left_out, customer_types@),
            is_address_of_customer(),
            address_and_customer(),
            in_state_types@,
        );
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
    let (keys, keys_of_sums) = (vec![11], vec![0]);
    let (kept, kept_of_sums) = (
        vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 13, 14, 15],
        vec![1, 2],
    );
    let of_customer_types = create_types_of_customer_sums();
    proof {
        assert(equal_columns(keys@, 16, keys_of_sums@) =~= is_customer_of_sum());
        assert(joined_columns(kept@, 16, kept_of_sums@) =~= customer_state_and_sum());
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
    let columns = vec![15];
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
    let (keys, keys_of_most) = (vec![15], vec![1]);
    let (kept, kept_of_most) = (
        vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16],
        vec![0],
    );
    let compared_types = create_types_of_compared_sums();
    proof {
        assert(equal_columns(keys@, 17, keys_of_most@) =~= is_state_of_most());
        assert(joined_columns(kept@, 17, kept_of_most@) =~= customer_sum_and_most());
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
        compare(cast(column(15), ExecNumberType::Double), CompareType::Greater, column(16)),
    ];
    assert(expression_views(conditions@) =~= is_more_than_most());
    let above = keep_rows(compared, conditions, &compared_types);
    let columns = vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
    let above_types = create_types_of_sums_above();
    proof {
        assert(read_columns(columns@) =~= first_sixteen());
        assert(pick_columns(compared_types@, columns@) =~= above_types@);
    }
    let sums_above = pick_columns_of(above, columns, Ghost(compared_types@));
    let columns = vec![11, 12, 13, 14, 1, 2, 3, 4, 5, 6, 0, 7, 8, 9, 10, 15];
    let answer_types = create_types_of_answer();
    proof {
        assert(read_columns(columns@) =~= columns_of_answer());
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
                first_sixteen(),
            ),
            types_of_answer(),
        ),
{
    let answer_types = create_types_of_answer();
    let order = vec![
        OrderBy::new(0, false, false),
        OrderBy::new(1, false, false),
        OrderBy::new(2, false, false),
        OrderBy::new(3, false, false),
        OrderBy::new(4, false, false),
        OrderBy::new(5, false, false),
        OrderBy::new(6, false, false),
        OrderBy::new(7, false, false),
        OrderBy::new(8, false, false),
        OrderBy::new(9, false, false),
        OrderBy::new(10, false, false),
        OrderBy::new(11, false, false),
        OrderBy::new(12, false, false),
        OrderBy::new(13, false, false),
        OrderBy::new(14, false, false),
        OrderBy::new(15, false, false),
    ];
    assert(sort_keys(order@) =~= by_all_columns());
    let sorted = sort_and_limit_rows(customers, order, row_count, offset, Ghost(answer_types@));
    let columns = vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
    proof {
        assert(read_columns(columns@) =~= first_sixteen());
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
    assert(accepts_table_types(4, tables[4].column_types()));
    assert(all_tables[0] == table_rows(tables[0].rows_by_row_group()));
    assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
    assert(all_tables[4] == table_rows(tables[4].rows_by_row_group()));
    sums_have_customers_and_states((&*tables[0], &*tables[1]), all_tables, constants);
    customers_have_keys(&*tables[4], all_tables, constants);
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

    // The days of the year. They are read once and have two readers: the scan of the returns,
    // and its join.
    let ghost day_rows = days_of_year(all_tables, given);
    let all_days = find_days_of_year(dispatcher, constants, tables);
    let (mut day_readers, shared_days) = share_rows(all_days, 2);
    let ghost both_day_readers = day_readers@;
    let day_keys = day_readers.pop().unwrap();
    let days = day_readers.pop().unwrap();
    assert(day_keys == both_day_readers[1] && days == both_day_readers[0]);
    assert(sends_exactly(days, day_rows, seq![Type::Int32]));
    assert(sends_exactly(day_keys, day_rows, seq![Type::Int32]));

    // The addresses in the state. They have two readers: the scan of the customers, and its
    // join.
    let all_addresses = match find_addresses_in_state(dispatcher, constants, tables) {
        Ok(found) => found,
        Err(_) => {
            return fail_plan(dispatcher, "a constant of the query cannot be read");
        },
    };
    let ghost address_rows = addresses_in_state(all_tables, given);
    let (mut address_readers, shared_addresses) = share_rows(all_addresses, 2);
    let ghost both_address_readers = address_readers@;
    let address_keys = address_readers.pop().unwrap();
    let addresses = address_readers.pop().unwrap();
    assert(address_keys == both_address_readers[1] && addresses == both_address_readers[0]);
    assert(sends_exactly(addresses, address_rows, types_of_addresses()));
    assert(sends_exactly(address_keys, address_rows, types_of_addresses()));

    // The customers who live in the state. They have two readers: what adds up the returns, to
    // know whose sums are wanted, and the join with these sums.
    let all_in_state = find_customers_in_state(
        dispatcher,
        tables,
        (address_keys, addresses),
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
    let all_sent = sum_returns_of_year(dispatcher, tables, (day_keys, days), wanted, Ghost(given));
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
    // The whole plan runs with the five sources that its readers take their rows from.
    let with_shared_customers = run_with_source(shared_of_customers, in_order);
    let with_sent = run_with_source(shared_sent, with_shared_customers);
    let with_customers = run_with_source(shared_in_state, with_sent);
    let with_addresses = run_with_source(shared_addresses, with_customers);
    let whole = run_with_source(shared_days, with_addresses);
    return_in_order(whole, Ghost(answers), Ghost(types_of_answer()))
}

} // verus!
