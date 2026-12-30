//! The chain that runs in place of the plan: every step of the plan, one after the other, but
//! over fewer returns and fewer customers.
//!
//! The plan sums up the returns of a year for each customer and store, and only then keeps the
//! sums of the stores of one state. Here the scan of the returns only sends the returns to a
//! store of the state on a day of the year, so the sums are those of such stores only.
//! `other_stores` shows that the plan makes the same answer of them.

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
mod other_stores;
mod kit_distinct_keys;
mod page_key_tables;
mod page_differences;
mod page_sparse_keys;
mod page_runs;
mod page_levels;
mod page_level_counts;
mod page_column_rows;
mod page_key_chains;
mod page_key_rows;
mod page_prune_row_groups;
mod page_ranges;
mod page_requested_ranges;
mod page_select_for_plan;
mod page_select_requested;
mod page_select_rows;
mod plan_parts;

use self::kit_compute::compute_rows;
use self::kit_expression::{
    ExecExpression, arithmetic, cast, column, compare, constant, expression_views, read_constant,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, distinct_rows, group_functions, group_rows, group_types};
use self::kit_group_columns::distinct_is_an_aggregate;
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_kinds::left_join_on_equal_columns;
use self::kit_joined_keys::projected_row_has_all_columns;
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::ExecNumberType;
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_value::{read_count_constant, read_int32_constant};
use self::other_stores::{
    keys_of_wanted, other_returns_do_not_matter, sums_of_wanted, wanted_returns,
};
use self::page_select_for_plan::select_rows_with_keys;
use self::plan_parts::{
    all_customers, answers_of, answers_of_sums, averaged_stores, by_id, customer_and_store,
    day_customer_store_and_amount, days_of_year, first_four, first_ids, first_three,
    id_store_and_sum, id_sum_and_most, ids_above_most, is_customer_of_sum, is_day_of_return,
    is_in_state, is_in_year, is_more_than_most, is_store_of_most, is_store_of_sum, key_and_id,
    key_and_state, key_and_year, most_and_store, most_of_stores, only_first, only_second,
    return_after_day, returns_on_days, store_and_average, store_sum_and_store, stores_in_state,
    stores_with_sums, sum_and_count, sum_of_amounts, sums_of_stores, sums_of_year,
    sums_to_average, sums_with_ids,
};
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
use sql_semantics::query::{is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::{left_join, product};
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{distinct, filter, project, read_columns};
use sql_semantics::sql::order::project_in_order;
use sql_semantics::sql::value::{Row, Rows};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The plan is what it makes of the sums of the year.
proof fn plan_is_made_of_sums(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == answers_of_sums(
            sums_of_year(tables, constants),
            tables,
            constants,
        ),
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

/// The types of a return as the scan sends it: its day, customer and store, and its amount.
spec fn types_of_returns() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }]
}

/// The types of a sum: customer, store and sum.
spec fn types_of_sums() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Decimal { precision: 38, scale: 2 }]
}

/// The types of a sum of a store of the state: customer, store, sum and the key of the store.
spec fn types_of_store_sums() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Decimal { precision: 38, scale: 2 }, Type::Int32]
}

/// The types of a sum with the id of its customer: id, store and sum.
spec fn types_with_ids() -> Seq<Type> {
    seq![Type::Utf8, Type::Int32, Type::Decimal { precision: 38, scale: 2 }]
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
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(rows_of_tables(tables@)[1] == table_rows(tables[1].rows_by_row_group()));
    }
    let columns = vec![0, 6];
    let types = vec![Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_and_year());
        assert(pick_columns(tables[1].column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, &tables[1], columns);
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

/// The keys of the stores in the state that is asked for, from the table of stores.
fn find_stores_in_state(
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
                stores_in_state(rows_of_tables(tables@), constants.rows()[0]),
                seq![Type::Int32],
            )
        },
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(rows_of_tables(tables@)[3] == table_rows(tables[3].rows_by_row_group()));
    }
    let columns = vec![0, 24];
    let types = vec![Type::Int32, Type::Utf8];
    proof {
        assert(read_columns(columns@) =~= key_and_state());
        assert(pick_columns(tables[3].column_types(), columns@) =~= types@);
    }
    let all_stores = scan_rows(dispatcher, &tables[3], columns);
    let conditions = vec![
        compare(column(1), CompareType::Equal, read_constant(constants, 1, &Type::Utf8)?),
    ];
    assert(expression_views(conditions@) =~= is_in_state(given));
    let kept_stores = keep_rows(all_stores, conditions, &types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_first());
        assert(pick_columns(types@, columns@) =~= seq![Type::Int32]);
    }
    Ok(pick_columns_of(kept_stores, columns, Ghost(types@)))
}

/// The returns to a store of the state on a day of the year. The stores come first, because
/// the fewest returns pass them. The returns are stored by their day, so the row groups without
/// a day of the year are left out as a whole.
fn scan_wanted_returns(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    (stores, days): (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    Ghost(given): Ghost<Row>,
) -> (some_returns: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        stores.worker_count() == worker_count(*dispatcher),
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(stores, stores_in_state(rows_of_tables(tables@), given), seq![Type::Int32]),
        sends_exactly(days, days_of_year(rows_of_tables(tables@), given), seq![Type::Int32]),
    ensures
        some_returns.worker_count() == worker_count(*dispatcher),
        sends_exactly(some_returns, wanted_returns(rows_of_tables(tables@), given), types_of_returns()),
{
    let ghost all_tables = rows_of_tables(tables@);
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(all_tables[0] == table_rows(tables[0].rows_by_row_group()));
    }
    let columns = vec![0, 3, 7, 11];
    let types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
    ];
    proof {
        assert(read_columns(columns@) =~= day_customer_store_and_amount());
        assert(pick_columns(tables[0].column_types(), columns@) =~= types@);
        assert(types@ =~= types_of_returns());
    }
    let ghost key_rows = keys_of_wanted(all_tables, given);
    let ghost key_types = seq![seq![Type::Int32], seq![Type::Int32]];
    let ghost key_chains = seq![stores, days];
    let chains_with_keys = vec![stores, days];
    let (key_columns, filter_columns) = (vec![0, 0], vec![2, 0]);
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize, 0usize]);
        assert(filter_columns@ =~= seq![2usize, 0usize]);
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

/// The sum of the sums of a store divided by their count, as floats.
fn divide_sum_by_count() -> (average: ExecExpression)
    ensures
        average@ == store_and_average()[1],
{
    arithmetic(
        cast(column(1), ExecNumberType::Double),
        ArithmeticOperator::Divide,
        cast(column(2), ExecNumberType::Double),
        ExecNumberType::Double,
    )
}

/// For each store of the sums that `to_average` sends, the average of its sums times the
/// factor of the query, and then the store.
fn find_most_of_stores(
    to_average: RecordBatchOperatorSpec,
    constants: &RecordBatch,
    Ghost(rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        sends_exactly(
            to_average,
            rows,
            seq![Type::Int32, Type::Decimal { precision: 38, scale: 2 }, Type::Int32],
        ),
    ensures
        result matches Ok(most) ==> {
            &&& most.worker_count() == to_average.worker_count()
            &&& sends_exactly(
                most,
                most_of_stores(rows, constants.rows()[0]),
                seq![Type::Float64, Type::Int32],
            )
        },
{
    let ghost given = constants.rows()[0];
    let types = vec![Type::Int32, Type::Decimal { precision: 38, scale: 2 }, Type::Int32];
    assert(types@ =~= seq![Type::Int32, Type::Decimal { precision: 38, scale: 2 }, Type::Int32]);
    let keys = vec![0];
    let functions = vec![GroupFunction::Sum(1), GroupFunction::Count(1)];
    let sum_types = vec![Type::Int32, Type::Decimal { precision: 38, scale: 2 }, Type::Int64];
    proof {
        assert(read_columns(keys@) =~= only_first());
        assert(group_functions(functions@, types@) =~= sum_and_count());
        assert(group_types(types@, keys@, functions@) =~= sum_types@);
    }
    let summed = group_rows(to_average, keys, functions, &types);
    assert(sends_exactly(summed, aggregate(rows, only_first(), sum_and_count()), sum_types@));
    let outputs = vec![column(0), divide_sum_by_count()];
    assert(expression_views(outputs@) =~= store_and_average());
    let average_types = vec![Type::Int32, Type::Float64];
    let averages = compute_rows(summed, outputs, &sum_types, &average_types);
    let factor = read_constant(constants, 2, &Type::Float64)?;
    let outputs = vec![
        arithmetic(column(1), ArithmeticOperator::Multiply, factor, ExecNumberType::Double),
        column(0),
    ];
    assert(expression_views(outputs@) =~= most_and_store(given));
    let most_types = vec![Type::Float64, Type::Int32];
    assert(most_types@ =~= seq![Type::Float64, Type::Int32]);
    Ok(compute_rows(averages, outputs, &average_types, &most_types))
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
        plan_is_made_of_sums(all_tables, given, functions@);
        assert(all_tables[0] == table_rows(tables[0].rows_by_row_group()));
        each_row_is_in_a_row_group(tables[0].rows_by_row_group(), |row: Row| accepts_row(0, row));
        other_returns_do_not_matter(all_tables, given);
    }
    let row_count = read_count_constant(constants, 3);
    let offset = read_count_constant(constants, 4);
    let key_type = vec![Type::Int32];
    assert(key_type@ =~= seq![Type::Int32]);

    // The days of the year and the stores of the state. Each is read once and has two readers:
    // the scan of the returns, and its join.
    let ghost day_rows = days_of_year(all_tables, given);
    let ghost store_rows = stores_in_state(all_tables, given);
    let all_days = find_days_of_year(dispatcher, constants, tables);
    let (mut day_readers, shared_days) = share_rows(all_days, 2);
    let ghost both_day_readers = day_readers@;
    let day_keys = day_readers.pop().unwrap();
    let days = day_readers.pop().unwrap();
    assert(day_keys == both_day_readers[1] && days == both_day_readers[0]);
    assert(sends_exactly(days, day_rows, key_type@));
    assert(sends_exactly(day_keys, day_rows, key_type@));
    let all_stores = match find_stores_in_state(dispatcher, constants, tables) {
        Ok(found) => found,
        Err(_) => {
            return fail_plan(dispatcher, "a constant of the query cannot be read");
        },
    };
    let (mut store_readers, shared_stores) = share_rows(all_stores, 2);
    let ghost both_store_readers = store_readers@;
    let store_keys = store_readers.pop().unwrap();
    let stores = store_readers.pop().unwrap();
    assert(store_keys == both_store_readers[1] && stores == both_store_readers[0]);
    assert(sends_exactly(stores, store_rows, key_type@));
    assert(sends_exactly(store_keys, store_rows, key_type@));

    // The wanted returns with their day, and their sums for each customer and store.
    let some_returns = scan_wanted_returns(dispatcher, tables, (store_keys, day_keys), Ghost(given));
    let return_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
    ];
    assert(return_types@ =~= types_of_returns());
    let ghost return_rows = wanted_returns(all_tables, given);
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
        assert(pick_columns(return_types@, kept@) + pick_columns(key_type@, kept_of_days@)
            =~= returned_types@);
    }
    let returned = join_on_equal_columns(
        some_returns,
        days,
        (&return_types, &key_type),
        (keys, keys_of_days),
        (kept, kept_of_days),
    );
    let ghost returned_rows = returns_on_days(return_rows, day_rows);
    assert(sends_exactly(returned, returned_rows, returned_types@));
    let keys = vec![0, 1];
    let functions_of_sums = vec![GroupFunction::Sum(2)];
    let sum_types = vec![Type::Int32, Type::Int32, Type::Decimal { precision: 38, scale: 2 }];
    proof {
        assert(read_columns(keys@) =~= customer_and_store());
        assert(group_functions(functions_of_sums@, returned_types@) =~= sum_of_amounts());
        assert(group_types(returned_types@, keys@, functions_of_sums@) =~= sum_types@);
        assert(sum_types@ =~= types_of_sums());
    }
    let grouped = group_rows(returned, keys, functions_of_sums, &returned_types);
    let columns = vec![0, 1, 2];
    proof {
        assert(read_columns(columns@) =~= first_three());
        assert(pick_columns(sum_types@, columns@) =~= sum_types@);
    }
    let all_sums = pick_columns_of(grouped, columns, Ghost(sum_types@));
    let ghost sum_rows = sums_of_wanted(all_tables, given);
    assert(sends_exactly(all_sums, sum_rows, sum_types@));
    let (mut sum_readers, shared_sums) = share_rows(all_sums, 2);
    let ghost both_sum_readers = sum_readers@;
    let sums_to_rate = sum_readers.pop().unwrap();
    let sums = sum_readers.pop().unwrap();
    assert(sums_to_rate == both_sum_readers[1] && sums == both_sum_readers[0]);
    assert(sends_exactly(sums, sum_rows, sum_types@));
    assert(sends_exactly(sums_to_rate, sum_rows, sum_types@));

    // The sums of the stores of the state.
    let (keys, keys_of_stores) = (vec![1], vec![0]);
    let (kept, kept_of_stores) = (vec![0, 1, 2], vec![0]);
    let of_store_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Int32,
    ];
    proof {
        assert(equal_columns(keys@, 3, keys_of_stores@) =~= is_store_of_sum());
        assert(joined_columns(kept@, 3, kept_of_stores@) =~= first_four());
        assert(pick_columns(sum_types@, kept@) + pick_columns(key_type@, kept_of_stores@)
            =~= of_store_types@);
        assert(of_store_types@ =~= types_of_store_sums());
    }
    let all_of_stores = join_on_equal_columns(
        sums,
        stores,
        (&sum_types, &key_type),
        (keys, keys_of_stores),
        (kept, kept_of_stores),
    );
    let ghost of_store_rows = sums_of_stores(sum_rows, store_rows);
    assert(sends_exactly(all_of_stores, of_store_rows, of_store_types@));
    let of_stores = all_of_stores;

    // Each of these sums with the id of its customer.
    let columns = vec![0, 1];
    let customer_types = vec![Type::Int32, Type::Utf8];
    proof {
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(all_tables[2] == table_rows(tables[2].rows_by_row_group()));
        assert(read_columns(columns@) =~= key_and_id());
        assert(pick_columns(tables[2].column_types(), columns@) =~= customer_types@);
    }
    let customers = scan_rows(dispatcher, &tables[2], columns);
    let ghost customer_rows = all_customers(all_tables);
    let (keys, keys_of_sums) = (vec![0], vec![0]);
    let (kept, kept_of_sums) = (vec![1], vec![1, 2]);
    let with_id_types = vec![Type::Utf8, Type::Int32, Type::Decimal { precision: 38, scale: 2 }];
    proof {
        assert(equal_columns(keys@, 2, keys_of_sums@) =~= is_customer_of_sum());
        assert(joined_columns(kept@, 2, kept_of_sums@) =~= id_store_and_sum());
        assert(pick_columns(customer_types@, kept@) + pick_columns(of_store_types@, kept_of_sums@)
            =~= with_id_types@);
        assert(with_id_types@ =~= types_with_ids());
    }
    let all_with_ids = join_on_equal_columns(
        customers,
        of_stores,
        (&customer_types, &of_store_types),
        (keys, keys_of_sums),
        (kept, kept_of_sums),
    );
    let ghost with_id_rows = sums_with_ids(all_tables, of_store_rows);
    assert(sends_exactly(all_with_ids, with_id_rows, with_id_types@));
    let (mut with_id_readers, shared_with_ids) = share_rows(all_with_ids, 2);
    let ghost both_with_id_readers = with_id_readers@;
    let with_ids_to_rate = with_id_readers.pop().unwrap();
    let with_ids = with_id_readers.pop().unwrap();
    assert(with_ids_to_rate == both_with_id_readers[1] && with_ids == both_with_id_readers[0]);
    assert(sends_exactly(with_ids, with_id_rows, with_id_types@));
    assert(sends_exactly(with_ids_to_rate, with_id_rows, with_id_types@));

    // The stores that these sums are of, and for each of them the most that a customer can
    // have returned without being in the answer.
    let columns = vec![1];
    proof {
        assert(read_columns(columns@) =~= only_second());
        assert(pick_columns(with_id_types@, columns@) =~= key_type@);
    }
    let stores_of_sums = pick_columns_of(with_ids_to_rate, columns, Ghost(with_id_types@));
    let ghost stores_of_sum_rows = project(with_id_rows, only_second());
    let keys = vec![0];
    proof {
        assert(pick_columns(key_type@, keys@) =~= key_type@);
        assert forall|row: Row| #[trigger] stores_of_sum_rows.count(row) > 0 implies row.len()
            == keys@.len() by {
            projected_row_has_all_columns(with_id_rows, only_second(), row);
        }
        distinct_is_an_aggregate(stores_of_sum_rows, keys@);
    }
    let rated_stores = distinct_rows(stores_of_sums, keys, &key_type);
    let ghost rated_store_rows = stores_with_sums(with_id_rows);
    assert(sends_exactly(rated_stores, rated_store_rows, key_type@));
    assert(rated_store_rows == averaged_stores(sum_rows, all_tables, given));
    let (keys, keys_of_rated) = (vec![1], vec![0]);
    let (kept, kept_of_rated) = (vec![1, 2], vec![0]);
    let to_average_types = vec![
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Int32,
    ];
    proof {
        assert(equal_columns(keys@, 3, keys_of_rated@) =~= is_store_of_sum());
        assert(joined_columns(kept@, 3, kept_of_rated@) =~= store_sum_and_store());
        assert(pick_columns(sum_types@, kept@) + pick_columns(key_type@, kept_of_rated@)
            =~= to_average_types@);
        assert(to_average_types@ =~= seq![
            Type::Int32,
            Type::Decimal { precision: 38, scale: 2 },
            Type::Int32,
        ]);
    }
    let to_average = join_on_equal_columns(
        sums_to_rate,
        rated_stores,
        (&sum_types, &key_type),
        (keys, keys_of_rated),
        (kept, kept_of_rated),
    );
    let ghost to_average_rows = sums_to_average(sum_rows, rated_store_rows);
    assert(sends_exactly(to_average, to_average_rows, to_average_types@));
    let most = match find_most_of_stores(to_average, constants, Ghost(to_average_rows)) {
        Ok(found) => found,
        Err(_) => {
            return fail_plan(dispatcher, "a constant of the query cannot be read");
        },
    };
    let most_types = vec![Type::Float64, Type::Int32];
    assert(most_types@ =~= seq![Type::Float64, Type::Int32]);
    let ghost most_rows = most_of_stores(to_average_rows, given);
    assert(sends_exactly(most, most_rows, most_types@));

    // The ids of the customers whose sum is more than the most of its store.
    let (keys, keys_of_most) = (vec![1], vec![1]);
    let (kept, kept_of_most) = (vec![0, 2], vec![0]);
    let compared_types = vec![
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Float64,
    ];
    proof {
        assert(equal_columns(keys@, 3, keys_of_most@) =~= is_store_of_most());
        assert(joined_columns(kept@, 3, kept_of_most@) =~= id_sum_and_most());
        assert(pick_columns(most_types@, kept_of_most@) =~= seq![Type::Float64]);
        assert(pick_columns(with_id_types@, kept@) + pick_columns(most_types@, kept_of_most@)
            =~= compared_types@);
    }
    let compared = left_join_on_equal_columns(
        with_ids,
        most,
        (&with_id_types, &most_types),
        (keys, keys_of_most),
        (kept, kept_of_most),
    );
    let ghost compared_rows = project(
        left_join(with_id_rows, most_rows, is_store_of_most(), 2),
        id_sum_and_most(),
    );
    assert(sends_exactly(compared, compared_rows, compared_types@));
    let conditions = vec![
        compare(cast(column(1), ExecNumberType::Double), CompareType::Greater, column(2)),
    ];
    assert(expression_views(conditions@) =~= is_more_than_most());
    let above = keep_rows(compared, conditions, &compared_types);
    let columns = vec![0];
    let id_type = vec![Type::Utf8];
    proof {
        assert(read_columns(columns@) =~= only_first());
        assert(pick_columns(compared_types@, columns@) =~= id_type@);
    }
    let ids_of_above = pick_columns_of(above, columns, Ghost(compared_types@));
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_first());
        assert(pick_columns(id_type@, columns@) =~= id_type@);
    }
    let ids = pick_columns_of(ids_of_above, columns, Ghost(id_type@));
    let ghost id_rows = ids_above_most(with_id_rows, most_rows);
    assert(sends_exactly(ids, id_rows, id_type@));

    // The first of them in the order of the ids.
    let order = vec![OrderBy::new(0, false, false)];
    assert(sort_keys(order@) =~= by_id());
    let sorted = sort_and_limit_rows(ids, order, row_count, offset, Ghost(id_type@));
    assert(sends_in_order(sorted, first_ids(id_rows, given), id_type@));
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_first());
        assert(pick_columns(id_type@, columns@) =~= id_type@);
    }
    let in_order = pick_columns_of(sorted, columns, Ghost(id_type@));
    let ghost answers = answers_of(of_store_rows, to_average_rows, all_tables, given);
    assert(sends_in_order(in_order, answers, id_type@));
    assert(answers == answers_of_sums(sum_rows, all_tables, given));
    // The whole plan runs with the four sources that its readers take their rows from.
    let with_shared_ids = run_with_source(shared_with_ids, in_order);
    let with_sums = run_with_source(shared_sums, with_shared_ids);
    let with_stores = run_with_source(shared_stores, with_sums);
    let whole = run_with_source(shared_days, with_stores);
    return_in_order(whole, Ghost(answers), Ghost(id_type@))
}

} // verus!
