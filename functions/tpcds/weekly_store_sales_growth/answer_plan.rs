//! The chain that runs in place of the plan. The answer is in the order of the name of the
//! store, its id and the week, and a store without a name comes first. So the plan is first run
//! for the first four weeks of the stores without a name that have the smallest id
//! (`first_run.rs`), and the scan of the sales only decodes the sales of these stores in these
//! weeks and the ones a year later. If that gives as many rows as the query returns, no other
//! store or week is in the answer (`first_weeks_of_store.rs`). If it gives fewer, the plan is run for
//! all stores and weeks.
//!
//! `growth_of_some.rs` says what the plan returns for some of the stores and weeks, and
//! `pair_sums.rs` is the chain that finds it.

mod column_values;
mod date_lookup;
mod day_sales;
mod fallback_gate;
mod first_weeks_of_store;
mod first_run;
mod group_lost_rows;
mod group_sums;
mod growth_of_some;
mod kit_bound;
mod kit_compute;
mod kit_conditions;
mod kit_distinct_keys;
mod kit_expression;
mod kit_fail;
mod kit_filter;
mod kit_group;
mod kit_group_keys;
mod kit_join;
mod kit_join_conditions;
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
mod kit_union;
mod kit_value;
mod lost_by_column;
mod lost_rows_of_join;
mod merge_sums;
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
mod pair_sums;
mod plan_parts;
mod sale_rows;
mod share_with_two;
mod slots;
mod smallest_value;
mod sort_before_projection;
mod sum_sales;
mod wanted_dates;
mod weekly_sales;

use self::fallback_gate::{
    count_of, count_rows, create_gate, gate_for, let_through_gate, rows_through_gate, with_mark,
};
use self::first_weeks_of_store::{
    first_pairs, have_values, is_int32_or_null, key_and_id, one_column, rows_to_sort,
    seventeen_columns, sorted_rows_give_the_answer, three_columns, weeks_to_run_again,
};
use self::first_run::find_first_pairs;
use self::growth_of_some::{
    Read, have_weeks, is_number_or_null, is_text_or_null, pairs_of_plan,
};
use self::column_values::{all_are_wide, all_have, projected_are_wide, projected_have};
use self::kit_compute::compute_rows;
use self::kit_distinct_keys::scanned_numbers_are_numbers;
use self::kit_expression::{
    ExecExpression, arithmetic, cast, column, compare, constant, expression_views,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{projection_of_projection, return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::{ExecNumberType, int32_numbers};
use self::kit_scan::scan_rows;
use self::kit_share::run_with_source;
use self::kit_union::unite_rows;
use self::kit_value::{ExecValue, read_count_constant, read_int32_constant};
use self::pair_sums::{
    PairInputs, PairRows, create_pair_types, find_pairs, named_store_types, pair_types,
    store_id_types,
};
use self::plan_parts::{
    by_store_and_week, by_store_and_week_of_sums, first_column, first_ten_columns,
    growth_of_sums, is_in_first_months, is_in_later_months, store_and_growth, store_key_and_id,
    store_key_name_and_id, week_and_month, weekly_sums, weeks_of_dates,
};
use self::share_with_two::share_with_two;
use self::sort_before_projection::{
    order_as_their_sources, projection_can_follow_sort_and_limit, sends_one_of_more_answers,
};
use self::weekly_sales::{read_of, read_rows_are_summed_up};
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
use sql_semantics::pipeline::column_value::is_null_or;
use sql_semantics::query::{is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::expression::{CompareType, Expression, evaluate};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{evaluate_each, filter, project, read_columns};
use sql_semantics::sql::order::{Answers, limit, project_in_order, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The plan is what it makes of the sums of the weeks.
proof fn plan_is_growth_of_sums(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == growth_of_sums(
            weekly_sums(tables, constants),
            tables,
            constants,
        ),
{
}

/// The key, the name and the id of every store.
spec fn stores_of(tables: Seq<Rows>) -> Rows {
    project(tables[5], store_key_name_and_id())
}

/// The weeks of the dates in the later months, and of those in the first ones.
spec fn weeks_of(tables: Seq<Rows>, constants: Row) -> (Rows, Rows) {
    (
        weeks_of_dates(tables[2], is_in_later_months(constants)),
        weeks_of_dates(tables[4], is_in_first_months(constants)),
    )
}

/// What pivot knows about the rows of the stores is true for what is read of them.
proof fn stores_have_their_values(tables: &[Arc<ParquetTable>])
    requires
        tables.len() == table_count(),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].rows_by_row_group().len() && 0
                <= row < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].rows_by_row_group()[row_group][row],
            ),
    ensures
        ({
            let stores = stores_of(rows_of_tables(tables@));
            &&& all_are_wide(stores, 3)
            &&& all_have(stores, 0, is_number_or_null())
            &&& all_have(stores, 1, is_text_or_null())
            &&& all_have(stores, 2, is_text_or_null())
        }),
{
    let rows = rows_of_tables(tables@)[5];
    let row_groups = tables[5].rows_by_row_group();
    assert(rows == table_rows(row_groups));
    let has_values = |row: Row|
        {
            &&& row.len() == 29
            &&& is_number_or_null()(row[0])
            &&& is_text_or_null()(row[5])
            &&& is_text_or_null()(row[1])
        };
    assert forall|row_group: int, i: int|
        0 <= row_group < row_groups.len() && 0 <= i < row_groups[row_group].len() implies has_values(
        #[trigger] row_groups[row_group][i],
    ) by {
        let row = row_groups[row_group][i];
        assert(accepts_row(5, tables[5].rows_by_row_group()[row_group][i]));
        assert(is_null_or::<i32>(row, 0));
        assert(is_null_or::<&[u8]>(row, 5));
        assert(is_null_or::<&[u8]>(row, 1));
    }
    each_row_is_in_a_row_group(row_groups, has_values);
    assert(all_have(rows, 0, is_number_or_null()));
    assert(all_have(rows, 5, is_text_or_null()));
    assert(all_have(rows, 1, is_text_or_null()));
    projected_have(rows, store_key_name_and_id(), 0, 0, is_number_or_null());
    projected_have(rows, store_key_name_and_id(), 5, 1, is_text_or_null());
    projected_have(rows, store_key_name_and_id(), 1, 2, is_text_or_null());
    projected_are_wide(rows, store_key_name_and_id());
}

/// The week of a date is a number of 32 bits or NULL.
proof fn weeks_are_int32(table: &ParquetTable, conditions: Seq<Expression>)
    requires
        table.column_types().len() == 28,
        table.column_types()[4] == Type::Int32,
        table.column_types()[3] == Type::Int32,
    ensures
        have_weeks(weeks_of_dates(table_rows(table.rows_by_row_group()), conditions)),
        all_have(
            weeks_of_dates(table_rows(table.rows_by_row_group()), conditions),
            0,
            is_int32_or_null(),
        ),
{
    let columns = seq![4usize, 3usize];
    assert(read_columns(columns) =~= week_and_month());
    let dates = project(table_rows(table.rows_by_row_group()), week_and_month());
    let kept = filter(dates, conditions);
    assert forall|row: Row| #[trigger] kept.count(row) > 0 implies 0 <= 0 < row.len()
        && is_int32_or_null()(row[0]) by {
        assert(dates.count(row) > 0);
        scanned_numbers_are_numbers(table, columns, row);
        assert(table.column_types()[columns[0] as int] == Type::Int32);
        assert(is_null_or::<i32>(row, 0));
    }
    projected_have(kept, first_column(), 0, 0, is_int32_or_null());
    projected_are_wide(kept, first_column());
    let weeks = project(kept, first_column());
    assert forall|row: Row| #[trigger] weeks.count(row) > 0 implies 0 <= 0 < row.len()
        && is_number_or_null()(row[0]) by {
        assert(is_int32_or_null()(row[0]));
    }
}

/// The key and the id of a store are those columns of its key, name and id.
proof fn ids_are_read_of_stores(stores: Rows)
    ensures
        project(stores, store_key_and_id()) == project(
            project(stores, store_key_name_and_id()),
            key_and_id(),
        ),
{
    assert forall|row: Row| #[trigger]
        evaluate_each(key_and_id(), evaluate_each(store_key_name_and_id(), row)) == evaluate_each(
            store_key_and_id(),
            row,
        ) by {
        let read = evaluate_each(store_key_name_and_id(), row);
        assert(read[0] == evaluate(store_key_name_and_id()[0], row));
        assert(read[2] == evaluate(store_key_name_and_id()[2], row));
        assert(evaluate(key_and_id()[0], read) == read[0]);
        assert(evaluate(key_and_id()[1], read) == read[2]);
        assert(evaluate_each(key_and_id(), read) =~= evaluate_each(store_key_and_id(), row));
    }
    projection_of_projection(stores, store_key_name_and_id(), key_and_id(), store_key_and_id());
}

/// What is read of the tables has the values that the first run relies on.
proof fn read_rows_have_values(tables: &[Arc<ParquetTable>], constants: Row)
    requires
        accepts_constants(constants),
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
        tables[5] == tables[3],
    ensures
        ({
            let all_tables = rows_of_tables(tables@);
            have_values(
                read_of(all_tables, constants),
                weeks_of(all_tables, constants),
                stores_of(all_tables),
            )
        }),
{
    let all_tables = rows_of_tables(tables@);
    let read = read_of(all_tables, constants);
    let stores = stores_of(all_tables);
    assert(accepts_table_types(2, tables[2].column_types()));
    assert(accepts_table_types(4, tables[4].column_types()));
    assert(all_tables[2] == table_rows(tables[2].rows_by_row_group()));
    assert(all_tables[4] == table_rows(tables[4].rows_by_row_group()));
    assert(all_tables[3] == all_tables[5]);
    read_rows_are_summed_up(tables, constants);
    stores_have_their_values(tables);
    ids_are_read_of_stores(all_tables[5]);
    weeks_are_int32(&*tables[2], is_in_later_months(constants));
    weeks_are_int32(&*tables[4], is_in_first_months(constants));
    projected_have(stores, key_and_id(), 0, 0, is_number_or_null());
    projected_have(stores, key_and_id(), 2, 1, is_text_or_null());
    projected_are_wide(stores, key_and_id());
    assert(is_null_or::<i32>(constants, 10));
}

/// Whether the month of a date is one from `first` to `last`.
spec fn is_month_from(first: Expression, last: Expression) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(1)),
            compare_type: CompareType::GreaterEqual,
            right: Box::new(first),
        },
        Expression::Compare {
            left: Box::new(Expression::Column(1)),
            compare_type: CompareType::LessEqual,
            right: Box::new(last),
        },
    ]
}

/// Sends the week of each date of the table whose month is one from `first` to `last`.
fn find_weeks_of_months(
    dispatcher: &DataFlowDispatcher,
    dates: &Arc<ParquetTable>,
    first: ExecExpression,
    last: ExecExpression,
) -> (weeks: RecordBatchOperatorSpec)
    requires
        dates.column_types().len() == 28,
        dates.column_types()[4] == Type::Int32,
        dates.column_types()[3] == Type::Int32,
    ensures
        weeks.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            weeks,
            weeks_of_dates(table_rows(dates.rows_by_row_group()), is_month_from(first@, last@)),
            seq![Type::Int32],
        ),
{
    let ghost conditions_of_plan = is_month_from(first@, last@);
    let ghost rows = table_rows(dates.rows_by_row_group());
    let columns = vec![4, 3];
    let types = vec![Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= week_and_month());
        assert(pick_columns(dates.column_types(), columns@) =~= types@);
    }
    let scanned = scan_rows(dispatcher, dates, columns);
    assert(sends_exactly(scanned, project(rows, week_and_month()), types@));
    let conditions = vec![
        compare(column(1), CompareType::GreaterEqual, first),
        compare(column(1), CompareType::LessEqual, last),
    ];
    assert(expression_views(conditions@) =~= conditions_of_plan);
    let kept = keep_rows(scanned, conditions, &types);
    assert(sends_exactly(kept, filter(project(rows, week_and_month()), conditions_of_plan), types@));
    let week = vec![0];
    proof {
        assert(read_columns(week@) =~= first_column());
        assert(pick_columns(types@, week@) =~= seq![Type::Int32]);
    }
    pick_columns_of(kept, week, Ghost(types@))
}

/// Sends the week of each date whose month is one of the twelve after the first twelve.
fn find_later_weeks(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    dates: &Arc<ParquetTable>,
) -> (weeks: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        dates.column_types().len() == 28,
        dates.column_types()[4] == Type::Int32,
        dates.column_types()[3] == Type::Int32,
    ensures
        weeks.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            weeks,
            weeks_of_dates(
                table_rows(dates.rows_by_row_group()),
                is_in_later_months(constants.rows()[0]),
            ),
            seq![Type::Int32],
        ),
{
    let first_later_month = arithmetic(
        constant(read_int32_constant(constants, 0)),
        ArithmeticOperator::Add,
        constant(read_int32_constant(constants, 8)),
        int32_numbers(),
    );
    let last_later_month = arithmetic(
        constant(read_int32_constant(constants, 0)),
        ArithmeticOperator::Add,
        constant(read_int32_constant(constants, 9)),
        int32_numbers(),
    );
    assert(is_month_from(first_later_month@, last_later_month@) =~= is_in_later_months(
        constants.rows()[0],
    ));
    find_weeks_of_months(dispatcher, dates, first_later_month, last_later_month)
}

/// Sends the week of each date whose month is one of the twelve that begin with the month of
/// the query.
fn find_first_weeks(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    dates: &Arc<ParquetTable>,
) -> (weeks: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        dates.column_types().len() == 28,
        dates.column_types()[4] == Type::Int32,
        dates.column_types()[3] == Type::Int32,
    ensures
        weeks.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            weeks,
            weeks_of_dates(
                table_rows(dates.rows_by_row_group()),
                is_in_first_months(constants.rows()[0]),
            ),
            seq![Type::Int32],
        ),
{
    let first_month = read_int32_constant(constants, 0);
    let last_first_month = arithmetic(
        constant(read_int32_constant(constants, 0)),
        ArithmeticOperator::Add,
        constant(read_int32_constant(constants, 11)),
        int32_numbers(),
    );
    assert(is_month_from(Expression::Constant(first_month@), last_first_month@)
        =~= is_in_first_months(constants.rows()[0]));
    find_weeks_of_months(dispatcher, dates, constant(first_month), last_first_month)
}

/// `CAST(column `sum` AS DOUBLE) / CAST(column `other` AS DOUBLE)`
fn divide_sums(sum: usize, other: usize) -> (growth: ExecExpression)
    ensures
        growth@ == (Expression::Arithmetic {
            left: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(sum as int)),
                    target: NumberType::Double,
                },
            ),
            operator: ArithmeticOperator::Divide,
            right: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(other as int)),
                    target: NumberType::Double,
                },
            ),
            result: NumberType::Double,
        }),
{
    arithmetic(
        cast(column(sum), ExecNumberType::Double),
        ArithmeticOperator::Divide,
        cast(column(other), ExecNumberType::Double),
        ExecNumberType::Double,
    )
}

/// The pairs of the first run if there are enough, from the reader `counted` of how many they
/// are.
fn let_first_through(
    found: RecordBatchOperatorSpec,
    counted: RecordBatchOperatorSpec,
    least: usize,
    Ghost(found_rows): Ghost<Rows>,
) -> (passed: RecordBatchOperatorSpec)
    requires
        counted.worker_count() == found.worker_count(),
        sends_exactly(found, found_rows, pair_types()),
        sends_exactly(counted, count_of(found_rows), seq![Type::Int64]),
        least <= i64::MAX,
    ensures
        passed.worker_count() == found.worker_count(),
        sends_exactly(
            passed,
            rows_through_gate(
                found_rows,
                seventeen_columns(),
                gate_for(found_rows, least as int, true),
            ),
            pair_types(),
        ),
{
    let gate = create_gate(counted, least, true, Ghost(count_of(found_rows)));
    let types = create_pair_types();
    let outputs = vec![
        column(0),
        column(1),
        column(2),
        column(3),
        column(4),
        column(5),
        column(6),
        column(7),
        column(8),
        column(9),
        column(10),
        column(11),
        column(12),
        column(13),
        column(14),
        column(15),
        column(16),
        constant(ExecValue::Integer(0)),
    ];
    let kept = vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
    proof {
        assert(!types@.contains(Type::Variant));
        assert(read_columns(kept@) =~= seventeen_columns());
        assert(expression_views(outputs@) =~= with_mark(seventeen_columns()));
    }
    let_through_gate(
        found,
        gate,
        &types,
        outputs,
        kept,
        Ghost(found_rows),
        Ghost(gate_for(found_rows, least as int, true)),
    )
}

/// All of `weeks` if the first run has too few rows, and else none.
fn let_weeks_through(
    weeks: RecordBatchOperatorSpec,
    counted: RecordBatchOperatorSpec,
    least: usize,
    Ghost(week_rows): Ghost<Rows>,
    Ghost(found_rows): Ghost<Rows>,
) -> (passed: RecordBatchOperatorSpec)
    requires
        counted.worker_count() == weeks.worker_count(),
        sends_exactly(weeks, week_rows, seq![Type::Int32]),
        sends_exactly(counted, count_of(found_rows), seq![Type::Int64]),
        least <= i64::MAX,
    ensures
        passed.worker_count() == weeks.worker_count(),
        sends_exactly(
            passed,
            weeks_to_run_again(week_rows, found_rows, least as int),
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
        weeks,
        gate,
        &types,
        outputs,
        kept,
        Ghost(week_rows),
        Ghost(gate_for(found_rows, least as int, false)),
    )
}

/// The weeks that are left are weeks.
proof fn weeks_that_are_left_are_weeks(weeks: Rows, found: Rows, least: int)
    ensures
        all_are_wide(weeks_to_run_again(weeks, found, least), 1),
{
    projected_are_wide(
        filter(
            sql_semantics::sql::join::product(
                project(weeks, with_mark(one_column())),
                gate_for(found, least, false),
            ),
            fallback_gate::has_mark_of_gate(1),
        ),
        one_column(),
    );
}

/// The rows to sort: the pairs of the first run if they are enough, and else all pairs of the
/// plan.
fn find_rows_to_sort(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    least: usize,
) -> (sorted: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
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
        tables[5] == tables[3],
        least <= i64::MAX,
    ensures
        sorted.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sorted,
            rows_to_sort(
                read_of(rows_of_tables(tables@), constants.rows()[0]),
                weeks_of(rows_of_tables(tables@), constants.rows()[0]),
                stores_of(rows_of_tables(tables@)),
                least as int,
            ),
            pair_types(),
        ),
{
    let ghost given = constants.rows()[0];
    let ghost all_tables = rows_of_tables(tables@);
    let ghost read = read_of(all_tables, given);
    let ghost weeks = weeks_of(all_tables, given);
    let ghost store_rows = stores_of(all_tables);
    proof {
        read_rows_have_values(tables, given);
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(accepts_table_types(5, tables[5].column_types()));
        assert(all_tables[2] == table_rows(tables[2].rows_by_row_group()));
        assert(all_tables[4] == table_rows(tables[4].rows_by_row_group()));
        assert(all_tables[5] == table_rows(tables[5].rows_by_row_group()));
    }

    // The small tables, which both runs read.
    let columns = vec![0, 5, 1];
    proof {
        assert(read_columns(columns@) =~= store_key_name_and_id());
        assert(pick_columns(tables[5].column_types(), columns@) =~= named_store_types());
    }
    let all_stores = scan_rows(dispatcher, &tables[5], columns);
    assert(sends_exactly(all_stores, store_rows, named_store_types()));
    let (stores_of_first, stores_again, shared_stores) = share_with_two(all_stores);
    let later = find_later_weeks(dispatcher, constants, &tables[2]);
    let first = find_first_weeks(dispatcher, constants, &tables[4]);
    assert(sends_exactly(later, weeks.0, seq![Type::Int32]));
    assert(sends_exactly(first, weeks.1, seq![Type::Int32]));
    let (later_of_first, all_later, shared_later) = share_with_two(later);
    let (first_of_first, all_first, shared_first) = share_with_two(first);

    // The first run.
    let found = find_first_pairs(
        dispatcher,
        constants,
        tables,
        (later_of_first, first_of_first, stores_of_first),
        Ghost(weeks),
        Ghost(store_rows),
    );
    let ghost found_rows = first_pairs(read, weeks, store_rows);
    assert(sends_exactly(found, found_rows, pair_types()));
    let (found_to_pass, found_to_count, shared_found) = share_with_two(found);
    let types = create_pair_types();
    let counted = count_rows(found_to_count, &types, Ghost(found_rows));
    let (count_for_first, count_for_weeks, shared_count) = share_with_two(counted);
    let (count_for_later_weeks, count_for_first_weeks, shared_week_count) = share_with_two(
        count_for_weeks,
    );
    let passed = let_first_through(found_to_pass, count_for_first, least, Ghost(found_rows));

    // The second run, which has no week and so reads no sale if the first one is enough.
    let later_again = let_weeks_through(
        all_later,
        count_for_later_weeks,
        least,
        Ghost(weeks.0),
        Ghost(found_rows),
    );
    let first_again = let_weeks_through(
        all_first,
        count_for_first_weeks,
        least,
        Ghost(weeks.1),
        Ghost(found_rows),
    );
    let (stores_to_pick, stores_to_join, shared_again) = share_with_two(stores_again);
    let (stores_with_keys, stores_with_ids, shared_to_pick) = share_with_two(stores_to_pick);
    let (key_columns, id_columns) = (vec![0], vec![0, 2]);
    proof {
        assert(read_columns(key_columns@) =~= one_column());
        assert(pick_columns(named_store_types(), key_columns@) =~= seq![Type::Int32]);
        assert(read_columns(id_columns@) =~= key_and_id());
        assert(pick_columns(named_store_types(), id_columns@) =~= store_id_types());
        weeks_that_are_left_are_weeks(weeks.0, found_rows, least as int);
        weeks_that_are_left_are_weeks(weeks.1, found_rows, least as int);
    }
    let keys = pick_columns_of(stores_with_keys, key_columns, Ghost(named_store_types()));
    let store_ids = pick_columns_of(stores_with_ids, id_columns, Ghost(named_store_types()));
    let ghost rows_again = PairRows {
        weeks: (
            weeks_to_run_again(weeks.0, found_rows, least as int),
            weeks_to_run_again(weeks.1, found_rows, least as int),
        ),
        keys: project(store_rows, one_column()),
        store_ids: read.store_ids,
        stores: store_rows,
    };
    let inputs = PairInputs {
        later_weeks: later_again,
        first_weeks: first_again,
        keys,
        store_ids,
        stores: stores_to_join,
    };
    let pairs_again = find_pairs(dispatcher, constants, tables, inputs, Ghost(rows_again));

    // Both together: one of the two has no rows.
    let both = unite_rows(passed, pairs_again, &types);
    let with_picked = run_with_source(shared_to_pick, both);
    let with_again = run_with_source(shared_again, with_picked);
    let with_week_count = run_with_source(shared_week_count, with_again);
    let with_count = run_with_source(shared_count, with_week_count);
    let with_found = run_with_source(shared_found, with_count);
    let with_first = run_with_source(shared_first, with_found);
    let with_later = run_with_source(shared_later, with_first);
    run_with_source(shared_stores, with_later)
}

/// The answers that come from sorting `pairs`, cutting them, and then calculating the ratios.
spec fn answers_from(pairs: Rows, row_count: int, skipped: int) -> Answers {
    project_in_order(
        project_in_order(
            limit(
                sort(pairs, by_store_and_week_of_sums()),
                Value::Integer(row_count),
                Value::Integer(skipped),
            ),
            store_and_growth(),
        ),
        first_ten_columns(),
    )
}

/// The order reads the same three values before and after the ratios are calculated.
proof fn growth_keeps_the_order(pairs: Rows)
    ensures
        order_as_their_sources(
            pairs,
            store_and_growth(),
            by_store_and_week(),
            by_store_and_week_of_sums(),
        ),
{
    let keys = by_store_and_week_of_sums();
    assert forall|k: int, row: Row| 0 <= k < 3 && pairs.count(row) > 0 implies #[trigger] evaluate(
        by_store_and_week()[k].expression,
        evaluate_each(store_and_growth(), row),
    ) == evaluate(keys[k].expression, row) by {
        assert(evaluate_each(store_and_growth(), row)[k] == evaluate(store_and_growth()[k], row));
    }
}

/// The first of the sorted pairs, once the ratios are calculated, are the first of all ratios.
proof fn ratios_of_first_pairs_are_first(
    pairs: Rows,
    (row_count, skipped): (int, int),
    source: Seq<Row>,
)
    requires
        0 <= row_count,
        0 <= skipped,
        limit(
            sort(pairs, by_store_and_week_of_sums()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(source),
    ensures
        limit(
            sort(project(pairs, store_and_growth()), by_store_and_week()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(source.map_values(|row: Row| evaluate_each(store_and_growth(), row))),
{
    let (row_limit, skipped_rows) = (Value::Integer(row_count), Value::Integer(skipped));
    let keys = by_store_and_week_of_sums();
    let first = source.map_values(|row: Row| evaluate_each(store_and_growth(), row));
    let in_order = limit(sort(pairs, keys), row_limit, skipped_rows);
    assert(in_order(source));
    assert(project_in_order(in_order, store_and_growth())(first));
    growth_keeps_the_order(pairs);
    projection_can_follow_sort_and_limit(
        pairs,
        store_and_growth(),
        by_store_and_week(),
        keys,
        row_limit,
        skipped_rows,
        first,
    );
}

/// The answers that come from the rows that the chain sorts are answers of the plan, which
/// finds the pairs of all stores and weeks, and calculates the ratios of all of them before it
/// sorts them.
proof fn sorted_pairs_give_the_answers(
    read: Read,
    weeks: (Rows, Rows),
    store_rows: Rows,
    (row_count, skipped): (int, int),
)
    requires
        have_values(read, weeks, store_rows),
        0 <= row_count,
        0 <= skipped,
    ensures
        forall|output: Seq<Row>| #[trigger]
            answers_from(
                rows_to_sort(read, weeks, store_rows, row_count + skipped),
                row_count,
                skipped,
            )(output) ==> project_in_order(
                limit(
                    sort(
                        project(pairs_of_plan(read, weeks, store_rows), store_and_growth()),
                        by_store_and_week(),
                    ),
                    Value::Integer(row_count),
                    Value::Integer(skipped),
                ),
                first_ten_columns(),
            )(output),
{
    let (row_limit, skipped_rows) = (Value::Integer(row_count), Value::Integer(skipped));
    let keys = by_store_and_week_of_sums();
    let both_rows = pairs_of_plan(read, weeks, store_rows);
    let rows_sent = rows_to_sort(read, weeks, store_rows, row_count + skipped);
    let found_in_order = limit(sort(rows_sent, keys), row_limit, skipped_rows);
    let growth_in_order = project_in_order(found_in_order, store_and_growth());
    let sorted_answers = limit(
        sort(project(both_rows, store_and_growth()), by_store_and_week()),
        row_limit,
        skipped_rows,
    );
    assert forall|output: Seq<Row>| #[trigger]
        answers_from(rows_sent, row_count, skipped)(output) implies project_in_order(
        sorted_answers,
        first_ten_columns(),
    )(output) by {
        let first = choose|first: Seq<Row>| #[trigger]
            growth_in_order(first) && output == first.map_values(
                |row: Row| evaluate_each(first_ten_columns(), row),
            );
        let source = choose|source: Seq<Row>| #[trigger]
            found_in_order(source) && first == source.map_values(
                |row: Row| evaluate_each(store_and_growth(), row),
            );
        sorted_rows_give_the_answer(read, weeks, store_rows, (row_count, skipped), source);
        ratios_of_first_pairs_are_first(both_rows, (row_count, skipped), source);
        assert(sorted_answers(first));
    }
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
        tables[2] == tables[0],
        tables[4] == tables[0],
        tables[5] == tables[3],
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> is_an_answer(
                sent,
                plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
            ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let ghost sums = weekly_sums(all_tables, given);
    let ghost read = read_of(all_tables, given);
    let ghost weeks = weeks_of(all_tables, given);
    let ghost store_rows = stores_of(all_tables);
    let ghost both_rows = pairs_of_plan(read, weeks, store_rows);
    let row_count = read_count_constant(constants, 12);
    let offset = read_count_constant(constants, 13);
    if offset > i64::MAX as usize - row_count {
        return fail_plan(dispatcher, "the limit and the offset are too large together");
    }
    let types = create_pair_types();
    let rows = find_rows_to_sort(dispatcher, constants, tables, row_count + offset);
    let ghost rows_sent = rows_to_sort(read, weeks, store_rows, row_count + offset);

    // The first rows in the order of the stores and weeks. The order reads the name, the id
    // and the week, which the ratios below pass on as they are, so the rows are sorted and cut
    // before the ratios are calculated: only the rows that are sent get their ratios.
    let order = vec![
        OrderBy::new(16, false, true),
        OrderBy::new(0, false, true),
        OrderBy::new(8, false, true),
    ];
    let ghost source_keys = sort_keys(order@);
    assert(source_keys =~= by_store_and_week_of_sums());
    let sorted = sort_and_limit_rows(rows, order, row_count, offset, Ghost(types@));
    let ghost found_in_order = limit(sort(rows_sent, source_keys), given[12], given[13]);
    assert(sends_in_order(sorted, found_in_order, types@));

    // How much each of the first sums is of the later sum, with the name of the store first.
    let growth_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Float64,
        Type::Float64,
        Type::Float64,
        Type::Float64,
        Type::Float64,
        Type::Float64,
        Type::Float64,
    ];
    let outputs = vec![
        column(16),
        column(0),
        column(8),
        divide_sums(9, 1),
        divide_sums(10, 2),
        divide_sums(11, 3),
        divide_sums(12, 4),
        divide_sums(13, 5),
        divide_sums(14, 6),
        divide_sums(15, 7),
    ];
    assert(expression_views(outputs@) =~= store_and_growth());
    let growth = compute_rows(sorted, outputs, &types, &growth_types);
    let ghost growth_in_order = project_in_order(found_in_order, store_and_growth());
    assert(sends_in_order(growth, growth_in_order, growth_types@));
    let picked = vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9];
    proof {
        assert(read_columns(picked@) =~= first_ten_columns());
    }
    let ghost answer_types = pick_columns(growth_types@, picked@);
    let ordered = pick_columns_of(growth, picked, Ghost(growth_types@));
    let ghost sent_answers = project_in_order(growth_in_order, first_ten_columns());
    assert(sends_in_order(ordered, sent_answers, answer_types));

    // What is sent like that is an answer of the plan, which finds the pairs of all stores and
    // weeks, and calculates the ratios of all of them before it sorts them.
    let ghost growth_rows = project(both_rows, store_and_growth());
    let ghost sorted_answers = limit(sort(growth_rows, by_store_and_week()), given[12], given[13]);
    let ghost answers = project_in_order(sorted_answers, first_ten_columns());
    proof {
        plan_is_growth_of_sums(all_tables, given, functions@);
        read_rows_have_values(tables, given);
        read_rows_are_summed_up(tables, given);
        assert(answers == growth_of_sums(sums, all_tables, given));
        sorted_pairs_give_the_answers(
            read,
            weeks,
            store_rows,
            (row_count as int, offset as int),
        );
        assert(sent_answers == answers_from(rows_sent, row_count as int, offset as int));
        sends_one_of_more_answers(ordered, sent_answers, answers, answer_types);
    }
    return_in_order(ordered, Ghost(answers), Ghost(answer_types))
}

} // verus!
