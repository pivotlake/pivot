//! The chain that runs in place of the plan.

mod date_bounds;
mod date_lookup;
mod group_lost_rows;
mod key_bounds;
mod kit_compute;
mod kit_expression;
mod kit_filter;
mod kit_join;
mod kit_join_kinds;
mod kit_join_order;
mod kit_join_sides;
mod kit_lost_rows;
mod kit_order;
mod kit_pick;
mod kit_rows;
mod kit_scalar;
mod kit_scan;
mod kit_share;
mod kit_union;
mod kit_value;
mod lost_rows_of_join;
mod merge_sums;
mod plan_parts;
mod sales_by_day;
mod scan_sales;
mod sum_sales;
mod wanted_dates;
mod week_sums;
mod weekly_sales;

use self::kit_compute::compute_rows;
use self::kit_expression::{
    ExecExpression, arithmetic, cast, column, compare, constant, expression_views, round,
};
use self::kit_filter::keep_rows;
use self::group_lost_rows::find_source_of_projected_row;
use self::kit_join::{
    equal_columns, join_on_equal_columns, joined_columns, keys_are_compared, one_key_matches,
    two_keys_match, values_match,
};
use self::kit_join_order::projected_rows_have_all_columns;
use self::kit_lost_rows::{
    has_all_but, join_misses_no_row, join_with_lost_misses_no_row, sends_all_but,
};
use self::kit_order::{sort_keys, sort_rows};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::{ExecNumberType, int32_numbers};
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_union::unite_rows;
use self::kit_value::read_int32_constant;
use self::lost_rows_of_join::find_pair_of_joined_row;
use self::merge_sums::week_sum_types;
use self::plan_parts::{
    are_sums_of_week_before, first_column, first_nine_columns, growth_of_sums, in_order_of_weeks,
    is_in_year, is_in_year_after, is_week_before_of_date, is_week_of_date, sums_and_both_weeks,
    sums_and_week_before, sums_and_week_of_date, sums_of_both_weeks, sums_of_year_after,
    sums_with_week_before, week_and_growth, week_and_sums, week_and_year, weekly_sums,
    weeks_of_dates,
};
use self::wanted_dates::{are_week_rows, is_of_no_week};
use self::weekly_sales::sum_weekly_sales;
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
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{
    evaluate_each, filter, passes_all, project, read_columns, union_all,
};
use sql_semantics::sql::order::{project_in_order, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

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

/// The types of the columns of a week and its seven sums.
fn create_sum_types() -> (types: Vec<Type>)
    ensures
        types@ == week_sum_types(),
{
    let sum = Type::Decimal { precision: 38, scale: 2 };
    let types = vec![
        Type::Int32,
        sum.clone(),
        sum.clone(),
        sum.clone(),
        sum.clone(),
        sum.clone(),
        sum.clone(),
        sum,
    ];
    assert(types@ =~= week_sum_types());
    types
}

/// The types of the columns of a week, its seven sums, and `more` weeks.
fn create_types_with_weeks(more: usize) -> (types: Vec<Type>)
    ensures
        types@ == week_sum_types() + Seq::new(more as nat, |i: int| Type::Int32),
{
    let mut types = create_sum_types();
    for added in 0..more
        invariant
            types@ == week_sum_types() + Seq::new(added as nat, |i: int| Type::Int32),
    {
        types.push(Type::Int32);
        assert(types@ =~= week_sum_types() + Seq::new((added + 1) as nat, |i: int| Type::Int32));
    }
    types
}

/// Whether the year of a date is `year`.
spec fn is_year(year: Expression) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(1)),
            compare_type: CompareType::Equal,
            right: Box::new(year),
        },
    ]
}

/// Sends the week of each date of the table whose year is `year`.
fn find_weeks_of_year(
    dispatcher: &DataFlowDispatcher,
    dates: &Arc<ParquetTable>,
    year: ExecExpression,
) -> (weeks: RecordBatchOperatorSpec)
    requires
        dates.column_types().len() == 28,
        dates.column_types()[4] == Type::Int32,
        dates.column_types()[6] == Type::Int32,
    ensures
        weeks.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            weeks,
            weeks_of_dates(
                table_rows(dates.rows_by_row_group()),
                is_year(year@),
            ),
            seq![Type::Int32],
        ),
{
    let ghost conditions_of_plan = is_year(year@);
    let ghost rows = table_rows(dates.rows_by_row_group());
    let columns = vec![4, 6];
    let types = vec![Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= week_and_year());
        assert(pick_columns(dates.column_types(), columns@) =~= types@);
    }
    let scanned = scan_rows(dispatcher, dates, columns);
    assert(sends_exactly(scanned, project(rows, week_and_year()), types@));
    let conditions = vec![compare(column(1), CompareType::Equal, year)];
    assert(expression_views(conditions@) =~= conditions_of_plan);
    let kept = keep_rows(scanned, conditions, &types);
    assert(sends_exactly(kept, filter(project(rows, week_and_year()), conditions_of_plan), types@));
    let week = vec![0];
    proof {
        assert(read_columns(week@) =~= first_column());
        assert(pick_columns(types@, week@) =~= seq![Type::Int32]);
    }
    pick_columns_of(kept, week, Ghost(types@))
}

/// Sends the week of each date whose year is the year after the year of the query.
fn find_weeks_of_year_after(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    dates: &Arc<ParquetTable>,
) -> (weeks: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        dates.column_types().len() == 28,
        dates.column_types()[4] == Type::Int32,
        dates.column_types()[6] == Type::Int32,
    ensures
        weeks.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            weeks,
            weeks_of_dates(
                table_rows(dates.rows_by_row_group()),
                is_in_year_after(constants.rows()[0]),
            ),
            seq![Type::Int32],
        ),
{
    let year_after = arithmetic(
        constant(read_int32_constant(constants, 0)),
        ArithmeticOperator::Add,
        constant(read_int32_constant(constants, 8)),
        int32_numbers(),
    );
    assert(is_year(year_after@) =~= is_in_year_after(constants.rows()[0]));
    find_weeks_of_year(dispatcher, dates, year_after)
}

/// Sends the week of each date whose year is the year of the query.
fn find_weeks_of_first_year(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    dates: &Arc<ParquetTable>,
) -> (weeks: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        dates.column_types().len() == 28,
        dates.column_types()[4] == Type::Int32,
        dates.column_types()[6] == Type::Int32,
    ensures
        weeks.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            weeks,
            weeks_of_dates(
                table_rows(dates.rows_by_row_group()),
                is_in_year(constants.rows()[0]),
            ),
            seq![Type::Int32],
        ),
{
    let year = read_int32_constant(constants, 0);
    assert(is_year(Expression::Constant(year@)) =~= is_in_year(constants.rows()[0]));
    find_weeks_of_year(dispatcher, dates, constant(year))
}

/// Two values match in either order.
proof fn values_match_in_either_order(value: Value, other: Value)
    ensures
        values_match(value, other) == values_match(other, value),
{
}

/// Each of the sums with both weeks has ten values, of which the ninth is the week of a date
/// in the year of the query.
proof fn sums_with_weeks_have_week_of_date(sums: Rows, tables: Seq<Rows>, constants: Row, row: Row)
    requires
        sums_with_week_before(sums, tables, constants).count(row) > 0,
    ensures
        row.len() == 10,
        exists|week: Row| #[trigger]
            weeks_of_dates(tables[4], is_in_year(constants)).count(week) > 0 && week[0] == row[8],
{
    let sums_after = sums_of_year_after(sums, tables, constants);
    let weeks = weeks_of_dates(tables[4], is_in_year(constants));
    let joined = project(
        filter(product(sums_after, weeks), is_week_before_of_date()),
        sums_and_week_of_date(),
    );
    projected_rows_have_all_columns(joined, sums_and_both_weeks(constants));
    let source = find_source_of_projected_row(joined, sums_and_both_weeks(constants), row);
    let (first, week) = find_pair_of_joined_row(
        sums_after,
        weeks,
        is_week_before_of_date(),
        sums_and_week_of_date(),
        source,
    );
    projected_rows_have_all_columns(
        project(
            project(
                filter(
                    product(sums, weeks_of_dates(tables[3], is_in_year_after(constants))),
                    is_week_of_date(),
                ),
                first_nine_columns(),
            ),
            week_and_sums(),
        ),
        sums_and_week_before(constants),
    );
    projected_rows_have_all_columns(
        filter(project(tables[4], week_and_year()), is_in_year(constants)),
        first_column(),
    );
    assert(first.len() == 9 && week.len() == 1);
    assert((first + week)[9] == week[0]);
    assert(source[8] == week[0]);
    assert(row[8] == source[8]);
}

/// A chain that sends the kept rows every time sends all rows but for lost ones.
proof fn kept_rows_are_all_but_lost(
    chain: RecordBatchOperatorSpec,
    kept: Rows,
    all: Rows,
    is_lost: spec_fn(Row) -> bool,
    types: Seq<Type>,
)
    requires
        sends_exactly(chain, kept, types),
        has_all_but(kept, all, is_lost),
    ensures
        sends_all_but(chain, all, is_lost, types),
{
}

/// The weeks of the two years: each row has one value, and the weeks of either year are among
/// them.
proof fn weeks_of_both_years_are_weeks(weeks_after: Rows, weeks_before: Rows)
    requires
        forall|week: Row| #[trigger] weeks_after.count(week) > 0 ==> week.len() == 1,
        forall|week: Row| #[trigger] weeks_before.count(week) > 0 ==> week.len() == 1,
    ensures
        are_week_rows(union_all(weeks_after, weeks_before)),
        weeks_after.subset_of(union_all(weeks_after, weeks_before)),
        weeks_before.subset_of(union_all(weeks_after, weeks_before)),
{
    broadcast use vstd::multiset::group_multiset_axioms;

}

/// Sums of a week that is none of the wanted weeks are joined with none of `weeks`, which
/// are among the wanted ones.
proof fn lost_sums_have_no_week(sums: Rows, weeks: Rows, wanted_weeks: Rows)
    requires
        forall|row: Row| #[trigger] sums.count(row) > 0 ==> row.len() == 8,
        weeks.subset_of(wanted_weeks),
        are_week_rows(wanted_weeks),
    ensures
        forall|row: Row, week: Row|
            #![trigger sums.count(row), weeks.count(week)]
            sums.count(row) > 0 && is_of_no_week(wanted_weeks)(row) && weeks.count(week) > 0
                ==> !passes_all(is_week_of_date(), row + week),
{
    broadcast use vstd::multiset::group_multiset_axioms;

    assert forall|row: Row, week: Row|
        #![trigger sums.count(row), weeks.count(week)]
        sums.count(row) > 0 && is_of_no_week(wanted_weeks)(row) && weeks.count(week)
            > 0 implies !passes_all(is_week_of_date(), row + week) by {
        assert(wanted_weeks.count(week) > 0);
        assert(equal_columns(seq![0usize], 8, seq![0usize]) =~= is_week_of_date());
        keys_are_compared(row, week, seq![0usize], seq![0usize]);
        one_key_matches(row, 0, week, 0);
    }
}

/// Sums of a week that is none of the wanted weeks are the sums of the week before of none of
/// the sums with both weeks, if the weeks of the year of the query are among the wanted ones.
proof fn lost_sums_are_of_no_week_before(
    sums: Rows,
    tables: Seq<Rows>,
    constants: Row,
    wanted_weeks: Rows,
)
    requires
        forall|row: Row| #[trigger] sums.count(row) > 0 ==> row.len() == 8,
        weeks_of_dates(tables[4], is_in_year(constants)).subset_of(wanted_weeks),
    ensures
        forall|other: Row, row: Row|
            #![trigger sums_with_week_before(sums, tables, constants).count(other), sums.count(row)]
            sums.count(row) > 0 && is_of_no_week(wanted_weeks)(row) && sums_with_week_before(
                sums,
                tables,
                constants,
            ).count(other) > 0 ==> !passes_all(are_sums_of_week_before(), other + row),
{
    broadcast use vstd::multiset::group_multiset_axioms;

    let rows_with_weeks = sums_with_week_before(sums, tables, constants);
    let weeks_before = weeks_of_dates(tables[4], is_in_year(constants));
    assert forall|other: Row, row: Row|
        #![trigger rows_with_weeks.count(other), sums.count(row)]
        sums.count(row) > 0 && is_of_no_week(wanted_weeks)(row) && rows_with_weeks.count(other)
            > 0 implies !passes_all(are_sums_of_week_before(), other + row) by {
        sums_with_weeks_have_week_of_date(sums, tables, constants, other);
        let week = choose|week: Row| #[trigger]
            weeks_before.count(week) > 0 && week[0] == other[8];
        assert(wanted_weeks.count(week) > 0);
        assert(equal_columns(seq![9usize, 8], 10, seq![0usize, 0]) =~= are_sums_of_week_before());
        keys_are_compared(other, row, seq![9usize, 8], seq![0usize, 0]);
        two_keys_match(other, (9, 8), row, (0, 0));
        values_match_in_either_order(other[8], row[0]);
    }
}

/// `ROUND(CAST(column `sum` AS DOUBLE) / CAST(column `other` AS DOUBLE), 2)`
fn divide_sums(sum: usize, other: usize) -> (growth: ExecExpression)
    ensures
        growth@ == (Expression::Round {
            input: Box::new(
                Expression::Arithmetic {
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
                },
            ),
            places: 2,
            result: NumberType::Double,
        }),
{
    round(
        arithmetic(
            cast(column(sum), ExecNumberType::Double),
            ArithmeticOperator::Divide,
            cast(column(other), ExecNumberType::Double),
            ExecNumberType::Double,
        ),
        2,
        ExecNumberType::Double,
    )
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
    let ghost sums = weekly_sums(all_tables, given);
    proof {
        plan_is_growth_of_sums(all_tables, given, functions@);
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(all_tables[3] == table_rows(tables[3].rows_by_row_group()));
        assert(all_tables[4] == table_rows(tables[4].rows_by_row_group()));
    }
    let weeks_of_a_year = read_int32_constant(constants, 9);
    let weeks_of_a_year_again = read_int32_constant(constants, 10);
    let sum_types = create_sum_types();
    let one_week_types = vec![Type::Int32];
    let types_with_week = create_types_with_weeks(1);
    let types_with_weeks = create_types_with_weeks(2);

    // The weeks that the plan keeps sums of: those with a date in the year after the year of
    // the query, and those with a date in that year. Only their sales are summed up.
    let ghost weeks_after = weeks_of_dates(all_tables[3], is_in_year_after(given));
    let ghost weeks_before = weeks_of_dates(all_tables[4], is_in_year(given));
    let ghost wanted_week_rows = union_all(weeks_after, weeks_before);
    assert(one_week_types@ =~= seq![Type::Int32]);
    let wanted_weeks = unite_rows(
        find_weeks_of_year_after(dispatcher, constants, &tables[3]),
        find_weeks_of_first_year(dispatcher, constants, &tables[4]),
        &one_week_types,
    );
    assert(sends_exactly(wanted_weeks, wanted_week_rows, one_week_types@));
    proof {
        projected_rows_have_all_columns(
            filter(project(all_tables[3], week_and_year()), is_in_year_after(given)),
            first_column(),
        );
        projected_rows_have_all_columns(
            filter(project(all_tables[4], week_and_year()), is_in_year(given)),
            first_column(),
        );
        weeks_of_both_years_are_weeks(weeks_after, weeks_before);
    }
    let ghost is_lost = is_of_no_week(wanted_week_rows);

    // The sums of these weeks are read twice: for the later week and for the earlier one.
    let (source, Ghost(kept_sums)) = sum_weekly_sales(
        dispatcher,
        constants,
        tables,
        wanted_weeks,
        Ghost(wanted_week_rows),
    );
    let (mut readers, shared) = share_rows(source, 2);
    let ghost both_readers = readers@;
    let sums_of_week_before = readers.pop().unwrap();
    let sums_of_week = readers.pop().unwrap();
    assert(sums_of_week_before == both_readers[1] && sums_of_week == both_readers[0]);
    assert(sends_exactly(sums_of_week, kept_sums, sum_types@));
    assert(sends_exactly(sums_of_week_before, kept_sums, sum_types@));
    proof {
        kept_rows_are_all_but_lost(sums_of_week, kept_sums, sums, is_lost, sum_types@);
        kept_rows_are_all_but_lost(sums_of_week_before, kept_sums, sums, is_lost, sum_types@);
    }

    // The sums of the weeks with a date in the year after the year of the query.
    let weeks_of_year_after = find_weeks_of_year_after(dispatcher, constants, &tables[3]);
    assert(sends_exactly(weeks_of_year_after, weeks_after, one_week_types@));
    let (keys, keys_of_weeks) = (vec![0], vec![0]);
    let (kept, kept_of_weeks) = (vec![0, 1, 2, 3, 4, 5, 6, 7], vec![0]);
    proof {
        assert(equal_columns(keys@, 8, keys_of_weeks@) =~= is_week_of_date());
        assert(joined_columns(kept@, 8, kept_of_weeks@) =~= first_nine_columns());
        assert(pick_columns(sum_types@, kept@) + pick_columns(one_week_types@, kept_of_weeks@)
            =~= types_with_week@);
    }
    let joined = join_on_equal_columns(
        sums_of_week,
        weeks_of_year_after,
        (&sum_types, &one_week_types),
        (keys, keys_of_weeks),
        (kept, kept_of_weeks),
    );
    let ghost joined_rows = project(
        filter(product(sums, weeks_after), is_week_of_date()),
        first_nine_columns(),
    );
    proof {
        lost_sums_have_no_week(sums, weeks_after, wanted_week_rows);
        join_misses_no_row(
            joined,
            (sums_of_week, sums, is_lost, sum_types@),
            (weeks_of_year_after, weeks_after, one_week_types@),
            is_week_of_date(),
            first_nine_columns(),
            types_with_week@,
        );
    }
    assert(sends_exactly(joined, joined_rows, types_with_week@));
    let picked = vec![0, 1, 2, 3, 4, 5, 6, 7];
    proof {
        assert(read_columns(picked@) =~= week_and_sums());
        assert(pick_columns(types_with_week@, picked@) =~= sum_types@);
    }
    let sums_alone = pick_columns_of(joined, picked, Ghost(types_with_week@));
    assert(sends_exactly(sums_alone, project(joined_rows, week_and_sums()), sum_types@));
    let outputs = vec![
        column(0),
        column(1),
        column(2),
        column(3),
        column(4),
        column(5),
        column(6),
        column(7),
        arithmetic(
            column(0),
            ArithmeticOperator::Subtract,
            constant(weeks_of_a_year),
            int32_numbers(),
        ),
    ];
    assert(expression_views(outputs@) =~= sums_and_week_before(given));
    let sums_after = compute_rows(sums_alone, outputs, &sum_types, &types_with_week);
    let ghost rows_after = sums_of_year_after(sums, all_tables, given);
    assert(sends_exactly(sums_after, rows_after, types_with_week@));

    // Of those, the ones whose week a year earlier has a date in the year of the query.
    let weeks_of_year = find_weeks_of_first_year(dispatcher, constants, &tables[4]);
    assert(sends_exactly(weeks_of_year, weeks_before, one_week_types@));
    let (keys, keys_of_weeks) = (vec![8], vec![0]);
    let (kept, kept_of_weeks) = (vec![0, 1, 2, 3, 4, 5, 6, 7], vec![0]);
    proof {
        assert(equal_columns(keys@, 9, keys_of_weeks@) =~= is_week_before_of_date());
        assert(joined_columns(kept@, 9, kept_of_weeks@) =~= sums_and_week_of_date());
        assert(pick_columns(types_with_week@, kept@) + pick_columns(
            one_week_types@,
            kept_of_weeks@,
        ) =~= types_with_week@);
    }
    let joined = join_on_equal_columns(
        sums_after,
        weeks_of_year,
        (&types_with_week, &one_week_types),
        (keys, keys_of_weeks),
        (kept, kept_of_weeks),
    );
    let ghost joined_rows = project(
        filter(product(rows_after, weeks_before), is_week_before_of_date()),
        sums_and_week_of_date(),
    );
    assert(sends_exactly(joined, joined_rows, types_with_week@));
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
        arithmetic(
            column(0),
            ArithmeticOperator::Subtract,
            constant(weeks_of_a_year_again),
            int32_numbers(),
        ),
    ];
    assert(expression_views(outputs@) =~= sums_and_both_weeks(given));
    let sums_with_weeks = compute_rows(joined, outputs, &types_with_week, &types_with_weeks);
    let ghost rows_with_weeks = sums_with_week_before(sums, all_tables, given);
    assert(sends_exactly(sums_with_weeks, rows_with_weeks, types_with_weeks@));

    // Each of them with the sums of the week a year earlier.
    let sum = Type::Decimal { precision: 38, scale: 2 };
    let types_of_both = vec![
        sum.clone(),
        sum.clone(),
        sum.clone(),
        sum.clone(),
        sum.clone(),
        sum.clone(),
        sum.clone(),
        Type::Int32,
        sum.clone(),
        sum.clone(),
        sum.clone(),
        sum.clone(),
        sum.clone(),
        sum.clone(),
        sum,
    ];
    let (keys, keys_of_sums) = (vec![9, 8], vec![0, 0]);
    let (kept, kept_of_sums) = (vec![1, 2, 3, 4, 5, 6, 7], vec![0, 1, 2, 3, 4, 5, 6, 7]);
    proof {
        assert(equal_columns(keys@, 10, keys_of_sums@) =~= are_sums_of_week_before());
        assert(joined_columns(kept@, 10, kept_of_sums@) =~= sums_of_both_weeks());
        assert(pick_columns(types_with_weeks@, kept@) + pick_columns(sum_types@, kept_of_sums@)
            =~= types_of_both@);
    }
    let joined = join_on_equal_columns(
        sums_with_weeks,
        sums_of_week_before,
        (&types_with_weeks, &sum_types),
        (keys, keys_of_sums),
        (kept, kept_of_sums),
    );
    let ghost joined_rows = project(
        filter(product(rows_with_weeks, sums), are_sums_of_week_before()),
        sums_of_both_weeks(),
    );
    proof {
        lost_sums_are_of_no_week_before(sums, all_tables, given, wanted_week_rows);
        join_with_lost_misses_no_row(
            joined,
            (sums_with_weeks, rows_with_weeks, types_with_weeks@),
            (sums_of_week_before, sums, is_lost, sum_types@),
            are_sums_of_week_before(),
            sums_of_both_weeks(),
            types_of_both@,
        );
    }
    assert(sends_exactly(joined, joined_rows, types_of_both@));

    // How much each sum of the earlier week is of the sum of the later week.
    let growth_types = vec![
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
        column(7),
        divide_sums(8, 0),
        divide_sums(9, 1),
        divide_sums(10, 2),
        divide_sums(11, 3),
        divide_sums(12, 4),
        divide_sums(13, 5),
        divide_sums(14, 6),
    ];
    assert(expression_views(outputs@) =~= week_and_growth());
    let growth = compute_rows(joined, outputs, &types_of_both, &growth_types);
    let ghost growth_rows = project(joined_rows, week_and_growth());
    assert(sends_exactly(growth, growth_rows, growth_types@));

    // In the order of the weeks.
    let order = vec![OrderBy::new(0, false, true)];
    assert(sort_keys(order@) =~= in_order_of_weeks());
    let sorted = sort_rows(growth, order, Ghost(growth_types@));
    let ghost sorted_answers = sort(growth_rows, in_order_of_weeks());
    assert(sends_in_order(sorted, sorted_answers, growth_types@));
    let picked = vec![0, 1, 2, 3, 4, 5, 6, 7];
    proof {
        assert(read_columns(picked@) =~= week_and_sums());
    }
    let ghost answer_types = pick_columns(growth_types@, picked@);
    let ordered = pick_columns_of(sorted, picked, Ghost(growth_types@));
    let ghost answers = project_in_order(sorted_answers, week_and_sums());
    assert(sends_in_order(ordered, answers, answer_types));
    let whole = run_with_source(shared, ordered);
    assert(answers == growth_of_sums(sums, all_tables, given));
    return_in_order(whole, Ghost(answers), Ghost(answer_types))
}

} // verus!
