//! The parts of the plan, with a name for each. `plan_is_its_parts` says that they make up the
//! plan as pivot wrote it.

use super::early_sums::{amount, first_column, is_key_after, sum_of};
use crate::plan_answers;
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate, aggregate_to_any};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::{product, semi_join};
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{filter, holds_for_one_of, project};
use sql_semantics::sql::order::{Answers, SortKey, limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

pub open spec fn read(column: int) -> Expression {
    Expression::Column(column)
}

pub open spec fn compare_with(left: Expression, compare_type: CompareType, right: Expression) -> Expression {
    Expression::Compare { left: Box::new(left), compare_type, right: Box::new(right) }
}

pub open spec fn calculate(
    left: Expression,
    operator: ArithmeticOperator,
    right: Expression,
    result: NumberType,
) -> Expression {
    Expression::Arithmetic { left: Box::new(left), operator, right: Box::new(right), result }
}

pub open spec fn cast_to(input: Expression, target: NumberType) -> Expression {
    Expression::Cast { input: Box::new(input), target }
}

/// Whether two columns are equal.
pub open spec fn are_equal(column: int, other: int) -> Seq<Expression> {
    seq![compare_with(read(column), CompareType::Equal, read(other))]
}

/// The date of a day and its week.
pub open spec fn date_and_week() -> Seq<Expression> {
    seq![read(2), read(4)]
}

pub open spec fn week_and_date() -> Seq<Expression> {
    seq![read(4), read(2)]
}

pub open spec fn date_and_key() -> Seq<Expression> {
    seq![read(2), read(0)]
}

pub open spec fn only_second() -> Seq<Expression> {
    seq![read(1)]
}

/// Whether a date is the one that is asked for.
pub open spec fn is_asked_date(constants: Row) -> Seq<Expression> {
    seq![compare_with(read(0), CompareType::Equal, Expression::Constant(constants[0]))]
}

/// The week of the date that is asked for, once for each day with that date.
pub open spec fn weeks_of_plan(days: Rows, constants: Row) -> Rows {
    project(
        project(filter(project(days, date_and_week()), is_asked_date(constants)), only_second()),
        first_column(),
    )
}

/// One of the values, and the number of rows.
pub open spec fn first_value_and_count() -> Seq<AggregateFunction> {
    seq![AggregateFunction::First(read(0)), AggregateFunction::CountStar]
}

/// The first value if there are not more rows than `most`.
pub open spec fn only_value(most: Value) -> Seq<Expression> {
    seq![
        Expression::FailIf {
            check: Box::new(
                compare_with(read(1), CompareType::Greater, Expression::Constant(most)),
            ),
            value: Box::new(read(0)),
        },
    ]
}

/// The dates of the week.
pub open spec fn dates_of_week(days: Rows, week: Rows, most: Value) -> Rows {
    project(
        project(
            filter(
                product(project(days, week_and_date()), project(week, only_value(most))),
                are_equal(0, 2),
            ),
            seq![read(1), read(2)],
        ),
        first_column(),
    )
}

/// The keys of the days with one of the dates.
pub open spec fn days_of_dates(days: Rows, dates: Rows) -> Rows {
    project(semi_join(project(days, date_and_key()), dates, are_equal(0, 2)), only_second())
}

pub open spec fn days_of_week(days: Rows, week: Rows, most: Value) -> Rows {
    days_of_dates(days, dates_of_week(days, week, most))
}

/// The item, the day and the price of a sale.
pub open spec fn sale_columns(item: int, price: int) -> Seq<Expression> {
    seq![read(item), read(0), read(price)]
}

pub open spec fn is_day_of_sale() -> Seq<Expression> {
    are_equal(1, 3)
}

/// The item, the price and the day of a sale with its day after it.
pub open spec fn sale_after_day() -> Seq<Expression> {
    seq![read(0), read(2), read(3)]
}

/// The sales of the days.
pub open spec fn sales_of_days(sales: Rows, days: Rows) -> Rows {
    project(filter(product(sales, days), is_day_of_sale()), sale_after_day())
}

/// The key and the id of an item.
pub open spec fn item_columns() -> Seq<Expression> {
    seq![read(0), read(1)]
}

/// The id of the item and the price of a sale, or the sum of the prices of a key.
pub open spec fn id_and_price() -> Seq<Expression> {
    seq![read(1), read(3)]
}

pub open spec fn first_two() -> Seq<Expression> {
    seq![read(0), read(1)]
}

/// The sum of the sales of each id.
pub open spec fn sums_of_ids(items: Rows, sales: Rows) -> Rows {
    project(
        project(
            aggregate(
                project(filter(product(items, sales), is_key_after(0, 2)), id_and_price()),
                first_column(),
                sum_of(amount()),
            ),
            first_two(),
        ),
        first_two(),
    )
}

pub open spec fn decimal() -> NumberType {
    NumberType::Decimal { precision: 38, scale: 3 }
}

/// Whether a sum compares with a constant times another one.
pub open spec fn is_multiple(
    column: int,
    compare_type: CompareType,
    factor: Value,
    other: int,
) -> Expression {
    compare_with(
        cast_to(read(column), decimal()),
        compare_type,
        calculate(
            Expression::Constant(factor),
            ArithmeticOperator::Multiply,
            read(other),
            decimal(),
        ),
    )
}

/// Whether a sum is between two multiples of another one.
pub open spec fn is_near(column: int, least: Value, most: Value, other: int) -> Expression {
    Expression::And(
        seq![
            is_multiple(column, CompareType::GreaterEqual, least, other),
            is_multiple(column, CompareType::LessEqual, most, other),
        ],
    )
}

/// Whether the sums of two channels are near each other.
pub open spec fn two_are_alike(constants: Row) -> Expression {
    Expression::And(
        seq![
            is_near(1, constants[3], constants[4], 3),
            is_near(3, constants[5], constants[6], 1),
        ],
    )
}

/// Whether the sum of the third channel is near both others.
pub open spec fn third_is_alike(constants: Row) -> Expression {
    Expression::And(
        seq![
            Expression::And(
                seq![
                    Expression::And(
                        seq![
                            is_near(1, constants[8], constants[9], 4),
                            is_near(2, constants[10], constants[11], 4),
                        ],
                    ),
                    is_near(4, constants[12], constants[13], 1),
                ],
            ),
            is_near(4, constants[14], constants[15], 2),
        ],
    )
}

/// The rows of a join on the id that also pass another condition.
pub open spec fn alike(rows: Rows, others: Rows, on_id: Seq<Expression>, condition: Expression) -> Rows {
    filter(product(rows, others), seq![on_id[0], condition])
}

/// An id with its sums in two channels.
pub open spec fn sums_of_two(first: Rows, second: Rows, constants: Row) -> Rows {
    project(
        alike(first, second, are_equal(0, 2), two_are_alike(constants)),
        seq![read(0), read(1), read(3)],
    )
}

/// An id with its sums in the three channels.
pub open spec fn sums_of_three(two: Rows, third: Rows, constants: Row) -> Rows {
    project(
        alike(two, third, are_equal(0, 3), third_is_alike(constants)),
        seq![read(0), read(1), read(2), read(4)],
    )
}

pub open spec fn sum_of_decimals(left: Expression, right: Expression) -> Expression {
    calculate(
        left,
        ArithmeticOperator::Add,
        right,
        NumberType::Decimal { precision: 38, scale: 2 },
    )
}

/// The id, the first sum, the average of the three, and the two other sums.
pub open spec fn with_average(constants: Row) -> Seq<Expression> {
    seq![
        read(0),
        read(1),
        calculate(
            cast_to(
                sum_of_decimals(sum_of_decimals(read(1), read(2)), read(3)),
                NumberType::Double,
            ),
            ArithmeticOperator::Divide,
            Expression::Constant(constants[16]),
            NumberType::Double,
        ),
        read(2),
        read(3),
    ]
}

/// A sum as a share of the average.
pub open spec fn share_of_average(column: int, factor: Value) -> Expression {
    calculate(
        calculate(
            cast_to(read(column), NumberType::Double),
            ArithmeticOperator::Divide,
            read(2),
            NumberType::Double,
        ),
        ArithmeticOperator::Multiply,
        Expression::Constant(factor),
        NumberType::Double,
    )
}

pub open spec fn columns_of_answer(constants: Row) -> Seq<Expression> {
    seq![
        read(0),
        read(1),
        share_of_average(1, constants[17]),
        read(3),
        share_of_average(3, constants[18]),
        read(4),
        share_of_average(4, constants[19]),
        read(2),
    ]
}

/// By this column, NULL first and then the least.
pub open spec fn by_column(column: int) -> SortKey {
    SortKey { expression: read(column), is_descending: false, has_nulls_first: true }
}

pub open spec fn by_id_and_sum() -> Seq<SortKey> {
    seq![by_column(0), by_column(1)]
}

/// The answers from the sums of the three channels.
pub open spec fn answers_from_sums(store: Rows, catalog: Rows, web: Rows, constants: Row) -> Answers {
    limit(
        sort(
            project(
                project(
                    sums_of_three(sums_of_two(store, catalog, constants), web, constants),
                    with_average(constants),
                ),
                columns_of_answer(constants),
            ),
            by_id_and_sum(),
        ),
        constants[20],
        constants[21],
    )
}

/// The sums of a channel for the days of a week.
pub open spec fn sums_of_channel(items: Rows, sales: Rows, days: Rows) -> Rows {
    sums_of_ids(project(items, item_columns()), sales_of_days(sales, days))
}

/// The answers for the weeks that the three sub-queries find.
pub open spec fn answers_for_weeks(
    tables: Seq<Rows>,
    constants: Row,
    (first, second, third): (Rows, Rows, Rows),
) -> Answers {
    answers_from_sums(
        sums_of_ids(
            project(tables[0], item_columns()),
            sales_of_days(
                project(tables[1], sale_columns(2, 15)),
                days_of_dates(tables[2], dates_of_week(tables[3], first, constants[1])),
            ),
        ),
        sums_of_ids(
            project(tables[5], item_columns()),
            sales_of_days(
                project(tables[6], sale_columns(15, 23)),
                days_of_dates(tables[7], dates_of_week(tables[8], second, constants[2])),
            ),
        ),
        sums_of_ids(
            project(tables[10], item_columns()),
            sales_of_days(
                project(tables[11], sale_columns(3, 23)),
                days_of_dates(tables[12], dates_of_week(tables[13], third, constants[7])),
            ),
        ),
        constants,
    )
}

/// The rows that a sub-query may find.
pub open spec fn right_weeks(days: Rows, constants: Row) -> spec_fn(Rows) -> bool {
    aggregate_to_any(
        weeks_of_plan(days, constants),
        Seq::<Expression>::empty(),
        first_value_and_count(),
    )
}

/// An answer for a week that each of the three sub-queries may find is one of the plan.
pub proof fn plan_is_its_parts(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    week: Rows,
    output: Seq<Row>,
)
    requires
        right_weeks(tables[4], constants)(week),
        right_weeks(tables[9], constants)(week),
        right_weeks(tables[14], constants)(week),
        answers_for_weeks(tables, constants, (week, week, week))(output),
    ensures
        plan_answers(tables, constants, functions)(output),
{
    let for_third = |third: Rows| answers_for_weeks(tables, constants, (week, week, third))(output);
    let for_second = |second: Rows|
        holds_for_one_of(
            right_weeks(tables[14], constants),
            |third: Rows| answers_for_weeks(tables, constants, (week, second, third))(output),
        );
    let for_first = |first: Rows|
        holds_for_one_of(
            right_weeks(tables[9], constants),
            |second: Rows|
                holds_for_one_of(
                    right_weeks(tables[14], constants),
                    |third: Rows| answers_for_weeks(tables, constants, (first, second, third))(output),
                ),
        );
    assert(for_third(week));
    assert(holds_for_one_of(right_weeks(tables[14], constants), for_third));
    assert(for_second(week));
    assert(holds_for_one_of(right_weeks(tables[9], constants), for_second));
    assert(for_first(week));
    assert(holds_for_one_of(right_weeks(tables[4], constants), for_first));
}

} // verus!
