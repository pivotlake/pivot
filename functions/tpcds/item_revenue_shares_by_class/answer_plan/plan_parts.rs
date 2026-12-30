//! The parts of the plan, with a name for each. `plan_is_its_parts` says that they make up the
//! plan as pivot wrote it.

use super::early_sums::{first_column, is_key_after, sum_of};
use crate::plan_answers;
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{filter, holds_for_one_of, project};
use sql_semantics::sql::order::{Answers, SortKey, sort};
use sql_semantics::sql::value::{PossibleRows, Row, Rows, Value};
use sql_semantics::sql::window::{WindowFunction, window};
use vstd::prelude::*;

verus! {

pub open spec fn read(column: int) -> Expression {
    Expression::Column(column)
}

pub open spec fn compare_with(left: Expression, compare_type: CompareType, right: Expression) -> Expression {
    Expression::Compare { left: Box::new(left), compare_type, right: Box::new(right) }
}

/// Whether two columns are equal.
pub open spec fn are_equal(column: int, other: int) -> Seq<Expression> {
    seq![compare_with(read(column), CompareType::Equal, read(other))]
}

/// The key, the category, the id, the description, the class and the price of an item.
pub open spec fn item_columns() -> Seq<Expression> {
    seq![read(0), read(12), read(1), read(4), read(10), read(5)]
}

pub open spec fn is_category(category: Value) -> Expression {
    compare_with(read(1), CompareType::Equal, Expression::Constant(category))
}

pub open spec fn is_of_category(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Or(
            seq![is_category(constants[0]), is_category(constants[1]), is_category(constants[2])],
        ),
    ]
}

/// The items of the three categories.
pub open spec fn listed_items(items: Rows, constants: Row) -> Rows {
    filter(project(items, item_columns()), is_of_category(constants))
}

/// The item, the day and the price of a sale.
pub open spec fn sale_columns() -> Seq<Expression> {
    seq![read(2), read(0), read(15)]
}

/// The columns of an item without its key, and the day and the price of a sale.
pub open spec fn item_day_and_price() -> Seq<Expression> {
    seq![read(1), read(2), read(3), read(4), read(5), read(7), read(8)]
}

pub open spec fn key_and_date() -> Seq<Expression> {
    seq![read(0), read(2)]
}

pub open spec fn is_between(constants: Row) -> Seq<Expression> {
    seq![
        compare_with(read(1), CompareType::GreaterEqual, Expression::Constant(constants[3])),
        compare_with(read(1), CompareType::LessEqual, Expression::Constant(constants[4])),
    ]
}

/// The keys of the days between the two dates.
pub open spec fn days_between(days: Rows, constants: Row) -> Rows {
    project(filter(project(days, key_and_date()), is_between(constants)), first_column())
}

/// The columns of an item without its key, the price of a sale, and its day.
pub open spec fn item_price_and_day() -> Seq<Expression> {
    seq![read(0), read(1), read(2), read(3), read(4), read(6), read(7)]
}

/// The sales of the listed items on the days, as the plan joins them.
pub open spec fn sold_of_plan(items: Rows, sales: Rows, days: Rows) -> Rows {
    project(
        filter(
            product(
                project(filter(product(items, sales), is_key_after(0, 6)), item_day_and_price()),
                days,
            ),
            are_equal(5, 7),
        ),
        item_price_and_day(),
    )
}

/// The id, the description, the category, the class and the price of an item.
pub open spec fn groups_of_plan() -> Seq<Expression> {
    seq![read(1), read(2), read(0), read(3), read(4)]
}

/// The sum of the sales of each item.
pub open spec fn sums_of_items(sold: Rows) -> Rows {
    aggregate(sold, groups_of_plan(), sum_of(read(5)))
}

pub open spec fn only_class() -> Seq<Expression> {
    seq![read(3)]
}

/// The sum of all rows of the class.
pub open spec fn sum_of_class() -> Seq<WindowFunction> {
    seq![
        WindowFunction::Running {
            function: AggregateFunction::SumOfDecimals { argument: read(5), scale: 2 },
            includes_ties: true,
        },
    ]
}

/// The sums of the items, each with the sum of its class.
pub open spec fn with_class_sums(sums: Rows) -> PossibleRows {
    window(sums, only_class(), Seq::<SortKey>::empty(), sum_of_class())
}

/// The columns of an item, its sum, and that sum as a share of the sum of the class.
pub open spec fn with_share(factor: Value) -> Seq<Expression> {
    seq![
        read(0),
        read(1),
        read(2),
        read(3),
        read(4),
        read(5),
        Expression::Arithmetic {
            left: Box::new(
                Expression::Cast {
                    input: Box::new(
                        Expression::Arithmetic {
                            left: Box::new(read(5)),
                            operator: ArithmeticOperator::Multiply,
                            right: Box::new(Expression::Constant(factor)),
                            result: NumberType::Decimal { precision: 38, scale: 6 },
                        },
                    ),
                    target: NumberType::Double,
                },
            ),
            operator: ArithmeticOperator::Divide,
            right: Box::new(
                Expression::Cast { input: Box::new(read(6)), target: NumberType::Double },
            ),
            result: NumberType::Double,
        },
    ]
}

/// By this column, NULL first and then the least.
pub open spec fn by_column(column: int) -> SortKey {
    SortKey { expression: read(column), is_descending: false, has_nulls_first: true }
}

pub open spec fn order_of_answer() -> Seq<SortKey> {
    seq![by_column(2), by_column(3), by_column(0), by_column(1), by_column(6)]
}

/// The answers from the sums with those of their classes.
pub open spec fn sorted_shares(sums: Rows, constants: Row) -> Answers {
    sort(project(sums, with_share(constants[5])), order_of_answer())
}

/// The answers from the sums of the items.
pub open spec fn answers_from_sums(sums: Rows, constants: Row) -> Answers {
    |output: Seq<Row>|
        holds_for_one_of(
            with_class_sums(sums),
            |rows: Rows| sorted_shares(rows, constants)(output),
        )
}

/// The sums of the items in the plan.
pub open spec fn sums_of_plan(tables: Seq<Rows>, constants: Row) -> Rows {
    sums_of_items(
        sold_of_plan(
            listed_items(tables[0], constants),
            project(tables[1], sale_columns()),
            days_between(tables[2], constants),
        ),
    )
}

pub proof fn plan_is_its_parts(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    sums: Rows,
    output: Seq<Row>,
)
    requires
        with_class_sums(sums_of_plan(tables, constants))(sums),
        sorted_shares(sums, constants)(output),
    ensures
        plan_answers(tables, constants, functions)(output),
{
    let is_answer = |rows: Rows| sorted_shares(rows, constants)(output);
    assert(is_answer(sums));
    assert(holds_for_one_of(with_class_sums(sums_of_plan(tables, constants)), is_answer));
}

} // verus!
