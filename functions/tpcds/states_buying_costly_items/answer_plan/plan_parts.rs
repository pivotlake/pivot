//! The parts of the plan, by name.
//!
//! The plan finds the number of the month in a sub-query, joins the store sales of that month
//! with their items, customers and addresses, and only then compares the price of each sold
//! item with the average price of its category. `answers_for_month` is the plan for a row of
//! the sub-query, and `plan_is_its_parts` says that an answer for a right row of the sub-query
//! is an answer of the plan.

use crate::plan_answers;
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate, aggregate_to_any};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::{left_join, product};
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{distinct, filter, holds_for_one_of, passes_all, project};
use sql_semantics::sql::order::{Answers, SortKey, limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// `left = right`, for two columns.
pub open spec fn are_same(left: int, right: int) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(left)),
        compare_type: CompareType::Equal,
        right: Box::new(Expression::Column(right)),
    }
}

/// What the comparison of a column of a row with a column of another row says about the two
/// rows together.
pub proof fn same_values_are_compared(row: Row, other: Row, left: int, right: int)
    requires
        0 <= left < row.len(),
        row.len() <= right < row.len() + other.len(),
    ensures
        passes_all(seq![are_same(left, right)], row + other) == (compare(
            row[left],
            CompareType::Equal,
            other[right - row.len()],
        ) == Value::Boolean(true)),
{
    reveal_with_fuel(evaluate, 2);
    let pair = row + other;
    let conditions = seq![are_same(left, right)];
    assert(pair[left] == row[left] && pair[right] == other[right - row.len()]);
    assert(evaluate(conditions[0], pair) == compare(
        row[left],
        CompareType::Equal,
        other[right - row.len()],
    ));
    if evaluate(conditions[0], pair) == Value::Boolean(true) {
        assert forall|i: int| 0 <= i < conditions.len() implies #[trigger] evaluate(
            conditions[i],
            pair,
        ) == Value::Boolean(true) by {
            assert(i == 0);
        }
    }
}

pub open spec fn only_first() -> Seq<Expression> {
    seq![Expression::Column(0)]
}

pub open spec fn only_second() -> Seq<Expression> {
    seq![Expression::Column(1)]
}

pub open spec fn only_third() -> Seq<Expression> {
    seq![Expression::Column(2)]
}

pub open spec fn first_two() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1)]
}

pub open spec fn first_three() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1), Expression::Column(2)]
}

/// The year, the month of the year and the number of the month of a day.
pub open spec fn month_columns() -> Seq<Expression> {
    seq![Expression::Column(6), Expression::Column(8), Expression::Column(3)]
}

/// Whether a day is in the month of the year that is asked for.
pub open spec fn is_month_of_year(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(0)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Constant(constants[0])),
        },
        Expression::Compare {
            left: Box::new(Expression::Column(1)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Constant(constants[1])),
        },
    ]
}

/// The number of the month of every day of the month that is asked for.
pub open spec fn months_of_days(days: Rows, constants: Row) -> Rows {
    project(
        project(filter(project(days, month_columns()), is_month_of_year(constants)), only_third()),
        only_first(),
    )
}

/// The rows of the sub-query: each number once that a day of the month has.
pub open spec fn months_of_plan(days: Rows, constants: Row) -> Rows {
    project(
        aggregate(
            months_of_days(days, constants),
            only_first(),
            Seq::<AggregateFunction>::empty(),
        ),
        only_first(),
    )
}

/// The first value and the number of rows.
pub open spec fn first_value_and_count() -> Seq<AggregateFunction> {
    seq![AggregateFunction::First(Expression::Column(0)), AggregateFunction::CountStar]
}

/// The value of the sub-query, which is no value that can be known if the sub-query has more
/// than `most` rows.
pub open spec fn only_value(most: Value) -> Seq<Expression> {
    seq![
        Expression::FailIf {
            check: Box::new(
                Expression::Compare {
                    left: Box::new(Expression::Column(1)),
                    compare_type: CompareType::Greater,
                    right: Box::new(Expression::Constant(most)),
                },
            ),
            value: Box::new(Expression::Column(0)),
        },
    ]
}

/// The key of a day and the number of its month.
pub open spec fn key_and_month() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(3)]
}

pub open spec fn is_in_month() -> Seq<Expression> {
    seq![are_same(1, 2)]
}

pub open spec fn key_and_found_month() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2)]
}

/// The days of the month whose number the row of the sub-query has: the key of each, and the
/// number.
pub open spec fn days_of_month(days: Rows, month: Rows, constants: Row) -> Rows {
    project(
        filter(
            product(project(days, key_and_month()), project(month, only_value(constants[2]))),
            is_in_month(),
        ),
        key_and_found_month(),
    )
}

/// The key, the price and the category of an item.
pub open spec fn item_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(5), Expression::Column(12)]
}

/// The customer, the day and the item of a store sale.
pub open spec fn sale_columns() -> Seq<Expression> {
    seq![Expression::Column(3), Expression::Column(0), Expression::Column(2)]
}

pub open spec fn is_item_of_sale() -> Seq<Expression> {
    seq![are_same(0, 5)]
}

pub open spec fn price_category_and_sale() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
    ]
}

/// Each sale with the price and the category of its item, and then its customer and its day.
pub open spec fn sold_items(items: Rows, sales: Rows) -> Rows {
    project(filter(product(items, sales), is_item_of_sale()), price_category_and_sale())
}

pub open spec fn is_day_of_sale() -> Seq<Expression> {
    seq![are_same(3, 4)]
}

pub open spec fn sale_and_day() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(4),
        Expression::Column(5),
    ]
}

/// The sold items of the days: the price, the category and the customer of each, and then
/// the day.
pub open spec fn sold_on_days(sold: Rows, days: Rows) -> Rows {
    project(filter(product(sold, days), is_day_of_sale()), sale_and_day())
}

/// The address and the key of a customer.
pub open spec fn customer_columns() -> Seq<Expression> {
    seq![Expression::Column(4), Expression::Column(0)]
}

pub open spec fn is_customer_of_sale() -> Seq<Expression> {
    seq![are_same(2, 6)]
}

pub open spec fn price_category_and_address() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1), Expression::Column(5)]
}

/// The price and the category of each sold item, with the address of its customer.
pub open spec fn sold_to_customers(sold: Rows, customers: Rows) -> Rows {
    project(filter(product(sold, customers), is_customer_of_sale()), price_category_and_address())
}

/// The key and the state of an address.
pub open spec fn address_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(8)]
}

pub open spec fn is_address_of_sale() -> Seq<Expression> {
    seq![are_same(2, 3)]
}

pub open spec fn price_category_and_state() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1), Expression::Column(4)]
}

/// The price and the category of each sold item, with the state of its customer.
pub open spec fn sold_in_states(sold: Rows, addresses: Rows) -> Rows {
    project(filter(product(sold, addresses), is_address_of_sale()), price_category_and_state())
}

/// The price, the category and the state of every item that `sales` has on a day of the
/// month, once for each sale.
pub open spec fn sales_in_states(tables: Seq<Rows>, sales: Rows, month: Rows, constants: Row) -> Rows {
    sold_in_states(
        sold_to_customers(
            sold_on_days(
                sold_items(project(tables[0], item_columns()), sales),
                days_of_month(tables[2], month, constants),
            ),
            project(tables[4], customer_columns()),
        ),
        project(tables[5], address_columns()),
    )
}

/// The categories of the sold items, each once.
pub open spec fn categories_of(sold: Rows) -> Rows {
    distinct(project(sold, only_second()))
}

/// The category and the price of an item.
pub open spec fn category_and_price() -> Seq<Expression> {
    seq![Expression::Column(12), Expression::Column(5)]
}

pub open spec fn is_of_listed_category() -> Seq<Expression> {
    seq![are_same(0, 2)]
}

/// The category and the price of every item of one of `categories`, and that category.
pub open spec fn priced_items(items: Rows, categories: Rows) -> Rows {
    project(filter(product(items, categories), is_of_listed_category()), first_three())
}

/// The sum of the prices and how many there are.
pub open spec fn sum_and_count() -> Seq<AggregateFunction> {
    seq![
        AggregateFunction::SumOfDecimals { argument: Expression::Column(1), scale: 2 },
        AggregateFunction::Count(Expression::Column(1)),
    ]
}

/// The category, and the sum divided by the count as floats.
pub open spec fn category_and_average() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Arithmetic {
            left: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(1)),
                    target: NumberType::Double,
                },
            ),
            operator: ArithmeticOperator::Divide,
            right: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(2)),
                    target: NumberType::Double,
                },
            ),
            result: NumberType::Double,
        },
    ]
}

pub open spec fn second_and_first() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(0)]
}

/// The average price of the items of each category, and then the category.
pub open spec fn averages_of(priced: Rows) -> Rows {
    project(
        project(aggregate(priced, only_first(), sum_and_count()), category_and_average()),
        second_and_first(),
    )
}

pub open spec fn is_average_of_category() -> Seq<Expression> {
    seq![are_same(1, 4)]
}

pub open spec fn price_state_and_average() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2), Expression::Column(3)]
}

/// Whether a price is more than the factor of the query times the average.
pub open spec fn is_costly(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(0)),
                    target: NumberType::Double,
                },
            ),
            compare_type: CompareType::Greater,
            right: Box::new(
                Expression::Arithmetic {
                    left: Box::new(Expression::Constant(constants[3])),
                    operator: ArithmeticOperator::Multiply,
                    right: Box::new(Expression::Column(2)),
                    result: NumberType::Double,
                },
            ),
        },
    ]
}

/// The states of the rows with a costly price.
pub open spec fn states_of_costly(compared: Rows, constants: Row) -> Rows {
    project(filter(compared, is_costly(constants)), only_second())
}

/// The price and the state of each sold item with the average price of its category, as the
/// plan finds it: the averages are those of the categories that have a sold item.
pub open spec fn compared_by_plan(sold: Rows, items: Rows) -> Rows {
    project(
        left_join(
            sold,
            averages_of(priced_items(items, categories_of(sold))),
            is_average_of_category(),
            2,
        ),
        price_state_and_average(),
    )
}

pub open spec fn count_rows() -> Seq<AggregateFunction> {
    seq![AggregateFunction::CountStar]
}

/// Whether a state has as many sales as the query asks for.
pub open spec fn has_enough(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(1)),
            compare_type: CompareType::GreaterEqual,
            right: Box::new(Expression::Constant(constants[4])),
        },
    ]
}

/// The order of the answer: by the count and then by the state, NULLs first.
pub open spec fn by_count_and_state() -> Seq<SortKey> {
    seq![
        SortKey { expression: Expression::Column(1), is_descending: false, has_nulls_first: true },
        SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: true },
    ]
}

/// The answers that the plan makes of the states of the costly sales.
pub open spec fn answers_of_states(states: Rows, constants: Row) -> Answers {
    limit(
        sort(
            project(
                filter(aggregate(states, only_first(), count_rows()), has_enough(constants)),
                first_two(),
            ),
            by_count_and_state(),
        ),
        constants[5],
        constants[6],
    )
}

/// The sold items of the plan, for a row of the sub-query.
pub open spec fn sold_of_plan(tables: Seq<Rows>, month: Rows, constants: Row) -> Rows {
    sales_in_states(tables, project(tables[1], sale_columns()), month, constants)
}

/// The answers of the plan for a row of the sub-query.
pub open spec fn answers_for_month(tables: Seq<Rows>, constants: Row, month: Rows) -> Answers {
    answers_of_states(
        states_of_costly(
            compared_by_plan(
                sold_of_plan(tables, month, constants),
                project(tables[6], category_and_price()),
            ),
            constants,
        ),
        constants,
    )
}

/// An answer for a right row of the sub-query is an answer of the plan.
pub proof fn plan_is_its_parts(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    month: Rows,
    output: Seq<Row>,
)
    requires
        aggregate_to_any(
            months_of_plan(tables[3], constants),
            Seq::<Expression>::empty(),
            first_value_and_count(),
        )(month),
        answers_for_month(tables, constants, month)(output),
    ensures
        plan_answers(tables, constants, functions)(output),
{
    let with_month = |rows_0: Rows| answers_for_month(tables, constants, rows_0)(output);
    let right_months = aggregate_to_any(
        months_of_plan(tables[3], constants),
        Seq::<Expression>::empty(),
        first_value_and_count(),
    );
    assert(right_months(month) && with_month(month));
    assert(holds_for_one_of(right_months, with_month));
}

} // verus!
