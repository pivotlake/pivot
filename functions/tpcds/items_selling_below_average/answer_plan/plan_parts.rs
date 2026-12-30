//! The parts of the plan, as pivot wrote them in the definition of the query, with names: the
//! sales in some months, the revenue of each store and item, the average of the revenues of each
//! store, the pairs of a store and an item whose revenue is low, and what the plan makes of
//! those pairs.

use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{filter, project};
use sql_semantics::sql::order::{Answers, SortKey, limit, project_in_order, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// The value of a column.
pub open spec fn c(column: int) -> Expression {
    Expression::Column(column)
}

/// Whether the column is equal to `other`.
pub open spec fn is_equal(column: int, other: Expression) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(column)),
        compare_type: CompareType::Equal,
        right: Box::new(other),
    }
}

/// Whether two columns of a row have the same value.
pub open spec fn are_equal(left: int, right: int) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(left)),
        compare_type: CompareType::Equal,
        right: Box::new(Expression::Column(right)),
    }
}

/// What is read of a sale: the key of its date, its store, its item and its price.
pub open spec fn sale_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(7),
        Expression::Column(2),
        Expression::Column(13),
    ]
}

/// What is read of a date: its key and its month.
pub open spec fn date_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(3)]
}

/// Whether the month of a date is one of those from `first_month` to `months_after` later.
pub open spec fn in_months(first_month: Value, months_after: Value) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(1)),
            compare_type: CompareType::GreaterEqual,
            right: Box::new(Expression::Constant(first_month)),
        },
        Expression::Compare {
            left: Box::new(Expression::Column(1)),
            compare_type: CompareType::LessEqual,
            right: Box::new(
                Expression::Arithmetic {
                    left: Box::new(Expression::Constant(first_month)),
                    operator: ArithmeticOperator::Add,
                    right: Box::new(Expression::Constant(months_after)),
                    result: NumberType::Integer {
                        smallest: i32::MIN as int,
                        largest: i32::MAX as int,
                    },
                },
            ),
        },
    ]
}

pub open spec fn first_column() -> Seq<Expression> {
    seq![Expression::Column(0)]
}

/// The keys of the dates in the months, of dates with their key and their month.
pub open spec fn dates_in_months(dates: Rows, first_month: Value, months_after: Value) -> Rows {
    project(filter(dates, in_months(first_month, months_after)), first_column())
}

/// Whether a sale was on the date after it.
pub open spec fn is_sold_on_date() -> Seq<Expression> {
    seq![are_equal(0, 4)]
}

/// The store, the item and the price of a sale, and the key of its date.
pub open spec fn sold_columns() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
    ]
}

/// The sales on one of the dates, each with its store, its item, its price and the key of its
/// date.
pub open spec fn sales_on_dates(sales: Rows, dates: Rows) -> Rows {
    project(filter(product(sales, dates), is_sold_on_date()), sold_columns())
}

pub open spec fn by_store_and_item() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1)]
}

pub open spec fn sum_of_prices() -> Seq<AggregateFunction> {
    seq![AggregateFunction::SumOfDecimals { argument: Expression::Column(2), scale: 2 }]
}

/// The revenue of each store and item: the sum of the prices of its sales.
pub open spec fn revenues(sold: Rows) -> Rows {
    aggregate(sold, by_store_and_item(), sum_of_prices())
}

pub open spec fn store_and_revenue() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2)]
}

pub open spec fn by_store() -> Seq<Expression> {
    seq![Expression::Column(0)]
}

pub open spec fn sum_and_count() -> Seq<AggregateFunction> {
    seq![
        AggregateFunction::SumOfDecimals { argument: Expression::Column(1), scale: 2 },
        AggregateFunction::Count(Expression::Column(1)),
    ]
}

/// The sum of the revenues of a store, divided by how many there are.
pub open spec fn average() -> Expression {
    Expression::Arithmetic {
        left: Box::new(
            Expression::Cast { input: Box::new(Expression::Column(1)), target: NumberType::Double },
        ),
        operator: ArithmeticOperator::Divide,
        right: Box::new(
            Expression::Cast { input: Box::new(Expression::Column(2)), target: NumberType::Double },
        ),
        result: NumberType::Double,
    }
}

pub open spec fn store_and_average() -> Seq<Expression> {
    seq![Expression::Column(0), average()]
}

/// The sums and the counts of the revenues of each store.
pub open spec fn revenue_sums(sold: Rows) -> Rows {
    aggregate(project(revenues(sold), store_and_revenue()), by_store(), sum_and_count())
}

/// The average of the revenues of the items of each store.
pub open spec fn averages(sold: Rows) -> Rows {
    project(revenue_sums(sold), store_and_average())
}

/// Whether a revenue is of the store of the average after it, and at most `factor` times that
/// average.
pub open spec fn is_low(factor: Value) -> Seq<Expression> {
    seq![
        are_equal(0, 3),
        Expression::Compare {
            left: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(2)),
                    target: NumberType::Double,
                },
            ),
            compare_type: CompareType::LessEqual,
            right: Box::new(
                Expression::Arithmetic {
                    left: Box::new(Expression::Constant(factor)),
                    operator: ArithmeticOperator::Multiply,
                    right: Box::new(Expression::Column(4)),
                    result: NumberType::Double,
                },
            ),
        },
    ]
}

pub open spec fn item_revenue_and_store() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(2), Expression::Column(3)]
}

/// The item, the revenue and the store of each revenue that is low for its store.
pub open spec fn low_revenues(revenues: Rows, averages: Rows, factor: Value) -> Rows {
    project(filter(product(revenues, averages), is_low(factor)), item_revenue_and_store())
}

/// The low revenues among those of the sales `sold`, where the averages are those of the sales
/// `sold_again`.
pub open spec fn low_revenues_of(sold: Rows, sold_again: Rows, factor: Value) -> Rows {
    low_revenues(revenues(sold), averages(sold_again), factor)
}

/// The sales of one table in the months, by the dates of another.
pub open spec fn sold_in_months(sales: Rows, dates: Rows, first_month: Value, months_after: Value) -> Rows {
    sales_on_dates(
        project(sales, sale_columns()),
        dates_in_months(project(dates, date_columns()), first_month, months_after),
    )
}

/// The low revenues of the plan. It reads the sales and the dates twice: once for the revenues,
/// and once for the averages.
pub open spec fn low_revenues_of_plan(tables: Seq<Rows>, constants: Row) -> Rows {
    low_revenues_of(
        sold_in_months(tables[2], tables[3], constants[0], constants[1]),
        sold_in_months(tables[4], tables[5], constants[0], constants[2]),
        constants[3],
    )
}

/// What is read of a store: its key and its name.
pub open spec fn store_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(5)]
}

/// What is read of an item: its key, its description, its price, its cost and its brand.
pub open spec fn item_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(8),
    ]
}

/// Whether a store is the one of the low revenue after it.
pub open spec fn is_store_of_revenue() -> Seq<Expression> {
    seq![are_equal(0, 4)]
}

/// The key and the name of a store, and the item and the revenue after it.
pub open spec fn store_with_revenue() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
    ]
}

/// The low revenues with the name of their store.
pub open spec fn revenues_of_stores(stores: Rows, low: Rows) -> Rows {
    project(
        filter(product(project(stores, store_columns()), low), is_store_of_revenue()),
        store_with_revenue(),
    )
}

/// Whether an item is the one of the low revenue after it.
pub open spec fn is_item_of_revenue() -> Seq<Expression> {
    seq![are_equal(0, 7)]
}

/// What is shown of an item, and the store and the revenue after it.
pub open spec fn item_with_revenue() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
    ]
}

/// The low revenues with what is shown of their item and their store.
pub open spec fn revenues_of_items(items: Rows, of_stores: Rows) -> Rows {
    project(
        filter(product(project(items, item_columns()), of_stores), is_item_of_revenue()),
        item_with_revenue(),
    )
}

/// The columns in the order of the answer, and then the keys of the store and the item.
pub open spec fn shown_columns() -> Seq<Expression> {
    seq![
        Expression::Column(5),
        Expression::Column(0),
        Expression::Column(7),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(6),
    ]
}

/// The order of the answer: by the name of the store, the description of the item, and then
/// their keys.
pub open spec fn order_of_answer() -> Seq<SortKey> {
    seq![
        SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: true },
        SortKey { expression: Expression::Column(1), is_descending: false, has_nulls_first: true },
        SortKey { expression: Expression::Column(6), is_descending: false, has_nulls_first: true },
        SortKey { expression: Expression::Column(7), is_descending: false, has_nulls_first: true },
    ]
}

pub open spec fn answer_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
    ]
}

/// The rows that are sorted for the answer.
pub open spec fn shown_revenues(low: Rows, tables: Seq<Rows>) -> Rows {
    project(revenues_of_items(tables[0], revenues_of_stores(tables[1], low)), shown_columns())
}

/// What the plan makes of the low revenues.
pub open spec fn answers_of(low: Rows, tables: Seq<Rows>, constants: Row) -> Answers {
    project_in_order(
        limit(
            sort(shown_revenues(low, tables), order_of_answer()),
            constants[4],
            constants[5],
        ),
        answer_columns(),
    )
}

} // verus!
