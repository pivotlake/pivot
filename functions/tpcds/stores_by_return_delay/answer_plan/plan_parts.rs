//! The parts of the plan, each with a name: the rows of every step, and the expressions that
//! the steps are made with.

use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{filter, project};
use sql_semantics::sql::order::{Answers, SortKey, limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// Whether the column is equal to `other`.
pub open spec fn is_equal(column: int, other: Expression) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(column)),
        compare_type: CompareType::Equal,
        right: Box::new(other),
    }
}

/// The key of a store, and the ten columns that describe it: its name, the number of its
/// company, and its address.
pub open spec fn store_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(5),
        Expression::Column(16),
        Expression::Column(18),
        Expression::Column(19),
        Expression::Column(20),
        Expression::Column(21),
        Expression::Column(22),
        Expression::Column(23),
        Expression::Column(24),
        Expression::Column(25),
    ]
}

/// The ticket, the item, the date, the customer and the store of a sale.
pub open spec fn sale_columns() -> Seq<Expression> {
    seq![
        Expression::Column(9),
        Expression::Column(2),
        Expression::Column(0),
        Expression::Column(3),
        Expression::Column(7),
    ]
}

/// The ticket, the item, the date and the customer of a return.
pub open spec fn return_columns() -> Seq<Expression> {
    seq![
        Expression::Column(9),
        Expression::Column(2),
        Expression::Column(0),
        Expression::Column(3),
    ]
}

/// The year, the month and the key of a day.
pub open spec fn day_columns() -> Seq<Expression> {
    seq![Expression::Column(6), Expression::Column(8), Expression::Column(0)]
}

/// Whether a day is in the year and the month that are asked for.
pub open spec fn is_in_month(constants: Row) -> Seq<Expression> {
    seq![
        is_equal(0, Expression::Constant(constants[0])),
        is_equal(1, Expression::Constant(constants[1])),
    ]
}

/// The key of a day, after its year and its month.
pub open spec fn key_of_day() -> Seq<Expression> {
    seq![Expression::Column(2)]
}

/// The keys of the days of the month.
pub open spec fn days_of_month(tables: Seq<Rows>, constants: Row) -> Rows {
    project(filter(project(tables[3], day_columns()), is_in_month(constants)), key_of_day())
}

/// Whether a return, which has four columns, is of the day after it.
pub open spec fn is_returned_on_day() -> Seq<Expression> {
    seq![is_equal(2, Expression::Column(4))]
}

/// The four columns of a return, and the key of its day.
pub open spec fn return_and_day() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
    ]
}

/// The returns of the month.
pub open spec fn returns_of_month(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(project(tables[2], return_columns()), days_of_month(tables, constants)),
            is_returned_on_day(),
        ),
        return_and_day(),
    )
}

/// Whether a sale, which has five columns, has the ticket, the item and the customer of the
/// return after it.
pub open spec fn is_returned_sale() -> Seq<Expression> {
    seq![
        is_equal(0, Expression::Column(5)),
        is_equal(1, Expression::Column(6)),
        is_equal(3, Expression::Column(8)),
    ]
}

/// The date and the store of a sale, and the date of its return.
pub open spec fn dates_and_store() -> Seq<Expression> {
    seq![Expression::Column(2), Expression::Column(4), Expression::Column(7)]
}

/// The sales with a return in the month, once for each such return.
pub open spec fn returned_sales(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(project(tables[1], sale_columns()), returns_of_month(tables, constants)),
            is_returned_sale(),
        ),
        dates_and_store(),
    )
}

/// Whether a store, which has eleven columns, is the one of the sale after it.
pub open spec fn is_sold_in_store() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(12))]
}

/// The ten columns that describe the store, the date of the sale and the date of the return.
pub open spec fn store_and_dates() -> Seq<Expression> {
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
        Expression::Column(13),
    ]
}

/// The returned sales, each with its store.
pub open spec fn sales_of_stores(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(project(tables[0], store_columns()), returned_sales(tables, constants)),
            is_sold_in_store(),
        ),
        store_and_dates(),
    )
}

pub open spec fn key_only() -> Seq<Expression> {
    seq![Expression::Column(0)]
}

/// Whether a sale with its store, which has twelve columns, was sold on the day after it.
pub open spec fn is_sold_on_day() -> Seq<Expression> {
    seq![is_equal(10, Expression::Column(12))]
}

/// The twelve columns of a sale with its store, and the key of its day.
pub open spec fn sale_and_day() -> Seq<Expression> {
    seq![
        Expression::Column(0),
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
    ]
}

/// The returned sales with their stores, once for each day with the date of the sale.
pub open spec fn sales_on_days(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(sales_of_stores(tables, constants), project(tables[4], key_only())),
            is_sold_on_day(),
        ),
        sale_and_day(),
    )
}

/// The days from the sale to the return.
pub open spec fn days_until_return() -> Expression {
    Expression::Arithmetic {
        left: Box::new(Expression::Column(11)),
        operator: ArithmeticOperator::Subtract,
        right: Box::new(Expression::Column(10)),
        result: NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int },
    }
}

/// The ten columns that describe the store, and the days from the sale to the return.
pub open spec fn store_and_delay() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        days_until_return(),
    ]
}

/// The delay of each returned sale, with its store.
pub open spec fn delays_of_stores(tables: Seq<Rows>, constants: Row) -> Rows {
    project(sales_on_days(tables, constants), store_and_delay())
}

/// The ten columns that describe a store.
pub open spec fn store_only() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
    ]
}

/// The delay, which is in column 10, compared with a number of days.
pub open spec fn compare_delay(compare_type: CompareType, days: Value) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(10)),
        compare_type,
        right: Box::new(Expression::Constant(days)),
    }
}

/// Whether the delay is of more than `over` days, and of at most `most`.
pub open spec fn is_delay_between(over: Value, most: Value) -> Expression {
    Expression::And(
        seq![compare_delay(CompareType::Greater, over), compare_delay(CompareType::LessEqual, most)],
    )
}

/// `counted` for a row that the condition is true for, and `otherwise` for the others.
pub open spec fn choose_number(condition: Expression, counted: Value, otherwise: Value) -> Expression {
    Expression::Case {
        conditions: seq![condition],
        results: seq![Expression::Constant(counted)],
        otherwise: Box::new(Expression::Constant(otherwise)),
    }
}

/// What a return within the first number of days counts as.
pub open spec fn count_soon_returned(constants: Row) -> Expression {
    choose_number(compare_delay(CompareType::LessEqual, constants[2]), constants[3], constants[4])
}

/// What a return counts as for the class of delays whose four constants begin at `first`:
/// the two bounds, and the numbers for a delay between them and for another one.
pub open spec fn count_returned_between(constants: Row, first: int) -> Expression {
    choose_number(
        is_delay_between(constants[first], constants[first + 1]),
        constants[first + 2],
        constants[first + 3],
    )
}

/// What a return after the last number of days counts as.
pub open spec fn count_late_returned(constants: Row) -> Expression {
    choose_number(compare_delay(CompareType::Greater, constants[17]), constants[18], constants[19])
}

/// The ten columns that describe a store, and what the row counts as in each of the five
/// classes of delays.
pub open spec fn store_and_classes(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        count_soon_returned(constants),
        count_returned_between(constants, 5),
        count_returned_between(constants, 9),
        count_returned_between(constants, 13),
        count_late_returned(constants),
    ]
}

/// The number of returns in each of the five classes of delays.
pub open spec fn counts_by_delay(constants: Row) -> Seq<AggregateFunction> {
    seq![
        AggregateFunction::Sum(count_soon_returned(constants)),
        AggregateFunction::Sum(count_returned_between(constants, 5)),
        AggregateFunction::Sum(count_returned_between(constants, 9)),
        AggregateFunction::Sum(count_returned_between(constants, 13)),
        AggregateFunction::Sum(count_late_returned(constants)),
    ]
}

/// The ten columns that describe a store, and its five counts.
pub open spec fn store_and_counts() -> Seq<Expression> {
    seq![
        Expression::Column(0),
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
        Expression::Column(14),
    ]
}

/// The returns of the month of each store, counted by their delay.
pub open spec fn counts_of_stores(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        aggregate(delays_of_stores(tables, constants), store_only(), counts_by_delay(constants)),
        store_and_counts(),
    )
}

/// A column in rising order, with NULL last.
pub open spec fn sort_by_column(column: int) -> SortKey {
    SortKey { expression: Expression::Column(column), is_descending: false, has_nulls_first: false }
}

/// `ORDER BY` the ten columns that describe a store.
pub open spec fn by_store() -> Seq<SortKey> {
    seq![
        sort_by_column(0),
        sort_by_column(1),
        sort_by_column(2),
        sort_by_column(3),
        sort_by_column(4),
        sort_by_column(5),
        sort_by_column(6),
        sort_by_column(7),
        sort_by_column(8),
        sort_by_column(9),
    ]
}

/// The first stores in that order, with their counts.
pub open spec fn first_stores(tables: Seq<Rows>, constants: Row) -> Answers {
    limit(
        sort(counts_of_stores(tables, constants), by_store()),
        constants[20],
        constants[21],
    )
}

} // verus!
