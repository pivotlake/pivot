//! The parts of the plan, as pivot wrote them in the definition of the query.

use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{filter, project};
use sql_semantics::sql::order::{Answers, SortKey, limit, sort};
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

/// The comparison of column `column` with the value of `other`.
pub open spec fn compares(column: int, compare_type: CompareType, other: Expression) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(column)),
        compare_type,
        right: Box::new(other),
    }
}

/// Whether column `column` has the value of `other`.
pub open spec fn is_equal(column: int, other: Expression) -> Expression {
    compares(column, CompareType::Equal, other)
}

/// The value of `input` as the decimal that the prices are compared as.
pub open spec fn as_wide_decimal(input: Expression) -> Expression {
    Expression::Cast {
        input: Box::new(input),
        target: NumberType::Decimal { precision: 12, scale: 2 },
    }
}

/// The price, key, maker, name and description of an item.
pub open spec fn price_key_maker_and_texts() -> Seq<Expression> {
    seq![
        Expression::Column(5),
        Expression::Column(0),
        Expression::Column(13),
        Expression::Column(1),
        Expression::Column(4),
    ]
}

/// The highest price that is asked for: the lowest, and what the query adds to it.
pub open spec fn highest_price(constants: Row) -> Expression {
    Expression::Arithmetic {
        left: Box::new(Expression::Constant(constants[0])),
        operator: ArithmeticOperator::Add,
        right: Box::new(Expression::Constant(constants[7])),
        result: NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int },
    }
}

/// Whether the price of an item is one that is asked for.
pub open spec fn has_price(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(as_wide_decimal(Expression::Column(0))),
            compare_type: CompareType::GreaterEqual,
            right: Box::new(as_wide_decimal(Expression::Constant(constants[0]))),
        },
        Expression::Compare {
            left: Box::new(as_wide_decimal(Expression::Column(0))),
            compare_type: CompareType::LessEqual,
            right: Box::new(as_wide_decimal(highest_price(constants))),
        },
    ]
}

/// Whether the maker of an item is one of the four that are asked for.
pub open spec fn has_maker(constants: Row) -> Seq<Expression> {
    seq![
        is_equal(2, Expression::Constant(constants[3])),
        is_equal(2, Expression::Constant(constants[4])),
        is_equal(2, Expression::Constant(constants[5])),
        is_equal(2, Expression::Constant(constants[6])),
    ]
}

/// Whether an item is asked for.
pub open spec fn is_wanted_item(constants: Row) -> Seq<Expression> {
    seq![Expression::And(has_price(constants)), Expression::Or(has_maker(constants))]
}

/// The price, key, name and description of an item.
pub open spec fn price_key_and_texts() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(3),
        Expression::Column(4),
    ]
}

/// The items that are asked for.
pub open spec fn wanted_items(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(project(tables[0], price_key_maker_and_texts()), is_wanted_item(constants)),
        price_key_and_texts(),
    )
}

/// The item, the day and the quantity of a row of the stock.
pub open spec fn item_day_and_quantity() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(0), Expression::Column(3)]
}

/// Whether the quantity of a row of the stock is one that the query asks for.
pub open spec fn has_quantity(constants: Row) -> Seq<Expression> {
    seq![
        Expression::And(
            seq![
                compares(2, CompareType::GreaterEqual, Expression::Constant(constants[8])),
                compares(2, CompareType::LessEqual, Expression::Constant(constants[9])),
            ],
        ),
    ]
}

/// The first two columns of a row.
pub open spec fn first_two_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1)]
}

/// The item and the day of the rows of the stock that have the quantity.
pub open spec fn stock_with_quantity(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(project(tables[1], item_day_and_quantity()), has_quantity(constants)),
        first_two_columns(),
    )
}

/// Whether an item, which has four columns, is the one of the row of the stock after it.
pub open spec fn is_item_in_stock() -> Seq<Expression> {
    seq![is_equal(1, Expression::Column(4))]
}

/// The four columns of a row, and the second column of the row after it.
pub open spec fn columns_and_second_of_other() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(5),
    ]
}

/// The wanted items with each day on which they are in stock with the quantity.
pub open spec fn items_in_stock(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(wanted_items(tables, constants), stock_with_quantity(tables, constants)),
            is_item_in_stock(),
        ),
        columns_and_second_of_other(),
    )
}

/// The key and the date of a day.
pub open spec fn key_and_date() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2)]
}

/// The day that `function` makes of the text `constants[constant]`.
pub open spec fn day_of_text(function: PivotFunction, constants: Row, constant: int) -> Expression {
    Expression::Call { function, arguments: seq![Expression::Constant(constants[constant])] }
}

/// Whether the date of a day is between the two that are asked for.
pub open spec fn is_between_days(constants: Row, functions: Seq<PivotFunction>) -> Seq<Expression> {
    seq![
        compares(1, CompareType::GreaterEqual, day_of_text(functions[0], constants, 1)),
        compares(1, CompareType::LessEqual, day_of_text(functions[1], constants, 2)),
    ]
}

/// The first column of a row.
pub open spec fn first_column() -> Seq<Expression> {
    seq![Expression::Column(0)]
}

/// The keys of the days between the two that are asked for.
pub open spec fn days_between(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>) -> Rows {
    project(
        filter(project(tables[2], key_and_date()), is_between_days(constants, functions)),
        first_column(),
    )
}

/// Whether the day of an item in stock, which has five columns, is the day after it.
pub open spec fn is_day_of_stock() -> Seq<Expression> {
    seq![is_equal(4, Expression::Column(5))]
}

/// The four columns of a row, and the first column of the row after it, which has five columns.
pub open spec fn columns_and_first_of_other() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(5),
    ]
}

/// The wanted items with each of the days that are asked for on which they are in stock with
/// the quantity.
pub open spec fn items_in_stock_on_days(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
) -> Rows {
    project(
        filter(
            product(items_in_stock(tables, constants), days_between(tables, constants, functions)),
            is_day_of_stock(),
        ),
        columns_and_first_of_other(),
    )
}

/// The item of a sale.
pub open spec fn item_of_sale() -> Seq<Expression> {
    seq![Expression::Column(15)]
}

/// Whether an item in stock, which has five columns, is the item of the sale after it.
pub open spec fn is_item_of_sale() -> Seq<Expression> {
    seq![is_equal(1, Expression::Column(5))]
}

/// The price, name and description of an item in stock, and the item of the sale after it.
pub open spec fn price_texts_and_sold_item() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(5),
    ]
}

/// The price, name and description of an item in stock.
pub open spec fn price_and_texts() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2), Expression::Column(3)]
}

/// The name, description and price of what has the price first.
pub open spec fn texts_and_price() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(2), Expression::Column(0)]
}

/// The first three columns of a row.
pub open spec fn first_three_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1), Expression::Column(2)]
}

/// The items in stock that were sold, each once: their name, description and price.
pub open spec fn sold_items_in_stock(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
) -> Rows {
    project(
        aggregate(
            project(
                filter(
                    product(
                        items_in_stock_on_days(tables, constants, functions),
                        project(tables[3], item_of_sale()),
                    ),
                    is_item_of_sale(),
                ),
                price_texts_and_sold_item(),
            ),
            texts_and_price(),
            Seq::<AggregateFunction>::empty(),
        ),
        first_three_columns(),
    )
}

/// By the first column, with NULL last.
pub open spec fn by_first_column() -> Seq<SortKey> {
    seq![
        SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: false },
    ]
}

/// The first of the sold items in stock, by their name.
pub open spec fn first_sold_items(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
) -> Answers {
    limit(
        sort(sold_items_in_stock(tables, constants, functions), by_first_column()),
        constants[10],
        constants[11],
    )
}

} // verus!
