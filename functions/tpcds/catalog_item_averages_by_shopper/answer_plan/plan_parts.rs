//! The parts of the plan, as pivot wrote them in the definition of the query.

use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{filter, project};
use sql_semantics::sql::order::{Answers, SortKey, limit, sort};
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

/// Column `index` of a row.
pub open spec fn c(index: int) -> Expression {
    Expression::Column(index)
}

/// Whether column `column` has the value of `other`.
pub open spec fn is_equal(column: int, other: Expression) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(column)),
        compare_type: CompareType::Equal,
        right: Box::new(other),
    }
}

/// Only the first column: the key of a row of a table, or the id of an item.
pub open spec fn only_first() -> Seq<Expression> {
    seq![Expression::Column(0)]
}

/// The key, gender, marital status and education of a kind of shopper.
pub open spec fn key_and_traits() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
    ]
}

/// Whether a kind of shopper has the gender, marital status and education that are asked for.
pub open spec fn has_traits(constants: Row) -> Seq<Expression> {
    seq![
        is_equal(1, Expression::Constant(constants[0])),
        is_equal(2, Expression::Constant(constants[1])),
        is_equal(3, Expression::Constant(constants[2])),
    ]
}

/// The keys of the kinds of shoppers that are asked for.
pub open spec fn wanted_shoppers(tables: Seq<Rows>, constants: Row) -> Rows {
    project(filter(project(tables[2], key_and_traits()), has_traits(constants)), only_first())
}

/// The key and the year of a day.
pub open spec fn key_and_year() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(6)]
}

/// Whether a day is in the year that is asked for.
pub open spec fn is_in_year(constants: Row) -> Seq<Expression> {
    seq![is_equal(1, Expression::Constant(constants[3]))]
}

/// The keys of the days of the year.
pub open spec fn days_of_year(tables: Seq<Rows>, constants: Row) -> Rows {
    project(filter(project(tables[3], key_and_year()), is_in_year(constants)), only_first())
}

/// The key of a promotion, and whether it is sent by mail and shown at events.
pub open spec fn key_and_channels() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(9), Expression::Column(14)]
}

/// Whether a promotion has one of the two channels as the query says.
pub open spec fn has_channel_off(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Or(
            seq![
                is_equal(1, Expression::Constant(constants[4])),
                is_equal(2, Expression::Constant(constants[5])),
            ],
        ),
    ]
}

/// The keys of the promotions that have one of the two channels off.
pub open spec fn wanted_promotions(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(project(tables[4], key_and_channels()), has_channel_off(constants)),
        only_first(),
    )
}

/// The day, item, kind of shopper and promotion of a sale, and then its four amounts: quantity,
/// list price, coupon amount and sales price.
pub open spec fn keys_and_amounts() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(15),
        Expression::Column(4),
        Expression::Column(16),
        Expression::Column(18),
        Expression::Column(20),
        Expression::Column(27),
        Expression::Column(21),
    ]
}

/// Every sale.
pub open spec fn all_sales(tables: Seq<Rows>) -> Rows {
    project(tables[1], keys_and_amounts())
}

/// Whether a sale, which has eight columns, was to the kind of shopper after it.
pub open spec fn is_shopper_of_sale() -> Seq<Expression> {
    seq![is_equal(2, Expression::Column(8))]
}

/// A sale without its kind of shopper, and the key of the kind of shopper after it.
pub open spec fn sale_after_shopper() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
    ]
}

/// The sales to the shoppers that are asked for: day, item, promotion, the four amounts and the
/// kind of shopper.
pub open spec fn sales_to_shoppers(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(all_sales(tables), wanted_shoppers(tables, constants)),
            is_shopper_of_sale(),
        ),
        sale_after_shopper(),
    )
}

/// Whether a sale to a shopper, which has eight columns and starts with its day, was on the day
/// after it.
pub open spec fn is_day_of_sale() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(8))]
}

/// The item, the promotion and the four amounts of a sale, and the key of the day after it.
pub open spec fn sale_after_day() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(8),
    ]
}

/// The sales to the shoppers in the year: item, promotion, the four amounts and the day.
pub open spec fn sales_in_year(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(sales_to_shoppers(tables, constants), days_of_year(tables, constants)),
            is_day_of_sale(),
        ),
        sale_after_day(),
    )
}

/// Whether a sale in the year, which has seven columns and its promotion second, had the
/// promotion after it.
pub open spec fn is_promotion_of_sale() -> Seq<Expression> {
    seq![is_equal(1, Expression::Column(7))]
}

/// The item and the four amounts of a sale, and the key of the promotion after it.
pub open spec fn sale_after_promotion() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(7),
    ]
}

/// The sales to the shoppers in the year with one of the promotions: item, the four amounts
/// and the promotion.
pub open spec fn promoted_sales(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(sales_in_year(tables, constants), wanted_promotions(tables, constants)),
            is_promotion_of_sale(),
        ),
        sale_after_promotion(),
    )
}

/// The key and the id of an item.
pub open spec fn key_and_id() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1)]
}

/// Every item.
pub open spec fn all_items(tables: Seq<Rows>) -> Rows {
    project(tables[0], key_and_id())
}

/// Whether an item, which has two columns, is the one of the sale after it.
pub open spec fn is_item_of_sale() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(2))]
}

/// The id of the item, and the four amounts of the sale after it.
pub open spec fn id_and_amounts() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
    ]
}

/// The sales that are asked for of `items`, each with the id of its item and its four amounts.
pub open spec fn sales_with_ids_of(items: Rows, tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(product(items, promoted_sales(tables, constants)), is_item_of_sale()),
        id_and_amounts(),
    )
}

/// The sales that are asked for, each with the id of its item and its four amounts.
pub open spec fn sales_with_ids(tables: Seq<Rows>, constants: Row) -> Rows {
    sales_with_ids_of(all_items(tables), tables, constants)
}

/// The sum of each of the four amounts, and then how many sales have each of them.
pub open spec fn sums_and_counts() -> Seq<AggregateFunction> {
    seq![
        AggregateFunction::Sum(Expression::Column(1)),
        AggregateFunction::SumOfDecimals { argument: Expression::Column(2), scale: 2 },
        AggregateFunction::SumOfDecimals { argument: Expression::Column(3), scale: 2 },
        AggregateFunction::SumOfDecimals { argument: Expression::Column(4), scale: 2 },
        AggregateFunction::Count(Expression::Column(1)),
        AggregateFunction::Count(Expression::Column(2)),
        AggregateFunction::Count(Expression::Column(3)),
        AggregateFunction::Count(Expression::Column(4)),
    ]
}

/// The sum in column `sum` divided by the count in column `count`, as floats.
pub open spec fn average_of(sum: int, count: int) -> Expression {
    Expression::Arithmetic {
        left: Box::new(
            Expression::Cast {
                input: Box::new(Expression::Column(sum)),
                target: NumberType::Double,
            },
        ),
        operator: ArithmeticOperator::Divide,
        right: Box::new(
            Expression::Cast {
                input: Box::new(Expression::Column(count)),
                target: NumberType::Double,
            },
        ),
        result: NumberType::Double,
    }
}

/// The id, and the average of each of the four amounts.
pub open spec fn id_and_averages() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        average_of(1, 5),
        average_of(2, 6),
        average_of(3, 7),
        average_of(4, 8),
    ]
}

/// All five columns as they are.
pub open spec fn all_five() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
    ]
}

/// The sums and counts of the sales of each id of `items`.
pub open spec fn sums_of(items: Rows, tables: Seq<Rows>, constants: Row) -> Rows {
    aggregate(sales_with_ids_of(items, tables, constants), only_first(), sums_and_counts())
}

/// The averages of the four amounts for each id of `items`.
pub open spec fn averages_of(items: Rows, tables: Seq<Rows>, constants: Row) -> Rows {
    project(project(sums_of(items, tables, constants), id_and_averages()), all_five())
}

/// The averages of the four amounts for each id.
pub open spec fn averages_of_ids(tables: Seq<Rows>, constants: Row) -> Rows {
    averages_of(all_items(tables), tables, constants)
}

/// By the id.
pub open spec fn by_id() -> Seq<SortKey> {
    seq![SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: false }]
}

/// The whole plan: the averages of the first ids.
pub open spec fn first_averages(tables: Seq<Rows>, constants: Row) -> Answers {
    limit(sort(averages_of_ids(tables, constants), by_id()), constants[6], constants[7])
}

} // verus!
