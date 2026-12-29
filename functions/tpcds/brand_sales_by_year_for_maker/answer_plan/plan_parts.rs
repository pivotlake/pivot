//! The parts of the plan, as pivot wrote them in the definition of the query.

use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{filter, project};
use sql_semantics::sql::order::{Answers, SortKey, limit, sort};
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

/// Whether column `column` has the value of `other`.
pub open spec fn is_equal(column: int, other: Expression) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(column)),
        compare_type: CompareType::Equal,
        right: Box::new(other),
    }
}

/// The key, maker, brand and number of the brand of an item.
pub open spec fn key_maker_and_brand() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(13),
        Expression::Column(8),
        Expression::Column(7),
    ]
}

/// Whether an item is of the maker that is asked for.
pub open spec fn has_maker(constants: Row) -> Seq<Expression> {
    seq![is_equal(1, Expression::Constant(constants[0]))]
}

/// The key, brand and number of the brand of an item.
pub open spec fn key_and_brand() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2), Expression::Column(3)]
}

/// The items of the maker.
pub open spec fn items_of_maker(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(project(tables[0], key_maker_and_brand()), has_maker(constants)),
        key_and_brand(),
    )
}

/// The day, item and price of a sale.
pub open spec fn day_item_and_price() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2), Expression::Column(15)]
}

/// Whether an item, which has three columns, is the one of the sale after it.
pub open spec fn is_item_of_sale() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(4))]
}

/// The brand of the item, and the day and price of the sale.
pub open spec fn brand_day_and_price() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(5),
    ]
}

/// The sales of the items of the maker.
pub open spec fn sales_of_items(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(items_of_maker(tables, constants), project(tables[1], day_item_and_price())),
            is_item_of_sale(),
        ),
        brand_day_and_price(),
    )
}

/// The key, month and year of a day.
pub open spec fn key_month_and_year() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(8), Expression::Column(6)]
}

/// Whether a day is in the month that is asked for, of any year.
pub open spec fn is_in_month(constants: Row) -> Seq<Expression> {
    seq![is_equal(1, Expression::Constant(constants[1]))]
}

/// The key and year of a day.
pub open spec fn key_and_year() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2)]
}

/// The days of the month, of every year.
pub open spec fn days_of_month(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(project(tables[2], key_month_and_year()), is_in_month(constants)),
        key_and_year(),
    )
}

/// Whether a sale of an item, which has four columns, was on the day after it.
pub open spec fn is_day_of_sale() -> Seq<Expression> {
    seq![is_equal(2, Expression::Column(4))]
}

/// The brand of the item, the price of the sale, and the year of its day.
pub open spec fn brand_price_and_year() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(3),
        Expression::Column(5),
    ]
}

/// The sales of the items of the maker in the month.
pub open spec fn sales_in_month(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(sales_of_items(tables, constants), days_of_month(tables, constants)),
            is_day_of_sale(),
        ),
        brand_price_and_year(),
    )
}

/// The year and the brand of a sale: what the sales are grouped by.
pub open spec fn year_and_brand() -> Seq<Expression> {
    seq![Expression::Column(3), Expression::Column(0), Expression::Column(1)]
}

/// The sum of the prices.
pub open spec fn sum_of_prices() -> Seq<AggregateFunction> {
    seq![AggregateFunction::SumOfDecimals { argument: Expression::Column(2), scale: 2 }]
}

/// The year, the number of the brand, the brand, and the sum of its prices.
pub open spec fn year_brand_and_sum() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(1),
        Expression::Column(3),
    ]
}

/// By year, then the largest sum first, then by the number of the brand.
pub open spec fn by_year_sum_and_brand() -> Seq<SortKey> {
    seq![
        SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: false },
        SortKey { expression: Expression::Column(3), is_descending: true, has_nulls_first: false },
        SortKey { expression: Expression::Column(1), is_descending: false, has_nulls_first: false },
    ]
}

/// The sums of the brands.
pub open spec fn sums_of_brands(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        aggregate(sales_in_month(tables, constants), year_and_brand(), sum_of_prices()),
        year_brand_and_sum(),
    )
}

/// What the plan returns: the brands with the largest sums.
pub open spec fn largest_sums(tables: Seq<Rows>, constants: Row) -> Answers {
    limit(
        sort(sums_of_brands(tables, constants), by_year_sum_and_brand()),
        constants[2],
        constants[3],
    )
}

} // verus!
