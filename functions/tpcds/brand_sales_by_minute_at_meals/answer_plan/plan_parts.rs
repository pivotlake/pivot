//! The parts of the plan, by name. The plan has the sales of one month in three tables, keeps
//! those of the items of one manager at the time of two meals, and adds up their prices by
//! brand and minute.

use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{filter, project, union_all};
use sql_semantics::sql::order::SortKey;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// A column of a row.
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

/// The key, the manager, the brand and the number of the brand of an item.
pub open spec fn key_manager_and_brand() -> Seq<Expression> {
    seq![c(0), c(20), c(8), c(7)]
}

pub open spec fn has_manager(constants: Row) -> Seq<Expression> {
    seq![is_equal(1, Expression::Constant(constants[0]))]
}

pub open spec fn key_and_brand() -> Seq<Expression> {
    seq![c(0), c(2), c(3)]
}

/// The key, the brand and the number of the brand of the items of the manager.
pub open spec fn items_of_manager(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(project(tables[0], key_manager_and_brand()), has_manager(constants)),
        key_and_brand(),
    )
}

/// The key, the month and the year of a day.
pub open spec fn key_month_and_year() -> Seq<Expression> {
    seq![c(0), c(8), c(6)]
}

pub open spec fn is_in_month(constants: Row) -> Seq<Expression> {
    seq![
        is_equal(1, Expression::Constant(constants[1])),
        is_equal(2, Expression::Constant(constants[2])),
    ]
}

/// The keys of the days of the month.
pub open spec fn days_of_month(days: Rows, constants: Row) -> Rows {
    project(filter(project(days, key_month_and_year()), is_in_month(constants)), seq![c(0)])
}

/// A sale has its day, price, item and time; the day it is joined with comes after them.
pub open spec fn is_day_of_sale() -> Seq<Expression> {
    seq![is_equal(0, c(4))]
}

pub open spec fn price_item_time_and_day() -> Seq<Expression> {
    seq![c(1), c(2), c(3), c(4)]
}

pub open spec fn first_three() -> Seq<Expression> {
    seq![c(0), c(1), c(2)]
}

/// The price, the item, the time and the day of the sales in the month.
pub open spec fn sales_with_day(sales: Rows, days: Rows, constants: Row) -> Rows {
    project(
        filter(product(sales, days_of_month(days, constants)), is_day_of_sale()),
        price_item_time_and_day(),
    )
}

/// The price, the item and the time of the sales in the month.
pub open spec fn sales_in_month(sales: Rows, days: Rows, constants: Row) -> Rows {
    project(project(sales_with_day(sales, days, constants), first_three()), first_three())
}

/// The day, the price, the item and the time of a sale on the web, by catalog, and in a store.
pub open spec fn columns_on_web() -> Seq<Expression> {
    seq![c(0), c(23), c(3), c(1)]
}

pub open spec fn columns_by_catalog() -> Seq<Expression> {
    seq![c(0), c(23), c(15), c(1)]
}

pub open spec fn columns_in_store() -> Seq<Expression> {
    seq![c(0), c(15), c(2), c(1)]
}

/// The sales in the month of all three tables.
pub open spec fn all_sales_in_month(tables: Seq<Rows>, constants: Row) -> Rows {
    union_all(
        union_all(
            sales_in_month(project(tables[1], columns_on_web()), tables[2], constants),
            sales_in_month(project(tables[3], columns_by_catalog()), tables[4], constants),
        ),
        sales_in_month(project(tables[5], columns_in_store()), tables[6], constants),
    )
}

/// An item has three columns; the price, the item and the time of the sale come after them.
pub open spec fn is_item_of_sale() -> Seq<Expression> {
    seq![is_equal(0, c(4))]
}

pub open spec fn brand_price_and_time() -> Seq<Expression> {
    seq![c(1), c(2), c(3), c(5)]
}

/// The brand, the price and the time of the sales of the items.
pub open spec fn sales_of_items(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(items_of_manager(tables, constants), all_sales_in_month(tables, constants)),
            is_item_of_sale(),
        ),
        brand_price_and_time(),
    )
}

/// The key, the meal, the hour and the minute of a time.
pub open spec fn key_meal_hour_and_minute() -> Seq<Expression> {
    seq![c(0), c(9), c(3), c(4)]
}

pub open spec fn is_at_a_meal(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Or(
            seq![
                is_equal(1, Expression::Constant(constants[3])),
                is_equal(1, Expression::Constant(constants[4])),
            ],
        ),
    ]
}

pub open spec fn key_hour_and_minute() -> Seq<Expression> {
    seq![c(0), c(2), c(3)]
}

/// The key, the hour and the minute of the times of the two meals.
pub open spec fn times_of_meals(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(project(tables[7], key_meal_hour_and_minute()), is_at_a_meal(constants)),
        key_hour_and_minute(),
    )
}

pub open spec fn is_time_of_sale() -> Seq<Expression> {
    seq![is_equal(3, c(4))]
}

pub open spec fn brand_price_hour_and_minute() -> Seq<Expression> {
    seq![c(0), c(1), c(2), c(5), c(6)]
}

/// The brand, the price, the hour and the minute of the sales at the time of a meal.
pub open spec fn sales_at_meals(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(sales_of_items(tables, constants), times_of_meals(tables, constants)),
            is_time_of_sale(),
        ),
        brand_price_hour_and_minute(),
    )
}

pub open spec fn brand_and_minute() -> Seq<Expression> {
    seq![c(0), c(1), c(3), c(4)]
}

pub open spec fn sum_of_prices() -> Seq<AggregateFunction> {
    seq![AggregateFunction::SumOfDecimals { argument: c(2), scale: 2 }]
}

pub open spec fn number_name_minute_and_sum() -> Seq<Expression> {
    seq![c(1), c(0), c(2), c(3), c(4)]
}

/// The sum of the prices of each brand and minute.
pub open spec fn sums_of_brands(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        aggregate(sales_at_meals(tables, constants), brand_and_minute(), sum_of_prices()),
        number_name_minute_and_sum(),
    )
}

/// The order that the query asks for.
pub open spec fn by_sum_brand_and_minute() -> Seq<SortKey> {
    seq![
        SortKey { expression: c(4), is_descending: true, has_nulls_first: true },
        SortKey { expression: c(0), is_descending: false, has_nulls_first: true },
        SortKey { expression: c(2), is_descending: false, has_nulls_first: true },
        SortKey { expression: c(3), is_descending: false, has_nulls_first: true },
    ]
}

} // verus!
