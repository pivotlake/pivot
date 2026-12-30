//! The parts of the plan, by name. The plan adds up, for each maker that has an item of the
//! category, the sales of its items in three tables of sales.

use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::join::{product, semi_join};
use sql_semantics::sql::number::NumberType;
use sql_semantics::sql::operator::{filter, project, union_all};
use sql_semantics::sql::order::SortKey;
use sql_semantics::sql::value::{Row, Rows};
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

pub open spec fn only_first() -> Seq<Expression> {
    seq![c(0)]
}

pub open spec fn only_second() -> Seq<Expression> {
    seq![c(1)]
}

pub open spec fn first_two() -> Seq<Expression> {
    seq![c(0), c(1)]
}

/// The key, the year and the month of a day.
pub open spec fn day_columns() -> Seq<Expression> {
    seq![c(0), c(6), c(8)]
}

/// Whether a day is in the month that is asked for.
pub open spec fn is_in_month(constants: Row) -> Seq<Expression> {
    seq![
        is_equal(1, Expression::Constant(constants[1])),
        is_equal(2, Expression::Constant(constants[2])),
    ]
}

/// The keys of the days of the month.
pub open spec fn days_of_month(dates: Rows, constants: Row) -> Rows {
    project(filter(project(dates, day_columns()), is_in_month(constants)), only_first())
}

/// The key of an address and the offset of its time zone.
pub open spec fn address_columns() -> Seq<Expression> {
    seq![c(0), c(11)]
}

/// An offset as the plan compares it.
pub open spec fn as_offset(value: Expression) -> Expression {
    Expression::Cast {
        input: Box::new(value),
        target: NumberType::Decimal { precision: 12, scale: 2 },
    }
}

/// Whether an address is in the time zone that is asked for.
pub open spec fn is_in_zone(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(as_offset(c(1))),
            compare_type: CompareType::Equal,
            right: Box::new(as_offset(Expression::Constant(constants[3]))),
        },
    ]
}

/// The keys of the addresses in the time zone.
pub open spec fn addresses_of_zone(addresses: Rows, constants: Row) -> Rows {
    project(filter(project(addresses, address_columns()), is_in_zone(constants)), only_first())
}

/// The maker and the key of an item.
pub open spec fn maker_and_key() -> Seq<Expression> {
    seq![c(13), c(0)]
}

/// The category and the maker of an item.
pub open spec fn category_and_maker() -> Seq<Expression> {
    seq![c(12), c(13)]
}

pub open spec fn is_of_category(constants: Row) -> Seq<Expression> {
    seq![is_equal(0, Expression::Constant(constants[0]))]
}

/// The makers of the items of the category.
pub open spec fn makers_of_category(items: Rows, constants: Row) -> Rows {
    project(
        project(filter(project(items, category_and_maker()), is_of_category(constants)), only_second()),
        only_first(),
    )
}

pub open spec fn has_listed_maker() -> Seq<Expression> {
    seq![is_equal(0, c(2))]
}

/// The maker and the key of the items whose maker has an item of the category.
pub open spec fn listed_items(items: Rows, listing: Rows, constants: Row) -> Rows {
    project(
        semi_join(
            project(items, maker_and_key()),
            makers_of_category(listing, constants),
            has_listed_maker(),
        ),
        first_two(),
    )
}

/// A sale has its item, day, address and price; the day it is joined with comes after them.
pub open spec fn is_day_of_sale() -> Seq<Expression> {
    seq![is_equal(1, c(4))]
}

/// The item, the address and the price of a sale, and the key of its day.
pub open spec fn sale_on_day() -> Seq<Expression> {
    seq![c(0), c(2), c(3), c(4)]
}

/// The sales on the days.
pub open spec fn sales_on_days(sales: Rows, days: Rows) -> Rows {
    project(filter(product(sales, days), is_day_of_sale()), sale_on_day())
}

pub open spec fn is_address_of_sale() -> Seq<Expression> {
    seq![is_equal(1, c(4))]
}

/// The item and the price of a sale, and the key of its address.
pub open spec fn sale_at_address() -> Seq<Expression> {
    seq![c(0), c(2), c(4)]
}

/// The sales on the days to one of the addresses.
pub open spec fn sales_in_zone(sales: Rows, days: Rows, addresses: Rows) -> Rows {
    project(
        filter(product(sales_on_days(sales, days), addresses), is_address_of_sale()),
        sale_at_address(),
    )
}

/// A sale has its item, price and address; the maker and the key of an item come after them.
pub open spec fn is_item_of_sale() -> Seq<Expression> {
    seq![is_equal(0, c(4))]
}

pub open spec fn price_and_maker() -> Seq<Expression> {
    seq![c(1), c(3)]
}

/// The price and the maker of each sale.
pub open spec fn sales_with_makers(sales: Rows, items: Rows) -> Rows {
    project(filter(product(sales, items), is_item_of_sale()), price_and_maker())
}

pub open spec fn sum_of_column(column: int) -> Seq<AggregateFunction> {
    seq![AggregateFunction::SumOfDecimals { argument: c(column), scale: 2 }]
}

/// The sum of the prices of each maker in one table of sales.
pub open spec fn sums_of_channel(sales: Rows, items: Rows) -> Rows {
    project(
        project(
            project(
                aggregate(sales_with_makers(sales, items), only_second(), sum_of_column(0)),
                first_two(),
            ),
            first_two(),
        ),
        first_two(),
    )
}

pub open spec fn store_columns() -> Seq<Expression> {
    seq![c(2), c(0), c(6), c(15)]
}

pub open spec fn catalog_columns() -> Seq<Expression> {
    seq![c(15), c(0), c(6), c(23)]
}

pub open spec fn web_columns() -> Seq<Expression> {
    seq![c(3), c(0), c(7), c(23)]
}

/// The sums of the channel whose tables start with table `first`, which has the sales. After
/// it come the dates, the addresses, the items and the items that are searched for the category.
pub open spec fn sums_of_tables(
    tables: Seq<Rows>,
    first: int,
    columns: Seq<Expression>,
    constants: Row,
) -> Rows {
    sums_of_channel(
        sales_in_zone(
            project(tables[first], columns),
            days_of_month(tables[first + 1], constants),
            addresses_of_zone(tables[first + 2], constants),
        ),
        listed_items(tables[first + 3], tables[first + 4], constants),
    )
}

/// The total of each maker.
pub open spec fn totals_of(in_stores: Rows, by_catalog: Rows, on_web: Rows) -> Rows {
    project(
        aggregate(
            union_all(union_all(in_stores, by_catalog), on_web),
            only_first(),
            sum_of_column(1),
        ),
        first_two(),
    )
}

pub open spec fn totals_of_plan(tables: Seq<Rows>, constants: Row) -> Rows {
    totals_of(
        sums_of_tables(tables, 0, store_columns(), constants),
        sums_of_tables(tables, 5, catalog_columns(), constants),
        sums_of_tables(tables, 10, web_columns(), constants),
    )
}

/// The order that the query asks for.
pub open spec fn by_total() -> Seq<SortKey> {
    seq![SortKey { expression: c(1), is_descending: false, has_nulls_first: false }]
}

} // verus!
