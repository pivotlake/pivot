//! The parts of the plan, by name. The plan adds up, for each id of an item of the category,
//! the sales of the items with that id in three tables of sales. `plan_is_its_parts` says that
//! the plan is these parts put together.

use crate::plan_answers;
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::{product, semi_join};
use sql_semantics::sql::number::NumberType;
use sql_semantics::sql::operator::{filter, passes_all, project, union_all};
use sql_semantics::sql::order::{Answers, SortKey, limit, sort};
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

/// Whether two columns have the same value.
pub open spec fn are_same(left: int, right: int) -> Expression {
    is_equal(left, c(right))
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
    seq![c(0)]
}

pub open spec fn only_second() -> Seq<Expression> {
    seq![c(1)]
}

pub open spec fn first_two() -> Seq<Expression> {
    seq![c(0), c(1)]
}

/// The id and the key of an item.
pub open spec fn id_and_key() -> Seq<Expression> {
    seq![c(1), c(0)]
}

/// The category and the id of an item.
pub open spec fn category_and_id() -> Seq<Expression> {
    seq![c(12), c(1)]
}

/// Whether the category is the one that is asked for.
pub open spec fn is_of_category(constants: Row) -> Seq<Expression> {
    seq![is_equal(0, Expression::Constant(constants[0]))]
}

/// The ids of the items of the category, each as often as an item has it.
pub open spec fn ids_of_category(items: Rows, constants: Row) -> Rows {
    project(
        project(filter(project(items, category_and_id()), is_of_category(constants)), only_second()),
        only_first(),
    )
}

/// Whether the id of an item is one of the listed ids.
pub open spec fn has_listed_id() -> Seq<Expression> {
    seq![are_same(0, 2)]
}

/// The items whose id an item of the category has: the id and the key of each. `listing` is
/// the table of items once more, which the ids are taken from.
pub open spec fn listed_items(items: Rows, listing: Rows, constants: Row) -> Rows {
    project(
        semi_join(project(items, id_and_key()), ids_of_category(listing, constants), has_listed_id()),
        first_two(),
    )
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

/// A sale has its item, its day, its address and its price. Whether a day is the one of the
/// sale.
pub open spec fn is_day_of_sale() -> Seq<Expression> {
    seq![are_same(1, 4)]
}

/// The item, the address and the price of a sale, and the key of its day.
pub open spec fn sale_on_day() -> Seq<Expression> {
    seq![c(0), c(2), c(3), c(4)]
}

/// The sales on the days.
pub open spec fn sales_on_days(sales: Rows, days: Rows) -> Rows {
    project(filter(product(sales, days), is_day_of_sale()), sale_on_day())
}

/// Whether an address is the one of a sale on a day.
pub open spec fn is_address_of_sale() -> Seq<Expression> {
    seq![are_same(1, 4)]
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

/// Whether an item, which has its id and its key, is the item of a sale.
pub open spec fn is_item_of_sale() -> Seq<Expression> {
    seq![are_same(1, 2)]
}

/// The id of the item and the price of the sale.
pub open spec fn id_and_price() -> Seq<Expression> {
    seq![c(0), c(3)]
}

/// The sales of the items, each with the id of its item.
pub open spec fn sales_with_ids(items: Rows, sales: Rows) -> Rows {
    project(filter(product(items, sales), is_item_of_sale()), id_and_price())
}

/// The sum of the second column.
pub open spec fn sum_of_prices() -> Seq<AggregateFunction> {
    seq![AggregateFunction::SumOfDecimals { argument: c(1), scale: 2 }]
}

/// The sum of the sales of each id in one table of sales.
pub open spec fn sums_of_channel(items: Rows, sales: Rows) -> Rows {
    project(
        project(
            project(
                aggregate(sales_with_ids(items, sales), only_first(), sum_of_prices()),
                first_two(),
            ),
            first_two(),
        ),
        first_two(),
    )
}

/// The sum of the sales of each id in the three tables of sales, which are given with the
/// items for each.
pub open spec fn totals_of(items: Seq<Rows>, sales: Seq<Rows>) -> Rows {
    project(
        aggregate(
            union_all(
                union_all(sums_of_channel(items[0], sales[0]), sums_of_channel(items[1], sales[1])),
                sums_of_channel(items[2], sales[2]),
            ),
            only_first(),
            sum_of_prices(),
        ),
        first_two(),
    )
}

/// The columns of a sale in a store: item, day, address and price.
pub open spec fn store_columns() -> Seq<Expression> {
    seq![c(2), c(0), c(6), c(15)]
}

/// The columns of a sale by catalog.
pub open spec fn catalog_columns() -> Seq<Expression> {
    seq![c(15), c(0), c(6), c(23)]
}

/// The columns of a sale on the web.
pub open spec fn web_columns() -> Seq<Expression> {
    seq![c(3), c(0), c(7), c(23)]
}

/// The sales of the month in the time zone in each of the three tables, as the plan names
/// its tables.
pub open spec fn sales_of_plan(tables: Seq<Rows>, constants: Row) -> Seq<Rows> {
    seq![
        sales_in_zone(
            project(tables[2], store_columns()),
            days_of_month(tables[3], constants),
            addresses_of_zone(tables[4], constants),
        ),
        sales_in_zone(
            project(tables[7], catalog_columns()),
            days_of_month(tables[8], constants),
            addresses_of_zone(tables[9], constants),
        ),
        sales_in_zone(
            project(tables[12], web_columns()),
            days_of_month(tables[13], constants),
            addresses_of_zone(tables[14], constants),
        ),
    ]
}

/// The listed items for each of the three tables of sales, as the plan names its tables.
pub open spec fn items_of_plan(tables: Seq<Rows>, constants: Row) -> Seq<Rows> {
    seq![
        listed_items(tables[0], tables[1], constants),
        listed_items(tables[5], tables[6], constants),
        listed_items(tables[10], tables[11], constants),
    ]
}

/// The order of the answer: by id, with NULL last.
pub open spec fn by_id() -> Seq<SortKey> {
    seq![SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: false }]
}

/// The whole plan: the first totals by id.
pub open spec fn first_totals(tables: Seq<Rows>, constants: Row) -> Answers {
    limit(
        sort(totals_of(items_of_plan(tables, constants), sales_of_plan(tables, constants)), by_id()),
        constants[4],
        constants[5],
    )
}

/// The plan is its parts.
pub proof fn plan_is_its_parts(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == first_totals(tables, constants),
{
}

} // verus!
