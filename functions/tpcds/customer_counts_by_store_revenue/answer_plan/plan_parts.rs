//! The plan in parts with names. The plan first finds the customers who bought an item of one
//! class by catalog or on the web in one month. For each of them it adds up the store sales of
//! the months after it, once for every store in the county of the customer's address. Then it
//! counts the customers by this revenue, in steps of a fixed size.
//!
//! The months after it are two sub-queries of one value each, the first and the last month.
//! `counts_for_right_months_are_an_answer` says that the plan allows the counts that are made
//! with any right value of each of them.

use super::cast_to_whole_number::whole_numbers_of_32_bits;
use super::first_value_of_rows::first_and_count;
use crate::plan_answers;
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate, aggregate_to_any};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{filter, holds_for_one_of, project, union_all};
use sql_semantics::sql::order::{Answers, SortKey, limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// An inner join: the pairs of a row of each input that pass `conditions`, with the values of
/// `outputs`.
pub open spec fn joined_rows(
    first: Rows,
    second: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
) -> Rows {
    project(filter(product(first, second), conditions), outputs)
}

/// `column = other`
pub open spec fn is_equal(column: int, other: Expression) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(column)),
        compare_type: CompareType::Equal,
        right: Box::new(other),
    }
}

/// The comparison of two columns.
pub open spec fn compares(column: int, compare_type: CompareType, other: int) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(column)),
        compare_type,
        right: Box::new(Expression::Column(other)),
    }
}

pub open spec fn first_column() -> Seq<Expression> {
    seq![Expression::Column(0)]
}

pub open spec fn first_three_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1), Expression::Column(2)]
}

pub open spec fn first_four_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1), Expression::Column(2), Expression::Column(3)]
}

pub open spec fn first_five_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
    ]
}

pub open spec fn first_six_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
    ]
}

pub open spec fn first_seven_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
    ]
}

pub open spec fn first_eight_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
    ]
}

pub open spec fn first_nine_columns() -> Seq<Expression> {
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
    ]
}

pub open spec fn first_eleven_columns() -> Seq<Expression> {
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
    ]
}

/// The key, the category and the class of an item.
pub open spec fn item_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(12), Expression::Column(10)]
}

/// Whether an item is of the category and the class that are asked for.
pub open spec fn is_of_class(constants: Row) -> Seq<Expression> {
    seq![
        is_equal(1, Expression::Constant(constants[0])),
        is_equal(2, Expression::Constant(constants[1])),
    ]
}

/// The items of the class.
pub open spec fn items_of_class(items: Rows, constants: Row) -> Rows {
    filter(project(items, item_columns()), is_of_class(constants))
}

/// The key, the month of the year and the year of a day.
pub open spec fn day_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(8), Expression::Column(6)]
}

/// Whether a day is in the month that is asked for.
pub open spec fn is_in_month(constants: Row) -> Seq<Expression> {
    seq![
        is_equal(1, Expression::Constant(constants[2])),
        is_equal(2, Expression::Constant(constants[3])),
    ]
}

/// The days of the month.
pub open spec fn days_of_month(days: Rows, constants: Row) -> Rows {
    filter(project(days, day_columns()), is_in_month(constants))
}

/// The day, the customer and the item of a sale by catalog.
pub open spec fn catalog_sale_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(3), Expression::Column(15)]
}

/// The day, the customer and the item of a sale on the web.
pub open spec fn web_sale_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(4), Expression::Column(3)]
}

/// The key of a customer and of the address.
pub open spec fn customer_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(4)]
}

/// The sales by catalog and on the web.
pub open spec fn remote_sales(catalog_sales: Rows, web_sales: Rows) -> Rows {
    union_all(
        project(project(catalog_sales, catalog_sale_columns()), first_three_columns()),
        project(project(web_sales, web_sale_columns()), first_three_columns()),
    )
}

/// Whether the second row is the item of the sale.
pub open spec fn is_item_of_sale() -> Seq<Expression> {
    seq![compares(2, CompareType::Equal, 3)]
}

/// The sales of `items`.
pub open spec fn sales_of_items(sales: Rows, items: Rows) -> Rows {
    joined_rows(sales, items, is_item_of_sale(), first_six_columns())
}

/// Whether the second row is the day of the sale of an item.
pub open spec fn is_day_of_remote_sale() -> Seq<Expression> {
    seq![compares(0, CompareType::Equal, 6)]
}

/// The sales of items on `days`.
pub open spec fn sales_of_items_on_days(sales: Rows, days: Rows) -> Rows {
    joined_rows(sales, days, is_day_of_remote_sale(), first_nine_columns())
}

/// Whether the second row is the customer of the sale of an item on a day.
pub open spec fn is_customer_of_remote_sale() -> Seq<Expression> {
    seq![compares(1, CompareType::Equal, 9)]
}

/// The sales of items on days with their customers.
pub open spec fn sales_with_customers(sales: Rows, customers: Rows) -> Rows {
    joined_rows(sales, customers, is_customer_of_remote_sale(), first_eleven_columns())
}

/// The customer of a sale and the address of the customer.
pub open spec fn customer_and_address() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(10)]
}

/// The sales by catalog and on the web of an item of the class in the month, each with its
/// customer.
pub open spec fn remote_sales_of_plan(tables: Seq<Rows>, constants: Row) -> Rows {
    sales_with_customers(
        sales_of_items_on_days(
            sales_of_items(
                remote_sales(tables[3], tables[4]),
                items_of_class(tables[5], constants),
            ),
            days_of_month(tables[6], constants),
        ),
        project(tables[7], customer_columns()),
    )
}

/// The customers who bought an item of the class by catalog or on the web in the month, each
/// once, with the key of the address.
pub open spec fn customers_of_plan(tables: Seq<Rows>, constants: Row) -> Rows {
    aggregate(
        remote_sales_of_plan(tables, constants),
        customer_and_address(),
        Seq::<AggregateFunction>::empty(),
    )
}

/// The year, the month of the year and the number of the month of a day.
pub open spec fn month_columns() -> Seq<Expression> {
    seq![Expression::Column(6), Expression::Column(8), Expression::Column(3)]
}

/// Whether a day is in the month that is asked for, in the columns of `month_columns`.
pub open spec fn is_month_of_year(constants: Row) -> Seq<Expression> {
    seq![
        is_equal(0, Expression::Constant(constants[3])),
        is_equal(1, Expression::Constant(constants[2])),
    ]
}

/// The number of the month that is `months_later` after the month of a day.
pub open spec fn later_month(months_later: Value) -> Seq<Expression> {
    seq![
        Expression::Arithmetic {
            left: Box::new(Expression::Column(2)),
            operator: ArithmeticOperator::Add,
            right: Box::new(Expression::Constant(months_later)),
            result: whole_numbers_of_32_bits(),
        },
    ]
}

/// The later month of every day of the month that is asked for.
pub open spec fn later_months_of_days(days: Rows, constants: Row, months_later: Value) -> Rows {
    project(
        filter(project(days, month_columns()), is_month_of_year(constants)),
        later_month(months_later),
    )
}

/// The rows of a sub-query for a later month: each number once that a day of the month has
/// for it.
pub open spec fn later_months(days: Rows, constants: Row, months_later: Value) -> Rows {
    project(
        aggregate(
            later_months_of_days(days, constants, months_later),
            first_column(),
            Seq::<AggregateFunction>::empty(),
        ),
        first_column(),
    )
}

/// The first value and the number of rows.
pub open spec fn first_value_and_count() -> Seq<AggregateFunction> {
    first_and_count(Expression::Column(0))
}

/// The value of a sub-query, which is no value that can be known if the sub-query has more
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

/// The day, the customer and the price of a store sale.
pub open spec fn store_sale_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(3), Expression::Column(15)]
}

/// The key and the number of the month of a day.
pub open spec fn day_and_month() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(3)]
}

/// The key, the county and the state of an address.
pub open spec fn address_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(7), Expression::Column(8)]
}

/// The county and the state of a store.
pub open spec fn store_columns() -> Seq<Expression> {
    seq![Expression::Column(23), Expression::Column(24)]
}

/// Whether the second row is the customer of the store sale.
pub open spec fn is_customer_of_sale() -> Seq<Expression> {
    seq![compares(1, CompareType::Equal, 3)]
}

/// The store sales to `customers`.
pub open spec fn sales_to_customers(sales: Rows, customers: Rows) -> Rows {
    joined_rows(sales, customers, is_customer_of_sale(), first_five_columns())
}

/// Whether the second row is the day of the store sale to a customer.
pub open spec fn is_day_of_sale() -> Seq<Expression> {
    seq![compares(0, CompareType::Equal, 5)]
}

/// The store sales to customers with their days.
pub open spec fn sales_on_days(sales: Rows, days: Rows) -> Rows {
    joined_rows(sales, days, is_day_of_sale(), first_seven_columns())
}

/// Whether the month of the sale is not before the month in the second row.
pub open spec fn is_from_month() -> Seq<Expression> {
    seq![compares(6, CompareType::GreaterEqual, 7)]
}

/// The sales with their days that are not before the first month.
pub open spec fn sales_from_month(sales: Rows, first_month: Rows) -> Rows {
    joined_rows(sales, first_month, is_from_month(), first_eight_columns())
}

/// Whether the month of the sale is not after the month in the second row.
pub open spec fn is_until_month() -> Seq<Expression> {
    seq![compares(6, CompareType::LessEqual, 8)]
}

/// Of the sales from the first month on, those that are not after the last month.
pub open spec fn sales_until_month(sales: Rows, last_month: Rows) -> Rows {
    joined_rows(sales, last_month, is_until_month(), first_nine_columns())
}

/// Whether the second row is a sale to a customer at the address.
pub open spec fn is_sale_at_address() -> Seq<Expression> {
    seq![compares(0, CompareType::Equal, 7)]
}

/// The county and the state of an address, and the price and the customer of a sale.
pub open spec fn place_price_and_customer() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(5),
        Expression::Column(6),
    ]
}

/// The sales with the county and the state of their customers.
pub open spec fn sales_at_addresses(addresses: Rows, sales: Rows) -> Rows {
    joined_rows(addresses, sales, is_sale_at_address(), place_price_and_customer())
}

/// Whether the store is in the county and the state of the sale's customer.
pub open spec fn is_sale_near_store() -> Seq<Expression> {
    seq![compares(0, CompareType::Equal, 2), compares(1, CompareType::Equal, 3)]
}

/// The county and the state of a store, and the price and the customer of a sale.
pub open spec fn store_price_and_customer() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(4),
        Expression::Column(5),
    ]
}

/// Each sale once for every store in the county of its customer.
pub open spec fn sales_near_stores(stores: Rows, sales: Rows) -> Rows {
    joined_rows(stores, sales, is_sale_near_store(), store_price_and_customer())
}

/// The store sales of the plan from the first month to the last one to the customers of the
/// plan, each once for every store in the county of its customer. `first_month` and
/// `last_month` are the rows of the two sub-queries, with the month and the number of rows.
pub open spec fn store_sales_of_plan(
    tables: Seq<Rows>,
    constants: Row,
    first_month: Rows,
    last_month: Rows,
) -> Rows {
    sales_near_stores(
        project(tables[0], store_columns()),
        sales_at_addresses(
            project(tables[1], address_columns()),
            sales_until_month(
                sales_from_month(
                    sales_on_days(
                        sales_to_customers(
                            project(tables[2], store_sale_columns()),
                            customers_of_plan(tables, constants),
                        ),
                        project(tables[8], day_and_month()),
                    ),
                    project(first_month, only_value(constants[5])),
                ),
                project(last_month, only_value(constants[7])),
            ),
        ),
    )
}

/// The customer of a sale near a store.
pub open spec fn customer_of_sale() -> Seq<Expression> {
    seq![Expression::Column(3)]
}

/// The sum of the prices of sales near stores.
pub open spec fn sum_of_prices() -> Seq<AggregateFunction> {
    seq![AggregateFunction::SumOfDecimals { argument: Expression::Column(2), scale: 2 }]
}

/// The revenue of a customer.
pub open spec fn revenue_only() -> Seq<Expression> {
    seq![Expression::Column(1)]
}

/// A revenue divided by the size of a step, rounded to a whole number that is still a float.
pub open spec fn revenue_in_steps(step_size: Value) -> Expression {
    Expression::Round {
        input: Box::new(
            Expression::Arithmetic {
                left: Box::new(
                    Expression::Cast {
                        input: Box::new(Expression::Column(0)),
                        target: NumberType::Double,
                    },
                ),
                operator: ArithmeticOperator::Divide,
                right: Box::new(Expression::Constant(step_size)),
                result: NumberType::Double,
            },
        ),
        places: 0,
        result: NumberType::Double,
    }
}

/// The number of the step that a revenue is in.
pub open spec fn step_of_revenue(step_size: Value) -> Expression {
    Expression::Cast {
        input: Box::new(revenue_in_steps(step_size)),
        target: whole_numbers_of_32_bits(),
    }
}

/// The number of rows.
pub open spec fn count_of_rows() -> Seq<AggregateFunction> {
    seq![AggregateFunction::CountStar]
}

/// The step, the number of customers in it, and the revenue at which the step starts.
pub open spec fn step_count_and_start(step_size: Value) -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Arithmetic {
            left: Box::new(Expression::Column(0)),
            operator: ArithmeticOperator::Multiply,
            right: Box::new(Expression::Constant(step_size)),
            result: whole_numbers_of_32_bits(),
        },
    ]
}

/// The order of the answer: by step.
pub open spec fn by_step() -> Seq<SortKey> {
    seq![SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: true }]
}

/// The steps of the revenues of the customers, of which `sales` has the sales near stores.
pub open spec fn steps_of_customers(sales: Rows, constants: Row) -> Rows {
    project(
        project(
            project(
                project(aggregate(sales, customer_of_sale(), sum_of_prices()), revenue_only()),
                first_column(),
            ),
            seq![step_of_revenue(constants[8])],
        ),
        first_column(),
    )
}

/// The number of customers in each step, with the revenue at which the step starts.
pub open spec fn counts_by_step(sales: Rows, constants: Row) -> Rows {
    project(
        aggregate(steps_of_customers(sales, constants), first_column(), count_of_rows()),
        step_count_and_start(constants[9]),
    )
}

/// The first of the counts by step, as many as the query asks for.
pub open spec fn first_counts(sales: Rows, constants: Row) -> Answers {
    limit(sort(counts_by_step(sales, constants), by_step()), constants[10], constants[11])
}

/// The rows of the sub-query for the first month of the store sales.
pub open spec fn first_months_of_plan(tables: Seq<Rows>, constants: Row) -> Rows {
    later_months(tables[9], constants, constants[4])
}

/// The rows of the sub-query for the last month of the store sales.
pub open spec fn last_months_of_plan(tables: Seq<Rows>, constants: Row) -> Rows {
    later_months(tables[10], constants, constants[6])
}

/// The plan allows the counts that are made with a right row of each sub-query.
pub proof fn counts_for_right_months_are_an_answer(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    first_month: Rows,
    last_month: Rows,
    output: Seq<Row>,
)
    requires
        aggregate_to_any(
            first_months_of_plan(tables, constants),
            Seq::<Expression>::empty(),
            first_value_and_count(),
        )(first_month),
        aggregate_to_any(
            last_months_of_plan(tables, constants),
            Seq::<Expression>::empty(),
            first_value_and_count(),
        )(last_month),
        first_counts(store_sales_of_plan(tables, constants, first_month, last_month), constants)(
            output,
        ),
    ensures
        plan_answers(tables, constants, functions)(output),
{
    let with_last_month = |rows_1: Rows|
        first_counts(store_sales_of_plan(tables, constants, first_month, rows_1), constants)(
            output,
        );
    let last_months = aggregate_to_any(
        last_months_of_plan(tables, constants),
        Seq::<Expression>::empty(),
        first_value_and_count(),
    );
    assert(last_months(last_month) && with_last_month(last_month));
    assert(holds_for_one_of(last_months, with_last_month));
}

} // verus!
