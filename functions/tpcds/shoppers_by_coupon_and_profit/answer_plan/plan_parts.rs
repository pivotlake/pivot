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

/// Whether column `column` is less or greater than the value of `other`, as `compare_type` says.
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

/// The key, number of employees and city of a store.
pub open spec fn key_employees_and_city() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(6), Expression::Column(22)]
}

/// Whether a store has a number of employees that is asked for.
pub open spec fn has_wanted_employees(constants: Row) -> Seq<Expression> {
    seq![
        Expression::And(
            seq![
                compares(1, CompareType::GreaterEqual, Expression::Constant(constants[3])),
                compares(1, CompareType::LessEqual, Expression::Constant(constants[4])),
            ],
        ),
    ]
}

pub open spec fn key_and_city() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2)]
}

/// The stores that are asked for: key and city.
pub open spec fn wanted_stores(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(project(tables[0], key_employees_and_city()), has_wanted_employees(constants)),
        key_and_city(),
    )
}

/// The key, day of the week and year of a day.
pub open spec fn key_weekday_and_year() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(7), Expression::Column(6)]
}

/// The first year that is asked for, with a constant of the query added.
pub open spec fn later_year(constants: Row, added: int) -> Expression {
    Expression::Arithmetic {
        left: Box::new(Expression::Constant(constants[2])),
        operator: ArithmeticOperator::Add,
        right: Box::new(Expression::Constant(constants[added])),
        result: NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int },
    }
}

/// Whether a day is in one of the three years, and the day of the week that is asked for.
pub open spec fn is_wanted_day(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Or(
            seq![
                is_equal(2, Expression::Constant(constants[2])),
                is_equal(2, later_year(constants, 5)),
                is_equal(2, later_year(constants, 6)),
            ],
        ),
        is_equal(1, Expression::Constant(constants[7])),
    ]
}

/// Only the first column, which is the key of a row.
pub open spec fn only_key() -> Seq<Expression> {
    seq![Expression::Column(0)]
}

/// The keys of the days that are asked for.
pub open spec fn wanted_days(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(project(tables[2], key_weekday_and_year()), is_wanted_day(constants)),
        only_key(),
    )
}

/// The day, store, household, ticket, customer, address, coupon amount and profit of a sale.
pub open spec fn keys_and_amounts_of_sale() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(7),
        Expression::Column(5),
        Expression::Column(9),
        Expression::Column(3),
        Expression::Column(6),
        Expression::Column(19),
        Expression::Column(22),
    ]
}

/// Every sale.
pub open spec fn all_sales(tables: Seq<Rows>) -> Rows {
    project(tables[1], keys_and_amounts_of_sale())
}

/// Whether a sale, which has eight columns, was on the day after it.
pub open spec fn is_day_of_sale() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(8))]
}

/// A sale without its day, and the key of the day after it.
pub open spec fn sale_after_day() -> Seq<Expression> {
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

/// The sales on the days that are asked for: store, household, ticket, customer, address, coupon
/// amount, profit and day.
pub open spec fn sales_on_days(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(product(all_sales(tables), wanted_days(tables, constants)), is_day_of_sale()),
        sale_after_day(),
    )
}

/// Whether a store, which has two columns, is the one of the sale after it.
pub open spec fn is_store_of_sale() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(2))]
}

/// The city of the store, and the sale after it without its store and day.
pub open spec fn city_and_sale() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
    ]
}

/// The sales on the days in the stores: city, household, ticket, customer, address, coupon amount
/// and profit.
pub open spec fn sales_in_stores(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(wanted_stores(tables, constants), sales_on_days(tables, constants)),
            is_store_of_sale(),
        ),
        city_and_sale(),
    )
}

/// The key, dependents and vehicles of a household.
pub open spec fn key_dependents_and_vehicles() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(3), Expression::Column(4)]
}

/// Whether a household has the dependents that are asked for, or more vehicles than that.
pub open spec fn is_wanted_household(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Or(
            seq![
                is_equal(1, Expression::Constant(constants[0])),
                compares(2, CompareType::Greater, Expression::Constant(constants[1])),
            ],
        ),
    ]
}

/// The keys of the households that are asked for.
pub open spec fn wanted_households(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(project(tables[3], key_dependents_and_vehicles()), is_wanted_household(constants)),
        only_key(),
    )
}

/// Whether a sale, which has seven columns and its household second, was to the household
/// after it.
pub open spec fn is_household_of_sale() -> Seq<Expression> {
    seq![is_equal(1, Expression::Column(7))]
}

/// A sale without its household, and the key of the household after it.
pub open spec fn sale_after_household() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
    ]
}

/// The sales on the days, in the stores, to the households: city, ticket, customer, address,
/// coupon amount, profit and household.
pub open spec fn wanted_sales(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(sales_in_stores(tables, constants), wanted_households(tables, constants)),
            is_household_of_sale(),
        ),
        sale_after_household(),
    )
}

/// The ticket, customer, address and city of a sale.
pub open spec fn ticket_customer_address_and_city() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(0),
    ]
}

/// The sum of the coupon amounts, and the sum of the profits.
pub open spec fn sums_of_amounts() -> Seq<AggregateFunction> {
    seq![
        AggregateFunction::SumOfDecimals { argument: Expression::Column(4), scale: 2 },
        AggregateFunction::SumOfDecimals { argument: Expression::Column(5), scale: 2 },
    ]
}

/// The tickets: ticket, customer, address, city, coupon amount and profit.
pub open spec fn tickets(tables: Seq<Rows>, constants: Row) -> Rows {
    aggregate(
        wanted_sales(tables, constants),
        ticket_customer_address_and_city(),
        sums_of_amounts(),
    )
}

/// The key, last name and first name of a customer.
pub open spec fn key_and_names() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(9), Expression::Column(8)]
}

/// Every customer.
pub open spec fn all_customers(tables: Seq<Rows>) -> Rows {
    project(tables[4], key_and_names())
}

/// Whether a ticket, which has six columns, is of the customer after it.
pub open spec fn is_customer_of_ticket() -> Seq<Expression> {
    seq![is_equal(1, Expression::Column(6))]
}

/// The ticket, city and sums of a ticket, and the names of the customer after it.
pub open spec fn ticket_and_names() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(7),
        Expression::Column(8),
    ]
}

/// The tickets with the names of their customers: ticket, city, coupon amount, profit, last name
/// and first name.
pub open spec fn tickets_with_names(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(tickets(tables, constants), all_customers(tables)),
            is_customer_of_ticket(),
        ),
        ticket_and_names(),
    )
}

/// The names, what the function of the query makes of the city, the ticket and the sums.
pub open spec fn names_city_and_sums(functions: Seq<PivotFunction>) -> Seq<Expression> {
    seq![
        Expression::Column(4),
        Expression::Column(5),
        Expression::Call { function: functions[0], arguments: seq![Expression::Column(1)] },
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(3),
    ]
}

/// The rows of the answer, in no order.
pub open spec fn shoppers(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>) -> Rows {
    project(tickets_with_names(tables, constants), names_city_and_sums(functions))
}

/// By the names, the city and the profit, with NULL first, and then by ticket.
pub open spec fn by_names_city_and_profit() -> Seq<SortKey> {
    seq![
        SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: true },
        SortKey { expression: Expression::Column(1), is_descending: false, has_nulls_first: true },
        SortKey { expression: Expression::Column(2), is_descending: false, has_nulls_first: true },
        SortKey { expression: Expression::Column(5), is_descending: false, has_nulls_first: true },
        SortKey { expression: Expression::Column(3), is_descending: false, has_nulls_first: false },
    ]
}

/// The whole plan: the first shoppers in their order.
pub open spec fn first_shoppers(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>) -> Answers {
    limit(
        sort(shoppers(tables, constants, functions), by_names_city_and_profit()),
        constants[8],
        constants[9],
    )
}

} // verus!
