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

/// Only the first column, which is the key of a row.
pub open spec fn only_key() -> Seq<Expression> {
    seq![Expression::Column(0)]
}

/// The key, day of the month and year of a day.
pub open spec fn key_day_and_year() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(9), Expression::Column(6)]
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

/// Whether a day is in one of the three years, and one of the first days of its month.
pub open spec fn is_wanted_day(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Or(
            seq![
                is_equal(2, Expression::Constant(constants[2])),
                is_equal(2, later_year(constants, 5)),
                is_equal(2, later_year(constants, 6)),
            ],
        ),
        Expression::And(
            seq![
                compares(1, CompareType::GreaterEqual, Expression::Constant(constants[7])),
                compares(1, CompareType::LessEqual, Expression::Constant(constants[8])),
            ],
        ),
    ]
}

/// The keys of the days that are asked for.
pub open spec fn wanted_days(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(project(tables[2], key_day_and_year()), is_wanted_day(constants)),
        only_key(),
    )
}

/// The day, store, household, address, ticket, customer, price, list price and tax of a sale.
pub open spec fn keys_and_amounts_of_sale() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(7),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(9),
        Expression::Column(3),
        Expression::Column(15),
        Expression::Column(17),
        Expression::Column(18),
    ]
}

/// Every sale.
pub open spec fn all_sales(tables: Seq<Rows>) -> Rows {
    project(tables[1], keys_and_amounts_of_sale())
}

/// Whether a sale, which has nine columns, was on the day after it.
pub open spec fn is_day_of_sale() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(9))]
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
        Expression::Column(9),
    ]
}

/// The sales on the days that are asked for: store, household, address, ticket, customer, the
/// three amounts and day.
pub open spec fn sales_on_days(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(product(all_sales(tables), wanted_days(tables, constants)), is_day_of_sale()),
        sale_after_day(),
    )
}

/// The key and city of a store.
pub open spec fn key_and_city_of_store() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(22)]
}

/// Whether a store is in one of the two cities.
pub open spec fn is_in_city(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Or(
            seq![
                is_equal(1, Expression::Constant(constants[3])),
                is_equal(1, Expression::Constant(constants[4])),
            ],
        ),
    ]
}

/// The keys of the stores in the two cities.
pub open spec fn wanted_stores(tables: Seq<Rows>, constants: Row) -> Rows {
    project(filter(project(tables[3], key_and_city_of_store()), is_in_city(constants)), only_key())
}

/// Whether a sale, which has nine columns and starts with its store, was in the store after
/// it.
pub open spec fn is_store_of_sale() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(9))]
}

/// A sale without its store and day, and the key of the store after it.
pub open spec fn sale_after_store() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(9),
    ]
}

/// The sales on the days in the stores: household, address, ticket, customer, the three amounts
/// and store.
pub open spec fn sales_in_stores(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(sales_on_days(tables, constants), wanted_stores(tables, constants)),
            is_store_of_sale(),
        ),
        sale_after_store(),
    )
}

/// The key, dependents and vehicles of a household.
pub open spec fn key_dependents_and_vehicles() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(3), Expression::Column(4)]
}

/// Whether a household has the count of dependents or the count of vehicles that is asked for.
pub open spec fn is_wanted_household(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Or(
            seq![
                is_equal(1, Expression::Constant(constants[0])),
                is_equal(2, Expression::Constant(constants[1])),
            ],
        ),
    ]
}

/// The keys of the households that are asked for.
pub open spec fn wanted_households(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(project(tables[4], key_dependents_and_vehicles()), is_wanted_household(constants)),
        only_key(),
    )
}

/// Whether a sale, which has eight columns and starts with its household, was to the household
/// after it.
pub open spec fn is_household_of_sale() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(8))]
}

/// A sale without its household and store, and the key of the household after it.
pub open spec fn sale_after_household() -> Seq<Expression> {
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

/// The sales on the days, in the stores, to the households: address, ticket, customer, the three
/// amounts and household.
pub open spec fn wanted_sales(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(sales_in_stores(tables, constants), wanted_households(tables, constants)),
            is_household_of_sale(),
        ),
        sale_after_household(),
    )
}

/// The key and city of an address.
pub open spec fn key_and_city_of_address() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(6)]
}

/// Every address, from the table with this number: the plan reads the addresses twice.
pub open spec fn all_addresses(tables: Seq<Rows>, table: int) -> Rows {
    project(tables[table], key_and_city_of_address())
}

/// Whether an address, which has two columns, is the one of the sale after it.
pub open spec fn is_address_of_sale() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(2))]
}

/// The city of the address, and the sale after it without its household.
pub open spec fn city_and_sale() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
    ]
}

/// The sales with the city that they were bought in: city, address, ticket, customer and the
/// three amounts.
pub open spec fn sales_with_city(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(all_addresses(tables, 0), wanted_sales(tables, constants)),
            is_address_of_sale(),
        ),
        city_and_sale(),
    )
}

/// The ticket, customer, address and city of a sale.
pub open spec fn ticket_customer_address_and_city() -> Seq<Expression> {
    seq![
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(1),
        Expression::Column(0),
    ]
}

/// The sums of the prices, of the list prices and of the taxes.
pub open spec fn sums_of_amounts() -> Seq<AggregateFunction> {
    seq![
        AggregateFunction::SumOfDecimals { argument: Expression::Column(4), scale: 2 },
        AggregateFunction::SumOfDecimals { argument: Expression::Column(5), scale: 2 },
        AggregateFunction::SumOfDecimals { argument: Expression::Column(6), scale: 2 },
    ]
}

/// The tickets: ticket, customer, address, city and the three sums.
pub open spec fn tickets(tables: Seq<Rows>, constants: Row) -> Rows {
    aggregate(
        sales_with_city(tables, constants),
        ticket_customer_address_and_city(),
        sums_of_amounts(),
    )
}

/// The key, current address, last name and first name of a customer.
pub open spec fn key_address_and_names() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(4),
        Expression::Column(9),
        Expression::Column(8),
    ]
}

/// Every customer.
pub open spec fn all_customers(tables: Seq<Rows>) -> Rows {
    project(tables[5], key_address_and_names())
}

/// Whether the customer after a ticket, which has seven columns, is the one of the ticket.
pub open spec fn is_customer_of_ticket() -> Seq<Expression> {
    seq![is_equal(1, Expression::Column(7))]
}

/// A ticket without its customer and address, and the current address and the names of the
/// customer after it.
pub open spec fn ticket_and_customer() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
    ]
}

/// The tickets with their customers: ticket, city of the sale, the three sums, current address,
/// last name and first name.
pub open spec fn tickets_of_customers(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(tickets(tables, constants), all_customers(tables)),
            is_customer_of_ticket(),
        ),
        ticket_and_customer(),
    )
}

/// Whether the address after a ticket of a customer, which has eight columns, is the current
/// address of the customer, and in another city than the sale.
pub open spec fn is_current_address_elsewhere() -> Seq<Expression> {
    seq![
        is_equal(5, Expression::Column(8)),
        compares(1, CompareType::NotEqual, Expression::Column(9)),
    ]
}

/// A ticket of a customer without the current address, and the city of that address after it.
pub open spec fn ticket_and_current_city() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(9),
    ]
}

/// The tickets of the customers who live in another city: ticket, city of the sale, the three
/// sums, last name, first name and the current city.
pub open spec fn tickets_away_from_home(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(tickets_of_customers(tables, constants), all_addresses(tables, 6)),
            is_current_address_elsewhere(),
        ),
        ticket_and_current_city(),
    )
}

/// The names, the current city, the city of the sale, the ticket, and the sums of the prices,
/// of the taxes and of the list prices.
pub open spec fn names_cities_ticket_and_sums() -> Seq<Expression> {
    seq![
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(1),
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(4),
        Expression::Column(3),
    ]
}

/// The shoppers away from home, with the columns of the answer.
pub open spec fn shoppers(tables: Seq<Rows>, constants: Row) -> Rows {
    project(tickets_away_from_home(tables, constants), names_cities_ticket_and_sums())
}

/// By the last name and the ticket; a NULL is before every value.
pub open spec fn by_name_and_ticket() -> Seq<SortKey> {
    seq![
        SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: true },
        SortKey { expression: Expression::Column(4), is_descending: false, has_nulls_first: true },
    ]
}

/// The whole plan: the first shoppers in their order.
pub open spec fn first_shoppers(tables: Seq<Rows>, constants: Row) -> Answers {
    limit(sort(shoppers(tables, constants), by_name_and_ticket()), constants[9], constants[10])
}

} // verus!
