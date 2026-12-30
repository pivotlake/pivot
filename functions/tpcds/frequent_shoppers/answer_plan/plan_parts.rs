//! The parts of the plan, as pivot wrote them in the definition of the query.

use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{filter, project};
use sql_semantics::sql::order::{Answers, SortKey, project_in_order, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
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

/// Whether column `column` is between two constants of the query, or one of them.
pub open spec fn is_between(column: int, constants: Row, least: int, most: int) -> Expression {
    Expression::And(
        seq![
            compares(column, CompareType::GreaterEqual, Expression::Constant(constants[least])),
            compares(column, CompareType::LessEqual, Expression::Constant(constants[most])),
        ],
    )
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
        left: Box::new(Expression::Constant(constants[0])),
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
                is_equal(2, Expression::Constant(constants[0])),
                is_equal(2, later_year(constants, 7)),
                is_equal(2, later_year(constants, 8)),
            ],
        ),
        is_between(1, constants, 9, 10),
    ]
}

/// The keys of the days that are asked for.
pub open spec fn wanted_days(tables: Seq<Rows>, constants: Row) -> Rows {
    project(filter(project(tables[2], key_day_and_year()), is_wanted_day(constants)), only_key())
}

/// The day, store, household, ticket and customer of a sale.
pub open spec fn keys_of_sale() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(7),
        Expression::Column(5),
        Expression::Column(9),
        Expression::Column(3),
    ]
}

/// Every sale.
pub open spec fn all_sales(tables: Seq<Rows>) -> Rows {
    project(tables[1], keys_of_sale())
}

/// Whether a sale, which has five columns, was on the day after it.
pub open spec fn is_day_of_sale() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(5))]
}

/// A sale without its day, and the key of the day after it.
pub open spec fn sale_after_day() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
    ]
}

/// The sales on the days that are asked for: store, household, ticket, customer and day.
pub open spec fn sales_on_days(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(product(all_sales(tables), wanted_days(tables, constants)), is_day_of_sale()),
        sale_after_day(),
    )
}

/// The key and county of a store.
pub open spec fn key_and_county() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(23)]
}

/// Whether a store is in one of the four counties.
pub open spec fn is_in_county(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Or(
            seq![
                is_equal(1, Expression::Constant(constants[3])),
                is_equal(1, Expression::Constant(constants[4])),
                is_equal(1, Expression::Constant(constants[5])),
                is_equal(1, Expression::Constant(constants[6])),
            ],
        ),
    ]
}

/// The keys of the stores in the counties.
pub open spec fn wanted_stores(tables: Seq<Rows>, constants: Row) -> Rows {
    project(filter(project(tables[3], key_and_county()), is_in_county(constants)), only_key())
}

/// Whether a sale, which has five columns and starts with its store, was in the store after it.
pub open spec fn is_store_of_sale() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(5))]
}

/// The household, ticket and customer of a sale, and the key of the store after it.
pub open spec fn sale_after_store() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(5),
    ]
}

/// The sales on the days in the stores: household, ticket, customer and store.
pub open spec fn sales_in_stores(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(sales_on_days(tables, constants), wanted_stores(tables, constants)),
            is_store_of_sale(),
        ),
        sale_after_store(),
    )
}

/// The key, buying potential, vehicles and dependents of a household.
pub open spec fn key_potential_and_counts() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(4),
        Expression::Column(3),
    ]
}

/// The dependents of a household for each of its vehicles, or NULL if it has no vehicle.
pub open spec fn dependents_for_each_vehicle(constants: Row) -> Expression {
    Expression::Case {
        conditions: seq![compares(2, CompareType::Greater, Expression::Constant(constants[12]))],
        results: seq![
            Expression::Arithmetic {
                left: Box::new(
                    Expression::Cast {
                        input: Box::new(
                            Expression::Arithmetic {
                                left: Box::new(
                                    Expression::Cast {
                                        input: Box::new(Expression::Column(3)),
                                        target: NumberType::Decimal { precision: 14, scale: 0 },
                                    },
                                ),
                                operator: ArithmeticOperator::Multiply,
                                right: Box::new(Expression::Constant(constants[13])),
                                result: NumberType::Decimal { precision: 14, scale: 3 },
                            },
                        ),
                        target: NumberType::Double,
                    },
                ),
                operator: ArithmeticOperator::Divide,
                right: Box::new(
                    Expression::Cast {
                        input: Box::new(Expression::Column(2)),
                        target: NumberType::Double,
                    },
                ),
                result: NumberType::Double,
            },
        ],
        otherwise: Box::new(Expression::Constant(Value::Null)),
    }
}

/// Whether a household has vehicles, more dependents than vehicles, and one of the two buying
/// potentials.
pub open spec fn is_wanted_household(constants: Row) -> Seq<Expression> {
    seq![
        compares(2, CompareType::Greater, Expression::Constant(constants[11])),
        Expression::Compare {
            left: Box::new(dependents_for_each_vehicle(constants)),
            compare_type: CompareType::Greater,
            right: Box::new(Expression::Constant(constants[14])),
        },
        Expression::Or(
            seq![
                is_equal(1, Expression::Constant(constants[1])),
                is_equal(1, Expression::Constant(constants[2])),
            ],
        ),
    ]
}

/// The keys of the households that are asked for.
pub open spec fn wanted_households(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(project(tables[4], key_potential_and_counts()), is_wanted_household(constants)),
        only_key(),
    )
}

/// Whether a sale, which has four columns and starts with its household, was to the household
/// after it.
pub open spec fn is_household_of_sale() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(4))]
}

/// The ticket and customer of a sale, and the key of the household after it.
pub open spec fn sale_after_household() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(2), Expression::Column(4)]
}

/// The sales on the days, in the stores, to the households: ticket, customer and household.
pub open spec fn wanted_sales(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(sales_in_stores(tables, constants), wanted_households(tables, constants)),
            is_household_of_sale(),
        ),
        sale_after_household(),
    )
}

/// The ticket and the customer of a sale.
pub open spec fn ticket_and_customer() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1)]
}

/// The count of the sales.
pub open spec fn count_of_sales() -> Seq<AggregateFunction> {
    seq![AggregateFunction::CountStar]
}

/// Whether a ticket has a count of sales that is asked for.
pub open spec fn has_wanted_count(constants: Row) -> Seq<Expression> {
    seq![is_between(2, constants, 15, 16)]
}

/// The tickets with the counts that are asked for: ticket, customer and count.
pub open spec fn wanted_tickets(tables: Seq<Rows>, constants: Row) -> Rows {
    filter(
        aggregate(wanted_sales(tables, constants), ticket_and_customer(), count_of_sales()),
        has_wanted_count(constants),
    )
}

/// The key, last name, first name, salutation and preferred flag of a customer.
pub open spec fn key_and_names() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(9),
        Expression::Column(8),
        Expression::Column(7),
        Expression::Column(10),
    ]
}

/// Every customer.
pub open spec fn all_customers(tables: Seq<Rows>) -> Rows {
    project(tables[0], key_and_names())
}

/// Whether a customer, who has five columns, is the one of the ticket after them.
pub open spec fn is_customer_of_ticket() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(6))]
}

/// The names of the customer, and the ticket after them.
pub open spec fn names_and_ticket() -> Seq<Expression> {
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

/// The count in front of the customer.
pub open spec fn count_before_customer() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(6),
        Expression::Column(5),
    ]
}

/// The tickets with the names of their customers: names, ticket, count and customer.
pub open spec fn shoppers(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        project(
            filter(
                product(all_customers(tables), wanted_tickets(tables, constants)),
                is_customer_of_ticket(),
            ),
            names_and_ticket(),
        ),
        count_before_customer(),
    )
}

/// The largest count first, and then by last name, ticket and customer.
pub open spec fn by_count_and_name() -> Seq<SortKey> {
    seq![
        SortKey { expression: Expression::Column(5), is_descending: true, has_nulls_first: false },
        SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: false },
        SortKey { expression: Expression::Column(4), is_descending: false, has_nulls_first: false },
        SortKey { expression: Expression::Column(6), is_descending: false, has_nulls_first: false },
    ]
}

/// All columns but the customer.
pub open spec fn names_ticket_and_count() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
    ]
}

/// The whole plan: the shoppers in their order, without the customer.
pub open spec fn shoppers_in_order(tables: Seq<Rows>, constants: Row) -> Answers {
    project_in_order(
        sort(shoppers(tables, constants), by_count_and_name()),
        names_ticket_and_count(),
    )
}

} // verus!
