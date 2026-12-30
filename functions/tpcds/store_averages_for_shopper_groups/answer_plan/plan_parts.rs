//! The parts of the plan, as pivot wrote them in the definition of the query.

use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{filter, project};
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

/// Whether the value of `left` is less or greater than the value of `right`, as `compare_type`
/// says.
pub open spec fn compares(left: Expression, compare_type: CompareType, right: Expression) -> Expression {
    Expression::Compare { left: Box::new(left), compare_type, right: Box::new(right) }
}

/// Whether column `column` has the value of `other`.
pub open spec fn is_equal(column: int, other: Expression) -> Expression {
    compares(Expression::Column(column), CompareType::Equal, other)
}

/// Whether column `column` is the constant with the number `constant` of the query.
pub open spec fn is_constant(column: int, constants: Row, constant: int) -> Expression {
    is_equal(column, Expression::Constant(constants[constant]))
}

/// Whether the value of `input` is at least the constant `low` and at most the constant after
/// it.
pub open spec fn is_between(input: Expression, constants: Row, low: int) -> Expression {
    Expression::And(
        seq![
            compares(input, CompareType::GreaterEqual, Expression::Constant(constants[low])),
            compares(input, CompareType::LessEqual, Expression::Constant(constants[low + 1])),
        ],
    )
}

/// The profit in column `column`, as a decimal that can be compared with the bounds of the
/// query.
pub open spec fn profit_in(column: int) -> Expression {
    Expression::Cast {
        input: Box::new(Expression::Column(column)),
        target: NumberType::Decimal { precision: 12, scale: 2 },
    }
}

/// Only the first column, which is the key of a row.
pub open spec fn only_key() -> Seq<Expression> {
    seq![Expression::Column(0)]
}

/// The store, day, household, group of the shopper, price, address, profit, quantity, whole
/// price and whole cost of a sale.
pub open spec fn keys_and_amounts_of_sale() -> Seq<Expression> {
    seq![
        Expression::Column(7),
        Expression::Column(0),
        Expression::Column(5),
        Expression::Column(4),
        Expression::Column(13),
        Expression::Column(6),
        Expression::Column(22),
        Expression::Column(10),
        Expression::Column(15),
        Expression::Column(16),
    ]
}

/// Every sale.
pub open spec fn all_sales(tables: Seq<Rows>) -> Rows {
    project(tables[0], keys_and_amounts_of_sale())
}

/// Whether the price and the profit of a sale are in the ranges that the query has for any
/// group and any state.
pub open spec fn has_wanted_amounts(constants: Row) -> Seq<Expression> {
    seq![
        is_between(Expression::Column(4), constants, 16),
        is_between(profit_in(6), constants, 18),
    ]
}

/// The sales with a price and a profit that are asked for.
pub open spec fn priced_sales(tables: Seq<Rows>, constants: Row) -> Rows {
    filter(all_sales(tables), has_wanted_amounts(constants))
}

/// The key, country and state of an address.
pub open spec fn key_country_and_state() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(10), Expression::Column(8)]
}

/// Whether the state in column `column` is the constant `first` or one of the two after it.
pub open spec fn is_one_of_states(column: int, constants: Row, first: int) -> Expression {
    Expression::Or(
        seq![
            is_constant(column, constants, first),
            is_constant(column, constants, first + 1),
            is_constant(column, constants, first + 2),
        ],
    )
}

/// Whether an address is in the country of the query, and in one of the nine states that are
/// asked for.
pub open spec fn is_wanted_address(constants: Row) -> Seq<Expression> {
    seq![
        is_constant(1, constants, 20),
        Expression::Or(
            seq![
                is_one_of_states(2, constants, 7),
                is_one_of_states(2, constants, 10),
                is_one_of_states(2, constants, 13),
            ],
        ),
    ]
}

/// The key and the state of an address, of its key, country and state.
pub open spec fn key_and_state() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2)]
}

/// The addresses that are asked for: key and state.
pub open spec fn wanted_addresses(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(project(tables[1], key_country_and_state()), is_wanted_address(constants)),
        key_and_state(),
    )
}

/// Whether a sale, and an address after it, have a profit between the constant `low` and the
/// one after it, and one of the three states from the constant `first` on.
pub open spec fn has_profit_of_states(constants: Row, low: int, first: int) -> Expression {
    Expression::And(
        seq![is_between(profit_in(6), constants, low), is_one_of_states(11, constants, first)],
    )
}

/// Whether the profit of a sale is in the range that the query has for the state of the address
/// after it.
pub open spec fn has_profit_of_its_state(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Or(
            seq![
                has_profit_of_states(constants, 21, 7),
                has_profit_of_states(constants, 23, 10),
                has_profit_of_states(constants, 25, 13),
            ],
        ),
    ]
}

/// Whether a sale, which has ten columns, went to the address after it.
pub open spec fn is_address_of_sale() -> Seq<Expression> {
    seq![is_equal(5, Expression::Column(10))]
}

/// Whether a sale went to the address after it, and its profit is in the range for the state.
pub open spec fn is_sale_to_address(constants: Row) -> Seq<Expression> {
    seq![is_address_of_sale()[0], has_profit_of_its_state(constants)[0]]
}

/// A sale without its address and its profit, and the key and state of the address after it:
/// store, day, household, group, price, quantity, whole price, whole cost, address and state.
pub open spec fn sale_and_address() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(11),
    ]
}

/// The sales to the addresses that are asked for.
pub open spec fn sales_to_addresses(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(priced_sales(tables, constants), wanted_addresses(tables, constants)),
            is_sale_to_address(constants),
        ),
        sale_and_address(),
    )
}

/// The key, marital status and education of a group of shoppers.
pub open spec fn key_status_and_education() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2), Expression::Column(3)]
}

/// Whether a group, whose marital status is in column 1 and whose education is in column 2,
/// has the marital status of the constant `status` and the education of the constant after it.
pub open spec fn has_status_and_education(constants: Row, status: int) -> Expression {
    Expression::And(seq![is_constant(1, constants, status), is_constant(2, constants, status + 1)])
}

/// Whether a group of shoppers is one of the three that are asked for.
pub open spec fn is_wanted_group(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Or(
            seq![
                is_constant(2, constants, 2),
                is_constant(2, constants, 4),
                is_constant(2, constants, 6),
            ],
        ),
        Expression::Or(
            seq![
                is_constant(1, constants, 1),
                is_constant(1, constants, 3),
                is_constant(1, constants, 5),
            ],
        ),
        Expression::Or(
            seq![
                has_status_and_education(constants, 1),
                has_status_and_education(constants, 3),
                has_status_and_education(constants, 5),
            ],
        ),
    ]
}

/// The groups of shoppers that are asked for: key, marital status and education.
pub open spec fn wanted_groups(tables: Seq<Rows>, constants: Row) -> Rows {
    filter(project(tables[2], key_status_and_education()), is_wanted_group(constants))
}

/// Whether the shopper of a sale to an address, which has ten columns, is in the group after
/// it.
pub open spec fn is_group_of_shopper() -> Seq<Expression> {
    seq![is_equal(3, Expression::Column(10))]
}

/// A sale without the group of its shopper and without its address, and the marital status and
/// education of the group after it: store, day, household, price, quantity, whole price, whole
/// cost, marital status and education.
pub open spec fn sale_and_group() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(11),
        Expression::Column(12),
    ]
}

/// The sales to the addresses and to the groups that are asked for.
pub open spec fn sales_to_groups(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(sales_to_addresses(tables, constants), wanted_groups(tables, constants)),
            is_group_of_shopper(),
        ),
        sale_and_group(),
    )
}

/// The key of a household and how many depend on it.
pub open spec fn key_and_dependents() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(3)]
}

/// Whether as many depend on a household as the query asks for with any group.
pub open spec fn is_wanted_household(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Or(
            seq![
                is_constant(1, constants, 27),
                is_constant(1, constants, 28),
                is_constant(1, constants, 29),
            ],
        ),
    ]
}

/// The households that are asked for: key and how many depend on it.
pub open spec fn wanted_households(tables: Seq<Rows>, constants: Row) -> Rows {
    filter(project(tables[3], key_and_dependents()), is_wanted_household(constants))
}

/// Whether a sale to a group, and a household after it, have as many dependents as the constant
/// `dependents`, a price between the constant after that one and the next, the marital status
/// of the constant `status` and the education of the constant after it.
pub open spec fn has_amounts_of_group(constants: Row, dependents: int, status: int) -> Expression {
    Expression::And(
        seq![
            is_constant(10, constants, dependents),
            is_between(Expression::Column(3), constants, dependents + 1),
            is_constant(7, constants, status),
            is_constant(8, constants, status + 1),
        ],
    )
}

/// Whether the price of a sale and the dependents of the household after it are what the query
/// asks for with the group of the sale.
pub open spec fn has_amounts_of_its_group(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Or(
            seq![
                has_amounts_of_group(constants, 30, 1),
                has_amounts_of_group(constants, 33, 3),
                has_amounts_of_group(constants, 36, 5),
            ],
        ),
    ]
}

/// Whether a sale to a group, which has nine columns, went to the household after it.
pub open spec fn is_household_of_sale() -> Seq<Expression> {
    seq![is_equal(2, Expression::Column(9))]
}

/// Whether a sale went to the household after it, and its price and the dependents of the
/// household are what the query asks for with the group.
pub open spec fn is_sale_to_household(constants: Row) -> Seq<Expression> {
    seq![is_household_of_sale()[0], has_amounts_of_its_group(constants)[0]]
}

/// The store, day, quantity, whole price and whole cost of a sale to a group, and the key and
/// the dependents of the household after it.
pub open spec fn sale_and_household() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(9),
        Expression::Column(10),
    ]
}

/// The sales to the addresses, groups and households that are asked for.
pub open spec fn sales_to_households(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(sales_to_groups(tables, constants), wanted_households(tables, constants)),
            is_sale_to_household(constants),
        ),
        sale_and_household(),
    )
}

/// The key and the year of a day.
pub open spec fn key_and_year() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(6)]
}

/// Whether a day is in the year that is asked for.
pub open spec fn is_in_year(constants: Row) -> Seq<Expression> {
    seq![is_constant(1, constants, 0)]
}

/// The keys of the days of the year that is asked for.
pub open spec fn wanted_days(tables: Seq<Rows>, constants: Row) -> Rows {
    project(filter(project(tables[4], key_and_year()), is_in_year(constants)), only_key())
}

/// Whether a sale to a household, which has seven columns, was on the day after it.
pub open spec fn is_day_of_sale() -> Seq<Expression> {
    seq![is_equal(1, Expression::Column(7))]
}

/// The store, quantity, whole price and whole cost of a sale, and the key of the day after it.
pub open spec fn amounts_and_day() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(7),
    ]
}

/// The sales of the year to the addresses, groups and households that are asked for.
pub open spec fn sales_of_year(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(sales_to_households(tables, constants), wanted_days(tables, constants)),
            is_day_of_sale(),
        ),
        amounts_and_day(),
    )
}

/// The keys of all stores.
pub open spec fn all_stores(tables: Seq<Rows>) -> Rows {
    project(tables[5], only_key())
}

/// Whether a sale of the year, which has five columns, was in the store after it.
pub open spec fn is_store_of_sale() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(5))]
}

/// The quantity, whole price and whole cost of a sale, and the key of the store after it.
pub open spec fn amounts_and_store() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(5),
    ]
}

/// The sales of the year in a store, to the addresses, groups and households that are asked
/// for.
pub open spec fn sales_in_stores(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(product(sales_of_year(tables, constants), all_stores(tables)), is_store_of_sale()),
        amounts_and_store(),
    )
}

/// The sums of the quantities, the whole prices and the whole costs, and how many of each there
/// are.
pub open spec fn sums_and_counts() -> Seq<AggregateFunction> {
    seq![
        AggregateFunction::Sum(Expression::Column(0)),
        AggregateFunction::SumOfDecimals { argument: Expression::Column(1), scale: 2 },
        AggregateFunction::SumOfDecimals { argument: Expression::Column(2), scale: 2 },
        AggregateFunction::Count(Expression::Column(0)),
        AggregateFunction::Count(Expression::Column(1)),
        AggregateFunction::Count(Expression::Column(2)),
    ]
}

/// The sum in column `sum` divided by the count in column `count`.
pub open spec fn average_of(sum: int, count: int) -> Expression {
    Expression::Arithmetic {
        left: Box::new(
            Expression::Cast { input: Box::new(Expression::Column(sum)), target: NumberType::Double },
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

/// The three averages, and the sum of the whole costs.
pub open spec fn averages_and_sum() -> Seq<Expression> {
    seq![average_of(0, 3), average_of(1, 4), average_of(2, 5), Expression::Column(2)]
}

/// The four columns of the answer, in their order.
pub open spec fn all_four_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
    ]
}

/// The one row with the averages of the quantities, whole prices and whole costs of the sales
/// that are asked for, and the sum of their whole costs.
pub open spec fn whole_averages(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        project(
            aggregate(sales_in_stores(tables, constants), seq![], sums_and_counts()),
            averages_and_sum(),
        ),
        all_four_columns(),
    )
}

} // verus!
