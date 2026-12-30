//! The parts of the plan, as pivot wrote them in the definition of the query.

use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::NumberType;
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
    filter(project(tables[0], key_status_and_education()), is_wanted_group(constants))
}

/// The store, day, group of the shopper, price, address, profit and quantity of a sale.
pub open spec fn keys_and_amounts_of_sale() -> Seq<Expression> {
    seq![
        Expression::Column(7),
        Expression::Column(0),
        Expression::Column(4),
        Expression::Column(13),
        Expression::Column(6),
        Expression::Column(22),
        Expression::Column(10),
    ]
}

/// Every sale.
pub open spec fn all_sales(tables: Seq<Rows>) -> Rows {
    project(tables[1], keys_and_amounts_of_sale())
}

/// Whether the price and the profit of a sale are in the ranges that the query has for any
/// group and any state.
pub open spec fn has_wanted_amounts(constants: Row) -> Seq<Expression> {
    seq![
        is_between(Expression::Column(3), constants, 16),
        is_between(profit_in(5), constants, 18),
    ]
}

/// The sales with a price and a profit that are asked for.
pub open spec fn priced_sales(tables: Seq<Rows>, constants: Row) -> Rows {
    filter(all_sales(tables), has_wanted_amounts(constants))
}

/// Whether a group, and a sale after it, have the marital status of the constant `status`, the
/// education of the constant after it, and a price between the constant `low` and the one
/// after it.
pub open spec fn has_price_of_group(constants: Row, low: int, status: int) -> Expression {
    Expression::And(
        seq![
            is_between(Expression::Column(6), constants, low),
            is_constant(1, constants, status),
            is_constant(2, constants, status + 1),
        ],
    )
}

/// Whether the price of a sale is in the range that the query has for the group before it.
pub open spec fn has_price_of_its_group(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Or(
            seq![
                has_price_of_group(constants, 20, 1),
                has_price_of_group(constants, 22, 3),
                has_price_of_group(constants, 24, 5),
            ],
        ),
    ]
}

/// Whether a group, which has three columns, is the group of the shopper of the sale after it.
pub open spec fn is_group_of_shopper() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(5))]
}

/// Whether a group is the group of the shopper of the sale after it, and the price of the sale
/// is in the range for the group.
pub open spec fn is_sale_to_group(constants: Row) -> Seq<Expression> {
    seq![is_group_of_shopper()[0], has_price_of_its_group(constants)[0]]
}

/// A group and a sale without the group of its shopper and its price: key, marital status,
/// education, store, day, address, profit and quantity.
pub open spec fn group_and_sale() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
    ]
}

/// The sales to the groups that are asked for, each with its group.
pub open spec fn sales_to_groups(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(wanted_groups(tables, constants), priced_sales(tables, constants)),
            is_sale_to_group(constants),
        ),
        group_and_sale(),
    )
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
        is_constant(1, constants, 26),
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
        filter(project(tables[2], key_country_and_state()), is_wanted_address(constants)),
        key_and_state(),
    )
}

/// Whether a sale to a group, and an address after it, have a profit between the constant `low`
/// and the one after it, and one of the three states from the constant `first` on.
pub open spec fn has_profit_of_states(constants: Row, low: int, first: int) -> Expression {
    Expression::And(
        seq![is_between(profit_in(6), constants, low), is_one_of_states(9, constants, first)],
    )
}

/// Whether the profit of a sale is in the range that the query has for the state of the address
/// after it.
pub open spec fn has_profit_of_its_state(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Or(
            seq![
                has_profit_of_states(constants, 27, 7),
                has_profit_of_states(constants, 29, 10),
                has_profit_of_states(constants, 31, 13),
            ],
        ),
    ]
}

/// Whether a sale to a group, which has eight columns, went to the address after it.
pub open spec fn is_address_of_sale() -> Seq<Expression> {
    seq![is_equal(5, Expression::Column(8))]
}

/// Whether a sale went to the address after it, and its profit is in the range for the state.
pub open spec fn is_sale_to_address(constants: Row) -> Seq<Expression> {
    seq![is_address_of_sale()[0], has_profit_of_its_state(constants)[0]]
}

/// The store, day and quantity of a sale to a group, and the key and state of the address
/// after it.
pub open spec fn sale_and_address() -> Seq<Expression> {
    seq![
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
    ]
}

/// The sales to the groups and to the addresses that are asked for.
pub open spec fn sales_to_addresses(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(sales_to_groups(tables, constants), wanted_addresses(tables, constants)),
            is_sale_to_address(constants),
        ),
        sale_and_address(),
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
    project(filter(project(tables[3], key_and_year()), is_in_year(constants)), only_key())
}

/// Whether a sale to an address, which has five columns, was on the day after it.
pub open spec fn is_day_of_sale() -> Seq<Expression> {
    seq![is_equal(1, Expression::Column(5))]
}

/// The store and the quantity of a sale, and the key of the day after it.
pub open spec fn store_quantity_and_day() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2), Expression::Column(5)]
}

/// The sales of the year to the groups and addresses that are asked for.
pub open spec fn sales_of_year(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(sales_to_addresses(tables, constants), wanted_days(tables, constants)),
            is_day_of_sale(),
        ),
        store_quantity_and_day(),
    )
}

/// The keys of all stores.
pub open spec fn all_stores(tables: Seq<Rows>) -> Rows {
    project(tables[4], only_key())
}

/// Whether a sale of the year, which has three columns, was in the store after it.
pub open spec fn is_store_of_sale() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(3))]
}

/// The quantity of a sale, and the key of the store after it.
pub open spec fn quantity_and_store() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(3)]
}

/// The sales of the year in a store, to the groups and addresses that are asked for.
pub open spec fn sales_in_stores(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(product(sales_of_year(tables, constants), all_stores(tables)), is_store_of_sale()),
        quantity_and_store(),
    )
}

/// The sum of the quantities.
pub open spec fn sum_of_quantities() -> Seq<AggregateFunction> {
    seq![AggregateFunction::Sum(Expression::Column(0))]
}

/// The one row with the sum of the quantities of the sales that are asked for.
pub open spec fn whole_quantity(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        aggregate(sales_in_stores(tables, constants), seq![], sum_of_quantities()),
        only_key(),
    )
}

} // verus!
