//! The parts of the plan, as pivot wrote them in the definition of the query.

use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::join::{left_join, product};
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{distinct, filter, project};
use sql_semantics::sql::order::{Answers, SortKey, limit, project_in_order, sort};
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

/// Only the first column.
pub open spec fn only_first() -> Seq<Expression> {
    seq![Expression::Column(0)]
}

/// The first three columns.
pub open spec fn first_three() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1), Expression::Column(2)]
}

/// The key and the year of a day.
pub open spec fn key_and_year() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(6)]
}

/// Whether a day is in the year that is asked for.
pub open spec fn is_in_year(constants: Row) -> Seq<Expression> {
    seq![is_equal(1, Expression::Constant(constants[0]))]
}

/// The keys of the days of the year.
pub open spec fn days_of_year(tables: Seq<Rows>, constants: Row) -> Rows {
    project(filter(project(tables[2], key_and_year()), is_in_year(constants)), only_first())
}

/// The day, the address, the customer and the amount of a return.
pub open spec fn columns_of_return() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(10),
        Expression::Column(7),
        Expression::Column(20),
    ]
}

/// Every return.
pub open spec fn all_returns(tables: Seq<Rows>) -> Rows {
    project(tables[1], columns_of_return())
}

/// Whether a return, which has four columns and starts with its day, was on the day after it.
pub open spec fn is_day_of_return() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(4))]
}

/// The address, the customer and the amount of a return, and the key of the day after it.
pub open spec fn return_after_day() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
    ]
}

/// The returns of the year: address, customer, amount and day.
pub open spec fn returns_of_year(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(product(all_returns(tables), days_of_year(tables, constants)), is_day_of_return()),
        return_after_day(),
    )
}

/// The key and the state of an address.
pub open spec fn key_and_state() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(8)]
}

/// Every address with its state.
pub open spec fn states_of_addresses(tables: Seq<Rows>) -> Rows {
    project(tables[0], key_and_state())
}

/// Whether an address, which has two columns, is the one of the return after it.
pub open spec fn is_address_of_return() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(2))]
}

/// The state of the address, and the customer and the amount of the return after it.
pub open spec fn state_customer_and_amount() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(3), Expression::Column(4)]
}

/// The returns of the year with the state of their address: state, customer and amount.
pub open spec fn returns_with_states(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(states_of_addresses(tables), returns_of_year(tables, constants)),
            is_address_of_return(),
        ),
        state_customer_and_amount(),
    )
}

/// The customer and the state.
pub open spec fn customer_and_state() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(0)]
}

/// The sum of the amounts.
pub open spec fn sum_of_amounts() -> Seq<AggregateFunction> {
    seq![AggregateFunction::SumOfDecimals { argument: Expression::Column(2), scale: 2 }]
}

/// The sum of the amounts that each customer returned in the year from each state: customer,
/// state and sum.
pub open spec fn sums_of_year(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        aggregate(returns_with_states(tables, constants), customer_and_state(), sum_of_amounts()),
        first_three(),
    )
}

/// The key and the state of an address, and the ten columns of it that the query returns.
pub open spec fn columns_of_address() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(8),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(12),
    ]
}

/// Whether an address is in the state that is asked for.
pub open spec fn is_in_state(constants: Row) -> Seq<Expression> {
    seq![is_equal(1, Expression::Constant(constants[1]))]
}

/// The addresses in the state.
pub open spec fn addresses_in_state(tables: Seq<Rows>, constants: Row) -> Rows {
    filter(project(tables[3], columns_of_address()), is_in_state(constants))
}

/// The address of a customer, the key, the id, the salutation and the two names.
pub open spec fn columns_of_customer() -> Seq<Expression> {
    seq![
        Expression::Column(4),
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
    ]
}

/// Every customer.
pub open spec fn all_customers(tables: Seq<Rows>) -> Rows {
    project(tables[4], columns_of_customer())
}

/// Whether an address, which has twelve columns, is the one of the customer after it.
pub open spec fn is_address_of_customer() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(12))]
}

/// An address without its key, and the customer after it without the key of the address.
pub open spec fn address_and_customer() -> Seq<Expression> {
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
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(13),
        Expression::Column(14),
        Expression::Column(15),
        Expression::Column(16),
        Expression::Column(17),
    ]
}

/// The customers who live in the state: the eleven columns of the address, and the key, the
/// id, the salutation and the two names of the customer.
pub open spec fn customers_in_state(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(addresses_in_state(tables, constants), all_customers(tables)),
            is_address_of_customer(),
        ),
        address_and_customer(),
    )
}

/// Whether a customer in the state, who has sixteen columns, is the one of the sum after it.
pub open spec fn is_customer_of_sum() -> Seq<Expression> {
    seq![is_equal(11, Expression::Column(16))]
}

/// A customer in the state without the key, and the state and the sum of the sum after it.
pub open spec fn customer_state_and_sum() -> Seq<Expression> {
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
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(14),
        Expression::Column(15),
        Expression::Column(17),
        Expression::Column(18),
    ]
}

/// The sums of the customers who live in the state: the eleven columns of the address, the id,
/// the salutation and the two names of the customer, and the state and the sum of the sum.
pub open spec fn sums_of_customers(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(customers_in_state(tables, constants), sums_of_year(tables, constants)),
            is_customer_of_sum(),
        ),
        customer_state_and_sum(),
    )
}

/// The state of a sum of a customer.
pub open spec fn only_state_of_sum() -> Seq<Expression> {
    seq![Expression::Column(15)]
}

/// The states that sums of customers are of, each once.
pub open spec fn states_with_sums(of_customers: Rows) -> Rows {
    distinct(project(of_customers, only_state_of_sum()))
}

/// Whether a sum, which has three columns and its state second, is of the state after it.
pub open spec fn is_state_of_sum() -> Seq<Expression> {
    seq![is_equal(1, Expression::Column(3))]
}

/// The state and the sum of a sum, and the state after it.
pub open spec fn state_sum_and_state() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(2), Expression::Column(3)]
}

/// The state and the sum of those of `sums` that are of one of `states`, and that state.
pub open spec fn sums_to_average(sums: Rows, states: Rows) -> Rows {
    project(filter(product(sums, states), is_state_of_sum()), state_sum_and_state())
}

/// The sum of the sums, and how many there are.
pub open spec fn sum_and_count() -> Seq<AggregateFunction> {
    seq![
        AggregateFunction::SumOfDecimals { argument: Expression::Column(1), scale: 2 },
        AggregateFunction::Count(Expression::Column(1)),
    ]
}

/// The state, and the sum of its sums divided by their count, as floats.
pub open spec fn state_and_average() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Arithmetic {
            left: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(1)),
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
    ]
}

/// The average times the factor of the query, and the state.
pub open spec fn most_and_state(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Arithmetic {
            left: Box::new(Expression::Column(1)),
            operator: ArithmeticOperator::Multiply,
            right: Box::new(Expression::Constant(constants[2])),
            result: NumberType::Double,
        },
        Expression::Column(0),
    ]
}

/// For each state of the sums `to_average`, the most that a customer can have returned from it
/// without being in the answer: the average of its sums times the factor. Then the state.
pub open spec fn most_of_states(to_average: Rows, constants: Row) -> Rows {
    project(
        project(aggregate(to_average, only_first(), sum_and_count()), state_and_average()),
        most_and_state(constants),
    )
}

/// Whether a sum of a customer, which has seventeen columns and its state last but one, is of
/// the state that is second after it.
pub open spec fn is_state_of_most() -> Seq<Expression> {
    seq![is_equal(15, Expression::Column(18))]
}

/// A sum of a customer without its state, and the most of that state after it.
pub open spec fn customer_sum_and_most() -> Seq<Expression> {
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
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(14),
        Expression::Column(16),
        Expression::Column(17),
    ]
}

/// Whether the sum is more than the most of its state.
pub open spec fn is_more_than_most() -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(15)),
                    target: NumberType::Double,
                },
            ),
            compare_type: CompareType::Greater,
            right: Box::new(Expression::Column(16)),
        },
    ]
}

/// The first sixteen columns.
pub open spec fn first_sixteen() -> Seq<Expression> {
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
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(14),
        Expression::Column(15),
    ]
}

/// The columns in the order of the answer: the id, the salutation and the two names of the
/// customer, the columns of the address with its state after the county, and the sum.
pub open spec fn columns_of_answer() -> Seq<Expression> {
    seq![
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(14),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(0),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(15),
    ]
}

/// The customers whose sum is more than the most of its state, with the columns of the answer.
pub open spec fn customers_above_most(of_customers: Rows, most: Rows) -> Rows {
    project(
        project(
            filter(
                project(
                    left_join(of_customers, most, is_state_of_most(), 2),
                    customer_sum_and_most(),
                ),
                is_more_than_most(),
            ),
            first_sixteen(),
        ),
        columns_of_answer(),
    )
}

/// By this column, the least first and NULL last.
pub open spec fn by_column(column: int) -> SortKey {
    SortKey {
        expression: Expression::Column(column),
        is_descending: false,
        has_nulls_first: false,
    }
}

/// By all sixteen columns, one after the other.
pub open spec fn by_all_columns() -> Seq<SortKey> {
    seq![
        by_column(0),
        by_column(1),
        by_column(2),
        by_column(3),
        by_column(4),
        by_column(5),
        by_column(6),
        by_column(7),
        by_column(8),
        by_column(9),
        by_column(10),
        by_column(11),
        by_column(12),
        by_column(13),
        by_column(14),
        by_column(15),
    ]
}

/// The first of the customers in their order.
pub open spec fn first_customers(customers: Rows, constants: Row) -> Answers {
    limit(sort(customers, by_all_columns()), constants[3], constants[4])
}

/// The states whose sums the plan averages: those of the sums of customers who live in the
/// state that is asked for.
pub open spec fn averaged_states(tables: Seq<Rows>, constants: Row) -> Rows {
    states_with_sums(sums_of_customers(tables, constants))
}

/// The most of each of these states.
pub open spec fn most_of_averaged_states(tables: Seq<Rows>, constants: Row) -> Rows {
    most_of_states(
        sums_to_average(sums_of_year(tables, constants), averaged_states(tables, constants)),
        constants,
    )
}

/// The whole plan.
pub open spec fn answers_of_parts(tables: Seq<Rows>, constants: Row) -> Answers {
    project_in_order(
        first_customers(
            customers_above_most(
                sums_of_customers(tables, constants),
                most_of_averaged_states(tables, constants),
            ),
            constants,
        ),
        first_sixteen(),
    )
}

} // verus!
