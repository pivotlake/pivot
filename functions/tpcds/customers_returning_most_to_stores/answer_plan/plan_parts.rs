//! The parts of the plan, as pivot wrote them in the definition of the query. Every part after
//! the sums is written for any sums, so that it can be said what the plan makes of fewer sums.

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
    project(filter(project(tables[1], key_and_year()), is_in_year(constants)), only_first())
}

/// The key and the state of a store.
pub open spec fn key_and_state() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(24)]
}

/// Whether a store is in the state that is asked for.
pub open spec fn is_in_state(constants: Row) -> Seq<Expression> {
    seq![is_equal(1, Expression::Constant(constants[1]))]
}

/// The keys of the stores in the state.
pub open spec fn stores_in_state(tables: Seq<Rows>, constants: Row) -> Rows {
    project(filter(project(tables[3], key_and_state()), is_in_state(constants)), only_first())
}

/// The day, the customer, the store and the amount of a return.
pub open spec fn day_customer_store_and_amount() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(3),
        Expression::Column(7),
        Expression::Column(11),
    ]
}

/// Every return.
pub open spec fn all_returns(tables: Seq<Rows>) -> Rows {
    project(tables[0], day_customer_store_and_amount())
}

/// Whether a return, which has four columns and starts with its day, was on the day after it.
pub open spec fn is_day_of_return() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(4))]
}

/// The customer, the store and the amount of a return, and the key of the day after it.
pub open spec fn return_after_day() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
    ]
}

/// Those of `returns` that are on one of `days`: customer, store, amount and day.
pub open spec fn returns_on_days(some_returns: Rows, days: Rows) -> Rows {
    project(filter(product(some_returns, days), is_day_of_return()), return_after_day())
}

/// The customer and the store.
pub open spec fn customer_and_store() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1)]
}

/// The sum of the amounts.
pub open spec fn sum_of_amounts() -> Seq<AggregateFunction> {
    seq![AggregateFunction::SumOfDecimals { argument: Expression::Column(2), scale: 2 }]
}

/// The sum of the amounts that each customer returned to each store: customer, store and sum.
pub open spec fn sums_of(returned: Rows) -> Rows {
    project(aggregate(returned, customer_and_store(), sum_of_amounts()), first_three())
}

/// The sums of the plan: those of all returns in the year.
pub open spec fn sums_of_year(tables: Seq<Rows>, constants: Row) -> Rows {
    sums_of(returns_on_days(all_returns(tables), days_of_year(tables, constants)))
}

/// Whether a sum, which has three columns and its store second, is of the store after it.
pub open spec fn is_store_of_sum() -> Seq<Expression> {
    seq![is_equal(1, Expression::Column(3))]
}

/// The first four columns.
pub open spec fn first_four() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
    ]
}

/// Those of `sums` that are of one of `stores`: customer, store, sum and the key of the store.
pub open spec fn sums_of_stores(sums: Rows, stores: Rows) -> Rows {
    project(filter(product(sums, stores), is_store_of_sum()), first_four())
}

/// The key and the id of a customer.
pub open spec fn key_and_id() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1)]
}

/// Every customer.
pub open spec fn all_customers(tables: Seq<Rows>) -> Rows {
    project(tables[2], key_and_id())
}

/// Whether a customer, who has two columns, is the one of the sum after it.
pub open spec fn is_customer_of_sum() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(2))]
}

/// The id of the customer, and the store and the sum after it.
pub open spec fn id_store_and_sum() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(3), Expression::Column(4)]
}

/// The sums of stores with the id of their customer: id, store and sum.
pub open spec fn sums_with_ids(tables: Seq<Rows>, of_stores: Rows) -> Rows {
    project(
        filter(product(all_customers(tables), of_stores), is_customer_of_sum()),
        id_store_and_sum(),
    )
}

/// Only the second column.
pub open spec fn only_second() -> Seq<Expression> {
    seq![Expression::Column(1)]
}

/// The stores that sums with ids are of, each once.
pub open spec fn stores_with_sums(with_ids: Rows) -> Rows {
    distinct(project(with_ids, only_second()))
}

/// The store and the sum of a sum, and the store after it.
pub open spec fn store_sum_and_store() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(2), Expression::Column(3)]
}

/// The store and the sum of those of `sums` that are of one of `stores`, and the key of that
/// store.
pub open spec fn sums_to_average(sums: Rows, stores: Rows) -> Rows {
    project(filter(product(sums, stores), is_store_of_sum()), store_sum_and_store())
}

/// The sum of the sums, and how many there are.
pub open spec fn sum_and_count() -> Seq<AggregateFunction> {
    seq![
        AggregateFunction::SumOfDecimals { argument: Expression::Column(1), scale: 2 },
        AggregateFunction::Count(Expression::Column(1)),
    ]
}

/// The store, and the sum of its sums divided by their count, as floats.
pub open spec fn store_and_average() -> Seq<Expression> {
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

/// The average times the factor of the query, and the store.
pub open spec fn most_and_store(constants: Row) -> Seq<Expression> {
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

/// For each store of the sums `to_average`, the most that a customer can have returned to it
/// without being in the answer: the average of its sums times the factor. Then the store.
pub open spec fn most_of_stores(to_average: Rows, constants: Row) -> Rows {
    project(
        project(aggregate(to_average, only_first(), sum_and_count()), store_and_average()),
        most_and_store(constants),
    )
}

/// Whether a sum with an id, which has three columns and its store second, is of the store
/// that is second after it.
pub open spec fn is_store_of_most() -> Seq<Expression> {
    seq![is_equal(1, Expression::Column(4))]
}

/// The id, the sum and the most of its store.
pub open spec fn id_sum_and_most() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2), Expression::Column(3)]
}

/// Whether the sum is more than the most of its store.
pub open spec fn is_more_than_most() -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(1)),
                    target: NumberType::Double,
                },
            ),
            compare_type: CompareType::Greater,
            right: Box::new(Expression::Column(2)),
        },
    ]
}

/// The ids of the customers whose sum is more than the most of its store.
pub open spec fn ids_above_most(with_ids: Rows, most: Rows) -> Rows {
    project(
        project(
            filter(
                project(left_join(with_ids, most, is_store_of_most(), 2), id_sum_and_most()),
                is_more_than_most(),
            ),
            only_first(),
        ),
        only_first(),
    )
}

/// By the id.
pub open spec fn by_id() -> Seq<SortKey> {
    seq![
        SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: false },
    ]
}

/// The first of the ids in their order.
pub open spec fn first_ids(ids: Rows, constants: Row) -> Answers {
    limit(sort(ids, by_id()), constants[3], constants[4])
}

/// What the plan makes of the sums of stores of the state and of the sums that are averaged.
pub open spec fn answers_of(
    of_stores: Rows,
    to_average: Rows,
    tables: Seq<Rows>,
    constants: Row,
) -> Answers {
    project_in_order(
        first_ids(
            ids_above_most(sums_with_ids(tables, of_stores), most_of_stores(to_average, constants)),
            constants,
        ),
        only_first(),
    )
}

/// The stores that the plan averages the sums of: those of the state that have a sum of a
/// customer with an id.
pub open spec fn averaged_stores(sums: Rows, tables: Seq<Rows>, constants: Row) -> Rows {
    stores_with_sums(
        sums_with_ids(tables, sums_of_stores(sums, stores_in_state(tables, constants))),
    )
}

/// What the plan makes of `sums`. It reads them twice: for the sums of stores of the state, and
/// for the averages of these stores.
pub open spec fn answers_of_sums(sums: Rows, tables: Seq<Rows>, constants: Row) -> Answers {
    answers_of(
        sums_of_stores(sums, stores_in_state(tables, constants)),
        sums_to_average(sums, averaged_stores(sums, tables, constants)),
        tables,
        constants,
    )
}

} // verus!
