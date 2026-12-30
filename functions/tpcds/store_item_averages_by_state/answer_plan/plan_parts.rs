//! The parts of the plan, as pivot wrote them in the definition of the query.

use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{filter, project, union_all};
use sql_semantics::sql::order::{Answers, SortKey, limit, project_in_order, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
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

/// Only the first column: the key of a row of a table, or the id of an item.
pub open spec fn only_first() -> Seq<Expression> {
    seq![Expression::Column(0)]
}

/// The key, gender, marital status and education of a kind of shopper.
pub open spec fn key_and_traits() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
    ]
}

/// Whether a kind of shopper has the gender, marital status and education that are asked for.
pub open spec fn has_traits(constants: Row) -> Seq<Expression> {
    seq![
        is_equal(1, Expression::Constant(constants[0])),
        is_equal(2, Expression::Constant(constants[1])),
        is_equal(3, Expression::Constant(constants[2])),
    ]
}

/// The keys of the kinds of shoppers that are asked for.
pub open spec fn wanted_shoppers(tables: Seq<Rows>, constants: Row) -> Rows {
    project(filter(project(tables[2], key_and_traits()), has_traits(constants)), only_first())
}

/// The key and the year of a day.
pub open spec fn key_and_year() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(6)]
}

/// Whether a day is in the year that is asked for.
pub open spec fn is_in_year(constants: Row) -> Seq<Expression> {
    seq![is_equal(1, Expression::Constant(constants[3]))]
}

/// The keys of the days of the year.
pub open spec fn days_of_year(tables: Seq<Rows>, constants: Row) -> Rows {
    project(filter(project(tables[3], key_and_year()), is_in_year(constants)), only_first())
}

/// The key and the state of a store.
pub open spec fn key_and_state() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(24)]
}

/// Whether a store is in the state that is asked for.
pub open spec fn is_in_state(constants: Row) -> Seq<Expression> {
    seq![is_equal(1, Expression::Constant(constants[4]))]
}

/// The stores in the state, each with its key and the state.
pub open spec fn stores_in_state(tables: Seq<Rows>, constants: Row) -> Rows {
    filter(project(tables[0], key_and_state()), is_in_state(constants))
}

/// The day, item, store and kind of shopper of a sale, and then its four amounts: quantity,
/// list price, coupon amount and sales price.
pub open spec fn keys_and_amounts() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(7),
        Expression::Column(4),
        Expression::Column(10),
        Expression::Column(12),
        Expression::Column(19),
        Expression::Column(13),
    ]
}

/// Every sale.
pub open spec fn all_sales(tables: Seq<Rows>) -> Rows {
    project(tables[1], keys_and_amounts())
}

/// Whether a sale, which has eight columns, was to the kind of shopper after it.
pub open spec fn is_shopper_of_sale() -> Seq<Expression> {
    seq![is_equal(3, Expression::Column(8))]
}

/// A sale without its kind of shopper, and the key of the kind of shopper after it.
pub open spec fn sale_after_shopper() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
    ]
}

/// The sales to the shoppers that are asked for: day, item, store, the four amounts and the
/// kind of shopper.
pub open spec fn sales_to_shoppers(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(all_sales(tables), wanted_shoppers(tables, constants)),
            is_shopper_of_sale(),
        ),
        sale_after_shopper(),
    )
}

/// Whether a sale to a shopper, which has eight columns and starts with its day, was on the day
/// after it.
pub open spec fn is_day_of_sale() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(8))]
}

/// The item, the store and the four amounts of a sale, and the key of the day after it.
pub open spec fn sale_after_day() -> Seq<Expression> {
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

/// The sales to the shoppers in the year: item, store, the four amounts and the day.
pub open spec fn sales_in_year(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(sales_to_shoppers(tables, constants), days_of_year(tables, constants)),
            is_day_of_sale(),
        ),
        sale_after_day(),
    )
}

/// Whether a store, which has two columns, is the one of the sale after it, which has its store
/// second.
pub open spec fn is_store_of_sale() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(3))]
}

/// The state of the store, and the item and the four amounts of the sale after it.
pub open spec fn state_and_sale() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
    ]
}

/// The sales to the shoppers in the year in a store of the state: state, item and the four
/// amounts.
pub open spec fn sales_in_state(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            product(stores_in_state(tables, constants), sales_in_year(tables, constants)),
            is_store_of_sale(),
        ),
        state_and_sale(),
    )
}

/// The key and the id of an item.
pub open spec fn key_and_id() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1)]
}

/// Every item.
pub open spec fn all_items(tables: Seq<Rows>) -> Rows {
    project(tables[4], key_and_id())
}

/// Whether a sale in the state, which has six columns and its item second, is of the item after
/// it.
pub open spec fn is_item_of_sale() -> Seq<Expression> {
    seq![is_equal(1, Expression::Column(6))]
}

/// The state and the four amounts of a sale, and the id of the item after it.
pub open spec fn sale_and_id() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(7),
    ]
}

/// The id in front of the state and the four amounts.
pub open spec fn id_first() -> Seq<Expression> {
    seq![
        Expression::Column(5),
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
    ]
}

/// All six columns as they are.
pub open spec fn all_six() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
    ]
}

/// The sales in the state with the id of their item, before the id is put in front.
pub open spec fn sales_with_ids(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(product(sales_in_state(tables, constants), all_items(tables)), is_item_of_sale()),
        sale_and_id(),
    )
}

/// The sales that are asked for: the id of the item, the state and the four amounts. The plan
/// reads them three times.
pub open spec fn wanted_sales(tables: Seq<Rows>, constants: Row) -> Rows {
    project(project(sales_with_ids(tables, constants), id_first()), all_six())
}

/// The sum of each of the four amounts of a wanted sale, and then how many sales have each of
/// them.
pub open spec fn sums_and_counts() -> Seq<AggregateFunction> {
    seq![
        AggregateFunction::Sum(Expression::Column(2)),
        AggregateFunction::SumOfDecimals { argument: Expression::Column(3), scale: 2 },
        AggregateFunction::SumOfDecimals { argument: Expression::Column(4), scale: 2 },
        AggregateFunction::SumOfDecimals { argument: Expression::Column(5), scale: 2 },
        AggregateFunction::Count(Expression::Column(2)),
        AggregateFunction::Count(Expression::Column(3)),
        AggregateFunction::Count(Expression::Column(4)),
        AggregateFunction::Count(Expression::Column(5)),
    ]
}

/// The sum in column `sum` divided by the count in column `count`, as floats.
pub open spec fn average_of(sum: int, count: int) -> Expression {
    Expression::Arithmetic {
        left: Box::new(
            Expression::Cast {
                input: Box::new(Expression::Column(sum)),
                target: NumberType::Double,
            },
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

/// The id and the state.
pub open spec fn id_and_state() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1)]
}

/// The id, the state and the average of each of the four amounts, from the sums and counts of
/// an id and state.
pub open spec fn id_state_and_averages() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        average_of(2, 6),
        average_of(3, 7),
        average_of(4, 8),
        average_of(5, 9),
    ]
}

/// The id, the state, the mark of the query for averages of one state, and the averages.
pub open spec fn with_mark_of_state(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Constant(constants[5]),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
    ]
}

/// The averages of each id and state.
pub open spec fn averages_of_states(rows: Rows, constants: Row) -> Rows {
    project(
        project(aggregate(rows, id_and_state(), sums_and_counts()), id_state_and_averages()),
        with_mark_of_state(constants),
    )
}

/// The id and the average of each of the four amounts, from the sums and counts of an id.
pub open spec fn id_and_averages() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        average_of(1, 5),
        average_of(2, 6),
        average_of(3, 7),
        average_of(4, 8),
    ]
}

/// The id, no state, the mark of the query for averages of all states, and the averages.
pub open spec fn with_mark_of_id(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Constant(Value::Null),
        Expression::Constant(constants[6]),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
    ]
}

/// The averages of each id.
pub open spec fn averages_of_ids(rows: Rows, constants: Row) -> Rows {
    project(
        project(aggregate(rows, only_first(), sums_and_counts()), id_and_averages()),
        with_mark_of_id(constants),
    )
}

/// The average of each of the four amounts, from the sums and counts of all sales.
pub open spec fn only_averages() -> Seq<Expression> {
    seq![average_of(0, 4), average_of(1, 5), average_of(2, 6), average_of(3, 7)]
}

/// No id, no state, the mark of the query for averages of all ids, and the averages.
pub open spec fn with_mark_of_all(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Constant(Value::Null),
        Expression::Constant(Value::Null),
        Expression::Constant(constants[7]),
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
    ]
}

/// The averages of all sales, which is one row.
pub open spec fn averages_of_all(rows: Rows, constants: Row) -> Rows {
    project(
        project(aggregate(rows, seq![], sums_and_counts()), only_averages()),
        with_mark_of_all(constants),
    )
}

/// All seven columns as they are.
pub open spec fn all_seven() -> Seq<Expression> {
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

/// The averages of each id and state, of each id, and of all sales.
pub open spec fn all_averages(tables: Seq<Rows>, constants: Row) -> Rows {
    let rows = wanted_sales(tables, constants);
    project(
        union_all(
            union_all(averages_of_states(rows, constants), averages_of_ids(rows, constants)),
            averages_of_all(rows, constants),
        ),
        all_seven(),
    )
}

/// By the id and then the state, with those that have none first.
pub open spec fn by_id_and_state() -> Seq<SortKey> {
    seq![
        SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: true },
        SortKey { expression: Expression::Column(1), is_descending: false, has_nulls_first: true },
    ]
}

/// The first of the averages in their order.
pub open spec fn first_in_order(tables: Seq<Rows>, constants: Row) -> Answers {
    limit(sort(all_averages(tables, constants), by_id_and_state()), constants[8], constants[9])
}

/// The whole plan: the first averages with all their columns.
pub open spec fn first_averages(tables: Seq<Rows>, constants: Row) -> Answers {
    project_in_order(first_in_order(tables, constants), all_seven())
}

} // verus!
