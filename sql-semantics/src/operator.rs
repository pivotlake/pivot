//! Which rows each step of a plan returns.

use crate::expression::{Expression, evaluate};
use crate::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

/// `WHERE`: the rows for which every condition is true. A row for which a
/// condition is NULL is dropped, like one for which it is false.
pub open spec fn filter(input: Rows, conditions: Seq<Expression>) -> Rows {
    input.filter(|row: Row| passes_all(conditions, row))
}

pub open spec fn passes_all(conditions: Seq<Expression>, row: Row) -> bool {
    forall|i: int|
        0 <= i < conditions.len() ==> #[trigger] evaluate(conditions[i], row) == Value::Boolean(
            true,
        )
}

/// `SELECT expressions`: for each row, the values of `expressions` on it.
pub open spec fn project(input: Rows, expressions: Seq<Expression>) -> Rows
    decreases input.len(),
{
    if input.len() == 0 {
        Multiset::empty()
    } else {
        let row = input.choose();
        project(input.remove(row), expressions).insert(evaluate_each(expressions, row))
    }
}

pub open spec fn evaluate_each(expressions: Seq<Expression>, row: Row) -> Row {
    expressions.map_values(|expression: Expression| evaluate(expression, row))
}

/// An aggregate function: one value computed from all the rows of a group.
pub enum AggregateFunction {
    /// `count(*)`
    CountStar,
    /// `count(expression)`
    Count(Expression),
}

/// The value of `function` over the rows of one group.
pub open spec fn evaluate_aggregate(function: AggregateFunction, group: Rows) -> Value {
    match function {
        AggregateFunction::CountStar => Value::Integer(group.len() as int),
        AggregateFunction::Count(argument) => Value::Integer(
            group.filter(|row: Row| evaluate(argument, row) != Value::Null).len() as int,
        ),
    }
}

/// `SELECT groups, functions GROUP BY groups`: one row per distinct group key,
/// holding the key and then the value of each function over that group's rows.
///
/// Without group expressions the whole input is one group, and it returns its
/// row even when the input has none.
pub open spec fn aggregate(
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
) -> Rows {
    if groups.len() == 0 {
        Multiset::singleton(evaluate_aggregates(functions, input))
    } else {
        let keys = input.dom().map(|row: Row| evaluate_group_key(groups, row));
        Multiset::from_set(
            keys.map(
                |key: Row| key + evaluate_aggregates(functions, select_group(input, groups, key)),
            ),
        )
    }
}

pub open spec fn evaluate_aggregates(functions: Seq<AggregateFunction>, group: Rows) -> Row {
    functions.map_values(|function: AggregateFunction| evaluate_aggregate(function, group))
}

/// The values of the group expressions on `row`. Two rows are in the same group
/// when these are identical, so rows whose key is NULL form one group.
pub open spec fn evaluate_group_key(groups: Seq<Expression>, row: Row) -> Row {
    groups.map_values(|group: Expression| evaluate(group, row))
}

/// The input rows whose group key is `key`.
pub open spec fn select_group(input: Rows, groups: Seq<Expression>, key: Row) -> Rows {
    input.filter(|row: Row| evaluate_group_key(groups, row) == key)
}

} // verus!
