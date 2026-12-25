//! Which rows each step of a plan returns.

use crate::sql::expression::{CompareType, Expression, compare, evaluate};
use crate::sql::value::{Row, Rows, Value};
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

/// `FROM left, right`: every pair of a left and a right row, as one row with the columns of
/// both. A join is a filter on these.
pub open spec fn product(left: Rows, right: Rows) -> Rows
    decreases left.len(),
{
    if left.len() == 0 {
        Multiset::empty()
    } else {
        let row = left.choose();
        product(left.remove(row), right).add(pair_with_each(row, right))
    }
}

pub open spec fn pair_with_each(row: Row, others: Rows) -> Rows
    decreases others.len(),
{
    if others.len() == 0 {
        Multiset::empty()
    } else {
        let other = others.choose();
        pair_with_each(row, others.remove(other)).insert(row + other)
    }
}

/// Whether `condition` holds for one of the right outputs of an operator. The operators above it
/// all go on with that output, even if several of them take it in.
pub open spec fn holds_for_one_of<Output>(
    outputs: spec_fn(Output) -> bool,
    condition: spec_fn(Output) -> bool,
) -> bool {
    exists|output: Output| #[trigger] outputs(output) && condition(output)
}

} // verus!
