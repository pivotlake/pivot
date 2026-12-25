//! Which rows each step of a plan returns.

use crate::sql::expression::{Expression, evaluate};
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

/// The rows that `create` returns for each row, all together.
pub open spec fn for_each_row(input: Rows, create: spec_fn(Row) -> Rows) -> Rows
    decreases input.len(),
{
    if input.len() == 0 {
        Multiset::empty()
    } else {
        let row = input.choose();
        for_each_row(input.remove(row), create).add(create(row))
    }
}

/// `SELECT DISTINCT`: every row once, however often the input has it. NULL is the same as NULL
/// here.
pub open spec fn distinct(input: Rows) -> Rows {
    Multiset::from_set(input.dom())
}

/// `first UNION ALL second`
pub open spec fn union_all(first: Rows, second: Rows) -> Rows {
    first.add(second)
}

/// `SELECT *, unnest(list), ..`: every row once for each element of the longest list, with that
/// element of each list in a column of its own. After the end of a shorter list, that is NULL.
pub open spec fn unnest(input: Rows, lists: Seq<Seq<Expression>>) -> Rows {
    for_each_row(
        input,
        |row: Row|
            Seq::new(
                find_longest(lists),
                |i: int| row + lists.map_values(|list: Seq<Expression>| find_element(list, i, row)),
            ).to_multiset(),
    )
}

pub open spec fn find_longest(lists: Seq<Seq<Expression>>) -> nat
    decreases lists.len(),
{
    if lists.len() == 0 {
        0
    } else {
        let others = find_longest(lists.drop_last());
        if others < lists.last().len() {
            lists.last().len()
        } else {
            others
        }
    }
}

pub open spec fn find_element(list: Seq<Expression>, i: int, row: Row) -> Value {
    if i < list.len() {
        evaluate(list[i], row)
    } else {
        Value::Null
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
