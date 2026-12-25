//! Which rows each kind of join returns.
//!
//! `conditions` are what comes after `ON`. They are evaluated on a row of the input followed by a
//! row of the other one, and a pair of rows matches if all of them are true.

use crate::sql::expression::{Expression, evaluate};
use crate::sql::operator::{filter, for_each_row, passes_all};
use crate::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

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

/// Whether a row of `others` matches `row`.
pub open spec fn has_match(row: Row, others: Rows, conditions: Seq<Expression>) -> bool {
    exists|other: Row| #[trigger] others.count(other) > 0 && passes_all(conditions, row + other)
}

/// `WHERE EXISTS (SELECT .. FROM others WHERE conditions)`: the rows that have a match, each as
/// often as the input has it.
pub open spec fn semi_join(input: Rows, others: Rows, conditions: Seq<Expression>) -> Rows {
    input.filter(|row: Row| has_match(row, others, conditions))
}

/// `WHERE NOT EXISTS (SELECT .. FROM others WHERE conditions)`: the rows that have no match.
pub open spec fn anti_join(input: Rows, others: Rows, conditions: Seq<Expression>) -> Rows {
    input.filter(|row: Row| !has_match(row, others, conditions))
}

/// `input LEFT JOIN others ON conditions`: the pairs that match, and each row without a match
/// once, with NULL in the `other_column_count` columns of the other input.
pub open spec fn left_join(
    input: Rows,
    others: Rows,
    conditions: Seq<Expression>,
    other_column_count: nat,
) -> Rows {
    let nulls = Seq::new(other_column_count, |i: int| Value::Null);
    filter(product(input, others), conditions).add(
        for_each_row(
            anti_join(input, others, conditions),
            |row: Row| Multiset::singleton(row + nulls),
        ),
    )
}

/// `SELECT *, value IN (SELECT ..)`: every row, with whether `is_same` is true for it and one of
/// `others` in a column at the end.
pub open spec fn mark_join(input: Rows, others: Rows, is_same: Expression) -> Rows {
    for_each_row(input, |row: Row| Multiset::singleton(row.push(find_mark(row, others, is_same))))
}

/// If `is_same` is true for none of `others` but NULL for one, that one could be the same. So the
/// result is NULL.
pub open spec fn find_mark(row: Row, others: Rows, is_same: Expression) -> Value {
    if can_be(Value::Boolean(true), row, others, is_same) {
        Value::Boolean(true)
    } else if can_be(Value::Null, row, others, is_same) {
        Value::Null
    } else {
        Value::Boolean(false)
    }
}

/// Whether `is_same` has the value `result` for `row` and one of `others`.
pub open spec fn can_be(result: Value, row: Row, others: Rows, is_same: Expression) -> bool {
    exists|other: Row| #[trigger]
        others.count(other) > 0 && evaluate(is_same, row + other) == result
}

} // verus!
