//! Which orders and which parts of its rows a query can return.

use crate::sql::expression::{CompareType, Expression, compare, evaluate};
use crate::sql::operator::evaluate_each;
use crate::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// Which lists of rows are a right answer. There can be several: rows with the same sort key
/// can come in any order, and a `LIMIT` without `ORDER BY` can return any of the rows.
pub type Answers = spec_fn(Seq<Row>) -> bool;

/// One key of an `ORDER BY`.
pub struct SortKey {
    pub expression: Expression,
    pub is_descending: bool,
    /// Whether NULL comes before all other values. Otherwise it comes after them. This does
    /// not depend on the direction.
    pub has_nulls_first: bool,
}

/// `ORDER BY`: all rows, with none after a row that it has to come before. Without keys, any
/// order is right.
pub open spec fn sort(input: Rows, keys: Seq<SortKey>) -> Answers {
    |output: Seq<Row>|
        {
            &&& output.to_multiset() == input
            &&& forall|i: int, j: int|
                0 <= i < j < output.len() ==> !comes_before(
                    keys,
                    #[trigger] output[j],
                    #[trigger] output[i],
                )
        }
}

/// Whether `row` has to come before `other`. Where two rows have the same value for a key, the
/// next key decides.
pub open spec fn comes_before(keys: Seq<SortKey>, row: Row, other: Row) -> bool
    decreases keys.len(),
{
    if keys.len() == 0 {
        false
    } else {
        let (value, other_value) = (
            evaluate(keys[0].expression, row),
            evaluate(keys[0].expression, other),
        );
        if value == other_value {
            comes_before(keys.drop_first(), row, other)
        } else {
            has_value_before(keys[0], value, other_value)
        }
    }
}

/// Whether `value` comes before `other`, which is not the same.
pub open spec fn has_value_before(key: SortKey, value: Value, other: Value) -> bool {
    if value == Value::Null {
        key.has_nulls_first
    } else if other == Value::Null {
        !key.has_nulls_first
    } else if key.is_descending {
        compare(value, CompareType::Greater, other) == Value::Boolean(true)
    } else {
        compare(value, CompareType::Less, other) == Value::Boolean(true)
    }
}

/// `LIMIT row_count OFFSET skipped`: leaves out the first `skipped` rows, and then all after
/// the next `row_count`.
pub open spec fn limit(input: Answers, row_count: Value, skipped: Value) -> Answers {
    |output: Seq<Row>|
        exists|rows: Seq<Row>| #[trigger]
            input(rows) && output == take_rows(
                rows,
                row_count->Integer_0,
                skipped->Integer_0,
            )
}

/// `OFFSET skipped` without a limit.
pub open spec fn skip(input: Answers, skipped: Value) -> Answers {
    |output: Seq<Row>|
        exists|rows: Seq<Row>| #[trigger]
            input(rows) && output == rows.skip(
                smaller_of(skipped->Integer_0, rows.len() as int),
            )
}

pub open spec fn take_rows(rows: Seq<Row>, row_count: int, skipped: int) -> Seq<Row> {
    let rest = rows.skip(smaller_of(skipped, rows.len() as int));
    rest.take(smaller_of(row_count, rest.len() as int))
}

pub open spec fn smaller_of(first: int, second: int) -> int {
    if first <= second {
        first
    } else {
        second
    }
}

/// The same as [`project`] for rows in an order, which it keeps.
pub open spec fn project_in_order(input: Answers, expressions: Seq<Expression>) -> Answers {
    |output: Seq<Row>|
        exists|rows: Seq<Row>| #[trigger]
            input(rows) && output == rows.map_values(|row: Row| evaluate_each(expressions, row))
}

} // verus!
