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

/// `SELECT groups, count(*) GROUP BY groups`: one row per distinct group key,
/// holding the key and then the number of input rows with that key.
///
/// Without group expressions the whole input is one group, and it returns its
/// row even when the input has none.
pub open spec fn group_by_count(input: Rows, groups: Seq<Expression>) -> Rows {
    if groups.len() == 0 {
        Multiset::singleton(seq![Value::Integer(input.len() as int)])
    } else {
        let keys = input.dom().map(|row: Row| evaluate_group_key(groups, row));
        Multiset::from_set(
            keys.map(|key: Row| key.push(Value::Integer(count_rows_in_group(input, groups, key)))),
        )
    }
}

/// The values of the group expressions on `row`. Two rows are in the same group
/// when these are identical, so rows whose key is NULL form one group.
pub open spec fn evaluate_group_key(groups: Seq<Expression>, row: Row) -> Row {
    groups.map_values(|group: Expression| evaluate(group, row))
}

pub open spec fn count_rows_in_group(input: Rows, groups: Seq<Expression>, key: Row) -> int {
    input.filter(|row: Row| evaluate_group_key(groups, row) == key).len() as int
}

} // verus!
