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

/// An aggregate function: one value computed from all the rows of a group.
pub enum AggregateFunction {
    /// `count(*)`
    CountStar,
    /// `count(expression)`
    Count(Expression),
    /// `sum(expression)` of integers
    Sum(Expression),
    /// `sum(argument)` of decimals with `scale`
    SumOfDecimals { argument: Expression, scale: int },
    Min(Expression),
    Max(Expression),
}

/// The value of `function` over the rows of one group.
pub open spec fn evaluate_aggregate(function: AggregateFunction, group: Rows) -> Value {
    match function {
        AggregateFunction::CountStar => Value::Integer(group.len() as int),
        AggregateFunction::Count(argument) => Value::Integer(
            group.filter(|row: Row| evaluate(argument, row) != Value::Null).len() as int,
        ),
        AggregateFunction::Sum(argument) => if has_values(argument, group) {
            Value::Integer(sum(argument, group))
        } else {
            Value::Null
        },
        AggregateFunction::SumOfDecimals { argument, scale } => if has_values(argument, group) {
            Value::Decimal { digits: sum(argument, group), scale }
        } else {
            Value::Null
        },
        AggregateFunction::Min(argument) => find_extreme(argument, CompareType::LessEqual, group),
        AggregateFunction::Max(argument) => find_extreme(
            argument,
            CompareType::GreaterEqual,
            group,
        ),
    }
}

/// Whether `argument` has a value other than NULL on a row of `group`.
pub open spec fn has_values(argument: Expression, group: Rows) -> bool {
    exists|row: Row| #[trigger] group.count(row) > 0 && evaluate(argument, row) != Value::Null
}

/// All values of `argument` added up, where NULL adds nothing. For decimals, these are the digits.
pub open spec fn sum(argument: Expression, group: Rows) -> int
    decreases group.len(),
{
    if group.len() == 0 {
        0
    } else {
        let row = group.choose();
        find_summand(evaluate(argument, row)) + sum(argument, group.remove(row))
    }
}

pub open spec fn find_summand(value: Value) -> int {
    match value {
        Value::Null => 0,
        Value::Integer(value) => value,
        Value::Decimal { digits, .. } => digits,
        _ => arbitrary(),
    }
}

/// The value of `argument` that compares as `compare_type` to all others, or NULL if there
/// is no value.
pub open spec fn find_extreme(
    argument: Expression,
    compare_type: CompareType,
    group: Rows,
) -> Value {
    if has_values(argument, group) {
        choose|value: Value| is_extreme(value, argument, compare_type, group)
    } else {
        Value::Null
    }
}

pub open spec fn is_extreme(
    value: Value,
    argument: Expression,
    compare_type: CompareType,
    group: Rows,
) -> bool {
    &&& value != Value::Null
    &&& exists|row: Row| #[trigger] group.count(row) > 0 && evaluate(argument, row) == value
    &&& forall|row: Row| #[trigger]
        group.count(row) > 0 && evaluate(argument, row) != Value::Null ==> compare(
            value,
            compare_type,
            evaluate(argument, row),
        ) == Value::Boolean(true)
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
