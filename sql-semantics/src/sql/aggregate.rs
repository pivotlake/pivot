//! What `GROUP BY` and its functions return.

use crate::sql::expression::{CompareType, Expression, compare, evaluate};
use crate::sql::float::float_sum;
use crate::sql::value::{PossibleRows, Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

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
    /// `count(DISTINCT expression)`
    CountDistinct(Expression),
    /// `sum(expression)` of floats. It has several right values, like the two after it.
    SumOfFloats(Expression),
    /// `first(expression)`. The rows of a group are in no order, so any of them can be the
    /// first one.
    First(Expression),
    /// `any_value(expression)`
    AnyValue(Expression),
}

/// The value of `function` over the rows of one group. Only for a function with one right value:
/// see [`can_return`] for the others.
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
        AggregateFunction::CountDistinct(argument) => Value::Integer(
            group.dom().map(|row: Row| evaluate(argument, row)).remove(Value::Null).len() as int,
        ),
        AggregateFunction::SumOfFloats(_)
        | AggregateFunction::First(_)
        | AggregateFunction::AnyValue(_) => arbitrary(),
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

/// Whether `value` is a right value of `function` over the rows of one group.
pub open spec fn can_return(function: AggregateFunction, group: Rows, value: Value) -> bool {
    match function {
        AggregateFunction::SumOfFloats(argument) => if has_values(argument, group) {
            exists|additions: Additions| #[trigger]
                additions.floats() == find_floats(argument, group) && value == Value::Float(
                    additions.result(),
                )
        } else {
            value == Value::Null
        },
        AggregateFunction::First(argument) => if group.len() == 0 {
            value == Value::Null
        } else {
            is_value_of_row(value, argument, group)
        },
        AggregateFunction::AnyValue(argument) => if has_values(argument, group) {
            value != Value::Null && is_value_of_row(value, argument, group)
        } else {
            value == Value::Null
        },
        _ => value == evaluate_aggregate(function, group),
    }
}

pub open spec fn is_value_of_row(value: Value, argument: Expression, group: Rows) -> bool {
    exists|row: Row| #[trigger] group.count(row) > 0 && evaluate(argument, row) == value
}

/// A way to add up floats, like `(a + b) + c`. A sum of floats is rounded after each addition,
/// so every way can have another result.
pub enum Additions {
    /// The zero that a sum can start with.
    Zero,
    Float(f64),
    Add(Box<Additions>, Box<Additions>),
}

impl Additions {
    pub open spec fn result(self) -> f64
        decreases self,
    {
        match self {
            Additions::Zero => 0.0f64,
            Additions::Float(value) => value,
            Additions::Add(left, right) => float_sum(left.result(), right.result()),
        }
    }

    /// What is added up, each as often as it is added.
    pub open spec fn floats(self) -> Multiset<Value>
        decreases self,
    {
        match self {
            Additions::Zero => Multiset::empty(),
            Additions::Float(value) => Multiset::singleton(Value::Float(value)),
            Additions::Add(left, right) => left.floats().add(right.floats()),
        }
    }
}

/// The values of `argument` other than NULL, each as often as there is a row with it.
pub open spec fn find_floats(argument: Expression, group: Rows) -> Multiset<Value>
    decreases group.len(),
{
    if group.len() == 0 {
        Multiset::empty()
    } else {
        let row = group.choose();
        let others = find_floats(argument, group.remove(row));
        if evaluate(argument, row) == Value::Null {
            others
        } else {
            others.insert(evaluate(argument, row))
        }
    }
}

/// The same as [`aggregate`] for functions that can have several right values: which outputs are
/// right. An output is right if each group has one row, with a right value of each function.
pub open spec fn aggregate_to_any(
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
) -> PossibleRows {
    |output: Rows|
        exists|results: spec_fn(Row) -> Row| #[trigger]
            are_right_results(results, input, groups, functions) && output == Multiset::from_set(
                find_group_keys(input, groups).map(|key: Row| key + results(key)),
            )
}

/// The key of each group. Without group expressions there is one group, which has no key.
pub open spec fn find_group_keys(input: Rows, groups: Seq<Expression>) -> Set<Row> {
    if groups.len() == 0 {
        set![seq![]]
    } else {
        input.dom().map(|row: Row| evaluate_group_key(groups, row))
    }
}

/// Whether `results` has a right value of each function for every group.
pub open spec fn are_right_results(
    results: spec_fn(Row) -> Row,
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
) -> bool {
    forall|key: Row| #[trigger]
        find_group_keys(input, groups).contains(key) ==> {
            &&& results(key).len() == functions.len()
            &&& forall|i: int|
                0 <= i < functions.len() ==> can_return(
                    #[trigger] functions[i],
                    select_group(input, groups, key),
                    results(key)[i],
                )
        }
}

} // verus!
