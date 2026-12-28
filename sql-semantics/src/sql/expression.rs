//! What an expression evaluates to on one row.

pub use crate::sql::compare_type::CompareType;
use crate::sql::function::PivotFunction;
use crate::sql::number::{ArithmeticOperator, NumberType};
#[cfg(verus_only)]
use crate::sql::number::{calculate, cast, floor_number, round_number};
use crate::sql::text::TextPlace;
#[cfg(verus_only)]
use crate::sql::text::{has_text, like};
#[cfg(verus_only)]
use crate::sql::time::{find_time_bucket, truncate_time};
use crate::sql::value::Value;
#[cfg(verus_only)]
use crate::sql::value::{Row, are_bytes_before, find_place_of_float, find_place_of_single};
#[cfg(verus_only)]
use crate::sql::variant::value_at_path;
use planner::types::Type;
use vstd::prelude::*;

verus! {

pub enum Expression {
    /// The value of the column at this index.
    Column(int),
    Constant(Value),
    Compare { left: Box<Expression>, compare_type: CompareType, right: Box<Expression> },
    /// Whether all of these are true.
    And(Seq<Expression>),
    /// Whether one of these is true.
    Or(Seq<Expression>),
    Not(Box<Expression>),
    IsNull(Box<Expression>),
    /// The first of `results` whose condition is true, or else `otherwise`.
    Case { conditions: Seq<Expression>, results: Seq<Expression>, otherwise: Box<Expression> },
    /// The first of these that is not NULL.
    Coalesce(Seq<Expression>),
    /// The query fails if `check` is true, and otherwise this is `value`.
    FailIf { check: Box<Expression>, value: Box<Expression> },
    Arithmetic {
        left: Box<Expression>,
        operator: ArithmeticOperator,
        right: Box<Expression>,
        result: NumberType,
    },
    Cast { input: Box<Expression>, target: NumberType },
    /// The number with `places` digits after the point (see `round_number`).
    Round { input: Box<Expression>, places: int, result: NumberType },
    /// The largest whole number that is not above this one.
    Floor { input: Box<Expression>, result: NumberType },
    HasText { text: Box<Expression>, place: TextPlace, searched: Box<Expression> },
    Like { text: Box<Expression>, pattern: Box<Expression> },
    /// The start of the bucket that a point in time is in. A bucket starts at `origin` and
    /// at every multiple of `width` before and after it. Both are in microseconds, and
    /// `origin` counts from the start of 1970.
    TimeBucket { width: Box<Expression>, origin: Box<Expression>, time: Box<Expression> },
    /// The start of the unit of time that a point in time is in, like of its hour. The unit is
    /// in microseconds.
    TruncateTime { unit: Box<Expression>, time: Box<Expression> },
    /// What a variant has at `path` (see `value_at_path`).
    ValueAtPath { variant: Box<Expression>, path: Seq<Seq<char>>, as_type: Option<Type> },
    /// What a function of pivot returns.
    Call { function: PivotFunction, arguments: Seq<Expression> },
}

/// The value of `expression` on `row`.
pub open spec fn evaluate(expression: Expression, row: Row) -> Value
    decreases expression,
{
    match expression {
        Expression::Column(column) => row[column],
        Expression::Constant(value) => value,
        Expression::Compare { left, compare_type, right } => compare(
            evaluate(*left, row),
            compare_type,
            evaluate(*right, row),
        ),
        Expression::And(conditions) => and(evaluate_operands(conditions, row)),
        Expression::Or(conditions) => or(evaluate_operands(conditions, row)),
        Expression::Not(condition) => not(evaluate(*condition, row)),
        Expression::IsNull(input) => Value::Boolean(evaluate(*input, row) == Value::Null),
        Expression::Case { conditions, results, otherwise } => choose_case(
            evaluate_operands(conditions, row),
            evaluate_operands(results, row),
            evaluate(*otherwise, row),
        ),
        Expression::Coalesce(values) => find_value(evaluate_operands(values, row)),
        Expression::FailIf { check, value } => if evaluate(*check, row) == Value::Boolean(true) {
            arbitrary()
        } else {
            evaluate(*value, row)
        },
        Expression::Arithmetic { left, operator, right, result } => calculate(
            evaluate(*left, row),
            operator,
            evaluate(*right, row),
            result,
        ),
        Expression::Cast { input, target } => cast(evaluate(*input, row), target),
        Expression::Round { input, places, result } => round_number(
            evaluate(*input, row),
            places,
            result,
        ),
        Expression::Floor { input, result } => floor_number(evaluate(*input, row), result),
        Expression::HasText { text, place, searched } => has_text(
            evaluate(*text, row),
            place,
            evaluate(*searched, row),
        ),
        Expression::Like { text, pattern } => like(evaluate(*text, row), evaluate(*pattern, row)),
        Expression::TimeBucket { width, origin, time } => find_time_bucket(
            evaluate(*width, row),
            evaluate(*origin, row),
            evaluate(*time, row),
        ),
        Expression::TruncateTime { unit, time } => truncate_time(
            evaluate(*unit, row),
            evaluate(*time, row),
        ),
        Expression::ValueAtPath { variant, path, as_type } => value_at_path(
            evaluate(*variant, row),
            path,
            as_type,
        ),
        Expression::Call { function, arguments } => function.call(
            evaluate_operands(arguments, row),
        ),
    }
}

pub open spec fn evaluate_operands(operands: Seq<Expression>, row: Row) -> Seq<Value>
    decreases operands,
{
    Seq::new(
        operands.len(),
        |i: int|
            if 0 <= i < operands.len() {
                evaluate(operands[i], row)
            } else {
                arbitrary()
            },
    )
}

/// NULL stands for a condition that may be true or false. So one false condition makes the
/// result false, whether or not another is NULL.
///
/// Every value has to be a boolean or NULL. Otherwise nothing can be proved about the
/// result, which goes for `or` and `not` as well.
pub open spec fn and(values: Seq<Value>) -> Value {
    if !are_conditions(values) {
        arbitrary()
    } else if values.contains(Value::Boolean(false)) {
        Value::Boolean(false)
    } else if values.contains(Value::Null) {
        Value::Null
    } else {
        Value::Boolean(true)
    }
}

/// One true condition makes the result true, whether or not another is NULL.
pub open spec fn or(values: Seq<Value>) -> Value {
    if !are_conditions(values) {
        arbitrary()
    } else if values.contains(Value::Boolean(true)) {
        Value::Boolean(true)
    } else if values.contains(Value::Null) {
        Value::Null
    } else {
        Value::Boolean(false)
    }
}

pub open spec fn not(value: Value) -> Value {
    match value {
        Value::Boolean(value) => Value::Boolean(!value),
        Value::Null => Value::Null,
        _ => arbitrary(),
    }
}

/// A condition that is NULL counts as false.
pub open spec fn choose_case(conditions: Seq<Value>, results: Seq<Value>, otherwise: Value) -> Value
    decreases conditions.len(),
{
    if conditions.len() == 0 {
        otherwise
    } else if conditions[0] == Value::Boolean(true) {
        results[0]
    } else {
        choose_case(conditions.drop_first(), results.drop_first(), otherwise)
    }
}

/// The first value that is not NULL, or NULL if there is none.
pub open spec fn find_value(values: Seq<Value>) -> Value
    decreases values.len(),
{
    if values.len() == 0 {
        Value::Null
    } else if values[0] != Value::Null {
        values[0]
    } else {
        find_value(values.drop_first())
    }
}

pub open spec fn are_conditions(values: Seq<Value>) -> bool {
    forall|i: int|
        0 <= i < values.len() ==> #[trigger] values[i] is Boolean || values[i] == Value::Null
}

/// Comparing with NULL gives NULL, not false. That includes `NULL = NULL`.
///
/// A plan only compares values of one type. For any other pair the result is
/// `arbitrary()`, a value nothing can be proved about.
pub open spec fn compare(left: Value, compare_type: CompareType, right: Value) -> Value {
    match (left, right) {
        (Value::Null, _) | (_, Value::Null) => Value::Null,
        (Value::Integer(left), Value::Integer(right)) => Value::Boolean(
            is_comparison_true(compare_type, left < right, left == right),
        ),
        (Value::Boolean(left), Value::Boolean(right)) => Value::Boolean(
            is_comparison_true(compare_type, !left && right, left == right),
        ),
        (Value::Text(left), Value::Text(right)) => Value::Boolean(
            is_comparison_true(compare_type, are_bytes_before(left, right), left == right),
        ),
        (Value::Timestamp(left), Value::Timestamp(right)) => Value::Boolean(
            is_comparison_true(compare_type, left < right, left == right),
        ),
        (Value::Date(left), Value::Date(right)) => Value::Boolean(
            is_comparison_true(compare_type, left < right, left == right),
        ),
        (Value::Time(left), Value::Time(right)) => Value::Boolean(
            is_comparison_true(compare_type, left < right, left == right),
        ),
        (Value::Binary(left), Value::Binary(right)) => Value::Boolean(
            is_comparison_true(compare_type, are_bytes_before(left, right), left == right),
        ),
        (
            Value::Decimal { digits: left, scale },
            Value::Decimal { digits: right, scale: right_scale },
        ) if scale == right_scale => Value::Boolean(
            is_comparison_true(compare_type, left < right, left == right),
        ),
        (Value::Float(left), Value::Float(right)) => {
            let (left, right) = (find_place_of_float(left), find_place_of_float(right));
            Value::Boolean(is_comparison_true(compare_type, left < right, left == right))
        },
        (Value::Real(left), Value::Real(right)) => {
            let (left, right) = (find_place_of_single(left), find_place_of_single(right));
            Value::Boolean(is_comparison_true(compare_type, left < right, left == right))
        },
        _ => arbitrary(),
    }
}

/// Whether a comparison holds, given how its left side relates to its right.
pub open spec fn is_comparison_true(
    compare_type: CompareType,
    is_less: bool,
    is_equal: bool,
) -> bool {
    match compare_type {
        CompareType::Equal => is_equal,
        CompareType::NotEqual => !is_equal,
        CompareType::Less => is_less,
        CompareType::Greater => !is_less && !is_equal,
        CompareType::LessEqual => is_less || is_equal,
        CompareType::GreaterEqual => !is_less,
    }
}

} // verus!
