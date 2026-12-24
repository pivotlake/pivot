//! What an expression evaluates to on one row.

use crate::value::{Row, Value, is_text_before};
use vstd::prelude::*;

verus! {

pub enum CompareType {
    Equal,
    NotEqual,
    Less,
    Greater,
    LessEqual,
    GreaterEqual,
}

pub enum Expression {
    /// The value of the column at this index.
    Column(int),
    Constant(Value),
    Compare { left: Box<Expression>, compare_type: CompareType, right: Box<Expression> },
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
    }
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
        (Value::Text(left), Value::Text(right)) => Value::Boolean(
            is_comparison_true(compare_type, is_text_before(left, right), left == right),
        ),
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
