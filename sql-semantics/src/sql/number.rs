//! What calculating with numbers and casting them gives.

#[cfg(verus_only)]
use crate::sql::float::{
    float_difference, float_product, float_quotient, float_sum, nearest_float,
};
#[cfg(verus_only)]
use crate::sql::value::Value;
#[cfg(verus_only)]
use vstd::arithmetic::power::pow;
use vstd::prelude::*;

verus! {

pub enum ArithmeticOperator {
    Add,
    Subtract,
    Multiply,
    /// What is left after dividing. It is negative if the left side is.
    Remainder,
    /// Only for floats: SQL divides those, and `7 / 2` is `3.5`.
    Divide,
}

/// The type of the result of a calculation or a cast.
pub enum NumberType {
    /// All integers from the smallest to the largest.
    Integer { smallest: int, largest: int },
    /// An integer that Arrow holds with up to 38 digits.
    HugeInteger,
    Decimal { precision: nat, scale: int },
    /// A float of 64 bits.
    Double,
}

/// The result of a calculation, which is NULL if one side is.
///
/// Both sides are of the type of the result, except that a decimal can have another scale.
pub open spec fn calculate(
    left: Value,
    operator: ArithmeticOperator,
    right: Value,
    result: NumberType,
) -> Value {
    match (left, right, result) {
        (Value::Null, _, _) | (_, Value::Null, _) => Value::Null,
        (Value::Integer(left), Value::Integer(right), NumberType::Integer { smallest, largest }) => {
            match calculate_exactly(left, operator, right) {
                Some(exact) => Value::Integer(wrap_around(exact, smallest, largest)),
                None => Value::Null,
            }
        },
        (Value::Integer(left), Value::Integer(right), NumberType::HugeInteger) => {
            match calculate_exactly(left, operator, right) {
                Some(exact) => Value::Integer(exact),
                None => Value::Null,
            }
        },
        (
            Value::Decimal { digits: left, scale: left_scale },
            Value::Decimal { digits: right, scale: right_scale },
            NumberType::Decimal { scale, .. },
        ) => {
            // The product of two decimals has as many digits after the point as both together.
            let (left, right) = if operator is Multiply {
                (left, right)
            } else {
                (add_zeros(left, scale - left_scale), add_zeros(right, scale - right_scale))
            };
            match calculate_exactly(left, operator, right) {
                Some(digits) => Value::Decimal { digits, scale },
                None => Value::Null,
            }
        },
        (Value::Float(left), Value::Float(right), NumberType::Double) => match operator {
            ArithmeticOperator::Add => Value::Float(float_sum(left, right)),
            ArithmeticOperator::Subtract => Value::Float(float_difference(left, right)),
            ArithmeticOperator::Multiply => Value::Float(float_product(left, right)),
            ArithmeticOperator::Divide => Value::Float(float_quotient(left, right)),
            ArithmeticOperator::Remainder => arbitrary(),
        },
        _ => arbitrary(),
    }
}

/// `digits` followed by `count` zeros.
pub open spec fn add_zeros(digits: int, count: int) -> int {
    digits * pow(10, count as nat)
}

/// `None` stands for NULL, which is what dividing by zero leaves.
pub open spec fn calculate_exactly(
    left: int,
    operator: ArithmeticOperator,
    right: int,
) -> Option<int> {
    match operator {
        ArithmeticOperator::Add => Some(left + right),
        ArithmeticOperator::Subtract => Some(left - right),
        ArithmeticOperator::Multiply => Some(left * right),
        ArithmeticOperator::Remainder => if right == 0 {
            None
        } else if left < 0 {
            Some(-(-left % right))
        } else {
            Some(left % right)
        },
        ArithmeticOperator::Divide => arbitrary(),
    }
}

/// Pivot does not fail if an integer is too large for its type. Counting on from the largest
/// integer starts over at the smallest one, and the other way around.
pub open spec fn wrap_around(value: int, smallest: int, largest: int) -> int {
    smallest + (value - smallest) % (largest - smallest + 1)
}

/// `value` as one of another type. The query fails if there is no such value, so nothing can be
/// proved about the result then.
pub open spec fn cast(value: Value, target: NumberType) -> Value {
    match (value, target) {
        (Value::Null, _) => Value::Null,
        (Value::Integer(value), NumberType::Integer { smallest, largest }) => {
            if smallest <= value <= largest {
                Value::Integer(value)
            } else {
                arbitrary()
            }
        },
        (Value::Integer(value), NumberType::HugeInteger) => Value::Integer(value),
        (Value::Integer(value), NumberType::Double) => Value::Float(nearest_float(value)),
        (Value::Integer(value), NumberType::Decimal { precision, scale }) => {
            create_decimal(add_zeros(value, scale), precision, scale)
        },
        // A plan has no definition for a cast that rounds, so there are only zeros to add.
        (Value::Decimal { digits, scale: old_scale }, NumberType::Decimal { precision, scale }) => {
            if old_scale <= scale {
                create_decimal(add_zeros(digits, scale - old_scale), precision, scale)
            } else {
                arbitrary()
            }
        },
        // Every float of 32 bits is also one of 64.
        (Value::Float(value), NumberType::Double) => Value::Float(value),
        _ => arbitrary(),
    }
}

pub open spec fn create_decimal(digits: int, precision: nat, scale: int) -> Value {
    let limit = pow(10, precision);
    if -limit < digits < limit {
        Value::Decimal { digits, scale }
    } else {
        arbitrary()
    }
}

} // verus!
