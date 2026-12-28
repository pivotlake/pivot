//! What calculating with numbers, casting and rounding them gives.

#[cfg(verus_only)]
use crate::sql::float::{
    BITS_OF_HALF, float_ceiling, float_difference, float_floor, float_negated, float_product,
    float_product_sum, float_quotient, float_remainder, float_rounded, float_sum, float_truncated,
    narrow, nearest_float, nearest_single, single_difference, single_floor, single_product,
    single_quotient, single_remainder, single_rounded, single_sum, whole_part_within, widen,
};
#[cfg(verus_only)]
use crate::sql::float_order::larger_number;
#[cfg(verus_only)]
use crate::sql::value::Value;
#[cfg(verus_only)]
use vstd::arithmetic::power::pow;
#[cfg(verus_only)]
use vstd::float::FloatBitsProperties;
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
    /// A float of 32 bits.
    Real,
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
            ArithmeticOperator::Remainder => Value::Float(float_remainder(left, right)),
        },
        (Value::Real(left), Value::Real(right), NumberType::Real) => match operator {
            ArithmeticOperator::Add => Value::Real(single_sum(left, right)),
            ArithmeticOperator::Subtract => Value::Real(single_difference(left, right)),
            ArithmeticOperator::Multiply => Value::Real(single_product(left, right)),
            ArithmeticOperator::Divide => Value::Real(single_quotient(left, right)),
            ArithmeticOperator::Remainder => Value::Real(single_remainder(left, right)),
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
///
/// A float or a decimal loses the digits after its point if it becomes an integer, so `1.7` becomes
/// 1. It is rounded if it becomes a decimal with fewer digits after the point, or a `HUGEINT`: there
/// `1.7` becomes 2.
pub open spec fn cast(value: Value, target: NumberType) -> Value {
    match (value, target) {
        (Value::Null, _) => Value::Null,
        (Value::Integer(value), NumberType::Integer { smallest, largest }) => {
            create_integer(value, smallest, largest)
        },
        (Value::Integer(value), NumberType::HugeInteger) => Value::Integer(value),
        (Value::Integer(value), NumberType::Double) => Value::Float(nearest_float(value)),
        (Value::Integer(value), NumberType::Real) => Value::Real(nearest_single(value)),
        (Value::Integer(value), NumberType::Decimal { precision, scale }) => {
            create_decimal(add_zeros(value, scale), precision, scale)
        },
        (Value::Decimal { digits, scale }, NumberType::Integer { smallest, largest }) => {
            create_integer(divide_towards_zero(digits, pow(10, scale as nat)), smallest, largest)
        },
        (Value::Decimal { digits, scale }, NumberType::HugeInteger) => {
            Value::Integer(divide_to_nearest(digits, pow(10, scale as nat)))
        },
        (Value::Decimal { digits, scale: old_scale }, NumberType::Decimal { precision, scale }) => {
            if old_scale <= scale {
                create_decimal(add_zeros(digits, scale - old_scale), precision, scale)
            } else {
                let dropped = pow(10, (old_scale - scale) as nat);
                create_decimal(divide_to_nearest(digits, dropped), precision, scale)
            }
        },
        (Value::Decimal { digits, scale }, NumberType::Double) => {
            Value::Float(decimal_as_float(digits, scale))
        },
        (Value::Decimal { digits, scale }, NumberType::Real) => {
            Value::Real(narrow(decimal_as_float(digits, scale)))
        },
        (Value::Float(value), target) => cast_float(value, target),
        (Value::Real(value), NumberType::Real) => Value::Real(value),
        // Every float of 32 bits is also one of 64.
        (Value::Real(value), target) => cast_float(widen(value), target),
        _ => arbitrary(),
    }
}

pub open spec fn cast_float(value: f64, target: NumberType) -> Value {
    match target {
        NumberType::Double => Value::Float(value),
        NumberType::Real => Value::Real(narrow(value)),
        NumberType::Integer { smallest, largest } => {
            match whole_part_within(value, smallest, largest) {
                Some(whole) => Value::Integer(whole),
                None => arbitrary(),
            }
        },
        NumberType::HugeInteger => match find_decimal_digits(value, 38, 0) {
            Some(digits) => Value::Integer(digits),
            None => arbitrary(),
        },
        NumberType::Decimal { precision, scale } => {
            match find_decimal_digits(value, precision, scale) {
                Some(digits) => Value::Decimal { digits, scale },
                None => arbitrary(),
            }
        },
    }
}

/// The digits of the decimal that is closest to `value`, if it has at most `precision` of them.
pub open spec fn find_decimal_digits(value: f64, precision: nat, scale: int) -> Option<int> {
    let digits = float_rounded(float_product(nearest_float(pow(10, scale as nat)), value));
    let limit = pow(10, precision);
    whole_part_within(digits, 1 - limit, limit - 1)
}

pub open spec fn decimal_as_float(digits: int, scale: int) -> f64 {
    float_quotient(nearest_float(digits), nearest_float(pow(10, scale as nat)))
}

pub open spec fn create_integer(value: int, smallest: int, largest: int) -> Value {
    if smallest <= value <= largest {
        Value::Integer(value)
    } else {
        arbitrary()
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

/// `value` divided by `divisor`, without the digits after the point.
pub open spec fn divide_towards_zero(value: int, divisor: int) -> int {
    if value < 0 {
        -(-value / divisor)
    } else {
        value / divisor
    }
}

/// `value` divided by `divisor` and rounded. It is rounded away from zero if it is halfway between
/// two integers.
pub open spec fn divide_to_nearest(value: int, divisor: int) -> int {
    let whole = divide_towards_zero(value, divisor);
    let lost = value - whole * divisor;
    if 2 * lost >= divisor {
        whole + 1
    } else if 2 * lost <= -divisor {
        whole - 1
    } else {
        whole
    }
}

/// `value` with `places` digits after the point. With `-2` it is rounded to hundreds. One that is
/// halfway between two goes away from zero.
///
/// The query fails if the type of the result does not have the number. That type is the one of
/// `value`, except that a decimal has fewer digits after the point.
pub open spec fn round_number(value: Value, places: int, result: NumberType) -> Value {
    match (value, result) {
        (Value::Null, _) => Value::Null,
        (Value::Integer(value), NumberType::Integer { smallest, largest }) => {
            create_integer(round_digits(value, 0, places), smallest, largest)
        },
        (Value::Integer(value), NumberType::HugeInteger) => {
            Value::Integer(round_digits(value, 0, places))
        },
        (Value::Decimal { digits, scale: old_scale }, NumberType::Decimal { precision, scale }) => {
            create_decimal(round_digits(digits, old_scale, places), precision, scale)
        },
        (Value::Float(value), NumberType::Double) => Value::Float(round_to_places(value, places)),
        (Value::Real(value), NumberType::Real) => Value::Real(
            if places == 0 {
                single_rounded(value)
            } else {
                narrow(round_to_places(widen(value), places))
            },
        ),
        _ => arbitrary(),
    }
}

/// The digits that a decimal has after it is rounded. It keeps at most `places` of the `scale`
/// digits after its point, and digits that are dropped before the point become zeros.
pub open spec fn round_digits(digits: int, scale: int, places: int) -> int {
    if places >= scale {
        digits
    } else {
        let rounded = divide_to_nearest(digits, pow(10, (scale - places) as nat));
        if places < 0 {
            add_zeros(rounded, -places)
        } else {
            rounded
        }
    }
}

/// `value` with `places` digits after the point, calculated with floats.
pub open spec fn round_to_places(value: f64, places: int) -> f64 {
    if places == 0 {
        float_rounded(value)
    } else {
        let rounded = if places > 0 {
            let scale = nearest_float(pow(10, places as nat));
            float_quotient(round_product(value, scale), scale)
        } else {
            let scale = nearest_float(pow(10, (-places) as nat));
            float_product(float_rounded(float_quotient(value, scale)), scale)
        };
        // A number can be too large to be multiplied.
        if rounded.is_finite_spec() {
            rounded
        } else {
            value
        }
    }
}

/// `value * scale`, rounded to a whole number. If the product of the floats is halfway between two,
/// what it lost by being rounded to a float says which one is closer: `2.675` is a bit less than
/// that, but times 100 it is the float `267.5`.
pub open spec fn round_product(value: f64, scale: f64) -> f64 {
    let product = float_product(value, scale);
    let after_point = float_difference(product, float_truncated(product));
    let lost = float_product_sum(value, scale, float_negated(product));
    if after_point.to_bits_abs_spec() != BITS_OF_HALF {
        float_rounded(product)
    } else if larger_number(0.0f64, lost) {
        float_floor(product)
    } else if larger_number(lost, 0.0f64) {
        float_ceiling(product)
    } else {
        float_rounded(product)
    }
}

/// The largest whole number that is not above `value`. The type of the result is the one of
/// `value`, except that a decimal has no digits after the point.
pub open spec fn floor_number(value: Value, result: NumberType) -> Value {
    match (value, result) {
        (Value::Null, _) => Value::Null,
        (Value::Integer(value), _) => Value::Integer(value),
        (Value::Decimal { digits, scale }, NumberType::Decimal { precision, .. }) => {
            // An integer division rounds down.
            create_decimal(digits / pow(10, scale as nat), precision, 0)
        },
        (Value::Float(value), NumberType::Double) => Value::Float(float_floor(value)),
        (Value::Real(value), NumberType::Real) => Value::Real(single_floor(value)),
        _ => arbitrary(),
    }
}

} // verus!
