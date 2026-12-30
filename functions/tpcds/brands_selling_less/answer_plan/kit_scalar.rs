//! What SQL calculates from values: each function here returns what the definition of a plan
//! says for its values, or fails the query where the kit cannot calculate that.
//!
//! - Comparisons: whole numbers, booleans, dates, decimals of one scale, floats of 64 bits and
//!   text.
//! - Arithmetic: whole numbers and decimals (not too large to add or multiply in 128 bits) and
//!   floats of 64 bits. Decimals are not divided: a plan divides floats.
//! - Casts: between whole numbers, decimals and floats of 64 bits, but not of a float to a whole
//!   number.
//! - Rounding: floats of 64 bits.

use super::kit_value::ExecValue;
use dispatch::UnaryError;
use sql_semantics::calculations::{
    convert_decimal, convert_to_decimal, divide_and_round, find_power_of_ten,
    round_float_to_places,
};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::expression::{CompareType, compare, is_comparison_true, not};
use sql_semantics::sql::float::{
    add_floats, divide_floats, find_float_remainder, multiply_floats, round_to_float,
    subtract_floats,
};
use sql_semantics::sql::number::{
    ArithmeticOperator, NumberType, add_zeros, calculate, calculate_exactly, cast,
    divide_towards_zero, round_number, wrap_around,
};
use sql_semantics::sql::value::{Value, are_bytes_before, find_place_of_float};
use vstd::arithmetic::power::{lemma_pow0, pow};
use vstd::arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_fundamental_div_mod_converse};
use vstd::prelude::*;

verus! {

/// The type of the result of a calculation or a cast, as the kit holds it.
#[derive(Clone, Copy)]
pub enum ExecNumberType {
    Integer { smallest: i128, largest: i128 },
    HugeInteger,
    Decimal { precision: u8, scale: u8 },
    Double,
    Real,
}

impl View for ExecNumberType {
    type V = NumberType;

    open spec fn view(&self) -> NumberType {
        match self {
            ExecNumberType::Integer { smallest, largest } => NumberType::Integer {
                smallest: *smallest as int,
                largest: *largest as int,
            },
            ExecNumberType::HugeInteger => NumberType::HugeInteger,
            ExecNumberType::Decimal { precision, scale } => NumberType::Decimal {
                precision: *precision as nat,
                scale: *scale as int,
            },
            ExecNumberType::Double => NumberType::Double,
            ExecNumberType::Real => NumberType::Real,
        }
    }
}

/// The whole numbers of 32 bits, which is what SQL calls an `INTEGER`.
pub fn int32_numbers() -> (numbers: ExecNumberType)
    ensures
        numbers@ == (NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int }),
{
    ExecNumberType::Integer { smallest: i32::MIN as i128, largest: i32::MAX as i128 }
}

/// The whole numbers of 64 bits, which is what SQL calls a `BIGINT`.
pub fn int64_numbers() -> (numbers: ExecNumberType)
    ensures
        numbers@ == (NumberType::Integer { smallest: i64::MIN as int, largest: i64::MAX as int }),
{
    ExecNumberType::Integer { smallest: i64::MIN as i128, largest: i64::MAX as i128 }
}

/// Whether a comparison of `compare_type` holds for two values of which the first is less than
/// the second, or equal to it, or neither.
pub fn check_comparison(compare_type: CompareType, is_less: bool, is_equal: bool) -> (is_true: bool)
    ensures
        is_true == is_comparison_true(compare_type, is_less, is_equal),
{
    match compare_type {
        CompareType::Equal => is_equal,
        CompareType::NotEqual => !is_equal,
        CompareType::Less => is_less,
        CompareType::Greater => !is_less && !is_equal,
        CompareType::LessEqual => is_less || is_equal,
        CompareType::GreaterEqual => !is_less,
    }
}

/// Where a float is in the order that SQL has all floats in.
fn find_place(value: f64) -> (place: i128)
    ensures
        place == find_place_of_float(value),
{
    let bits = value.to_bits();
    if bits >= 0x8000_0000_0000_0000 {
        -1 - ((bits - 0x8000_0000_0000_0000) as i128)
    } else {
        bits as i128
    }
}

/// Whether `left` sorts before `right` byte by byte, and whether both are the same.
pub fn compare_bytes(left: &[u8], right: &[u8]) -> (order: (bool, bool))
    ensures
        order.0 == are_bytes_before(left@, right@),
        order.1 == (left@ == right@),
{
    let mut same: usize = 0;
    assert(left@.skip(0) =~= left@ && right@.skip(0) =~= right@);
    while same < left.len() && same < right.len() && left[same] == right[same]
        invariant
            same <= left.len(),
            same <= right.len(),
            forall|i: int| 0 <= i < same ==> left@[i] == right@[i],
            are_bytes_before(left@, right@) == are_bytes_before(
                left@.skip(same as int),
                right@.skip(same as int),
            ),
        decreases left.len() - same,
    {
        proof {
            let (left_rest, right_rest) = (left@.skip(same as int), right@.skip(same as int));
            assert(left_rest[0] == right_rest[0]);
            assert(left_rest.drop_first() =~= left@.skip(same + 1));
            assert(right_rest.drop_first() =~= right@.skip(same + 1));
        }
        same += 1;
    }
    let ghost (left_rest, right_rest) = (left@.skip(same as int), right@.skip(same as int));
    if same == left.len() || same == right.len() {
        assert(left_rest.len() == 0 || right_rest.len() == 0);
        if left.len() == right.len() {
            assert(left@ =~= right@);
        }
        (left.len() < right.len(), left.len() == right.len())
    } else {
        assert(left_rest[0] == left@[same as int] && right_rest[0] == right@[same as int]);
        (left[same] < right[same], false)
    }
}

/// `left compare_type right`, which is NULL if one side is.
pub fn compare_values(left: ExecValue, compare_type: CompareType, right: ExecValue) -> (result:
    Result<ExecValue<'static>, UnaryError>)
    ensures
        result matches Ok(value) ==> value@ == compare(left@, compare_type, right@),
{
    if left.is_null() || right.is_null() {
        return Ok(ExecValue::Null);
    }
    match (left, right) {
        (ExecValue::Integer(left), ExecValue::Integer(right)) => Ok(
            ExecValue::Boolean(check_comparison(compare_type, left < right, left == right)),
        ),
        (ExecValue::Boolean(left), ExecValue::Boolean(right)) => Ok(
            ExecValue::Boolean(check_comparison(compare_type, !left && right, left == right)),
        ),
        (ExecValue::Date(left), ExecValue::Date(right)) => Ok(
            ExecValue::Boolean(check_comparison(compare_type, left < right, left == right)),
        ),
        (
            ExecValue::Decimal { digits: left, scale },
            ExecValue::Decimal { digits: right, scale: right_scale },
        ) => {
            if scale == right_scale {
                Ok(ExecValue::Boolean(check_comparison(compare_type, left < right, left == right)))
            } else {
                Err(create_error("the kit does not compare decimals of different scales"))
            }
        },
        (ExecValue::Float(left), ExecValue::Float(right)) => {
            let (left, right) = (find_place(left), find_place(right));
            Ok(ExecValue::Boolean(check_comparison(compare_type, left < right, left == right)))
        },
        (ExecValue::Text(left), ExecValue::Text(right)) => {
            let (is_before, is_same) = compare_bytes(left, right);
            Ok(ExecValue::Boolean(check_comparison(compare_type, is_before, is_same)))
        },
        _ => Err(create_error("the kit does not compare values of these types")),
    }
}

/// `NOT value`
pub fn negate_condition(value: ExecValue) -> (result: Result<ExecValue<'static>, UnaryError>)
    ensures
        result matches Ok(negated) ==> negated@ == not(value@),
{
    match value {
        ExecValue::Null => Ok(ExecValue::Null),
        ExecValue::Boolean(value) => Ok(ExecValue::Boolean(!value)),
        _ => Err(create_error("a condition is not a boolean")),
    }
}

/// Numbers up to this one can be added and multiplied in 128 bits.
const SMALL_ENOUGH: i128 = 0x4000_0000_0000_0000;

/// The exact result of a calculation with whole numbers, where `None` stands for NULL. Fails for
/// numbers of more than 62 bits, and for the remainder of a division by a negative number.
fn calculate_integers(left: i128, operator: &ArithmeticOperator, right: i128) -> (result: Result<
    Option<i128>,
    UnaryError,
>)
    ensures
        result matches Ok(exact) ==> {
            &&& -2 * SMALL_ENOUGH * SMALL_ENOUGH <= exact.unwrap_or(0) <= 2 * SMALL_ENOUGH
                * SMALL_ENOUGH
            &&& calculate_exactly(left as int, *operator, right as int) == match exact {
                Some(exact) => Some(exact as int),
                None => None,
            }
        },
{
    if left < -SMALL_ENOUGH || left > SMALL_ENOUGH || right < -SMALL_ENOUGH || right
        > SMALL_ENOUGH {
        return Err(create_error("a number is too large for the kit to calculate with"));
    }
    assert(SMALL_ENOUGH * SMALL_ENOUGH == 0x1000_0000_0000_0000_0000_0000_0000_0000) by (compute);
    match operator {
        ArithmeticOperator::Add => Ok(Some(left + right)),
        ArithmeticOperator::Subtract => Ok(Some(left - right)),
        ArithmeticOperator::Multiply => {
            assert(-(SMALL_ENOUGH * SMALL_ENOUGH) <= left * right <= SMALL_ENOUGH * SMALL_ENOUGH)
                by (nonlinear_arith)
                requires
                    -SMALL_ENOUGH <= left <= SMALL_ENOUGH,
                    -SMALL_ENOUGH <= right <= SMALL_ENOUGH,
            ;
            Ok(Some(left * right))
        },
        ArithmeticOperator::Remainder => {
            if right == 0 {
                Ok(None)
            } else if right < 0 {
                Err(create_error("the kit does not divide by a negative number"))
            } else if left < 0 {
                Ok(Some(-((-left) % right)))
            } else {
                Ok(Some(left % right))
            }
        },
        ArithmeticOperator::Divide => Err(create_error("whole numbers are not divided")),
    }
}

/// `value` as one of the whole numbers from `smallest` to `largest`: counting on from the
/// largest starts over at the smallest, and the other way around.
fn wrap_integer(value: i128, smallest: i128, largest: i128) -> (result: Result<i128, UnaryError>)
    requires
        -2 * SMALL_ENOUGH * SMALL_ENOUGH <= value <= 2 * SMALL_ENOUGH * SMALL_ENOUGH,
    ensures
        result matches Ok(wrapped) ==> wrapped == wrap_around(
            value as int,
            smallest as int,
            largest as int,
        ),
{
    assert(SMALL_ENOUGH * SMALL_ENOUGH == 0x1000_0000_0000_0000_0000_0000_0000_0000) by (compute);
    if smallest > largest || smallest < -SMALL_ENOUGH * 2 || largest > SMALL_ENOUGH * 2 {
        return Err(create_error("the kit does not calculate with whole numbers of this type"));
    }
    let width = largest - smallest + 1;
    let offset = value - smallest;
    if offset >= 0 {
        let rest = offset % width;
        Ok(smallest + rest)
    } else {
        let below = -offset;
        let (whole, rest) = (below / width, below % width);
        proof {
            lemma_fundamental_div_mod(below as int, width as int);
            if rest == 0 {
                assert(offset as int == (-whole) * width + 0) by (nonlinear_arith)
                    requires
                        below as int == width * whole + rest,
                        rest == 0,
                        offset == -below,
                ;
                lemma_fundamental_div_mod_converse(offset as int, width as int, -whole as int, 0);
            } else {
                assert(offset as int == (-whole - 1) * width + (width - rest)) by (nonlinear_arith)
                    requires
                        below as int == width * whole + rest,
                        offset == -below,
                ;
                lemma_fundamental_div_mod_converse(
                    offset as int,
                    width as int,
                    -whole - 1,
                    width - rest,
                );
            }
        }
        if rest == 0 {
            Ok(smallest)
        } else {
            Ok(smallest + (width - rest))
        }
    }
}

/// Digits up to this number can be multiplied in 128 bits.
const FEW_DIGITS: i128 = 0x4000_0000_0000_0000;

/// Digits up to this number can be added in 128 bits.
const MANY_DIGITS: i128 = 0x2000_0000_0000_0000_0000_0000_0000_0000;

/// `digits` followed by `count` zeros. Fails for a negative count, and for more digits than
/// the kit multiplies.
fn add_zeros_to(digits: i128, count: i64) -> (result: Result<i128, UnaryError>)
    ensures
        result matches Ok(longer) ==> count >= 0 && longer == add_zeros(digits as int, count as int),
{
    if count == 0 {
        proof {
            lemma_pow0(10);
        }
        return Ok(digits);
    }
    if count < 0 || count > 18 || digits < -FEW_DIGITS || digits > FEW_DIGITS {
        return Err(create_error("a decimal has too many digits for the kit to change its scale"));
    }
    let power = find_power_of_ten(count as u32);
    assert(-(FEW_DIGITS * 0x7fff_ffff_ffff_ffff) <= digits * power <= FEW_DIGITS
        * 0x7fff_ffff_ffff_ffff) by (nonlinear_arith)
        requires
            -FEW_DIGITS <= digits <= FEW_DIGITS,
            0 < power <= 0x7fff_ffff_ffff_ffff,
    ;
    assert(FEW_DIGITS * 0x7fff_ffff_ffff_ffff < i128::MAX) by (compute);
    Ok(digits * power)
}

/// The remainder of a division of the digits of two decimals, where `None` stands for NULL. It
/// has the sign of `left`. Fails for a negative `right`.
fn calculate_remainder(left: i128, right: i128) -> (result: Result<Option<i128>, UnaryError>)
    ensures
        result matches Ok(exact) ==> calculate_exactly(
            left as int,
            ArithmeticOperator::Remainder,
            right as int,
        ) == match exact {
            Some(exact) => Some(exact as int),
            None => None,
        },
{
    if right == 0 {
        return Ok(None);
    }
    if right < 0 || left == i128::MIN {
        return Err(create_error("the kit does not divide by a negative number"));
    }
    if left >= 0 {
        let rest = left % right;
        assert(rest as int == (left as int) % (right as int));
        return Ok(Some(rest));
    }
    let rest = (-left) % right;
    assert(rest as int == (-(left as int)) % (right as int));
    Ok(Some(-rest))
}

/// The exact result of a calculation with the digits of decimals, where `None` stands for
/// NULL. Fails for more digits than the kit calculates with, and for the remainder of a
/// division by a negative number.
fn calculate_digits(left: i128, operator: &ArithmeticOperator, right: i128) -> (result: Result<
    Option<i128>,
    UnaryError,
>)
    ensures
        result matches Ok(exact) ==> calculate_exactly(left as int, *operator, right as int)
            == match exact {
            Some(exact) => Some(exact as int),
            None => None,
        },
{
    match operator {
        ArithmeticOperator::Add => {
            if left < -MANY_DIGITS || left > MANY_DIGITS || right < -MANY_DIGITS || right
                > MANY_DIGITS {
                return Err(create_error("a decimal has too many digits for the kit to add"));
            }
            assert(calculate_exactly(left as int, *operator, right as int) == Some(left + right));
            Ok(Some(left + right))
        },
        ArithmeticOperator::Subtract => {
            if left < -MANY_DIGITS || left > MANY_DIGITS || right < -MANY_DIGITS || right
                > MANY_DIGITS {
                return Err(create_error("a decimal has too many digits for the kit to subtract"));
            }
            assert(calculate_exactly(left as int, *operator, right as int) == Some(left - right));
            Ok(Some(left - right))
        },
        ArithmeticOperator::Multiply => {
            if left < -FEW_DIGITS || left > FEW_DIGITS || right < -FEW_DIGITS || right
                > FEW_DIGITS {
                return Err(create_error("a decimal has too many digits for the kit to multiply"));
            }
            assert(-(FEW_DIGITS * FEW_DIGITS) <= left * right <= FEW_DIGITS * FEW_DIGITS)
                by (nonlinear_arith)
                requires
                    -FEW_DIGITS <= left <= FEW_DIGITS,
                    -FEW_DIGITS <= right <= FEW_DIGITS,
            ;
            assert(FEW_DIGITS * FEW_DIGITS == 0x1000_0000_0000_0000_0000_0000_0000_0000)
                by (compute);
            assert(calculate_exactly(left as int, *operator, right as int) == Some(left * right));
            Ok(Some(left * right))
        },
        ArithmeticOperator::Remainder => calculate_remainder(left, right),
        ArithmeticOperator::Divide => Err(create_error("decimals are not divided")),
    }
}

/// A decimal with `digits`, if a type with `precision` digits has it.
fn create_decimal_value(digits: i128, precision: u8, scale: u8) -> (result: Result<
    ExecValue<'static>,
    UnaryError,
>)
    ensures
        result matches Ok(value) ==> {
            &&& -pow(10, precision as nat) < digits < pow(10, precision as nat)
            &&& value@ == (Value::Decimal { digits: digits as int, scale: scale as int })
        },
{
    if precision > 38 || scale > 38 {
        return Err(create_error("the kit does not have decimals of this type"));
    }
    let limit = find_power_of_ten(precision as u32);
    if -limit < digits && digits < limit {
        Ok(ExecValue::Decimal { digits, scale: scale as i8 })
    } else {
        Err(create_error("a number has more digits than the decimal it is cast to"))
    }
}

/// `left operator right` with a result of type `result_type`, which is NULL if one side is.
pub fn calculate_values(
    left: ExecValue,
    operator: &ArithmeticOperator,
    right: ExecValue,
    result_type: ExecNumberType,
) -> (result: Result<ExecValue<'static>, UnaryError>)
    ensures
        result matches Ok(value) ==> value@ == calculate(left@, *operator, right@, result_type@),
{
    if left.is_null() || right.is_null() {
        return Ok(ExecValue::Null);
    }
    match (left, right, result_type) {
        (
            ExecValue::Integer(left),
            ExecValue::Integer(right),
            ExecNumberType::Integer { smallest, largest },
        ) => {
            match calculate_integers(left, operator, right)? {
                Some(exact) => Ok(ExecValue::Integer(wrap_integer(exact, smallest, largest)?)),
                None => Ok(ExecValue::Null),
            }
        },
        (ExecValue::Integer(left), ExecValue::Integer(right), ExecNumberType::HugeInteger) => {
            match calculate_integers(left, operator, right)? {
                Some(exact) => Ok(ExecValue::Integer(exact)),
                None => Ok(ExecValue::Null),
            }
        },
        (
            ExecValue::Decimal { digits: left, scale: left_scale },
            ExecValue::Decimal { digits: right, scale: right_scale },
            ExecNumberType::Decimal { precision: _, scale },
        ) => {
            if scale > 38 {
                return Err(create_error("the kit does not have decimals of this type"));
            }
            let (left, right) = match operator {
                ArithmeticOperator::Multiply => (left, right),
                _ => (
                    add_zeros_to(left, scale as i64 - left_scale as i64)?,
                    add_zeros_to(right, scale as i64 - right_scale as i64)?,
                ),
            };
            match calculate_digits(left, operator, right)? {
                Some(digits) => Ok(ExecValue::Decimal { digits, scale: scale as i8 }),
                None => Ok(ExecValue::Null),
            }
        },
        (ExecValue::Float(left), ExecValue::Float(right), ExecNumberType::Double) => Ok(
            ExecValue::Float(
                match operator {
                    ArithmeticOperator::Add => add_floats(left, right),
                    ArithmeticOperator::Subtract => subtract_floats(left, right),
                    ArithmeticOperator::Multiply => multiply_floats(left, right),
                    ArithmeticOperator::Divide => divide_floats(left, right),
                    ArithmeticOperator::Remainder => find_float_remainder(left, right),
                },
            ),
        ),
        _ => Err(create_error("the kit does not calculate with values of these types")),
    }
}

/// `CAST(value AS target)`
pub fn cast_value(value: ExecValue, target: ExecNumberType) -> (result: Result<
    ExecValue<'static>,
    UnaryError,
>)
    ensures
        result matches Ok(converted) ==> converted@ == cast(value@, target@),
{
    match (value, target) {
        (ExecValue::Null, _) => Ok(ExecValue::Null),
        (ExecValue::Integer(value), ExecNumberType::Integer { smallest, largest }) => {
            if smallest <= value && value <= largest {
                Ok(ExecValue::Integer(value))
            } else {
                Err(create_error("a number is too large for the type it is cast to"))
            }
        },
        (ExecValue::Integer(value), ExecNumberType::HugeInteger) => Ok(ExecValue::Integer(value)),
        (ExecValue::Integer(value), ExecNumberType::Double) => Ok(
            ExecValue::Float(round_to_float(value)),
        ),
        (ExecValue::Decimal { digits, scale }, ExecNumberType::Double) => {
            if 0 <= scale && scale <= 38 {
                Ok(ExecValue::Float(convert_decimal(digits, scale as u32)))
            } else {
                Err(create_error("a decimal has a scale that the kit cannot cast"))
            }
        },
        (ExecValue::Float(value), ExecNumberType::Double) => Ok(ExecValue::Float(value)),
        (ExecValue::Integer(value), ExecNumberType::Decimal { precision, scale }) => {
            let digits = add_zeros_to(value, scale as i64)?;
            create_decimal_value(digits, precision, scale)
        },
        (
            ExecValue::Decimal { digits, scale: old_scale },
            ExecNumberType::Decimal { precision, scale },
        ) => {
            if old_scale as i64 <= scale as i64 {
                let digits = add_zeros_to(digits, scale as i64 - old_scale as i64)?;
                create_decimal_value(digits, precision, scale)
            } else if old_scale as i64 - scale as i64 <= 38 && digits > i128::MIN {
                let dropped = find_power_of_ten((old_scale as i64 - scale as i64) as u32);
                create_decimal_value(divide_and_round(digits, dropped), precision, scale)
            } else {
                Err(create_error("the kit does not cast a decimal of this scale"))
            }
        },
        (ExecValue::Decimal { digits, scale }, ExecNumberType::Integer { smallest, largest }) => {
            if scale < 0 || scale > 38 || digits == i128::MIN {
                return Err(create_error("the kit does not cast a decimal of this scale"));
            }
            let divisor = find_power_of_ten(scale as u32);
            let whole = if digits < 0 {
                -((-digits) / divisor)
            } else {
                digits / divisor
            };
            assert(whole == divide_towards_zero(digits as int, divisor as int));
            if smallest <= whole && whole <= largest {
                Ok(ExecValue::Integer(whole))
            } else {
                Err(create_error("a number is too large for the type it is cast to"))
            }
        },
        (ExecValue::Decimal { digits, scale }, ExecNumberType::HugeInteger) => {
            if scale < 0 || scale > 38 || digits == i128::MIN {
                return Err(create_error("the kit does not cast a decimal of this scale"));
            }
            Ok(ExecValue::Integer(divide_and_round(digits, find_power_of_ten(scale as u32))))
        },
        (ExecValue::Float(value), ExecNumberType::Decimal { precision, scale }) => {
            if precision > 38 || scale > 38 {
                return Err(create_error("the kit does not have decimals of this type"));
            }
            match convert_to_decimal(value, precision as u32, scale as u32) {
                Some(digits) => Ok(ExecValue::Decimal { digits, scale: scale as i8 }),
                None => Err(create_error("a float has more digits than the decimal it is cast to")),
            }
        },
        _ => Err(create_error("the kit does not cast a value of this type to that type")),
    }
}

/// `ROUND(value, places)` with a result of type `result_type`.
pub fn round_value(value: ExecValue, places: i32, result_type: ExecNumberType) -> (result: Result<
    ExecValue<'static>,
    UnaryError,
>)
    ensures
        result matches Ok(rounded) ==> rounded@ == round_number(
            value@,
            places as int,
            result_type@,
        ),
{
    match (value, result_type) {
        (ExecValue::Null, _) => Ok(ExecValue::Null),
        (ExecValue::Float(value), ExecNumberType::Double) => {
            if -38 <= places && places <= 38 {
                Ok(ExecValue::Float(round_float_to_places(value, places)))
            } else {
                Err(create_error("the kit does not round to this many places"))
            }
        },
        _ => Err(create_error("the kit does not round a value of this type")),
    }
}

} // verus!
