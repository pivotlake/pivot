//! What SQL calculates from values: each function here returns what the definition of a plan
//! says for its values, or fails the query where the kit cannot calculate that.
//!
//! - Comparisons: whole numbers, booleans, dates, and decimals of one scale.
//! - Arithmetic: whole numbers (not too large to multiply in 128 bits) and floats of 64 bits.
//! - Casts: between whole numbers, and of whole numbers and decimals to floats of 64 bits.
//! - Rounding: floats of 64 bits.

use super::kit_value::ExecValue;
use dispatch::UnaryError;
use sql_semantics::calculations::{convert_decimal, round_float_to_places};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::expression::{CompareType, compare, is_comparison_true, not};
use sql_semantics::sql::float::{
    add_floats, divide_floats, find_float_remainder, multiply_floats, round_to_float,
    subtract_floats,
};
use sql_semantics::sql::number::{
    ArithmeticOperator, NumberType, calculate, calculate_exactly, cast, round_number, wrap_around,
};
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

fn check_comparison(compare_type: CompareType, is_less: bool, is_equal: bool) -> (is_true: bool)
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

/// `left compare_type right`, which is NULL if one side is.
pub fn compare_values(left: ExecValue, compare_type: CompareType, right: ExecValue) -> (result:
    Result<ExecValue, UnaryError>)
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
        _ => Err(create_error("the kit does not compare values of these types")),
    }
}

/// `NOT value`
pub fn negate_condition(value: ExecValue) -> (result: Result<ExecValue, UnaryError>)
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

/// `left operator right` with a result of type `result_type`, which is NULL if one side is.
pub fn calculate_values(
    left: ExecValue,
    operator: &ArithmeticOperator,
    right: ExecValue,
    result_type: ExecNumberType,
) -> (result: Result<ExecValue, UnaryError>)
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
    ExecValue,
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
        _ => Err(create_error("the kit does not cast a value of this type to that type")),
    }
}

/// `ROUND(value, places)` with a result of type `result_type`.
pub fn round_value(value: ExecValue, places: i32, result_type: ExecNumberType) -> (result: Result<
    ExecValue,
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
