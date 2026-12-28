//! Calculating with floats: those of 64 bits, which are `DOUBLE` in SQL, and those of 32 bits, which
//! are `REAL`.
//!
//! Verus does not know what the result of such a calculation is, only that it is the same each
//! time. So these name the result, and to get it, an operator has to do the same calculation.
//! That is all it takes to do what a plan does. Nothing can be proved about doing it in another
//! way, like adding three floats in another order.
//!
//! There is one exception: if two inputs of a calculation are NaN and have different bits, the
//! result can have the bits of either, and which one depends on how the compiler arranged the
//! calculation. The proofs assume that it is always the same one. A query can only tell the
//! difference by sorting or grouping by such a result, because only there the bits of a NaN matter.

#[cfg(verus_only)]
use vstd::arithmetic::power::pow;
#[cfg(verus_only)]
use vstd::float::FloatBitsProperties;
use vstd::prelude::*;

/// Names the result of a calculation for floats of both widths, and has the function that
/// calculates it.
macro_rules! define_calculations {
    ($(
        $(#[$description:meta])*
        ($($input:ident),+): $double:ident by $calculate_double:ident,
            $single:ident by $calculate_single:ident = $calculation:expr;
    )+) => {
        $(
        define_calculations! {
            @one $(#[$description])* f64 ($($input),+): $double by $calculate_double = $calculation
        }
        define_calculations! {
            @one $(#[$description])* f32 ($($input),+): $single by $calculate_single = $calculation
        }
        )+
    };
    (
        @one $(#[$description:meta])* $float:ident ($($input:ident),+):
            $result:ident by $calculate:ident = $calculation:expr
    ) => {
        verus! {

        $(#[$description])*
        pub uninterp spec fn $result($($input: $float),+) -> $float;

        $(#[$description])*
        #[verifier::external_body]
        #[verifier::when_used_as_spec($result)]
        #[inline(always)]
        pub fn $calculate($($input: $float),+) -> (result: $float)
            ensures
                result == $result($($input),+),
        {
            trusted_body!($calculation)
        }

        } // verus!
    };
}

define_calculations! {
    /// `left + right`, rounded to a float.
    (left, right): float_sum by add_floats, single_sum by add_singles = left + right;
    /// `left - right`, rounded to a float.
    (left, right): float_difference by subtract_floats,
        single_difference by subtract_singles = left - right;
    /// `left * right`, rounded to a float.
    (left, right): float_product by multiply_floats,
        single_product by multiply_singles = left * right;
    /// `left / right`, rounded to a float. Dividing by zero gives an infinity or NaN.
    (left, right): float_quotient by divide_floats,
        single_quotient by divide_singles = left / right;
    /// What is left after dividing, with the sign of `left`. It is NaN if `right` is zero.
    (left, right): float_remainder by find_float_remainder,
        single_remainder by find_single_remainder = left % right;
    /// `left * right + added`, rounded to a float only once.
    (left, right, added): float_product_sum by multiply_and_add_floats,
        single_product_sum by multiply_and_add_singles = left.mul_add(right, added);
    /// The square root, rounded to a float. It is NaN for a number below zero.
    (value): float_square_root by find_float_square_root,
        single_square_root by find_single_square_root = value.sqrt();
    /// The number with the other sign.
    (value): float_negated by negate_float, single_negated by negate_single = -value;
    /// The largest whole number that is not above `value`.
    (value): float_floor by round_float_down, single_floor by round_single_down = value.floor();
    /// The smallest whole number that is not below `value`.
    (value): float_ceiling by round_float_up, single_ceiling by round_single_up = value.ceil();
    /// The number without the digits after its point.
    (value): float_truncated by truncate_float, single_truncated by truncate_single = value.trunc();
    /// The nearest whole number, and the even one if `value` is halfway between two.
    (value): float_nearest_even by round_float_to_even,
        single_nearest_even by round_single_to_even = value.round_ties_even();
}

verus! {

/// The nearest whole number, and the one farther from zero if `value` is halfway between two.
pub open spec fn float_rounded(value: f64) -> f64 {
    let whole = float_truncated(value);
    let lost = float_difference(value, whole);
    // An infinity has no digits after the point, and what is lost of it is NaN.
    if lost.is_nan_spec() || lost.to_bits_abs_spec() < BITS_OF_HALF {
        whole
    } else if value.is_sign_negative_spec() {
        float_difference(whole, 1.0f64)
    } else {
        float_sum(whole, 1.0f64)
    }
}

/// The same for a float of 32 bits.
pub open spec fn single_rounded(value: f32) -> f32 {
    let whole = single_truncated(value);
    let lost = single_difference(value, whole);
    if lost.is_nan_spec() || lost.to_bits_abs_spec() < SINGLE_BITS_OF_HALF {
        whole
    } else if value.is_sign_negative_spec() {
        single_difference(whole, 1.0f32)
    } else {
        single_sum(whole, 1.0f32)
    }
}

/// The bits of `0.5`. Without their sign, floats are in the order of their bits.
pub const BITS_OF_HALF: u64 = 0x3fe0_0000_0000_0000;

pub const SINGLE_BITS_OF_HALF: u32 = 0x3f00_0000;

#[verifier::external_body]
#[verifier::when_used_as_spec(float_rounded)]
#[inline(always)]
pub fn round_float(value: f64) -> (rounded: f64)
    ensures
        rounded == float_rounded(value),
{
    trusted_body!(value.round())
}

#[verifier::external_body]
#[verifier::when_used_as_spec(single_rounded)]
#[inline(always)]
pub fn round_single(value: f32) -> (rounded: f32)
    ensures
        rounded == single_rounded(value),
{
    trusted_body!(value.round())
}

/// The integer that is left of a number without the digits after its point. Says nothing about an
/// infinity or NaN.
#[verifier::opaque]
pub open spec fn whole_part(value: f64) -> int {
    let bits = value.to_bits_abs_spec() as int;
    let (exponent, fraction) = (bits / 0x10_0000_0000_0000, bits % 0x10_0000_0000_0000);
    // The number is `significand` times two to the power of `shift`.
    let (significand, shift) = if exponent == 0 {
        (fraction, -1074)
    } else {
        (0x10_0000_0000_0000 + fraction, exponent - 1075)
    };
    let magnitude = if shift >= 0 {
        significand * pow(2, shift as nat)
    } else {
        significand / pow(2, (-shift) as nat)
    };
    if value.is_sign_negative_spec() {
        -magnitude
    } else {
        magnitude
    }
}

/// The whole part of a number that is from `smallest` to `largest` without the digits after its
/// point.
pub open spec fn whole_part_within(value: f64, smallest: int, largest: int) -> Option<int> {
    if value.is_finite_spec() && smallest <= whole_part(value) <= largest {
        Some(whole_part(value))
    } else {
        None
    }
}

/// The float that is closest to `value`.
pub uninterp spec fn nearest_float(value: int) -> f64;

/// The float of 32 bits that is closest to `value`.
pub uninterp spec fn nearest_single(value: int) -> f32;

/// The float whose 64 bits are `bits`.
pub uninterp spec fn float_of_bits(bits: u64) -> f64;

/// The float whose 32 bits are `bits`.
pub uninterp spec fn single_of_bits(bits: u32) -> f32;

/// The float of 64 bits that is the same number as `value`.
pub uninterp spec fn widen(value: f32) -> f64;

/// The float of 32 bits that is closest to `value`. It is an infinity if the number is too large.
pub uninterp spec fn narrow(value: f64) -> f32;

pub open spec fn bits_of_float(value: f64) -> u64 {
    value.to_bits_spec()
}

#[verifier::when_used_as_spec(bits_of_float)]
pub assume_specification[ f64::to_bits ](value: f64) -> (bits: u64)
    ensures
        bits == value.to_bits_spec(),
;

#[verifier::when_used_as_spec(float_of_bits)]
pub assume_specification[ f64::from_bits ](bits: u64) -> (float: f64)
    ensures
        float == float_of_bits(bits),
        float.to_bits_spec() == bits,
;

pub open spec fn bits_of_single(value: f32) -> u32 {
    value.to_bits_spec()
}

#[verifier::when_used_as_spec(bits_of_single)]
pub assume_specification[ f32::to_bits ](value: f32) -> (bits: u32)
    ensures
        bits == value.to_bits_spec(),
;

#[verifier::when_used_as_spec(single_of_bits)]
pub assume_specification[ f32::from_bits ](bits: u32) -> (float: f32)
    ensures
        float == single_of_bits(bits),
        float.to_bits_spec() == bits,
;

#[verifier::external_body]
#[verifier::when_used_as_spec(widen)]
#[inline(always)]
pub fn widen_float(value: f32) -> (float: f64)
    ensures
        float == widen(value),
{
    trusted_body!(f64::from(value))
}

#[verifier::external_body]
#[verifier::when_used_as_spec(narrow)]
#[inline(always)]
pub fn narrow_float(value: f64) -> (float: f32)
    ensures
        float == narrow(value),
{
    trusted_body!(value as f32)
}

#[verifier::external_body]
#[inline(always)]
pub fn round_to_float(value: i128) -> (float: f64)
    ensures
        float == nearest_float(value as int),
{
    trusted_body!(value as f64)
}

#[verifier::external_body]
#[inline(always)]
pub fn round_to_single(value: i128) -> (float: f32)
    ensures
        float == nearest_single(value as int),
{
    trusted_body!(value as f32)
}

} // verus!
/// Has the functions that find the whole part of a float, if it is an integer of a type.
macro_rules! define_conversions {
    ($($integer:ident: $result:ident by $convert:ident;)+) => {
        $(verus! {

        /// The whole part of a number, if the integer type has it.
        pub open spec fn $result(value: f64) -> Option<$integer> {
            match whole_part_within(value, $integer::MIN as int, $integer::MAX as int) {
                Some(whole) => Some(whole as $integer),
                None => None,
            }
        }

        /// The whole part of a number, if the integer type has it.
        #[verifier::external_body]
        #[verifier::when_used_as_spec($result)]
        #[inline(always)]
        pub fn $convert(value: f64) -> (whole: Option<$integer>)
            ensures
                whole == $result(value),
        {
            trusted_body!({
                // The number after the largest integer is a float for each of the types.
                let end = $integer::MAX as f64 + 1.0;
                let whole = value.trunc();
                (whole >= $integer::MIN as f64 && whole < end).then_some(value as $integer)
            })
        }

        } // verus!
        )+
    };
}

define_conversions! {
    i32: float_as_i32 by convert_to_i32;
    u32: float_as_u32 by convert_to_u32;
    i64: float_as_i64 by convert_to_i64;
    u64: float_as_u64 by convert_to_u64;
    i128: float_as_i128 by convert_to_i128;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::simd::instructions::registers::{ROUNDS, Random, SameBits};

    /// Floats of all sizes, of which many are halfway between two whole numbers or next to that.
    fn create_float(random: &mut Random) -> f64 {
        let [float, integer]: [f64; 2] = random.create_register();
        let near_half = (integer.to_bits() as i64 >> 20) as f64 + 0.5;
        match integer.to_bits() % 5 {
            0 => near_half,
            1 => near_half.next_up(),
            2 => near_half.next_down(),
            3 => (integer.to_bits() >> 13) as f64 / 1000.0,
            _ => float,
        }
    }

    #[test]
    fn rounding_away_from_zero_is_what_its_definition_says() {
        let mut random = Random::new();
        for _ in 0..ROUNDS {
            let value = create_float(&mut random);
            let single = narrow_float(value);

            let whole = truncate_float(value);
            let lost = subtract_floats(value, whole);
            let expected = if lost.is_nan() || lost.abs().to_bits() < BITS_OF_HALF {
                whole
            } else if value.is_sign_negative() {
                subtract_floats(whole, 1.0)
            } else {
                add_floats(whole, 1.0)
            };
            let whole = truncate_single(single);
            let lost = subtract_singles(single, whole);
            let expected_single = if lost.is_nan() || lost.abs().to_bits() < SINGLE_BITS_OF_HALF {
                whole
            } else if single.is_sign_negative() {
                subtract_singles(whole, 1.0)
            } else {
                add_singles(whole, 1.0)
            };

            assert!(round_float(value).has_same_bits(expected), "{value}");
            assert!(
                round_single(single).has_same_bits(expected_single),
                "{single}"
            );
        }
    }

    /// What `whole_part` says, if the integer has 128 bits.
    fn find_whole_part(value: f64) -> Option<i128> {
        let bits = i128::from(value.to_bits() & (u64::MAX >> 1));
        let (exponent, fraction) = (bits / 0x10_0000_0000_0000, bits % 0x10_0000_0000_0000);
        let (significand, shift) = match exponent {
            0 => (fraction, -1074),
            _ => (0x10_0000_0000_0000 + fraction, exponent - 1075),
        };
        let magnitude = match shift {
            0..=74 => significand * (1 << shift),
            75.. => return None,
            -126..0 => significand / (1 << -shift),
            _ => 0,
        };
        Some(if value.is_sign_negative() {
            -magnitude
        } else {
            magnitude
        })
    }

    #[test]
    fn a_float_becomes_its_whole_part_if_the_type_has_it() {
        let limits = [
            i32::MIN as f64,
            i32::MAX as f64,
            u32::MAX as f64,
            i64::MIN as f64,
            i64::MAX as f64,
            u64::MAX as f64,
            i128::MAX as f64,
            0.0,
            -1.0,
        ];
        let near_limits = limits.iter().flat_map(|&limit| {
            [
                limit - 1.0,
                limit - 0.5,
                limit.next_down(),
                limit,
                limit.next_up(),
                limit + 1.0,
            ]
        });
        let mut random = Random::new();
        let floats = (0..ROUNDS).map(|_| create_float(&mut random));
        for value in near_limits.chain(floats) {
            let whole = find_whole_part(value);

            assert_eq!(
                convert_to_i32(value),
                whole.and_then(|whole| whole.try_into().ok())
            );
            assert_eq!(
                convert_to_u32(value),
                whole.and_then(|whole| whole.try_into().ok())
            );
            assert_eq!(
                convert_to_i64(value),
                whole.and_then(|whole| whole.try_into().ok())
            );
            assert_eq!(
                convert_to_u64(value),
                whole.and_then(|whole| whole.try_into().ok())
            );
            if whole.is_some() {
                assert_eq!(convert_to_i128(value), whole);
            }
        }
        assert_eq!(convert_to_i128(f64::NAN), None);
        assert_eq!(convert_to_i128(f64::INFINITY), None);
    }
}
