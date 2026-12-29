//! Functions for the loop of an operator that casts or rounds numbers. Each is proved to give what
//! `sql::number` says.

use crate::sql::float::{
    BITS_OF_HALF, convert_to_i128, divide_floats, multiply_and_add_floats, multiply_floats,
    negate_float, round_float, round_float_down, round_float_up, round_to_float, subtract_floats,
    truncate_float,
};
use crate::sql::float_order::is_larger_number;
#[cfg(verus_only)]
use crate::sql::number::{
    decimal_as_float, divide_to_nearest, find_decimal_digits, round_product, round_to_places,
};
#[cfg(verus_only)]
use vstd::arithmetic::power::{lemma_pow_increases, lemma_pow_positive, pow};
#[cfg(verus_only)]
use vstd::float::FloatBitsProperties;
use vstd::prelude::*;

verus! {

/// Ten to the power of `exponent`.
pub fn find_power_of_ten(exponent: u32) -> (power: i128)
    requires
        exponent <= 38,
    ensures
        power == pow(10, exponent as nat),
        power > 0,
        exponent <= 18 ==> power <= i64::MAX,
{
    proof {
        powers_of_ten_fit(exponent as nat);
        powers_of_ten();
    }
    // The compiler makes this a table.
    match exponent {
        0 => 1,
        1 => 10,
        2 => 100,
        3 => 1000,
        4 => 10000,
        5 => 100000,
        6 => 1000000,
        7 => 10000000,
        8 => 100000000,
        9 => 1000000000,
        10 => 10000000000,
        11 => 100000000000,
        12 => 1000000000000,
        13 => 10000000000000,
        14 => 100000000000000,
        15 => 1000000000000000,
        16 => 10000000000000000,
        17 => 100000000000000000,
        18 => 1000000000000000000,
        19 => 10000000000000000000,
        20 => 100000000000000000000,
        21 => 1000000000000000000000,
        22 => 10000000000000000000000,
        23 => 100000000000000000000000,
        24 => 1000000000000000000000000,
        25 => 10000000000000000000000000,
        26 => 100000000000000000000000000,
        27 => 1000000000000000000000000000,
        28 => 10000000000000000000000000000,
        29 => 100000000000000000000000000000,
        30 => 1000000000000000000000000000000,
        31 => 10000000000000000000000000000000,
        32 => 100000000000000000000000000000000,
        33 => 1000000000000000000000000000000000,
        34 => 10000000000000000000000000000000000,
        35 => 100000000000000000000000000000000000,
        36 => 1000000000000000000000000000000000000,
        37 => 10000000000000000000000000000000000000,
        _ => 100000000000000000000000000000000000000,
    }
}

proof fn powers_of_ten()
    ensures
        pow(10, 0) == 1,
        pow(10, 1) == 10,
        pow(10, 2) == 100,
        pow(10, 3) == 1000,
        pow(10, 4) == 10000,
        pow(10, 5) == 100000,
        pow(10, 6) == 1000000,
        pow(10, 7) == 10000000,
        pow(10, 8) == 100000000,
        pow(10, 9) == 1000000000,
        pow(10, 10) == 10000000000,
        pow(10, 11) == 100000000000,
        pow(10, 12) == 1000000000000,
        pow(10, 13) == 10000000000000,
        pow(10, 14) == 100000000000000,
        pow(10, 15) == 1000000000000000,
        pow(10, 16) == 10000000000000000,
        pow(10, 17) == 100000000000000000,
        pow(10, 18) == 1000000000000000000,
        pow(10, 19) == 10000000000000000000,
        pow(10, 20) == 100000000000000000000,
        pow(10, 21) == 1000000000000000000000,
        pow(10, 22) == 10000000000000000000000,
        pow(10, 23) == 100000000000000000000000,
        pow(10, 24) == 1000000000000000000000000,
        pow(10, 25) == 10000000000000000000000000,
        pow(10, 26) == 100000000000000000000000000,
        pow(10, 27) == 1000000000000000000000000000,
        pow(10, 28) == 10000000000000000000000000000,
        pow(10, 29) == 100000000000000000000000000000,
        pow(10, 30) == 1000000000000000000000000000000,
        pow(10, 31) == 10000000000000000000000000000000,
        pow(10, 32) == 100000000000000000000000000000000,
        pow(10, 33) == 1000000000000000000000000000000000,
        pow(10, 34) == 10000000000000000000000000000000000,
        pow(10, 35) == 100000000000000000000000000000000000,
        pow(10, 36) == 1000000000000000000000000000000000000,
        pow(10, 37) == 10000000000000000000000000000000000000,
        pow(10, 38) == 100000000000000000000000000000000000000,
{
    reveal_with_fuel(pow, 2);
}

proof fn powers_of_ten_fit(exponent: nat)
    requires
        exponent <= 38,
    ensures
        0 < pow(10, exponent) <= i128::MAX,
        exponent <= 18 ==> pow(10, exponent) <= i64::MAX,
{
    lemma_pow_positive(10, exponent);
    lemma_pow_increases(10, exponent, 38);
    assert(pow(10, 38) <= i128::MAX) by (compute);
    if exponent <= 18 {
        lemma_pow_increases(10, exponent, 18);
        assert(pow(10, 18) <= i64::MAX) by (compute);
    }
}

/// `value` divided by `divisor` and rounded, away from zero if it is halfway between two integers.
pub fn divide_and_round(value: i128, divisor: i128) -> (quotient: i128)
    requires
        value > i128::MIN,
        divisor > 0,
    ensures
        quotient == divide_to_nearest(value as int, divisor as int),
{
    let magnitude = if value < 0 {
        -value
    } else {
        value
    };
    let whole = magnitude / divisor;
    let lost = magnitude % divisor;
    proof {
        let (magnitude, divisor) = (magnitude as int, divisor as int);
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod(magnitude, divisor);
        let (whole, lost) = (magnitude / divisor, magnitude % divisor);
        assert(-whole * divisor == -(whole * divisor)) by (nonlinear_arith);
        assert(whole * divisor == divisor * whole) by (nonlinear_arith);
        assert(whole <= magnitude) by (nonlinear_arith)
            requires
                magnitude == divisor * whole + lost,
                lost >= 0,
                divisor > 0,
                magnitude >= 0,
                whole >= 0,
        ;
        assert(2 * lost >= divisor ==> whole < magnitude || magnitude < 2) by (nonlinear_arith)
            requires
                magnitude == divisor * whole + lost,
                0 <= lost < divisor,
                whole >= 0,
        ;
    }
    let rounded = if lost >= divisor - lost {
        whole + 1
    } else {
        whole
    };
    if value < 0 {
        -rounded
    } else {
        rounded
    }
}

/// The number that `digits` are with `scale` of them after the point.
pub fn convert_decimal(digits: i128, scale: u32) -> (float: f64)
    requires
        scale <= 38,
    ensures
        float == decimal_as_float(digits as int, scale as int),
{
    divide_floats(round_to_float(digits), round_to_float(find_power_of_ten(scale)))
}

/// The digits of the decimal that is closest to `value`, with `scale` of them after the point.
/// `None` if it has more than `precision` digits.
pub fn convert_to_decimal(value: f64, precision: u32, scale: u32) -> (digits: Option<i128>)
    requires
        precision <= 38,
        scale <= 38,
    ensures
        digits is Some == find_decimal_digits(value, precision as nat, scale as int) is Some,
        digits matches Some(digits) ==> find_decimal_digits(value, precision as nat, scale as int)
            == Some(digits as int),
{
    let limit = find_power_of_ten(precision);
    let rounded = round_float(multiply_floats(round_to_float(find_power_of_ten(scale)), value));
    match convert_to_i128(rounded) {
        Some(digits) if -limit < digits && digits < limit => Some(digits),
        _ => None,
    }
}

pub fn is_finite(value: f64) -> (is_finite: bool)
    ensures
        is_finite == value.is_finite_spec(),
{
    remove_sign(value) < 0x7ff0_0000_0000_0000
}

/// The bits of the number without its sign.
pub fn remove_sign(value: f64) -> (bits: u64)
    ensures
        bits == value.to_bits_abs_spec(),
{
    let bits = value.to_bits();
    if bits >= 0x8000_0000_0000_0000 {
        bits - 0x8000_0000_0000_0000
    } else {
        bits
    }
}

/// `value * scale`, rounded to a whole number.
pub fn multiply_and_round(value: f64, scale: f64) -> (rounded: f64)
    ensures
        rounded == round_product(value, scale),
{
    let product = multiply_floats(value, scale);
    if remove_sign(subtract_floats(product, truncate_float(product))) != BITS_OF_HALF {
        return round_float(product);
    }
    let lost = multiply_and_add_floats(value, scale, negate_float(product));
    if is_larger_number(0.0, lost) {
        round_float_down(product)
    } else if is_larger_number(lost, 0.0) {
        round_float_up(product)
    } else {
        round_float(product)
    }
}

/// `value` with `places` digits after the point. With `-2` it is rounded to hundreds.
pub fn round_float_to_places(value: f64, places: i32) -> (rounded: f64)
    requires
        -38 <= places <= 38,
    ensures
        rounded == round_to_places(value, places as int),
{
    if places == 0 {
        return round_float(value);
    }
    let rounded = if places > 0 {
        let scale = round_to_float(find_power_of_ten(places as u32));
        divide_floats(multiply_and_round(value, scale), scale)
    } else {
        let scale = round_to_float(find_power_of_ten((-places) as u32));
        multiply_floats(round_float(divide_floats(value, scale)), scale)
    };
    if is_finite(rounded) {
        rounded
    } else {
        value
    }
}

} // verus!
