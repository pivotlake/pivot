//! Calculating with floats.
//!
//! Verus does not know what the result of such a calculation is, only that it is the same each
//! time. So these name the result, and to get it, an operator has to do the same calculation.
//! That is all it takes to do what a plan does. Nothing can be proved about doing it in another
//! way, like adding three floats in another order.

#[cfg(verus_only)]
use vstd::float::FloatBitsProperties;
use vstd::prelude::*;

verus! {

/// `left + right`, rounded to a float.
pub uninterp spec fn float_sum(left: f64, right: f64) -> f64;

pub uninterp spec fn float_difference(left: f64, right: f64) -> f64;

pub uninterp spec fn float_product(left: f64, right: f64) -> f64;

/// `left / right`, rounded to a float. Dividing by zero gives an infinity or NaN.
pub uninterp spec fn float_quotient(left: f64, right: f64) -> f64;

/// The float that is closest to `value`.
pub uninterp spec fn nearest_float(value: int) -> f64;

/// The float whose 64 bits are `bits`.
pub uninterp spec fn float_of_bits(bits: u64) -> f64;

/// The float whose 32 bits are `bits`.
pub uninterp spec fn single_of_bits(bits: u32) -> f32;

/// The float of 64 bits that is the same number as `value`.
pub uninterp spec fn widen(value: f32) -> f64;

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
#[verifier::when_used_as_spec(float_sum)]
#[inline(always)]
pub fn add_floats(left: f64, right: f64) -> (sum: f64)
    ensures
        sum == float_sum(left, right),
{
    trusted_body!(left + right)
}

#[verifier::external_body]
#[verifier::when_used_as_spec(float_difference)]
#[inline(always)]
pub fn subtract_floats(left: f64, right: f64) -> (difference: f64)
    ensures
        difference == float_difference(left, right),
{
    trusted_body!(left - right)
}

#[verifier::external_body]
#[verifier::when_used_as_spec(float_product)]
#[inline(always)]
pub fn multiply_floats(left: f64, right: f64) -> (product: f64)
    ensures
        product == float_product(left, right),
{
    trusted_body!(left * right)
}

#[verifier::external_body]
#[verifier::when_used_as_spec(float_quotient)]
#[inline(always)]
pub fn divide_floats(left: f64, right: f64) -> (quotient: f64)
    ensures
        quotient == float_quotient(left, right),
{
    trusted_body!(left / right)
}

#[verifier::external_body]
pub fn round_to_float(value: i128) -> (float: f64)
    ensures
        float == nearest_float(value as int),
{
    trusted_body!(value as f64)
}

} // verus!
