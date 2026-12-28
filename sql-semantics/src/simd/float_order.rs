//! How a processor compares floats, as numbers: `-0.0` is the same as `0.0`, and nothing is the
//! same as NaN, or larger or smaller. SQL has every float in one order, where all of these have
//! their own place. An operator that compares floats with these has to prove that it makes no
//! difference, or compare their bits as integers.

#[cfg(verus_only)]
use vstd::float::FloatBitsProperties;
use vstd::prelude::*;

verus! {

/// Where a float that is not NaN is among all numbers.
pub open spec fn place_of_number(value: f64) -> int {
    let magnitude = value.to_bits_abs_spec() as int;
    if value.is_sign_negative_spec() {
        -magnitude
    } else {
        magnitude
    }
}

pub open spec fn same_numbers(left: f64, right: f64) -> bool {
    !left.is_nan_spec() && !right.is_nan_spec() && place_of_number(left) == place_of_number(right)
}

pub open spec fn larger_number(left: f64, right: f64) -> bool {
    !left.is_nan_spec() && !right.is_nan_spec() && place_of_number(left) > place_of_number(right)
}

/// Whether both are the same number.
#[verifier::external_body]
#[verifier::when_used_as_spec(same_numbers)]
#[inline(always)]
pub fn is_same_number(left: f64, right: f64) -> (is_same: bool)
    ensures
        is_same == same_numbers(left, right),
{
    trusted_body!(left == right)
}

/// Whether `left` is the larger number.
#[verifier::external_body]
#[verifier::when_used_as_spec(larger_number)]
#[inline(always)]
pub fn is_larger_number(left: f64, right: f64) -> (is_larger: bool)
    ensures
        is_larger == larger_number(left, right),
{
    trusted_body!(left > right)
}

} // verus!
#[cfg(test)]
mod tests {
    use super::*;
    use crate::simd::instructions::registers::{ROUNDS, Random};

    /// What `place_of_number` says.
    fn find_place(value: f64) -> i128 {
        let magnitude = i128::from(value.to_bits() & (u64::MAX >> 1));
        match value.to_bits() >> 63 {
            1 => -magnitude,
            _ => magnitude,
        }
    }

    #[test]
    fn numbers_are_in_the_order_of_their_places() {
        let mut random = Random::new();
        for _ in 0..ROUNDS {
            let [left, right]: [f64; 2] = random.create_register();
            let has_nan = [left, right]
                .iter()
                .any(|value| value.to_bits() & (u64::MAX >> 1) > 0x7ff0_0000_0000_0000);

            let is_same = !has_nan && find_place(left) == find_place(right);
            let is_larger = !has_nan && find_place(left) > find_place(right);

            assert_eq!(is_same_number(left, right), is_same);
            assert_eq!(is_larger_number(left, right), is_larger);
        }
    }
}
