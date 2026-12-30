//! A hash of a few numbers, which is the same wherever it is computed.

use vstd::prelude::*;
use vstd::wrapping::u64_specs::wrapping_mul;

verus! {

/// The hash of `hash` and one more number.
pub open spec fn mix_spec(hash: u64, number: u64) -> u64 {
    let product = wrapping_mul(hash ^ number, 0x9E37_79B9_7F4A_7C15);
    product ^ (product >> 29)
}

/// The hash of `hash` and one more number. The last bits of the result depend on all bits of
/// both.
#[inline(always)]
pub fn mix(hash: u64, number: u64) -> (mixed: u64)
    ensures
        mixed == mix_spec(hash, number),
{
    let product = (hash ^ number).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    product ^ (product >> 29)
}

} // verus!
