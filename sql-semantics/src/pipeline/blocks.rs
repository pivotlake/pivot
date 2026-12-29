//! Writes several values at once.

use vstd::prelude::*;

verus! {

/// Writes the values of `block` to the places from `start` on. Nothing checks the bounds while the
/// query runs.
#[verifier::external_body]
#[inline(always)]
pub fn write_block<T: Copy, const LEN: usize>(values: &mut [T], start: usize, block: [T; LEN])
    requires
        start + LEN <= old(values).len(),
    ensures
        final(values).len() == old(values).len(),
        forall|i: int|
            0 <= i < final(values).len() ==> #[trigger] final(values)[i] == if start <= i < start
                + LEN {
                block[i - start]
            } else {
                old(values)[i]
            },
{
    // SAFETY: the places are there, as every caller proves.
    trusted_body!(unsafe { values.as_mut_ptr().add(start).cast::<[T; LEN]>().write(block) })
}

} // verus!
