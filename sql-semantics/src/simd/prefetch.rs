//! Loads values into the cache before they are needed.

#[cfg(all(not(verus_only), target_arch = "x86_64"))]
use core::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
use vstd::prelude::*;

verus! {

/// Starts to load the value at `position` into the cache closest to the processor, and does not
/// wait for it. This is for positions that the processor cannot guess, such as those of a hash
/// table: a loop that asks for the value of a later row in each step waits less when it gets
/// there. If the values are in the cache anyway, asking for them only costs time.
///
/// It changes no value, so there is nothing to promise, and nothing happens if there is no value
/// at `position`. Only the first 64 bytes of a value or so are loaded.
#[verifier::external_body]
#[inline(always)]
pub fn prefetch<T>(values: &[T], position: usize) {
    trusted_body!({
        let value = values.as_ptr().wrapping_add(position);
        // SAFETY: the processor ignores an address that it cannot read.
        #[cfg(target_arch = "x86_64")]
        unsafe {
            _mm_prefetch::<_MM_HINT_T0>(value.cast());
        }
        // SAFETY: as above, and it changes neither memory nor registers.
        #[cfg(target_arch = "aarch64")]
        unsafe {
            core::arch::asm!(
                "prfm pldl1keep, [{0}]",
                in(reg) value,
                options(readonly, nostack, preserves_flags)
            );
        }
    })
}

} // verus!
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn takes_any_position_and_changes_no_value() {
        let values: Vec<u64> = (0..1000).collect();

        for position in (0..2000).chain([usize::MAX / 8, usize::MAX]) {
            prefetch(&values, position);
        }
        prefetch::<u64>(&[], 0);

        assert!(values.into_iter().eq(0..1000));
    }
}
