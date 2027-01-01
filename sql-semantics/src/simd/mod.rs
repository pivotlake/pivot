//! Instructions of the processor that work on several values at once, or load them ahead of time.
//!
//! - `neon` has those of aarch64 and `avx2` those of x86_64, each under the name that it has in
//!   `core::arch`. Pivot only starts on a processor that has them. `avx512` has those that only
//!   some x86_64 have. Next to each is what it promises to do, and `instructions` tests that the
//!   processor does it.
//! - `bits` says what several of them do with single bits, and `set_bits` proves how many bits are
//!   set.
//! - `marked_rows` turns the result of comparing eight values into the numbers of their rows. It is
//!   proved, and works with both.
//! - `prefetch` loads a value into the cache before it is needed, and `choices` chooses between two
//!   values without a branch.

#[macro_use]
#[cfg_attr(verus_only, verus::trusted)]
pub(crate) mod instructions;

#[cfg(target_arch = "x86_64")]
#[cfg_attr(verus_only, verus::trusted)]
pub mod avx2;
#[cfg(target_arch = "x86_64")]
#[cfg_attr(verus_only, verus::trusted)]
pub mod avx512;
#[cfg_attr(verus_only, verus::trusted)]
pub mod bits;
#[cfg_attr(verus_only, verus::trusted)]
pub mod choices;
#[cfg_attr(verus_only, verus::trusted)]
pub mod marked_rows;
#[cfg(target_arch = "aarch64")]
#[cfg_attr(verus_only, verus::trusted)]
pub mod neon;
#[cfg_attr(verus_only, verus::trusted)]
pub mod prefetch;
#[cfg(verus_only)]
pub mod set_bits;
