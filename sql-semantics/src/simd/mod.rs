//! Instructions of the processor that work on several values at once.
//!
//! - `neon` has those of aarch64 and `avx2` those of x86_64, each under the name that it has in
//!   `core::arch`. Pivot only starts on a processor that has them. Next to each is what it
//!   promises to do, and `instructions` tests that the processor does it.
//! - `float_order` says how these compare floats, which is not how SQL does.
//! - `marked_rows` turns the result of comparing eight values into the numbers of their rows. It is
//!   proved, and works with both.

#[macro_use]
mod instructions;

#[cfg(target_arch = "x86_64")]
#[cfg_attr(verus_only, verus::trusted)]
pub mod avx2;
#[cfg_attr(verus_only, verus::trusted)]
pub mod float_order;
pub mod marked_rows;
#[cfg(target_arch = "aarch64")]
#[cfg_attr(verus_only, verus::trusted)]
pub mod neon;
