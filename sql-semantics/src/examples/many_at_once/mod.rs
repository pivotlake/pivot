//! Loops that use the instructions in `simd` to work on many values at once: [`find_in_range`]
//! selects rows, [`sum_floats`] adds up a column, and [`contains_text`] searches in a text. What
//! depends on the processor is in `neon` and `avx2`, which have the same functions.

#[cfg(target_arch = "x86_64")]
mod avx2;
pub mod find_text;
pub mod float_sums;
#[cfg(target_arch = "aarch64")]
mod neon;
pub mod range_rows;

#[cfg(target_arch = "x86_64")]
use avx2 as processor;
#[cfg(target_arch = "aarch64")]
use neon as processor;

pub use find_text::contains_text;
pub use float_sums::sum_floats;
pub use range_rows::find_in_range;
