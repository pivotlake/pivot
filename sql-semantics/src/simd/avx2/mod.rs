//! The instructions of x86_64. Each register has 32 bytes, in two parts of 16: many instructions
//! do the same with each part, and do not move anything from one to the other.
//!
//! - `comparisons` has those that mark lanes, and choose by such marks.
//! - `calculations` has arithmetic, and moves bits.
//! - `floats` calculates with floats, and turns them into other numbers and back.
//! - `conversions` makes lanes of another type.
//! - `arrangements` moves lanes to other places.
//! - `positions` has those that read or write only some values, or values that are far apart.
//!
//! A register of integers has no type for its lanes, so there is a promise for each type that it
//! can be seen as, and the last part of a name says which: `epi64` for `i64`, `epu32` for `u32`.
//! `core::arch` has only one name for some of these. `low` and `high` say that an instruction
//! takes the first or the second half of the lanes.

mod arrangements;
mod calculations;
mod comparisons;
mod conversions;
mod floats;
mod positions;

pub use arrangements::*;
pub use calculations::*;
pub use comparisons::*;
pub use conversions::*;
#[cfg(not(verus_only))]
use core::arch::x86_64 as arch;
pub use core::arch::x86_64::{__m256, __m256d, __m256i};
pub use floats::*;
pub use positions::*;
use vstd::prelude::*;

#[cfg(not(any(verus_only, doc, target_feature = "avx2")))]
compile_error!("pivot is compiled for processors with AVX2, see .cargo/config.toml");

declare_registers! {
    __m256i as ExIntegers
    __m256d as ExDoubles
    __m256 as ExSingles
}

view_registers! {
    __m256i as i8x32: [i8; 32]
    __m256i as i16x16: [i16; 16]
    __m256i as i32x8: [i32; 8]
    __m256i as i64x4: [i64; 4]
    __m256i as u8x32: [u8; 32]
    __m256i as u16x16: [u16; 16]
    __m256i as u32x8: [u32; 8]
    __m256i as u64x4: [u64; 4]
    __m256 as f32x8: [f32; 8]
    __m256d as f64x4: [f64; 4]
}

promise_memory! {
    __m256i as i8x32: [i8; 32], _mm256_loadu_epi8, _mm256_storeu_epi8, _mm256_set1_epi8
    __m256i as i16x16: [i16; 16], _mm256_loadu_epi16, _mm256_storeu_epi16, _mm256_set1_epi16
    __m256i as i32x8: [i32; 8], _mm256_loadu_epi32, _mm256_storeu_epi32, _mm256_set1_epi32
    __m256i as i64x4: [i64; 4], _mm256_loadu_epi64, _mm256_storeu_epi64, _mm256_set1_epi64x
    __m256i as u8x32: [u8; 32], _mm256_loadu_epu8, _mm256_storeu_epu8, _mm256_set1_epu8
    __m256i as u16x16: [u16; 16], _mm256_loadu_epu16, _mm256_storeu_epu16, _mm256_set1_epu16
    __m256i as u32x8: [u32; 8], _mm256_loadu_epu32, _mm256_storeu_epu32, _mm256_set1_epu32
    __m256i as u64x4: [u64; 4], _mm256_loadu_epu64, _mm256_storeu_epu64, _mm256_set1_epu64
    __m256 as f32x8: [f32; 8], _mm256_loadu_ps, _mm256_storeu_ps, _mm256_set1_ps
    __m256d as f64x4: [f64; 4], _mm256_loadu_pd, _mm256_storeu_pd, _mm256_set1_pd
}
