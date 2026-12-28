//! The instructions of x86_64 for registers of 64 bytes, in four parts of 16. The modules and
//! names are as in `avx2`.
//!
//! Not every processor has them, so each requires that [`has_avx512`] was true. They are only
//! fast in code that is compiled for such a processor. Pivot itself is not, but it compiles a
//! verified function for the processor that it runs on.
//!
//! A comparison returns a number with one bit for each lane, the least significant one for the
//! first. `bits_of_u8` to `bits_of_u64` say which ones are set.

mod arrangements;
mod calculations;
mod comparisons;
mod conversions;
mod floats;
mod positions;

#[cfg(any(test, verus_only))]
use crate::simd::bits::{bits_of_u8, bits_of_u16, bits_of_u32, bits_of_u64};
pub use arrangements::*;
pub use calculations::*;
pub use comparisons::*;
pub use conversions::*;
#[cfg(not(verus_only))]
use core::arch::x86_64 as arch;
pub use core::arch::x86_64::{__m256, __m256i, __m512, __m512d, __m512i};
pub use floats::*;
pub use positions::*;
use vstd::prelude::*;

macro_rules! require_features {
    ($($feature:literal),+) => {
        /// The names that the compiler has for the instructions of this module.
        #[cfg(not(verus_only))]
        pub const FEATURES: &[&str] = &[$($feature),+];

        verus! {

        pub uninterp spec fn processor_has_avx512() -> bool;

        /// Whether the processor has all instructions of this module: those from Ice Lake of
        /// Intel or Zen 4 of AMD on have.
        #[verifier::external_body]
        #[verifier::when_used_as_spec(processor_has_avx512)]
        pub fn has_avx512() -> (has_all: bool)
            ensures
                has_all == processor_has_avx512(),
        {
            trusted_body!($(is_x86_feature_detected!($feature))&&+)
        }

        } // verus!
    };
}

require_features!(
    "avx512f",
    "avx512cd",
    "avx512bw",
    "avx512dq",
    "avx512vl",
    "avx512vbmi",
    "avx512vbmi2",
    "avx512vnni",
    "avx512bitalg",
    "avx512vpopcntdq"
);

declare_registers! {
    __m512i as ExIntegers
    __m512d as ExDoubles
    __m512 as ExSingles
}

view_registers! {
    __m512i as i8x64: [i8; 64]
    __m512i as i16x32: [i16; 32]
    __m512i as i32x16: [i32; 16]
    __m512i as i64x8: [i64; 8]
    __m512i as u8x64: [u8; 64]
    __m512i as u16x32: [u16; 32]
    __m512i as u32x16: [u32; 16]
    __m512i as u64x8: [u64; 8]
    __m512 as f32x16: [f32; 16]
    __m512d as f64x8: [f64; 8]
}

promise_memory! {
    [if has_avx512]
    __m512i as i8x64: [i8; 64], _mm512_loadu_epi8, _mm512_storeu_epi8, _mm512_set1_epi8
    __m512i as i16x32: [i16; 32], _mm512_loadu_epi16, _mm512_storeu_epi16, _mm512_set1_epi16
    __m512i as i32x16: [i32; 16], _mm512_loadu_epi32, _mm512_storeu_epi32, _mm512_set1_epi32
    __m512i as i64x8: [i64; 8], _mm512_loadu_epi64, _mm512_storeu_epi64, _mm512_set1_epi64
    __m512i as u8x64: [u8; 64], _mm512_loadu_epu8, _mm512_storeu_epu8, _mm512_set1_epu8
    __m512i as u16x32: [u16; 32], _mm512_loadu_epu16, _mm512_storeu_epu16, _mm512_set1_epu16
    __m512i as u32x16: [u32; 16], _mm512_loadu_epu32, _mm512_storeu_epu32, _mm512_set1_epu32
    __m512i as u64x8: [u64; 8], _mm512_loadu_epu64, _mm512_storeu_epu64, _mm512_set1_epu64
    __m512 as f32x16: [f32; 16], _mm512_loadu_ps, _mm512_storeu_ps, _mm512_set1_ps
    __m512d as f64x8: [f64; 8], _mm512_loadu_pd, _mm512_storeu_pd, _mm512_set1_pd
}
