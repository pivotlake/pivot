//! Instructions whose result has lanes of another type.

use super::*;
#[cfg(any(test, verus_only))]
use crate::simd::bits::{find_u32, find_u64};
#[cfg(any(test, verus_only))]
use crate::simd::instructions::ExactNumber;
#[cfg(verus_only)]
use crate::sql::float::nearest_float;
#[cfg(test)]
use crate::sql::float::round_to_float as nearest_float;
#[cfg(any(test, verus_only))]
use crate::sql::float::widen_float;

promise_views! {
    __m256i;
    i8_has_bits_of_u8: i8x32[i8; 32], u8_has_bits_of_i8: u8x32[u8];
    i16_has_bits_of_u16: i16x16[i16; 16], u16_has_bits_of_i16: u16x16[u16];
    i32_has_bits_of_u32: i32x8[i32; 8], u32_has_bits_of_i32: u32x8[u32];
    i64_has_bits_of_u64: i64x4[i64; 4], u64_has_bits_of_i64: u64x4[u64];
}

promise_views_of_halves! {
    __m256i;
    u32_has_bits_of_u64: u32x8[u32; 8], u64_has_bits_of_u32: u64x4[u64; 4], 32;
    u16_has_bits_of_u32: u16x16[u16; 16], u32_has_bits_of_u16: u32x8[u32; 8], 16;
    u8_has_bits_of_u16: u8x32[u8; 32], u16_has_bits_of_u8: u16x16[u16; 16], 8;
}

promise_views_of_bytes! {
    __m256i, u8x32;
    u32_has_bits_of_u8: u32x8[8] by find_u32;
    u64_has_bits_of_u8: u64x4[4] by find_u64;
}

promise_lanes! {
    /// The bits of each float.
    fn _mm256_castpd_si256(value: __m256d) -> __m256i: u64x4[i < 4] = {
        f64x4(value)[i].to_bits()
    }
    /// The floats that have these bits.
    fn _mm256_castsi256_pd(value: __m256i) -> __m256d: f64x4[i < 4] = {
        f64::from_bits(u64x4(value)[i])
    }
    /// The bits of each float.
    fn _mm256_castps_si256(value: __m256) -> __m256i: u32x8[i < 8] = {
        f32x8(value)[i].to_bits()
    }
    /// The floats that have these bits.
    fn _mm256_castsi256_ps(value: __m256i) -> __m256: f32x8[i < 8] = {
        f32::from_bits(u32x8(value)[i])
    }
    /// The first four lanes, as larger floats.
    fn _mm256_cvtps_pd_low(value: __m256) -> __m256d: f64x4[i < 4] = {
        widen_float(f32x8(value)[i])
    } by {
        arch::_mm256_cvtps_pd(arch::_mm256_castps256_ps128(value))
    }
    /// The last four lanes, as larger floats.
    fn _mm256_cvtps_pd_high(value: __m256) -> __m256d: f64x4[i < 4] = {
        widen_float(f32x8(value)[i + 4])
    } by {
        arch::_mm256_cvtps_pd(arch::_mm256_extractf128_ps::<1>(value))
    }
    /// The first four lanes, as floats, which have every number of 32 bits.
    fn _mm256_cvtepi32_pd_low(value: __m256i) -> __m256d: f64x4[i < 4] = {
        nearest_float(i32x8(value)[i] as ExactNumber)
    } by {
        arch::_mm256_cvtepi32_pd(arch::_mm256_castsi256_si128(value))
    }
    /// The last four lanes, as floats, which have every number of 32 bits.
    fn _mm256_cvtepi32_pd_high(value: __m256i) -> __m256d: f64x4[i < 4] = {
        nearest_float(i32x8(value)[i + 4] as ExactNumber)
    } by {
        arch::_mm256_cvtepi32_pd(arch::_mm256_extracti128_si256::<1>(value))
    }
}

macro_rules! promise_wider_lanes {
    ($(
        $view:ident -> $wide_view:ident: [$lane:ident; $count:literal]:
            $low:ident $(, $high:ident)? by $widen:ident;
    )+) => {
        promise_lanes! { $(
            /// The first lanes, as larger numbers.
            fn $low(value: __m256i) -> __m256i: $wide_view[i < $count] = {
                $view(value)[i] as $lane
            } by {
                arch::$widen(arch::_mm256_castsi256_si128(value))
            }
            $(
            /// The second half of the lanes, as larger numbers.
            fn $high(value: __m256i) -> __m256i: $wide_view[i < $count] = {
                $view(value)[i + $count] as $lane
            } by {
                arch::$widen(arch::_mm256_extracti128_si256::<1>(value))
            }
            )?
        )+ }
    };
}

promise_wider_lanes! {
    i8x32 -> i16x16: [i16; 16]:
        _mm256_cvtepi8_epi16_low, _mm256_cvtepi8_epi16_high by _mm256_cvtepi8_epi16;
    i16x16 -> i32x8: [i32; 8]:
        _mm256_cvtepi16_epi32_low, _mm256_cvtepi16_epi32_high by _mm256_cvtepi16_epi32;
    i32x8 -> i64x4: [i64; 4]:
        _mm256_cvtepi32_epi64_low, _mm256_cvtepi32_epi64_high by _mm256_cvtepi32_epi64;
    u8x32 -> u16x16: [u16; 16]:
        _mm256_cvtepu8_epi16_low, _mm256_cvtepu8_epi16_high by _mm256_cvtepu8_epi16;
    u16x16 -> u32x8: [u32; 8]:
        _mm256_cvtepu16_epi32_low, _mm256_cvtepu16_epi32_high by _mm256_cvtepu16_epi32;
    u32x8 -> u64x4: [u64; 4]:
        _mm256_cvtepu32_epi64_low, _mm256_cvtepu32_epi64_high by _mm256_cvtepu32_epi64;
    u8x32 -> u32x8: [u32; 8]: _mm256_cvtepu8_epi32_low by _mm256_cvtepu8_epi32;
    u8x32 -> u64x4: [u64; 4]: _mm256_cvtepu8_epi64_low by _mm256_cvtepu8_epi64;
    u16x16 -> u64x4: [u64; 4]: _mm256_cvtepu16_epi64_low by _mm256_cvtepu16_epi64;
}

promise_smaller_lanes! {
    __m256i;
    i16x16 -> i8x32: [i8; 32], 8 in half a part: _mm256_packs_epi16;
    i32x8 -> i16x16: [i16; 16], 4 in half a part: _mm256_packs_epi32;
    i16x16 -> u8x32: [u8; 32], 8 in half a part: _mm256_packus_epi16;
    i32x8 -> u16x16: [u16; 16], 4 in half a part: _mm256_packus_epi32;
}
