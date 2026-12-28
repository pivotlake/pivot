//! Instructions whose result has lanes of another type, and those that take a register apart.

use super::*;
#[cfg(any(test, verus_only))]
use crate::simd::avx2::{f32x8, i8x32, i16x16, i32x8, u8x32, u16x16, u32x8, u64x4};
#[cfg(any(test, verus_only))]
use crate::simd::bits::{find_u32, find_u64};
#[cfg(any(test, verus_only))]
use crate::simd::instructions::{ExactNumber, LaneNumber};
#[cfg(verus_only)]
use crate::sql::float::nearest_float;
#[cfg(test)]
use crate::sql::float::round_to_float as nearest_float;
#[cfg(any(test, verus_only))]
use crate::sql::float::widen_float;

promise_views! {
    __m512i;
    i8_has_bits_of_u8: i8x64[i8; 64], u8_has_bits_of_i8: u8x64[u8];
    i16_has_bits_of_u16: i16x32[i16; 32], u16_has_bits_of_i16: u16x32[u16];
    i32_has_bits_of_u32: i32x16[i32; 16], u32_has_bits_of_i32: u32x16[u32];
    i64_has_bits_of_u64: i64x8[i64; 8], u64_has_bits_of_i64: u64x8[u64];
}

promise_views_of_halves! {
    __m512i;
    u32_has_bits_of_u64: u32x16[u32; 16], u64_has_bits_of_u32: u64x8[u64; 8], 32;
    u16_has_bits_of_u32: u16x32[u16; 32], u32_has_bits_of_u16: u32x16[u32; 16], 16;
    u8_has_bits_of_u16: u8x64[u8; 64], u16_has_bits_of_u8: u16x32[u16; 32], 8;
}

promise_views_of_bytes! {
    __m512i, u8x64;
    u32_has_bits_of_u8: u32x16[16] by find_u32;
    u64_has_bits_of_u8: u64x8[8] by find_u64;
}

promise_lanes! {
    [if has_avx512]
    /// The bits of each float.
    fn _mm512_castpd_si512(value: __m512d) -> __m512i: u64x8[i < 8] = { f64x8(value)[i].to_bits() }
    /// The floats that have these bits.
    fn _mm512_castsi512_pd(value: __m512i) -> __m512d: f64x8[i < 8] = {
        f64::from_bits(u64x8(value)[i])
    }
    /// The bits of each float.
    fn _mm512_castps_si512(
        value: __m512,
    ) -> __m512i: u32x16[i < 16] = { f32x16(value)[i].to_bits() }
    /// The floats that have these bits.
    fn _mm512_castsi512_ps(value: __m512i) -> __m512: f32x16[i < 16] = {
        f32::from_bits(u32x16(value)[i])
    }
    /// The lanes as larger floats.
    fn _mm512_cvtps_pd(value: __m256) -> __m512d: f64x8[i < 8] = { widen_float(f32x8(value)[i]) }
    /// The first eight lanes, as larger floats.
    fn _mm512_cvtps_pd_low(value: __m512) -> __m512d: f64x8[i < 8] = {
        widen_float(f32x16(value)[i])
    } by {
        arch::_mm512_cvtps_pd(arch::_mm512_castps512_ps256(value))
    }
    /// The last eight lanes, as larger floats.
    fn _mm512_cvtps_pd_high(value: __m512) -> __m512d: f64x8[i < 8] = {
        widen_float(f32x16(value)[i + 8])
    } by {
        arch::_mm512_cvtps_pd(arch::_mm512_extractf32x8_ps::<1>(value))
    }
    /// The float that is closest to each integer.
    fn _mm512_cvtepi64_pd(value: __m512i) -> __m512d: f64x8[i < 8] = {
        nearest_float(i64x8(value)[i] as ExactNumber)
    }
    /// The float that is closest to each integer.
    fn _mm512_cvtepu64_pd(value: __m512i) -> __m512d: f64x8[i < 8] = {
        nearest_float(u64x8(value)[i] as ExactNumber)
    }
    /// The lanes as floats, which have every number of 32 bits.
    fn _mm512_cvtepi32_pd(value: __m256i) -> __m512d: f64x8[i < 8] = {
        nearest_float(i32x8(value)[i] as ExactNumber)
    }
    /// The lanes as floats, which have every number of 32 bits.
    fn _mm512_cvtepu32_pd(value: __m256i) -> __m512d: f64x8[i < 8] = {
        nearest_float(u32x8(value)[i] as ExactNumber)
    }
}

promise_constants! {
    [if has_avx512]
    /// One half of the lanes: the first one is 0, and the second one is 1.
    fn _mm512_extracti64x4_epi64(value: __m512i) -> __m256i: u64x4[i < 4] = {
        u64x8(value)[4 * (HALF as LaneNumber) + i]
    } for HALF: i32 in 0..2, like [0, 1]
    /// Replaces one half of the lanes: the first one is 0, and the second one is 1.
    fn _mm512_inserti64x4(value: __m512i, half: __m256i) -> __m512i: u64x8[i < 8] = {
        if i / 4 == HALF as LaneNumber { u64x4(half)[i % 4] } else { u64x8(value)[i] }
    } for HALF: i32 in 0..2, like [0, 1]
}

macro_rules! promise_wider_lanes {
    ($(
        $view:ident -> $wide_view:ident:
            [$lane:ident; $count:literal]: $widen:ident $(, first by $first:ident)?;
    )+) => {
        promise_lanes! { [if has_avx512] $(
            /// The lanes, or the first ones of them, as larger numbers.
            fn $widen(value: __m256i) -> __m512i: $wide_view[i < $count] = {
                $view(value)[i] as $lane
            } $(by { arch::$first(arch::_mm256_castsi256_si128(value)) })?
        )+ }
    };
}

promise_wider_lanes! {
    i8x32 -> i16x32: [i16; 32]: _mm512_cvtepi8_epi16;
    i8x32 -> i32x16: [i32; 16]: _mm512_cvtepi8_epi32_low, first by _mm512_cvtepi8_epi32;
    i8x32 -> i64x8: [i64; 8]: _mm512_cvtepi8_epi64_low, first by _mm512_cvtepi8_epi64;
    i16x16 -> i32x16: [i32; 16]: _mm512_cvtepi16_epi32;
    i16x16 -> i64x8: [i64; 8]: _mm512_cvtepi16_epi64_low, first by _mm512_cvtepi16_epi64;
    i32x8 -> i64x8: [i64; 8]: _mm512_cvtepi32_epi64;
    u8x32 -> u16x32: [u16; 32]: _mm512_cvtepu8_epi16;
    u8x32 -> u32x16: [u32; 16]: _mm512_cvtepu8_epi32_low, first by _mm512_cvtepu8_epi32;
    u8x32 -> u64x8: [u64; 8]: _mm512_cvtepu8_epi64_low, first by _mm512_cvtepu8_epi64;
    u16x16 -> u32x16: [u32; 16]: _mm512_cvtepu16_epi32;
    u16x16 -> u64x8: [u64; 8]: _mm512_cvtepu16_epi64_low, first by _mm512_cvtepu16_epi64;
    u32x8 -> u64x8: [u64; 8]: _mm512_cvtepu32_epi64;
}

macro_rules! promise_smaller_lanes {
    ($(
        $signed_view:ident, $unsigned_view:ident -> $small_signed_view:ident, $small_unsigned_view:ident:
            [$signed:ident, $unsigned:ident; $count:literal]:
            $drop_bits:ident, $limit_signed:ident, $limit_unsigned:ident;
    )+) => {
        promise_lanes! { [if has_avx512] $(
            /// The less significant half of the bits of each lane.
            fn $drop_bits(value: __m512i) -> __m256i: $small_unsigned_view[i < $count] = {
                $unsigned_view(value)[i] as $unsigned
            }
            /// The integer with a sign closest to each lane that the smaller lane can have.
            fn $limit_signed(value: __m512i) -> __m256i: $small_signed_view[i < $count] = {
                let value = $signed_view(value)[i] as ExactNumber;
                if value < $signed::MIN as ExactNumber {
                    $signed::MIN
                } else if value > $signed::MAX as ExactNumber {
                    $signed::MAX
                } else {
                    value as $signed
                }
            }
            /// The integer without a sign closest to each lane that the smaller lane can have.
            fn $limit_unsigned(value: __m512i) -> __m256i: $small_unsigned_view[i < $count] = {
                let value = $unsigned_view(value)[i] as ExactNumber;
                if value > $unsigned::MAX as ExactNumber {
                    $unsigned::MAX
                } else {
                    value as $unsigned
                }
            }
        )+ }
    };
}

promise_smaller_lanes! {
    i64x8, u64x8 -> i32x8, u32x8: [i32, u32; 8]:
        _mm512_cvtepi64_epi32, _mm512_cvtsepi64_epi32, _mm512_cvtusepi64_epi32;
    i32x16, u32x16 -> i16x16, u16x16: [i16, u16; 16]:
        _mm512_cvtepi32_epi16, _mm512_cvtsepi32_epi16, _mm512_cvtusepi32_epi16;
    i16x32, u16x32 -> i8x32, u8x32: [i8, u8; 32]:
        _mm512_cvtepi16_epi8, _mm512_cvtsepi16_epi8, _mm512_cvtusepi16_epi8;
}
