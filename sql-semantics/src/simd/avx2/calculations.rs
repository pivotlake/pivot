//! Instructions that calculate, and those that move bits.

use super::*;
#[cfg(any(test, verus_only))]
use crate::simd::bits::take_into_checksum;
#[cfg(any(test, verus_only))]
use crate::simd::float_order::is_larger_number;
#[cfg(any(test, verus_only))]
use crate::simd::instructions::ExactNumber;
#[cfg(any(test, verus_only))]
use crate::sql::float::{add_floats, divide_floats, multiply_floats, subtract_floats};

promise_sums! {
    __m256i as i8x32[32]: _mm256_add_epi8, _mm256_sub_epi8;
    __m256i as i16x16[16]: _mm256_add_epi16, _mm256_sub_epi16;
    __m256i as i32x8[8]: _mm256_add_epi32, _mm256_sub_epi32;
    __m256i as i64x4[4]: _mm256_add_epi64, _mm256_sub_epi64;
    __m256i as u8x32[32]: _mm256_add_epu8 by _mm256_add_epi8, _mm256_sub_epu8 by _mm256_sub_epi8;
    __m256i as u16x16[16]:
        _mm256_add_epu16 by _mm256_add_epi16, _mm256_sub_epu16 by _mm256_sub_epi16;
    __m256i as u32x8[8]: _mm256_add_epu32 by _mm256_add_epi32, _mm256_sub_epu32 by _mm256_sub_epi32;
    __m256i as u64x4[4]: _mm256_add_epu64 by _mm256_add_epi64, _mm256_sub_epu64 by _mm256_sub_epi64;
}

promise_limited_sums! {
    __m256i as i8x32: [i8; 32]: _mm256_adds_epi8, _mm256_subs_epi8;
    __m256i as i16x16: [i16; 16]: _mm256_adds_epi16, _mm256_subs_epi16;
    __m256i as u8x32: [u8; 32]: _mm256_adds_epu8, _mm256_subs_epu8;
    __m256i as u16x16: [u16; 16]: _mm256_adds_epu16, _mm256_subs_epu16;
}

promise_products! {
    __m256i as i16x16[16]: _mm256_mullo_epi16;
    __m256i as i32x8[8]: _mm256_mullo_epi32;
    __m256i as u16x16[16]: _mm256_mullo_epu16 by _mm256_mullo_epi16;
    __m256i as u32x8[8]: _mm256_mullo_epu32 by _mm256_mullo_epi32;
}

promise_extremes! {
    __m256i as i8x32[32]: _mm256_min_epi8, _mm256_max_epi8;
    __m256i as i16x16[16]: _mm256_min_epi16, _mm256_max_epi16;
    __m256i as i32x8[8]: _mm256_min_epi32, _mm256_max_epi32;
    __m256i as u8x32[32]: _mm256_min_epu8, _mm256_max_epu8;
    __m256i as u16x16[16]: _mm256_min_epu16, _mm256_max_epu16;
    __m256i as u32x8[8]: _mm256_min_epu32, _mm256_max_epu32;
}

promise_magnitudes! {
    __m256i as i8x32: [i8; 32]: _mm256_abs_epi8;
    __m256i as i16x16: [i16; 16]: _mm256_abs_epi16;
    __m256i as i32x8: [i32; 8]: _mm256_abs_epi32;
}

promise_float_calculations! {
    __m256d as f64x4[4]: _mm256_add_pd, _mm256_sub_pd, _mm256_mul_pd, _mm256_div_pd;
}

promise_float_extremes! {
    __m256d as f64x4[4]: _mm256_min_pd, _mm256_max_pd;
}

promise_logic! {
    __m256i as u8x32[32]:
        _mm256_and_epi8 by _mm256_and_si256, _mm256_or_epi8 by _mm256_or_si256,
        _mm256_xor_epi8 by _mm256_xor_si256;
    __m256i as u16x16[16]:
        _mm256_and_epi16 by _mm256_and_si256, _mm256_or_epi16 by _mm256_or_si256,
        _mm256_xor_epi16 by _mm256_xor_si256;
    __m256i as u32x8[8]:
        _mm256_and_epi32 by _mm256_and_si256, _mm256_or_epi32 by _mm256_or_si256,
        _mm256_xor_epi32 by _mm256_xor_si256;
    __m256i as u64x4[4]:
        _mm256_and_epi64 by _mm256_and_si256, _mm256_or_epi64 by _mm256_or_si256,
        _mm256_xor_epi64 by _mm256_xor_si256;
}

promise_cleared_bits! {
    __m256i as u8x32[32]: _mm256_andnot_epi8 by _mm256_andnot_si256;
    __m256i as u16x16[16]: _mm256_andnot_epi16 by _mm256_andnot_si256;
    __m256i as u32x8[8]: _mm256_andnot_epi32 by _mm256_andnot_si256;
    __m256i as u64x4[4]: _mm256_andnot_epi64 by _mm256_andnot_si256;
}

promise_shifts! {
    __m256i as u16x16[16]: _mm256_srli_epi16 >> BITS in i32, like [1, 8, 15] < 16;
    __m256i as u32x8[8]: _mm256_srli_epi32 >> BITS in i32, like [1, 16, 31] < 32;
    __m256i as u64x4[4]: _mm256_srli_epi64 >> BITS in i32, like [1, 32, 63] < 64;
    __m256i as i16x16[16]: _mm256_srai_epi16 >> BITS in i32, like [1, 8, 15] < 16;
    __m256i as i32x8[8]: _mm256_srai_epi32 >> BITS in i32, like [1, 16, 31] < 32;
    __m256i as u16x16[16]: _mm256_slli_epi16 << BITS in i32, like [1, 8, 15] < 16;
    __m256i as u32x8[8]: _mm256_slli_epi32 << BITS in i32, like [1, 16, 31] < 32;
    __m256i as u64x4[4]: _mm256_slli_epi64 << BITS in i32, like [1, 32, 63] < 64;
}

promise_moved_bits! {
    __m256i as u32x8[8]: _mm256_sllv_epi32, _mm256_srlv_epi32 < 32;
    __m256i as u64x4[4]: _mm256_sllv_epi64, _mm256_srlv_epi64 < 64;
}

promise_signed_moved_bits! {
    __m256i as i32x8[8]: _mm256_srav_epi32 by u32x8 < 32;
}

promise_wide_products! {
    __m256i as i32x8 -> i64x4: [i64; 4]: _mm256_mul_epi32;
    __m256i as u32x8 -> u64x4: [u64; 4]: _mm256_mul_epu32;
}

promise_upper_products! {
    __m256i as i16x16: [i16; 16] in i32: _mm256_mulhi_epi16;
    __m256i as u16x16: [u16; 16] in u32: _mm256_mulhi_epu16;
}

promise_sums_of_parts! {
    __m256i, i32x8[8] and i16x16[16] and u8x32 and i8x32:
        _mm256_madd_epi16, _mm256_maddubs_epi16;
    __m256i, u64x4[4] of u8x32: _mm256_sad_epu8;
}

promise_numbers! {
    /// Takes one byte into the checksum CRC-32C.
    fn _mm_crc32_u8(checksum: u32, value: u8) -> u32 = {
        take_into_checksum((checksum ^ value as u32) as u64, 8) as u32
    }
    /// Takes four bytes into the checksum CRC-32C.
    fn _mm_crc32_u32(checksum: u32, value: u32) -> u32 = {
        take_into_checksum((checksum ^ value) as u64, 32) as u32
    }
    /// Takes eight bytes into the checksum CRC-32C, which is in the lower half of `checksum`.
    fn _mm_crc32_u64(checksum: u64, value: u64) -> u64 = {
        take_into_checksum(checksum as u32 as u64 ^ value, 64)
    }
}
