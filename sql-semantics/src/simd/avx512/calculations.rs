//! Instructions that calculate, and those that move bits.

use super::*;
#[cfg(any(test, verus_only))]
use crate::simd::bits::{zeros_before_u32, zeros_before_u64};
#[cfg(any(test, verus_only))]
use crate::simd::float_order::is_larger_number;
#[cfg(any(test, verus_only))]
use crate::simd::instructions::ExactNumber;
#[cfg(any(test, verus_only))]
use crate::sql::float::{add_floats, divide_floats, multiply_floats, subtract_floats};

promise_sums! {
    [if has_avx512]
    __m512i as i8x64[64]: _mm512_add_epi8, _mm512_sub_epi8;
    __m512i as i16x32[32]: _mm512_add_epi16, _mm512_sub_epi16;
    __m512i as i32x16[16]: _mm512_add_epi32, _mm512_sub_epi32;
    __m512i as i64x8[8]: _mm512_add_epi64, _mm512_sub_epi64;
    __m512i as u8x64[64]: _mm512_add_epu8 by _mm512_add_epi8, _mm512_sub_epu8 by _mm512_sub_epi8;
    __m512i as u16x32[32]:
        _mm512_add_epu16 by _mm512_add_epi16, _mm512_sub_epu16 by _mm512_sub_epi16;
    __m512i as u32x16[16]:
        _mm512_add_epu32 by _mm512_add_epi32, _mm512_sub_epu32 by _mm512_sub_epi32;
    __m512i as u64x8[8]: _mm512_add_epu64 by _mm512_add_epi64, _mm512_sub_epu64 by _mm512_sub_epi64;
}

promise_limited_sums! {
    [if has_avx512]
    __m512i as i8x64: [i8; 64]: _mm512_adds_epi8, _mm512_subs_epi8;
    __m512i as i16x32: [i16; 32]: _mm512_adds_epi16, _mm512_subs_epi16;
    __m512i as u8x64: [u8; 64]: _mm512_adds_epu8, _mm512_subs_epu8;
    __m512i as u16x32: [u16; 32]: _mm512_adds_epu16, _mm512_subs_epu16;
}

promise_products! {
    [if has_avx512]
    __m512i as i16x32[32]: _mm512_mullo_epi16;
    __m512i as i32x16[16]: _mm512_mullo_epi32;
    __m512i as i64x8[8]: _mm512_mullo_epi64;
    __m512i as u16x32[32]: _mm512_mullo_epu16 by _mm512_mullo_epi16;
    __m512i as u32x16[16]: _mm512_mullo_epu32 by _mm512_mullo_epi32;
    __m512i as u64x8[8]: _mm512_mullo_epu64 by _mm512_mullo_epi64;
}

promise_extremes! {
    [if has_avx512]
    __m512i as i8x64[64]: _mm512_min_epi8, _mm512_max_epi8;
    __m512i as i16x32[32]: _mm512_min_epi16, _mm512_max_epi16;
    __m512i as i32x16[16]: _mm512_min_epi32, _mm512_max_epi32;
    __m512i as i64x8[8]: _mm512_min_epi64, _mm512_max_epi64;
    __m512i as u8x64[64]: _mm512_min_epu8, _mm512_max_epu8;
    __m512i as u16x32[32]: _mm512_min_epu16, _mm512_max_epu16;
    __m512i as u32x16[16]: _mm512_min_epu32, _mm512_max_epu32;
    __m512i as u64x8[8]: _mm512_min_epu64, _mm512_max_epu64;
}

promise_magnitudes! {
    [if has_avx512]
    __m512i as i8x64: [i8; 64]: _mm512_abs_epi8;
    __m512i as i16x32: [i16; 32]: _mm512_abs_epi16;
    __m512i as i32x16: [i32; 16]: _mm512_abs_epi32;
    __m512i as i64x8: [i64; 8]: _mm512_abs_epi64;
}

promise_float_calculations! {
    [if has_avx512]
    __m512d as f64x8[8]: _mm512_add_pd, _mm512_sub_pd, _mm512_mul_pd, _mm512_div_pd;
}

promise_float_extremes! {
    [if has_avx512]
    __m512d as f64x8[8]: _mm512_min_pd, _mm512_max_pd;
}

promise_logic! {
    [if has_avx512]
    __m512i as u8x64[64]:
        _mm512_and_epi8 by _mm512_and_si512, _mm512_or_epi8 by _mm512_or_si512,
        _mm512_xor_epi8 by _mm512_xor_si512;
    __m512i as u16x32[32]:
        _mm512_and_epi16 by _mm512_and_si512, _mm512_or_epi16 by _mm512_or_si512,
        _mm512_xor_epi16 by _mm512_xor_si512;
    __m512i as u32x16[16]: _mm512_and_epi32, _mm512_or_epi32, _mm512_xor_epi32;
    __m512i as u64x8[8]: _mm512_and_epi64, _mm512_or_epi64, _mm512_xor_epi64;
}

promise_cleared_bits! {
    [if has_avx512]
    __m512i as u8x64[64]: _mm512_andnot_epi8 by _mm512_andnot_si512;
    __m512i as u16x32[32]: _mm512_andnot_epi16 by _mm512_andnot_si512;
    __m512i as u32x16[16]: _mm512_andnot_epi32;
    __m512i as u64x8[8]: _mm512_andnot_epi64;
}

promise_shifts! {
    [if has_avx512]
    __m512i as u16x32[32]: _mm512_srli_epi16 >> BITS in u32, like [1, 8, 15] < 16;
    __m512i as u32x16[16]: _mm512_srli_epi32 >> BITS in u32, like [1, 16, 31] < 32;
    __m512i as u64x8[8]: _mm512_srli_epi64 >> BITS in u32, like [1, 32, 63] < 64;
    __m512i as i16x32[32]: _mm512_srai_epi16 >> BITS in u32, like [1, 8, 15] < 16;
    __m512i as i32x16[16]: _mm512_srai_epi32 >> BITS in u32, like [1, 16, 31] < 32;
    __m512i as i64x8[8]: _mm512_srai_epi64 >> BITS in u32, like [1, 32, 63] < 64;
    __m512i as u16x32[32]: _mm512_slli_epi16 << BITS in u32, like [1, 8, 15] < 16;
    __m512i as u32x16[16]: _mm512_slli_epi32 << BITS in u32, like [1, 16, 31] < 32;
    __m512i as u64x8[8]: _mm512_slli_epi64 << BITS in u32, like [1, 32, 63] < 64;
}

promise_moved_bits! {
    [if has_avx512]
    __m512i as u16x32[32]: _mm512_sllv_epi16, _mm512_srlv_epi16 < 16;
    __m512i as u32x16[16]: _mm512_sllv_epi32, _mm512_srlv_epi32 < 32;
    __m512i as u64x8[8]: _mm512_sllv_epi64, _mm512_srlv_epi64 < 64;
}

promise_signed_moved_bits! {
    [if has_avx512]
    __m512i as i16x32[32]: _mm512_srav_epi16 by u16x32 < 16;
    __m512i as i32x16[16]: _mm512_srav_epi32 by u32x16 < 32;
    __m512i as i64x8[8]: _mm512_srav_epi64 by u64x8 < 64;
}

promise_wide_products! {
    [if has_avx512]
    __m512i as i32x16 -> i64x8: [i64; 8]: _mm512_mul_epi32;
    __m512i as u32x16 -> u64x8: [u64; 8]: _mm512_mul_epu32;
}

promise_upper_products! {
    [if has_avx512]
    __m512i as i16x32: [i16; 32] in i32: _mm512_mulhi_epi16;
    __m512i as u16x32: [u16; 32] in u32: _mm512_mulhi_epu16;
}

promise_sums_of_parts! {
    [if has_avx512]
    __m512i, i32x16[16] and i16x32[32] and u8x64 and i8x64:
        _mm512_madd_epi16, _mm512_maddubs_epi16;
    __m512i, u64x8[8] of u8x64: _mm512_sad_epu8;
}

macro_rules! promise_counted_bits {
    ($(
        $type:ident as $view:ident: [$lane:ident; $count:literal]:
            $count_set:ident $(, $count_zeros:ident by $zeros:ident)?;
    )+) => {
        promise_lanes! { [if has_avx512] $(
            /// How many bits of each lane are set.
            fn $count_set(value: $type) -> $type: $view[i < $count] = {
                $view(value)[i].count_ones() as $lane
            }
            $(
            /// How many bits before the first one that is set are not.
            fn $count_zeros(value: $type) -> $type: $view[i < $count] = { $zeros($view(value)[i]) }
            )?
        )+ }
    };
}

promise_counted_bits! {
    __m512i as u8x64: [u8; 64]: _mm512_popcnt_epi8;
    __m512i as u16x32: [u16; 32]: _mm512_popcnt_epi16;
    __m512i as u32x16: [u32; 16]: _mm512_popcnt_epi32, _mm512_lzcnt_epi32 by zeros_before_u32;
    __m512i as u64x8: [u64; 8]: _mm512_popcnt_epi64, _mm512_lzcnt_epi64 by zeros_before_u64;
}

macro_rules! promise_rotations {
    ($(
        $type:ident as $view:ident[$count:literal], $width:literal bits:
            $up:ident, $down:ident, $up_by_lanes:ident, $down_by_lanes:ident, like [$($tested:literal),+];
    )+) => {
        promise_constants! { [if has_avx512] $(
            /// Moves the bits up. Those that are too many come in at the other end.
            fn $up(value: $type) -> $type: $view[i < $count] = {
                $view(value)[i].rotate_left(BITS as u32)
            } for BITS: i32 in 0..$width, like [$($tested),+]
            /// Moves the bits down. Those that are too many come in at the other end.
            fn $down(value: $type) -> $type: $view[i < $count] = {
                $view(value)[i].rotate_right(BITS as u32)
            } for BITS: i32 in 0..$width, like [$($tested),+]
        )+ }

        promise_lanes! { [if has_avx512] $(
            /// Moves the bits of each lane up by its own number of places. Those that are too many
            /// come in at the other end.
            fn $up_by_lanes(value: $type, places: $type) -> $type: $view[i < $count] = {
                $view(value)[i].rotate_left(($view(places)[i] % $width) as u32)
            }
            /// Moves the bits of each lane down by its own number of places. Those that are too
            /// many come in at the other end.
            fn $down_by_lanes(value: $type, places: $type) -> $type: $view[i < $count] = {
                $view(value)[i].rotate_right(($view(places)[i] % $width) as u32)
            }
        )+ }
    };
}

promise_rotations! {
    __m512i as u32x16[16], 32 bits:
        _mm512_rol_epi32, _mm512_ror_epi32, _mm512_rolv_epi32, _mm512_rorv_epi32, like [0, 1, 31];
    __m512i as u64x8[8], 64 bits:
        _mm512_rol_epi64, _mm512_ror_epi64, _mm512_rolv_epi64, _mm512_rorv_epi64, like [0, 1, 63];
}

promise_lanes! {
    [if has_avx512]
    /// Eight bits of the number with eight bytes that a lane is in, from the place in `places` on.
    /// Bit 0 comes after bit 63.
    fn _mm512_multishift_epi64_epi8(places: __m512i, value: __m512i) -> __m512i: u8x64[i < 64] = {
        u64x8(value)[i / 8].rotate_right((u8x64(places)[i] % 64) as u32) as u8
    }
    /// Multiplies the four bytes of each lane, those of `right` having a sign, and adds the
    /// products to that of `sum`.
    fn _mm512_dpbusd_epi32(
        sum: __m512i,
        left: __m512i,
        right: __m512i,
    ) -> __m512i: i32x16[i < 16] = {
        i32x16(sum)[i].wrapping_add(
            (u8x64(left)[4 * i] as ExactNumber * i8x64(right)[4 * i] as ExactNumber
            + u8x64(left)[4 * i + 1] as ExactNumber * i8x64(right)[4 * i + 1] as ExactNumber
            + u8x64(left)[4 * i + 2] as ExactNumber * i8x64(right)[4 * i + 2] as ExactNumber
            + u8x64(left)[4 * i + 3] as ExactNumber * i8x64(right)[4 * i + 3] as ExactNumber) as i32,
        )
    }
}
