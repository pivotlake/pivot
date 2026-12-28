//! Instructions that mark lanes, and those that choose by such marks.

use super::*;
#[cfg(any(test, verus_only))]
use crate::simd::float_order::{is_larger_number, is_same_number};
#[cfg(any(test, verus_only))]
use crate::sql::float::widen_float;

macro_rules! promise_marks {
    ($(
        $type:ident as $view:ident[$count:literal] -> $marks:ident as $bits:ident:
            $equal:ident, $larger:ident, $at_least:ident;
    )+) => {
        promise_lanes! { [if has_avx512] $(
            /// Marks the lanes where `left` is the same as `right`.
            fn $equal(left: $type, right: $type) -> $marks: $bits[i < $count] = {
                $view(left)[i] == $view(right)[i]
            }
            /// Marks the lanes where `left` is larger than `right`.
            fn $larger(left: $type, right: $type) -> $marks: $bits[i < $count] = {
                $view(left)[i] > $view(right)[i]
            }
            /// Marks the lanes where `left` is at least `right`.
            fn $at_least(left: $type, right: $type) -> $marks: $bits[i < $count] = {
                $view(left)[i] >= $view(right)[i]
            }
        )+ }
    };
}

promise_marks! {
    __m512i as i8x64[64] -> u64 as bits_of_u64:
        _mm512_cmpeq_epi8_mask, _mm512_cmpgt_epi8_mask, _mm512_cmpge_epi8_mask;
    __m512i as i16x32[32] -> u32 as bits_of_u32:
        _mm512_cmpeq_epi16_mask, _mm512_cmpgt_epi16_mask, _mm512_cmpge_epi16_mask;
    __m512i as i32x16[16] -> u16 as bits_of_u16:
        _mm512_cmpeq_epi32_mask, _mm512_cmpgt_epi32_mask, _mm512_cmpge_epi32_mask;
    __m512i as i64x8[8] -> u8 as bits_of_u8:
        _mm512_cmpeq_epi64_mask, _mm512_cmpgt_epi64_mask, _mm512_cmpge_epi64_mask;
    __m512i as u8x64[64] -> u64 as bits_of_u64:
        _mm512_cmpeq_epu8_mask, _mm512_cmpgt_epu8_mask, _mm512_cmpge_epu8_mask;
    __m512i as u16x32[32] -> u32 as bits_of_u32:
        _mm512_cmpeq_epu16_mask, _mm512_cmpgt_epu16_mask, _mm512_cmpge_epu16_mask;
    __m512i as u32x16[16] -> u16 as bits_of_u16:
        _mm512_cmpeq_epu32_mask, _mm512_cmpgt_epu32_mask, _mm512_cmpge_epu32_mask;
    __m512i as u64x8[8] -> u8 as bits_of_u8:
        _mm512_cmpeq_epu64_mask, _mm512_cmpgt_epu64_mask, _mm512_cmpge_epu64_mask;
}

macro_rules! promise_choices {
    ($(
        $marks:ident as $bits:ident, $type:ident as $view:ident[$count:literal]:
            $choose:ident $(, $have_common_bits:ident)?;
    )+) => {
        promise_lanes! { [if has_avx512] $(
            /// The lanes of `chosen` where `marks` has a bit set, and those of `other` elsewhere.
            fn $choose(marks: $marks, other: $type, chosen: $type) -> $type: $view[i < $count] = {
                if $bits(marks)[i] { $view(chosen)[i] } else { $view(other)[i] }
            }
            $(
            /// Marks the lanes where `left` and `right` have a bit in common.
            fn $have_common_bits(left: $type, right: $type) -> $marks: $bits[i < $count] = {
                $view(left)[i] & $view(right)[i] != 0
            }
            )?
        )+ }
    };
}

promise_choices! {
    u64 as bits_of_u64, __m512i as u8x64[64]: _mm512_mask_blend_epi8, _mm512_test_epi8_mask;
    u32 as bits_of_u32, __m512i as u16x32[32]: _mm512_mask_blend_epi16, _mm512_test_epi16_mask;
    u16 as bits_of_u16, __m512i as u32x16[16]: _mm512_mask_blend_epi32, _mm512_test_epi32_mask;
    u8 as bits_of_u8, __m512i as u64x8[8]: _mm512_mask_blend_epi64, _mm512_test_epi64_mask;
    u16 as bits_of_u16, __m512 as f32x16[16]: _mm512_mask_blend_ps;
    u8 as bits_of_u8, __m512d as f64x8[8]: _mm512_mask_blend_pd;
}

promise_lanes! {
    [if has_avx512]
    /// Marks the lanes where both are the same number.
    fn _mm512_cmpeq_pd_mask(left: __m512d, right: __m512d) -> u8: bits_of_u8[i < 8] = {
        is_same_number(f64x8(left)[i], f64x8(right)[i])
    } by {
        arch::_mm512_cmp_pd_mask::<{ arch::_CMP_EQ_OQ }>(left, right)
    }
    /// Marks the lanes where `left` is the larger number.
    fn _mm512_cmpgt_pd_mask(left: __m512d, right: __m512d) -> u8: bits_of_u8[i < 8] = {
        is_larger_number(f64x8(left)[i], f64x8(right)[i])
    } by {
        arch::_mm512_cmp_pd_mask::<{ arch::_CMP_GT_OQ }>(left, right)
    }
    /// Marks the lanes where `left` is the larger number or the same.
    fn _mm512_cmpge_pd_mask(left: __m512d, right: __m512d) -> u8: bits_of_u8[i < 8] = {
        is_larger_number(f64x8(left)[i], f64x8(right)[i])
            || is_same_number(f64x8(left)[i], f64x8(right)[i])
    } by {
        arch::_mm512_cmp_pd_mask::<{ arch::_CMP_GE_OQ }>(left, right)
    }
    /// Marks the lanes where both are the same number.
    fn _mm512_cmpeq_ps_mask(left: __m512, right: __m512) -> u16: bits_of_u16[i < 16] = {
        is_same_number(widen_float(f32x16(left)[i]), widen_float(f32x16(right)[i]))
    } by {
        arch::_mm512_cmp_ps_mask::<{ arch::_CMP_EQ_OQ }>(left, right)
    }
    /// Marks the lanes where `left` is the larger number.
    fn _mm512_cmpgt_ps_mask(left: __m512, right: __m512) -> u16: bits_of_u16[i < 16] = {
        is_larger_number(widen_float(f32x16(left)[i]), widen_float(f32x16(right)[i]))
    } by {
        arch::_mm512_cmp_ps_mask::<{ arch::_CMP_GT_OQ }>(left, right)
    }
    /// Marks the lanes where `left` is the larger number or the same.
    fn _mm512_cmpge_ps_mask(left: __m512, right: __m512) -> u16: bits_of_u16[i < 16] = {
        let (left, right) = (widen_float(f32x16(left)[i]), widen_float(f32x16(right)[i]));
        is_larger_number(left, right) || is_same_number(left, right)
    } by {
        arch::_mm512_cmp_ps_mask::<{ arch::_CMP_GE_OQ }>(left, right)
    }
}
