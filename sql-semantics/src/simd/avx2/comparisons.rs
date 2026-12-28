//! Instructions that mark lanes, and those that choose by such marks.

use super::*;
#[cfg(any(test, verus_only))]
use crate::simd::bits::bits_of_u32;
#[cfg(any(test, verus_only))]
use crate::simd::float_order::{is_larger_number, is_same_number};
#[cfg(any(test, verus_only))]
use crate::sql::float::widen_float;

promise_comparisons! {
    __m256i as i8x32 -> __m256i as u8x32: [u8; 32]: _mm256_cmpeq_epi8, _mm256_cmpgt_epi8;
    __m256i as i16x16 -> __m256i as u16x16: [u16; 16]: _mm256_cmpeq_epi16, _mm256_cmpgt_epi16;
    __m256i as i32x8 -> __m256i as u32x8: [u32; 8]: _mm256_cmpeq_epi32, _mm256_cmpgt_epi32;
    __m256i as i64x4 -> __m256i as u64x4: [u64; 4]: _mm256_cmpeq_epi64, _mm256_cmpgt_epi64;
}

macro_rules! promise_unsigned_comparisons {
    ($($type:ident as $view:ident: [$bits:ident; $count:literal]: $equal:ident by $arch_equal:ident;)+) => {
        promise_lanes! { $(
            /// All bits of a lane are set where `left` is the same as `right`.
            fn $equal(left: $type, right: $type) -> $type: $view[i < $count] = {
                if $view(left)[i] == $view(right)[i] { $bits::MAX } else { 0 }
            } by {
                arch::$arch_equal(left, right)
            }
        )+ }
    };
}

promise_unsigned_comparisons! {
    __m256i as u8x32: [u8; 32]: _mm256_cmpeq_epu8 by _mm256_cmpeq_epi8;
    __m256i as u16x16: [u16; 16]: _mm256_cmpeq_epu16 by _mm256_cmpeq_epi16;
    __m256i as u32x8: [u32; 8]: _mm256_cmpeq_epu32 by _mm256_cmpeq_epi32;
    __m256i as u64x4: [u64; 4]: _mm256_cmpeq_epu64 by _mm256_cmpeq_epi64;
}

promise_lanes! {
    /// All bits of a lane are set where both are the same number.
    fn _mm256_cmpeq_pd(left: __m256d, right: __m256d) -> __m256i: u64x4[i < 4] = {
        if is_same_number(f64x4(left)[i], f64x4(right)[i]) { u64::MAX } else { 0 }
    } by {
        arch::_mm256_castpd_si256(arch::_mm256_cmp_pd::<{ arch::_CMP_EQ_OQ }>(left, right))
    }
    /// All bits of a lane are set where `left` is the larger number.
    fn _mm256_cmpgt_pd(left: __m256d, right: __m256d) -> __m256i: u64x4[i < 4] = {
        if is_larger_number(f64x4(left)[i], f64x4(right)[i]) { u64::MAX } else { 0 }
    } by {
        arch::_mm256_castpd_si256(arch::_mm256_cmp_pd::<{ arch::_CMP_GT_OQ }>(left, right))
    }
    /// All bits of a lane are set where `left` is the larger number or the same.
    fn _mm256_cmpge_pd(left: __m256d, right: __m256d) -> __m256i: u64x4[i < 4] = {
        if is_larger_number(f64x4(left)[i], f64x4(right)[i])
            || is_same_number(f64x4(left)[i], f64x4(right)[i])
        {
            u64::MAX
        } else {
            0
        }
    } by {
        arch::_mm256_castpd_si256(arch::_mm256_cmp_pd::<{ arch::_CMP_GE_OQ }>(left, right))
    }
    /// All bits of a lane are set where both are the same number.
    fn _mm256_cmpeq_ps(left: __m256, right: __m256) -> __m256i: u32x8[i < 8] = {
        let (left, right) = (widen_float(f32x8(left)[i]), widen_float(f32x8(right)[i]));
        if is_same_number(left, right) { u32::MAX } else { 0 }
    } by {
        arch::_mm256_castps_si256(arch::_mm256_cmp_ps::<{ arch::_CMP_EQ_OQ }>(left, right))
    }
    /// All bits of a lane are set where `left` is the larger number.
    fn _mm256_cmpgt_ps(left: __m256, right: __m256) -> __m256i: u32x8[i < 8] = {
        let (left, right) = (widen_float(f32x8(left)[i]), widen_float(f32x8(right)[i]));
        if is_larger_number(left, right) { u32::MAX } else { 0 }
    } by {
        arch::_mm256_castps_si256(arch::_mm256_cmp_ps::<{ arch::_CMP_GT_OQ }>(left, right))
    }
    /// All bits of a lane are set where `left` is the larger number or the same.
    fn _mm256_cmpge_ps(left: __m256, right: __m256) -> __m256i: u32x8[i < 8] = {
        let (left, right) = (widen_float(f32x8(left)[i]), widen_float(f32x8(right)[i]));
        if is_larger_number(left, right) || is_same_number(left, right) { u32::MAX } else { 0 }
    } by {
        arch::_mm256_castps_si256(arch::_mm256_cmp_ps::<{ arch::_CMP_GE_OQ }>(left, right))
    }
    /// The lanes of `chosen` where the first bit of `marks` is set, and those of `other` elsewhere.
    fn _mm256_blendv_pd(
        other: __m256d,
        chosen: __m256d,
        marks: __m256i,
    ) -> __m256d: f64x4[i < 4] = {
        if u64x4(marks)[i] >> 63 == 1 { f64x4(chosen)[i] } else { f64x4(other)[i] }
    } by {
        arch::_mm256_blendv_pd(other, chosen, arch::_mm256_castsi256_pd(marks))
    }
    /// The lanes of `chosen` where the first bit of `marks` is set, and those of `other` elsewhere.
    fn _mm256_blendv_epi64(
        other: __m256i,
        chosen: __m256i,
        marks: __m256i,
    ) -> __m256i: u64x4[i < 4] = {
        if u64x4(marks)[i] >> 63 == 1 { u64x4(chosen)[i] } else { u64x4(other)[i] }
    } by {
        arch::_mm256_castpd_si256(
            arch::_mm256_blendv_pd(
                arch::_mm256_castsi256_pd(other),
                arch::_mm256_castsi256_pd(chosen),
                arch::_mm256_castsi256_pd(marks),
            ),
        )
    }
    /// The lanes of `chosen` where the first bit of `marks` is set, and those of `other` elsewhere.
    fn _mm256_blendv_epi32(
        other: __m256i,
        chosen: __m256i,
        marks: __m256i,
    ) -> __m256i: u32x8[i < 8] = {
        if u32x8(marks)[i] >> 31 == 1 { u32x8(chosen)[i] } else { u32x8(other)[i] }
    } by {
        arch::_mm256_castps_si256(
            arch::_mm256_blendv_ps(
                arch::_mm256_castsi256_ps(other),
                arch::_mm256_castsi256_ps(chosen),
                arch::_mm256_castsi256_ps(marks),
            ),
        )
    }
    /// The lanes of `chosen` where the first bit of `marks` is set, and those of `other` elsewhere.
    fn _mm256_blendv_epi8(
        other: __m256i,
        chosen: __m256i,
        marks: __m256i,
    ) -> __m256i: u8x32[i < 32] = {
        if u8x32(marks)[i] >> 7 == 1 { u8x32(chosen)[i] } else { u8x32(other)[i] }
    }
    /// The first bit of each lane. The least significant bit is that of the first lane.
    fn _mm256_movemask_epi64(marks: __m256i) -> u32: bits_of_u32[i < 32] = {
        i < 4 && u64x4(marks)[i] >> 63 == 1
    } by {
        arch::_mm256_movemask_pd(arch::_mm256_castsi256_pd(marks)) as u32
    }
    /// The first bit of each lane. The least significant bit is that of the first lane.
    fn _mm256_movemask_epi32(marks: __m256i) -> u32: bits_of_u32[i < 32] = {
        i < 8 && u32x8(marks)[i] >> 31 == 1
    } by {
        arch::_mm256_movemask_ps(arch::_mm256_castsi256_ps(marks)) as u32
    }
    /// The first bit of each lane. The least significant bit is that of the first lane.
    fn _mm256_movemask_epi8(marks: __m256i) -> u32: bits_of_u32[i < 32] = {
        u8x32(marks)[i] >> 7 == 1
    } by {
        arch::_mm256_movemask_epi8(marks) as u32
    }
}
