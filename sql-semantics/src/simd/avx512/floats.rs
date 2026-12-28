//! Instructions that calculate with floats, and those that round them or turn them into other
//! numbers.

use super::*;
#[cfg(any(test, verus_only))]
use crate::simd::avx2::{f32x8, i32x8, u32x8};
#[cfg(any(test, verus_only))]
use crate::simd::instructions::ExactNumber;
#[cfg(any(test, verus_only))]
use crate::sql::float::*;
#[cfg(test)]
use crate::sql::float::{round_to_float as nearest_float, round_to_single as nearest_single};
#[cfg(any(test, verus_only))]
use crate::sql::float_order::{is_larger_number, is_same_number};

/// How an instruction rounds: to the nearest whole number, and the even one if it is halfway
/// between two.
#[cfg(not(verus_only))]
const TO_EVEN: i32 = arch::_MM_FROUND_TO_NEAREST_INT | arch::_MM_FROUND_NO_EXC;
#[cfg(not(verus_only))]
const DOWN: i32 = arch::_MM_FROUND_TO_NEG_INF | arch::_MM_FROUND_NO_EXC;
#[cfg(not(verus_only))]
const UP: i32 = arch::_MM_FROUND_TO_POS_INF | arch::_MM_FROUND_NO_EXC;
/// Without the digits after the point.
#[cfg(not(verus_only))]
const TO_ZERO: i32 = arch::_MM_FROUND_TO_ZERO | arch::_MM_FROUND_NO_EXC;

promise_float_functions! {
    [if has_avx512]
    __m512d as f64x8[8]:
        _mm512_add_pd(left, right) is add_floats(left, right),
        _mm512_sub_pd(left, right) is subtract_floats(left, right),
        _mm512_mul_pd(left, right) is multiply_floats(left, right),
        _mm512_div_pd(left, right) is divide_floats(left, right),
        _mm512_sqrt_pd(value) is find_float_square_root(value),
        _mm512_floor_pd(value) is round_float_down(value) by {
            arch::_mm512_roundscale_pd::<DOWN>(value)
        },
        _mm512_ceil_pd(value) is round_float_up(value) by {
            arch::_mm512_roundscale_pd::<UP>(value)
        },
        _mm512_trunc_pd(value) is truncate_float(value) by {
            arch::_mm512_roundscale_pd::<TO_ZERO>(value)
        },
        _mm512_roundeven_pd(value) is round_float_to_even(value) by {
            arch::_mm512_roundscale_pd::<TO_EVEN>(value)
        };
    __m512 as f32x16[16]:
        _mm512_add_ps(left, right) is add_singles(left, right),
        _mm512_sub_ps(left, right) is subtract_singles(left, right),
        _mm512_mul_ps(left, right) is multiply_singles(left, right),
        _mm512_div_ps(left, right) is divide_singles(left, right),
        _mm512_sqrt_ps(value) is find_single_square_root(value),
        _mm512_floor_ps(value) is round_single_down(value) by {
            arch::_mm512_roundscale_ps::<DOWN>(value)
        },
        _mm512_ceil_ps(value) is round_single_up(value) by {
            arch::_mm512_roundscale_ps::<UP>(value)
        },
        _mm512_trunc_ps(value) is truncate_single(value) by {
            arch::_mm512_roundscale_ps::<TO_ZERO>(value)
        },
        _mm512_roundeven_ps(value) is round_single_to_even(value) by {
            arch::_mm512_roundscale_ps::<TO_EVEN>(value)
        };
}

promise_float_extremes! {
    [if has_avx512]
    __m512d as f64x8[8]: _mm512_min_pd, _mm512_max_pd;
    __m512 as f32x16[16] through widen_float: _mm512_min_ps, _mm512_max_ps;
}

promise_products_with_sums! {
    [if has_avx512]
    __m512d as f64x8[8] by multiply_and_add_floats and negate_float:
        _mm512_fmadd_pd, _mm512_fmsub_pd, _mm512_fnmadd_pd, _mm512_fnmsub_pd;
    __m512 as f32x16[16] through widen_float by multiply_and_add_singles and negate_single:
        _mm512_fmadd_ps, _mm512_fmsub_ps, _mm512_fnmadd_ps, _mm512_fnmsub_ps;
}

promise_integers_of_floats! {
    [if has_avx512]
    __m512d as f64x8 -> __m512i as i64x8: [i64; 8] by convert_to_i64 or MIN:
        _mm512_cvttpd_epi64, _mm512_cvtpd_epi64 after round_float_to_even;
    __m512d as f64x8 -> __m512i as u64x8: [u64; 8] by convert_to_u64 or MAX:
        _mm512_cvttpd_epu64, _mm512_cvtpd_epu64 after round_float_to_even;
    __m512d as f64x8 -> __m256i as i32x8: [i32; 8] by convert_to_i32 or MIN:
        _mm512_cvttpd_epi32, _mm512_cvtpd_epi32 after round_float_to_even;
    __m512d as f64x8 -> __m256i as u32x8: [u32; 8] by convert_to_u32 or MAX:
        _mm512_cvttpd_epu32, _mm512_cvtpd_epu32 after round_float_to_even;
    __m512 as f32x16 -> __m512i as i32x16: [i32; 16] by convert_to_i32 or MIN:
        _mm512_cvttps_epi32 through widen_float,
        _mm512_cvtps_epi32 after round_single_to_even through widen_float;
    __m512 as f32x16 -> __m512i as u32x16: [u32; 16] by convert_to_u32 or MAX:
        _mm512_cvttps_epu32 through widen_float,
        _mm512_cvtps_epu32 after round_single_to_even through widen_float;
}

promise_lanes! {
    [if has_avx512]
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
    /// The float that is closest to each integer.
    fn _mm512_cvtepi32_ps(value: __m512i) -> __m512: f32x16[i < 16] = {
        nearest_single(i32x16(value)[i] as ExactNumber)
    }
    /// The float that is closest to each integer.
    fn _mm512_cvtepu32_ps(value: __m512i) -> __m512: f32x16[i < 16] = {
        nearest_single(u32x16(value)[i] as ExactNumber)
    }
    /// The float that is closest to each integer.
    fn _mm512_cvtepi64_ps(value: __m512i) -> __m256: f32x8[i < 8] = {
        nearest_single(i64x8(value)[i] as ExactNumber)
    }
    /// The float that is closest to each integer.
    fn _mm512_cvtepu64_ps(value: __m512i) -> __m256: f32x8[i < 8] = {
        nearest_single(u64x8(value)[i] as ExactNumber)
    }
    /// The lanes, each rounded to a smaller float.
    fn _mm512_cvtpd_ps(value: __m512d) -> __m256: f32x8[i < 8] = { narrow_float(f64x8(value)[i]) }
}
