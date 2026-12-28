//! Instructions that calculate with floats, and those that round them or turn them into other
//! numbers.

use super::*;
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
/// Without the digits after the point.
#[cfg(not(verus_only))]
const TO_ZERO: i32 = arch::_MM_FROUND_TO_ZERO | arch::_MM_FROUND_NO_EXC;

promise_float_functions! {
    __m256d as f64x4[4]:
        _mm256_add_pd(left, right) is add_floats(left, right),
        _mm256_sub_pd(left, right) is subtract_floats(left, right),
        _mm256_mul_pd(left, right) is multiply_floats(left, right),
        _mm256_div_pd(left, right) is divide_floats(left, right),
        _mm256_sqrt_pd(value) is find_float_square_root(value),
        _mm256_floor_pd(value) is round_float_down(value),
        _mm256_ceil_pd(value) is round_float_up(value),
        _mm256_trunc_pd(value) is truncate_float(value) by {
            arch::_mm256_round_pd::<TO_ZERO>(value)
        },
        _mm256_roundeven_pd(value) is round_float_to_even(value) by {
            arch::_mm256_round_pd::<TO_EVEN>(value)
        };
    __m256 as f32x8[8]:
        _mm256_add_ps(left, right) is add_singles(left, right),
        _mm256_sub_ps(left, right) is subtract_singles(left, right),
        _mm256_mul_ps(left, right) is multiply_singles(left, right),
        _mm256_div_ps(left, right) is divide_singles(left, right),
        _mm256_sqrt_ps(value) is find_single_square_root(value),
        _mm256_floor_ps(value) is round_single_down(value),
        _mm256_ceil_ps(value) is round_single_up(value),
        _mm256_trunc_ps(value) is truncate_single(value) by {
            arch::_mm256_round_ps::<TO_ZERO>(value)
        },
        _mm256_roundeven_ps(value) is round_single_to_even(value) by {
            arch::_mm256_round_ps::<TO_EVEN>(value)
        };
}

promise_float_extremes! {
    __m256d as f64x4[4]: _mm256_min_pd, _mm256_max_pd;
    __m256 as f32x8[8] through widen_float: _mm256_min_ps, _mm256_max_ps;
}

promise_products_with_sums! {
    __m256d as f64x4[4] by multiply_and_add_floats and negate_float:
        _mm256_fmadd_pd, _mm256_fmsub_pd, _mm256_fnmadd_pd, _mm256_fnmsub_pd;
    __m256 as f32x8[8] through widen_float by multiply_and_add_singles and negate_single:
        _mm256_fmadd_ps, _mm256_fmsub_ps, _mm256_fnmadd_ps, _mm256_fnmsub_ps;
}

promise_integers_of_floats! {
    __m256 as f32x8 -> __m256i as i32x8: [i32; 8] by convert_to_i32 or MIN:
        _mm256_cvttps_epi32 through widen_float,
        _mm256_cvtps_epi32 after round_single_to_even through widen_float;
}

promise_lanes! {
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
    /// The float that is closest to each integer.
    fn _mm256_cvtepi32_ps(value: __m256i) -> __m256: f32x8[i < 8] = {
        nearest_single(i32x8(value)[i] as ExactNumber)
    }
    /// The lanes of `low` and then those of `high`, each rounded to a smaller float.
    fn _mm256_cvtpd_ps_both(low: __m256d, high: __m256d) -> __m256: f32x8[i < 8] = {
        narrow_float(if i < 4 { f64x4(low)[i] } else { f64x4(high)[i - 4] })
    } by {
        arch::_mm256_set_m128(arch::_mm256_cvtpd_ps(high), arch::_mm256_cvtpd_ps(low))
    }
    /// The integers of the numbers of `low` and then those of `high`, without the digits after the
    /// point. All that have none become the smallest integer.
    fn _mm256_cvttpd_epi32_both(low: __m256d, high: __m256d) -> __m256i: i32x8[i < 8] = {
        let whole = convert_to_i32(if i < 4 { f64x4(low)[i] } else { f64x4(high)[i - 4] });
        if whole.is_none() { i32::MIN } else { whole.unwrap() }
    } by {
        arch::_mm256_set_m128i(arch::_mm256_cvttpd_epi32(high), arch::_mm256_cvttpd_epi32(low))
    }
}
