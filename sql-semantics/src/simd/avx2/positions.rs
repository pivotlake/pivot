//! Instructions that read values which are far apart, and those that read or write only some of
//! the values next to each other.

use super::*;

promise_gathers! {
    [i32] at __m256i as i32x8 -> __m256i as i32x8[8]:
        _mm256_i32gather_epi32(values, positions) by {
            arch::_mm256_i32gather_epi32::<4>(values.as_ptr(), positions)
        };
    [u32] at __m256i as i32x8 -> __m256i as u32x8[8]:
        _mm256_i32gather_epu32(values, positions) by {
            arch::_mm256_i32gather_epi32::<4>(values.as_ptr().cast(), positions)
        };
    [f32] at __m256i as i32x8 -> __m256 as f32x8[8]:
        _mm256_i32gather_ps(values, positions) by {
            arch::_mm256_i32gather_ps::<4>(values.as_ptr(), positions)
        };
    [i64] at __m256i as i64x4 -> __m256i as i64x4[4]:
        _mm256_i64gather_epi64(values, positions) by {
            arch::_mm256_i64gather_epi64::<8>(values.as_ptr(), positions)
        };
    [u64] at __m256i as i64x4 -> __m256i as u64x4[4]:
        _mm256_i64gather_epu64(values, positions) by {
            arch::_mm256_i64gather_epi64::<8>(values.as_ptr().cast(), positions)
        };
    [f64] at __m256i as i64x4 -> __m256d as f64x4[4]:
        _mm256_i64gather_pd(values, positions) by {
            arch::_mm256_i64gather_pd::<8>(values.as_ptr(), positions)
        };
    [i64] at __m256i as i32x8 -> __m256i as i64x4[4]:
        _mm256_i32gather_epi64_low(values, positions) by {
            let positions = arch::_mm256_castsi256_si128(positions);
            arch::_mm256_i32gather_epi64::<8>(values.as_ptr(), positions)
        };
    [u64] at __m256i as i32x8 -> __m256i as u64x4[4]:
        _mm256_i32gather_epu64_low(values, positions) by {
            let positions = arch::_mm256_castsi256_si128(positions);
            arch::_mm256_i32gather_epi64::<8>(values.as_ptr().cast(), positions)
        };
    [f64] at __m256i as i32x8 -> __m256d as f64x4[4]:
        _mm256_i32gather_pd_low(values, positions) by {
            let positions = arch::_mm256_castsi256_si128(positions);
            arch::_mm256_i32gather_pd::<8>(values.as_ptr(), positions)
        };
}

promise_marked_memory! {
    /// A value is marked if the first bit of its lane in `marks` is set.
    marks: __m256i, i => { u32x8(marks)[i] >> 31 == 1 };
    [i32] in __m256i as i32x8[8], or 0:
        _mm256_maskload_epi32(from) by { arch::_mm256_maskload_epi32(from.cast(), marks) },
        _mm256_maskstore_epi32(to, value) by {
            arch::_mm256_maskstore_epi32(to.cast(), marks, value)
        };
    [u32] in __m256i as u32x8[8], or 0:
        _mm256_maskload_epu32(from) by { arch::_mm256_maskload_epi32(from.cast(), marks) },
        _mm256_maskstore_epu32(to, value) by {
            arch::_mm256_maskstore_epi32(to.cast(), marks, value)
        };
    [f32] in __m256 as f32x8[8], or 0.0:
        _mm256_maskload_ps(from) by { arch::_mm256_maskload_ps(from, marks) },
        _mm256_maskstore_ps(to, value) by { arch::_mm256_maskstore_ps(to, marks, value) };
}

promise_marked_memory! {
    /// A value is marked if the first bit of its lane in `marks` is set.
    marks: __m256i, i => { u64x4(marks)[i] >> 63 == 1 };
    [i64] in __m256i as i64x4[4], or 0:
        _mm256_maskload_epi64(from) by { arch::_mm256_maskload_epi64(from.cast(), marks) },
        _mm256_maskstore_epi64(to, value) by {
            arch::_mm256_maskstore_epi64(to.cast(), marks, value)
        };
    [u64] in __m256i as u64x4[4], or 0:
        _mm256_maskload_epu64(from) by { arch::_mm256_maskload_epi64(from.cast(), marks) },
        _mm256_maskstore_epu64(to, value) by {
            arch::_mm256_maskstore_epi64(to.cast(), marks, value)
        };
    [f64] in __m256d as f64x4[4], or 0.0:
        _mm256_maskload_pd(from) by { arch::_mm256_maskload_pd(from, marks) },
        _mm256_maskstore_pd(to, value) by { arch::_mm256_maskstore_pd(to, marks, value) };
}
