//! Instructions that read or write values which are far apart, and those that read or write only
//! some of the values next to each other.

use super::*;
#[cfg(any(test, verus_only))]
use crate::simd::avx2::{i32x8, u32x8};

promise_gathers! {
    [if has_avx512]
    [i32] at __m512i as i32x16 -> __m512i as i32x16[16]:
        _mm512_i32gather_epi32(values, positions) by {
            arch::_mm512_i32gather_epi32::<4>(positions, values.as_ptr())
        };
    [u32] at __m512i as i32x16 -> __m512i as u32x16[16]:
        _mm512_i32gather_epu32(values, positions) by {
            arch::_mm512_i32gather_epi32::<4>(positions, values.as_ptr().cast())
        };
    [f32] at __m512i as i32x16 -> __m512 as f32x16[16]:
        _mm512_i32gather_ps(values, positions) by {
            arch::_mm512_i32gather_ps::<4>(positions, values.as_ptr())
        };
    [i64] at __m256i as i32x8 -> __m512i as i64x8[8]:
        _mm512_i32gather_epi64(values, positions) by {
            arch::_mm512_i32gather_epi64::<8>(positions, values.as_ptr())
        };
    [u64] at __m256i as i32x8 -> __m512i as u64x8[8]:
        _mm512_i32gather_epu64(values, positions) by {
            arch::_mm512_i32gather_epi64::<8>(positions, values.as_ptr().cast())
        };
    [f64] at __m256i as i32x8 -> __m512d as f64x8[8]:
        _mm512_i32gather_pd(values, positions) by {
            arch::_mm512_i32gather_pd::<8>(positions, values.as_ptr())
        };
    [i64] at __m512i as i64x8 -> __m512i as i64x8[8]:
        _mm512_i64gather_epi64(values, positions) by {
            arch::_mm512_i64gather_epi64::<8>(positions, values.as_ptr())
        };
    [u64] at __m512i as i64x8 -> __m512i as u64x8[8]:
        _mm512_i64gather_epu64(values, positions) by {
            arch::_mm512_i64gather_epi64::<8>(positions, values.as_ptr().cast())
        };
    [f64] at __m512i as i64x8 -> __m512d as f64x8[8]:
        _mm512_i64gather_pd(values, positions) by {
            arch::_mm512_i64gather_pd::<8>(positions, values.as_ptr())
        };
    [i32] at __m512i as i64x8 -> __m256i as i32x8[8]:
        _mm512_i64gather_epi32(values, positions) by {
            arch::_mm512_i64gather_epi32::<4>(positions, values.as_ptr())
        };
    [u32] at __m512i as i64x8 -> __m256i as u32x8[8]:
        _mm512_i64gather_epu32(values, positions) by {
            arch::_mm512_i64gather_epi32::<4>(positions, values.as_ptr().cast())
        };
}

macro_rules! promise_scatters {
    ($(
        [$value:ident] at $positions_type:ident as $positions_view:ident <- $type:ident as $view:ident[$count:literal]:
            $scatter:ident($values:ident, $positions:ident, $register:ident) by $body:block;
    )+) => {
        $(
        declare_instruction! {
            /// Writes each lane to its position. Where several have the same one, the last lane
            /// stays. Nothing checks the bounds while the query runs.
            fn $scatter [] (
                $values: &mut [$value],
                $positions: $positions_type,
                $register: $type,
            ) -> (result: ())
            requires [has_avx512(),] [
                forall|i: int|
                    0 <= i < $count ==> 0 <= #[trigger] $positions_view($positions)[i] < old($values).len(),
            ]
            ensures [
                final($values).len() == old($values).len(),
                forall|i: int|
                    0 <= i < $count && (forall|j: int|
                        i < j < $count ==> #[trigger] $positions_view($positions)[j]
                            != $positions_view($positions)[i]) ==> #[trigger] $view($register)[i]
                        == final($values)[$positions_view($positions)[i] as int],
                forall|place: int|
                    0 <= place < old($values).len() && (forall|i: int|
                        0 <= i < $count ==> #[trigger] $positions_view($positions)[i] != place)
                        ==> #[trigger] final($values)[place] == old($values)[place],
            ]
            $body
        }

        #[cfg(test)]
        mod $scatter {
            use super::*;
            use crate::simd::instructions::registers::{ROUNDS, Random, SameBits};

            #[test]
            fn keeps_its_promise() {
                if !has_avx512() {
                    return;
                }
                let mut random = Random::new();
                for _ in 0..ROUNDS {
                    let values: [$value; 64 / size_of::<$value>()] = random.create_register();
                    // SAFETY: a register can have any bits.
                    let positions: $positions_type = unsafe {
                        std::mem::transmute($positions_view(random.create_register())
                            .map(|position| position.rem_euclid(values.len() as _)))
                    };
                    let register: $type = random.create_register();
                    let mut written = values;

                    super::$scatter(&mut written, positions, register);

                    let positions = $positions_view(positions).map(|position| position as usize);
                    for place in 0..values.len() {
                        let promised = match (0..$count).rfind(|i| positions[*i] == place) {
                            Some(i) => $view(register)[i],
                            None => values[place],
                        };
                        assert!(written[place].has_same_bits(promised), "place {}", place);
                    }
                }
            }
        }
        )+
    };
}

promise_scatters! {
    [i32] at __m512i as i32x16 <- __m512i as i32x16[16]:
        _mm512_i32scatter_epi32(values, positions, register) by {
            arch::_mm512_i32scatter_epi32::<4>(values.as_mut_ptr(), positions, register)
        };
    [u32] at __m512i as i32x16 <- __m512i as u32x16[16]:
        _mm512_i32scatter_epu32(values, positions, register) by {
            arch::_mm512_i32scatter_epi32::<4>(values.as_mut_ptr().cast(), positions, register)
        };
    [f32] at __m512i as i32x16 <- __m512 as f32x16[16]:
        _mm512_i32scatter_ps(values, positions, register) by {
            arch::_mm512_i32scatter_ps::<4>(values.as_mut_ptr(), positions, register)
        };
    [i64] at __m256i as i32x8 <- __m512i as i64x8[8]:
        _mm512_i32scatter_epi64(values, positions, register) by {
            arch::_mm512_i32scatter_epi64::<8>(values.as_mut_ptr(), positions, register)
        };
    [u64] at __m256i as i32x8 <- __m512i as u64x8[8]:
        _mm512_i32scatter_epu64(values, positions, register) by {
            arch::_mm512_i32scatter_epi64::<8>(values.as_mut_ptr().cast(), positions, register)
        };
    [f64] at __m256i as i32x8 <- __m512d as f64x8[8]:
        _mm512_i32scatter_pd(values, positions, register) by {
            arch::_mm512_i32scatter_pd::<8>(values.as_mut_ptr(), positions, register)
        };
    [i64] at __m512i as i64x8 <- __m512i as i64x8[8]:
        _mm512_i64scatter_epi64(values, positions, register) by {
            arch::_mm512_i64scatter_epi64::<8>(values.as_mut_ptr(), positions, register)
        };
    [u64] at __m512i as i64x8 <- __m512i as u64x8[8]:
        _mm512_i64scatter_epu64(values, positions, register) by {
            arch::_mm512_i64scatter_epi64::<8>(values.as_mut_ptr().cast(), positions, register)
        };
    [f64] at __m512i as i64x8 <- __m512d as f64x8[8]:
        _mm512_i64scatter_pd(values, positions, register) by {
            arch::_mm512_i64scatter_pd::<8>(values.as_mut_ptr(), positions, register)
        };
}

promise_marked_memory! {
    [if has_avx512]
    /// A value is marked if the bit of its lane in `marks` is set.
    marks: u64, i => { bits_of_u64(marks)[i] };
    [i8] in __m512i as i8x64[64], or 0:
        _mm512_maskz_loadu_epi8(from) by { arch::_mm512_maskz_loadu_epi8(marks, from) },
        _mm512_mask_storeu_epi8(to, value) by { arch::_mm512_mask_storeu_epi8(to, marks, value) };
    [u8] in __m512i as u8x64[64], or 0:
        _mm512_maskz_loadu_epu8(from) by { arch::_mm512_maskz_loadu_epi8(marks, from.cast()) },
        _mm512_mask_storeu_epu8(to, value) by {
            arch::_mm512_mask_storeu_epi8(to.cast(), marks, value)
        };
}

promise_marked_memory! {
    [if has_avx512]
    /// A value is marked if the bit of its lane in `marks` is set.
    marks: u32, i => { bits_of_u32(marks)[i] };
    [i16] in __m512i as i16x32[32], or 0:
        _mm512_maskz_loadu_epi16(from) by { arch::_mm512_maskz_loadu_epi16(marks, from) },
        _mm512_mask_storeu_epi16(to, value) by { arch::_mm512_mask_storeu_epi16(to, marks, value) };
    [u16] in __m512i as u16x32[32], or 0:
        _mm512_maskz_loadu_epu16(from) by { arch::_mm512_maskz_loadu_epi16(marks, from.cast()) },
        _mm512_mask_storeu_epu16(to, value) by {
            arch::_mm512_mask_storeu_epi16(to.cast(), marks, value)
        };
}

promise_marked_memory! {
    [if has_avx512]
    /// A value is marked if the bit of its lane in `marks` is set.
    marks: u16, i => { bits_of_u16(marks)[i] };
    [i32] in __m512i as i32x16[16], or 0:
        _mm512_maskz_loadu_epi32(from) by { arch::_mm512_maskz_loadu_epi32(marks, from) },
        _mm512_mask_storeu_epi32(to, value) by { arch::_mm512_mask_storeu_epi32(to, marks, value) };
    [u32] in __m512i as u32x16[16], or 0:
        _mm512_maskz_loadu_epu32(from) by { arch::_mm512_maskz_loadu_epi32(marks, from.cast()) },
        _mm512_mask_storeu_epu32(to, value) by {
            arch::_mm512_mask_storeu_epi32(to.cast(), marks, value)
        };
    [f32] in __m512 as f32x16[16], or 0.0:
        _mm512_maskz_loadu_ps(from) by { arch::_mm512_maskz_loadu_ps(marks, from) },
        _mm512_mask_storeu_ps(to, value) by { arch::_mm512_mask_storeu_ps(to, marks, value) };
}

promise_marked_memory! {
    [if has_avx512]
    /// A value is marked if the bit of its lane in `marks` is set.
    marks: u8, i => { bits_of_u8(marks)[i] };
    [i64] in __m512i as i64x8[8], or 0:
        _mm512_maskz_loadu_epi64(from) by { arch::_mm512_maskz_loadu_epi64(marks, from) },
        _mm512_mask_storeu_epi64(to, value) by { arch::_mm512_mask_storeu_epi64(to, marks, value) };
    [u64] in __m512i as u64x8[8], or 0:
        _mm512_maskz_loadu_epu64(from) by { arch::_mm512_maskz_loadu_epi64(marks, from.cast()) },
        _mm512_mask_storeu_epu64(to, value) by {
            arch::_mm512_mask_storeu_epi64(to.cast(), marks, value)
        };
    [f64] in __m512d as f64x8[8], or 0.0:
        _mm512_maskz_loadu_pd(from) by { arch::_mm512_maskz_loadu_pd(marks, from) },
        _mm512_mask_storeu_pd(to, value) by { arch::_mm512_mask_storeu_pd(to, marks, value) };
}
