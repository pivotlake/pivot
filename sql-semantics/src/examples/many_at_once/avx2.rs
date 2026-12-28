//! The steps of the loops on x86_64.

#[cfg(verus_only)]
use crate::examples::many_at_once::find_text::can_start_at;
#[cfg(verus_only)]
use crate::pipeline::column::is_marked;
use crate::simd::avx2::{
    __m256d, __m256i, _mm256_add_pd, _mm256_and_epi8, _mm256_andnot_epi64, _mm256_cmpeq_epu8,
    _mm256_cmpgt_epi64, _mm256_loadu_epi64, _mm256_loadu_epu8, _mm256_loadu_pd,
    _mm256_movemask_epi8, _mm256_or_epi64, _mm256_set1_epi64x, _mm256_set1_epu8, _mm256_set1_epu64,
    _mm256_set1_pd, _mm256_storeu_pd,
};
#[cfg(verus_only)]
use crate::simd::avx2::{f64x4, i64x4, u8x32, u64x4};
#[cfg(verus_only)]
use crate::simd::bits::bits_of_u32;
use crate::simd::marked_rows::avx2::collect_marks;
#[cfg(verus_only)]
use crate::simd::marked_rows::avx2::has_marks;
#[cfg(verus_only)]
use crate::sql::float::float_sum;
use vstd::prelude::*;

verus! {

/// Marks which of the eight values from `start` on are from `low` up to `high`.
#[inline(always)]
pub fn mark_in_range(values: &[i64], start: usize, low: i64, high: i64) -> (marks: u8)
    requires
        start + 8 <= values.len(),
    ensures
        forall|i: int|
            0 <= i < 8 ==> #[trigger] is_marked(marks, i) == (low <= values[start + i] <= high),
{
    let (lows, highs) = (_mm256_set1_epi64x(low), _mm256_set1_epi64x(high));
    let first = compare_four(_mm256_loadu_epi64(values, start), lows, highs);
    let second = compare_four(_mm256_loadu_epi64(values, start + 4), lows, highs);
    let marks = collect_marks(first, second);
    proof {
        assert forall|i: int| 0 <= i < 8 implies #[trigger] is_marked(marks, i) == (low <= values[start
            + i] <= high) by {
            assert(i == 0 || i == 1 || i == 2 || i == 3 || i == 4 || i == 5 || i == 6 || i == 7);
            assert(start + i == start + 4 * (i / 4) + i % 4);
        }
    }
    marks
}

/// There is no instruction for "at least", so this marks the values that are not outside.
#[inline(always)]
fn compare_four(values: __m256i, lows: __m256i, highs: __m256i) -> (marks: __m256i)
    ensures
        has_marks(marks),
        forall|i: int|
            0 <= i < 4 ==> (#[trigger] u64x4(marks)[i] == u64::MAX <==> i64x4(lows)[i] <= i64x4(
                values,
            )[i] <= i64x4(highs)[i]),
{
    assert(forall|outside: u64| outside == 0 || outside == u64::MAX ==> #[trigger] (!outside
        & u64::MAX) == !outside) by (bit_vector);
    assert(!0u64 == u64::MAX && !u64::MAX == 0 && 0u64 | 0 == 0 && 0 | u64::MAX == u64::MAX && u64::MAX
        | 0 == u64::MAX && u64::MAX | u64::MAX == u64::MAX) by (bit_vector);
    let outside = _mm256_or_epi64(_mm256_cmpgt_epi64(lows, values), _mm256_cmpgt_epi64(values, highs));
    _mm256_andnot_epi64(outside, _mm256_set1_epu64(u64::MAX))
}

/// Four sums, to each of which one of four values is added at a time.
#[derive(Clone, Copy)]
pub struct FourSums {
    sums: __m256d,
}

impl FourSums {
    pub closed spec fn sum(&self, i: int) -> f64 {
        f64x4(self.sums)[i]
    }

    pub fn zero() -> (sums: Self)
        ensures
            forall|i: int| 0 <= i < 4 ==> #[trigger] sums.sum(i) == 0.0f64,
    {
        FourSums { sums: _mm256_set1_pd(0.0) }
    }

    #[inline(always)]
    pub fn add(self, values: &[f64], start: usize) -> (sums: Self)
        requires
            start + 4 <= values.len(),
        ensures
            forall|i: int|
                0 <= i < 4 ==> #[trigger] sums.sum(i) == float_sum(self.sum(i), values[start + i]),
    {
        FourSums { sums: _mm256_add_pd(self.sums, _mm256_loadu_pd(values, start)) }
    }

    pub fn to_array(self) -> (four: [f64; 4])
        ensures
            forall|i: int| 0 <= i < 4 ==> #[trigger] four[i] == self.sum(i),
    {
        let mut four = [0.0f64;4];
        _mm256_storeu_pd(&mut four, 0, self.sums);
        assert forall|i: int| 0 <= i < 4 implies #[trigger] four[i] == self.sum(i) by {
            assert(four[0int + i] == f64x4(self.sums)[i]);
        }
        four
    }
}

/// At how many places `skip_places` looks.
pub const STEP: usize = 32;

/// How many places, from `place` on, are before the first one where a text can start that has
/// these bytes `distance` apart.
#[inline(always)]
pub fn skip_places(text: &[u8], place: usize, first: u8, last: u8, distance: usize) -> (skipped: usize)
    requires
        place + distance + STEP <= text.len() <= usize::MAX,
    ensures
        skipped <= STEP,
        forall|i: int|
            place <= i < place + skipped ==> !#[trigger] can_start_at(
                text@,
                i,
                first,
                last,
                distance as int,
            ),
{
    let firsts = _mm256_cmpeq_epu8(_mm256_loadu_epu8(text, place), _mm256_set1_epu8(first));
    let lasts = _mm256_cmpeq_epu8(_mm256_loadu_epu8(text, place + distance), _mm256_set1_epu8(last));
    let both = _mm256_and_epi8(firsts, lasts);
    let marks = _mm256_movemask_epi8(both);
    let skipped = marks.trailing_zeros() as usize;
    proof {
        broadcast use vstd::std_specs::bits::axiom_u32_trailing_zeros;

        assert forall|i: int| place <= i < place + skipped implies !#[trigger] can_start_at(
            text@,
            i,
            first,
            last,
            distance as int,
        ) by {
            let lane = i - place;
            assert(bits_of_u32(marks)[lane] == ((marks >> lane as u32) & 1 == 1));
            assert(text[place + lane] == text[i] && text[(place + distance) + lane] == text[i + distance]);
            assert((255u8 & 255) == 255 && 255u8 >> 7 == 1) by (bit_vector);
        }
    }
    skipped
}

} // verus!
