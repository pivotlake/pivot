//! The steps of the loops on aarch64.

#[cfg(verus_only)]
use crate::examples::many_at_once::find_text::can_start_at;
#[cfg(verus_only)]
use crate::pipeline::column::is_marked;
use crate::simd::marked_rows::neon::collect_marks;
#[cfg(verus_only)]
use crate::simd::marked_rows::neon::has_marks;
#[cfg(verus_only)]
use crate::simd::neon::{f64x2, i64x2, split_marks, u8x16, u64x2};
use crate::simd::neon::{
    float64x2_t, int64x2_t, narrow_marks, uint64x2_t, vaddq_f64, vandq_u8, vandq_u64, vceqq_u8,
    vcgeq_s64, vdupq_n_f64, vdupq_n_s64, vdupq_n_u8, vld1q_f64, vld1q_s64, vld1q_u8, vst1q_f64,
};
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
    let (lows, highs) = (vdupq_n_s64(low), vdupq_n_s64(high));
    let first = compare_two(vld1q_s64(values, start), lows, highs);
    let second = compare_two(vld1q_s64(values, start + 2), lows, highs);
    let third = compare_two(vld1q_s64(values, start + 4), lows, highs);
    let fourth = compare_two(vld1q_s64(values, start + 6), lows, highs);
    let marks = collect_marks(first, second, third, fourth);
    proof {
        assert forall|i: int| 0 <= i < 8 implies #[trigger] is_marked(marks, i) == (low <= values[start
            + i] <= high) by {
            assert(i == 0 || i == 1 || i == 2 || i == 3 || i == 4 || i == 5 || i == 6 || i == 7);
            assert(start + i == start + 2 * (i / 2) + i % 2);
        }
    }
    marks
}

#[inline(always)]
fn compare_two(values: int64x2_t, lows: int64x2_t, highs: int64x2_t) -> (marks: uint64x2_t)
    ensures
        has_marks(marks),
        forall|i: int|
            0 <= i < 2 ==> (#[trigger] u64x2(marks)[i] == u64::MAX <==> i64x2(lows)[i] <= i64x2(
                values,
            )[i] <= i64x2(highs)[i]),
{
    assert(u64::MAX & u64::MAX == u64::MAX && u64::MAX & 0 == 0 && 0 & u64::MAX == 0 && 0u64 & 0 == 0)
        by (bit_vector);
    vandq_u64(vcgeq_s64(values, lows), vcgeq_s64(highs, values))
}

/// Four sums, to each of which one of four values is added at a time.
#[derive(Clone, Copy)]
pub struct FourSums {
    first: float64x2_t,
    second: float64x2_t,
}

impl FourSums {
    pub closed spec fn sum(&self, i: int) -> f64 {
        if i < 2 {
            f64x2(self.first)[i]
        } else {
            f64x2(self.second)[i - 2]
        }
    }

    pub fn zero() -> (sums: Self)
        ensures
            forall|i: int| 0 <= i < 4 ==> #[trigger] sums.sum(i) == 0.0f64,
    {
        FourSums { first: vdupq_n_f64(0.0), second: vdupq_n_f64(0.0) }
    }

    #[inline(always)]
    pub fn add(self, values: &[f64], start: usize) -> (sums: Self)
        requires
            start + 4 <= values.len(),
        ensures
            forall|i: int|
                0 <= i < 4 ==> #[trigger] sums.sum(i) == float_sum(self.sum(i), values[start + i]),
    {
        let first = vaddq_f64(self.first, vld1q_f64(values, start));
        let second = vaddq_f64(self.second, vld1q_f64(values, start + 2));
        let sums = FourSums { first, second };
        proof {
            assert forall|i: int| 0 <= i < 4 implies #[trigger] sums.sum(i) == float_sum(
                self.sum(i),
                values[start + i],
            ) by {
                if i >= 2 {
                    assert(start + i == (start + 2) + (i - 2));
                    assert(f64x2(sums.second)[i - 2] == float_sum(self.sum(i), values[start + i]));
                }
            }
        }
        sums
    }

    pub fn to_array(self) -> (four: [f64; 4])
        ensures
            forall|i: int| 0 <= i < 4 ==> #[trigger] four[i] == self.sum(i),
    {
        let mut four = [0.0f64;4];
        vst1q_f64(&mut four, 0, self.first);
        vst1q_f64(&mut four, 2, self.second);
        proof {
            assert(four[0int + 0] == self.sum(0) && four[0int + 1] == self.sum(1));
            assert(four[2int + 0] == self.sum(2) && four[2int + 1] == self.sum(3));
        }
        four
    }
}

/// At how many places `skip_places` looks.
pub const STEP: usize = 16;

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
    let firsts = vceqq_u8(vld1q_u8(text, place), vdupq_n_u8(first));
    let lasts = vceqq_u8(vld1q_u8(text, place + distance), vdupq_n_u8(last));
    let both = vandq_u8(firsts, lasts);
    let marks = narrow_marks(both);
    let skipped = (marks.trailing_zeros() / 4) as usize;
    proof {
        broadcast use vstd::std_specs::bits::axiom_u64_trailing_zeros;

        assert forall|i: int| place <= i < place + skipped implies !#[trigger] can_start_at(
            text@,
            i,
            first,
            last,
            distance as int,
        ) by {
            let lane = i - place;
            let shift = (4 * lane) as u64;
            assert(split_marks(marks)[lane] == (marks >> shift) & 15);
            no_bits_before_the_first(marks, marks.trailing_zeros() as u64, shift);
            assert(text[place + lane] == text[i] && text[(place + distance) + lane] == text[i + distance]);
            assert((255u8 & 255) == 255 && (255u8 >> 4) as u64 == 15 && (255u8 & 15) as u64 == 15) by (bit_vector);
        }
    }
    skipped
}

/// If the first bit that is set is not among these four, they are 0.
proof fn no_bits_before_the_first(marks: u64, zeros: u64, shift: u64)
    requires
        zeros <= 64,
        shift + 4 <= zeros,
        marks << (64 - zeros) as u64 == 0 || zeros == 0,
    ensures
        (marks >> shift) & 15 == 0,
{
    let up = (64 - zeros) as u64;
    assert((marks >> shift) & 15 == 0) by (bit_vector)
        requires
            zeros <= 64,
            shift + 4 <= zeros,
            up == 64 - zeros,
            marks << up == 0,
    ;
}

} // verus!
