//! Makes eight bits of what the comparisons of aarch64 give.

#[cfg(verus_only)]
use crate::pipeline::column::is_marked;
#[cfg(verus_only)]
use crate::simd::neon::{u16x8, u32x4, u64x2};
use crate::simd::neon::{
    uint64x2_t, vaddvq_u16, vandq_u16, vld1q_u16, vreinterpretq_u16_u32, vreinterpretq_u32_u64,
    vuzp1q_u16, vuzp1q_u32,
};
use vstd::prelude::*;

verus! {

/// Whether all bits of each lane are set, or none.
pub open spec fn has_marks(register: uint64x2_t) -> bool {
    forall|i: int| 0 <= i < 2 ==> #[trigger] u64x2(register)[i] == 0 || u64x2(register)[i] == u64::MAX
}

/// The bits for eight rows, of which each register has two.
#[inline(always)]
pub fn collect_marks(
    first: uint64x2_t,
    second: uint64x2_t,
    third: uint64x2_t,
    fourth: uint64x2_t,
) -> (marks: u8)
    requires
        has_marks(first),
        has_marks(second),
        has_marks(third),
        has_marks(fourth),
    ensures
        forall|i: int|
            0 <= i < 8 ==> #[trigger] is_marked(marks, i) == (u64x2(
                [first, second, third, fourth][i / 2],
            )[i % 2] == u64::MAX),
{
    let bits: [u16; 8] = [1, 2, 4, 8, 16, 32, 64, 128];
    let half = vuzp1q_u32(vreinterpretq_u32_u64(first), vreinterpretq_u32_u64(second));
    let other_half = vuzp1q_u32(vreinterpretq_u32_u64(third), vreinterpretq_u32_u64(fourth));
    let lanes = vuzp1q_u16(vreinterpretq_u16_u32(half), vreinterpretq_u16_u32(other_half));
    let kept = vandq_u16(lanes, vld1q_u16(&bits, 0));
    let marks = vaddvq_u16(kept);
    proof {
        let four = [first, second, third, fourth];
        assert forall|i: int| 0 <= i < 8 implies {
            &&& #[trigger] u16x8(lanes)[i] == 0 || u16x8(lanes)[i] == u16::MAX
            &&& u16x8(lanes)[i] == u16::MAX <==> u64x2(four[i / 2])[i % 2] == u64::MAX
        } by {
            all_or_no_bits_stay(u64x2(four[i / 2])[i % 2]);
            assert(i / 2 == 0 || i / 2 == 1 || i / 2 == 2 || i / 2 == 3);
            let source = if i < 4 { half } else { other_half };
            let lane = i % 4;
            assert(u32x4(source)[lane] == u64x2(four[i / 2])[i % 2] as u32);
            assert(u16x8(lanes)[i] == u32x4(source)[lane] as u16);
        }
        let lane = u16x8(lanes);
        assert(u16x8(kept)[0] == lane[0] & 1);
        assert(u16x8(kept)[1] == lane[1] & 2);
        assert(u16x8(kept)[2] == lane[2] & 4);
        assert(u16x8(kept)[3] == lane[3] & 8);
        assert(u16x8(kept)[4] == lane[4] & 16);
        assert(u16x8(kept)[5] == lane[5] & 32);
        assert(u16x8(kept)[6] == lane[6] & 64);
        assert(u16x8(kept)[7] == lane[7] & 128);
        assert(forall|bits: u16| #![auto] (bits & 1) <= 1 && (bits & 2) <= 2 && (bits & 4) <= 4 && (bits & 8) <= 8
            && (bits & 16) <= 16 && (bits & 32) <= 32 && (bits & 64) <= 64 && (bits & 128) <= 128) by (bit_vector);
        add_marked_bits(lane[0], lane[1], lane[2], lane[3], lane[4], lane[5], lane[6], lane[7], marks);
    }
    marks as u8
}

proof fn all_or_no_bits_stay(lane: u64)
    ensures
        lane == 0 ==> lane as u32 == 0 && (lane as u32) as u16 == 0,
        lane == u64::MAX ==> lane as u32 == u32::MAX && (lane as u32) as u16 == u16::MAX,
{
    assert(u64::MAX as u32 == u32::MAX) by (bit_vector);
    assert(u32::MAX as u16 == u16::MAX) by (bit_vector);
}

/// Adding up the bits of the marked lanes gives a number with just those bits.
proof fn add_marked_bits(
    a: u16,
    b: u16,
    c: u16,
    d: u16,
    e: u16,
    f: u16,
    g: u16,
    h: u16,
    marks: u16,
)
    requires
        a == 0 || a == u16::MAX,
        b == 0 || b == u16::MAX,
        c == 0 || c == u16::MAX,
        d == 0 || d == u16::MAX,
        e == 0 || e == u16::MAX,
        f == 0 || f == u16::MAX,
        g == 0 || g == u16::MAX,
        h == 0 || h == u16::MAX,
        marks == (a & 1) + (b & 2) + (c & 4) + (d & 8) + (e & 16) + (f & 32) + (g & 64) + (h & 128),
    ensures
        ({
            let marks = marks as u8;
            &&& (marks >> 0) & 1 == 1 <==> a == u16::MAX
            &&& (marks >> 1) & 1 == 1 <==> b == u16::MAX
            &&& (marks >> 2) & 1 == 1 <==> c == u16::MAX
            &&& (marks >> 3) & 1 == 1 <==> d == u16::MAX
            &&& (marks >> 4) & 1 == 1 <==> e == u16::MAX
            &&& (marks >> 5) & 1 == 1 <==> f == u16::MAX
            &&& (marks >> 6) & 1 == 1 <==> g == u16::MAX
            &&& (marks >> 7) & 1 == 1 <==> h == u16::MAX
        }),
{
    assert((0u16 & 1) == 0 && (0u16 & 2) == 0 && (0u16 & 4) == 0 && (0u16 & 8) == 0 && (0u16 & 16) == 0
        && (0u16 & 32) == 0 && (0u16 & 64) == 0 && (0u16 & 128) == 0) by (bit_vector);
    assert((u16::MAX & 1) == 1 && (u16::MAX & 2) == 2 && (u16::MAX & 4) == 4 && (u16::MAX & 8) == 8
        && (u16::MAX & 16) == 16 && (u16::MAX & 32) == 32 && (u16::MAX & 64) == 64 && (u16::MAX & 128)
        == 128) by (bit_vector);
    assert({
        let marks = (a & 1) | (b & 2) | (c & 4) | (d & 8) | (e & 16) | (f & 32) | (g & 64) | (h & 128);
        let small = marks as u8;
        &&& marks == add(add(add(add(add(add(add(a & 1, b & 2), c & 4), d & 8), e & 16), f & 32), g & 64), h & 128)
        &&& (small >> 0) & 1 == 1 <==> a == u16::MAX
        &&& (small >> 1) & 1 == 1 <==> b == u16::MAX
        &&& (small >> 2) & 1 == 1 <==> c == u16::MAX
        &&& (small >> 3) & 1 == 1 <==> d == u16::MAX
        &&& (small >> 4) & 1 == 1 <==> e == u16::MAX
        &&& (small >> 5) & 1 == 1 <==> f == u16::MAX
        &&& (small >> 6) & 1 == 1 <==> g == u16::MAX
        &&& (small >> 7) & 1 == 1 <==> h == u16::MAX
    }) by (bit_vector)
        requires
            a == 0 || a == u16::MAX,
            b == 0 || b == u16::MAX,
            c == 0 || c == u16::MAX,
            d == 0 || d == u16::MAX,
            e == 0 || e == u16::MAX,
            f == 0 || f == u16::MAX,
            g == 0 || g == u16::MAX,
            h == 0 || h == u16::MAX,
    ;
}

} // verus!
