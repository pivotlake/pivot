//! Makes eight bits of what the comparisons of x86_64 give.

#[cfg(verus_only)]
use crate::pipeline::column::is_marked;
#[cfg(verus_only)]
use crate::simd::avx2::u64x4;
use crate::simd::avx2::{__m256i, _mm256_movemask_epi64};
#[cfg(verus_only)]
use crate::simd::bits::bits_of_u32;
use vstd::prelude::*;

verus! {

/// Whether all bits of each lane are set, or none.
pub open spec fn has_marks(register: __m256i) -> bool {
    forall|i: int| 0 <= i < 4 ==> #[trigger] u64x4(register)[i] == 0 || u64x4(register)[i] == u64::MAX
}

/// The bits for eight rows, of which each register has four.
#[inline(always)]
pub fn collect_marks(first: __m256i, second: __m256i) -> (marks: u8)
    requires
        has_marks(first),
        has_marks(second),
    ensures
        forall|i: int|
            0 <= i < 8 ==> #[trigger] is_marked(marks, i) == (u64x4([first, second][i / 4])[i % 4]
                == u64::MAX),
{
    let (low, high) = (_mm256_movemask_epi64(first), _mm256_movemask_epi64(second));
    let marks = (low | (high << 4)) as u8;
    proof {
        assert(0u64 >> 63 == 0 && u64::MAX >> 63 == 1) by (bit_vector);
        assert forall|i: int| 0 <= i < 8 implies #[trigger] is_marked(marks, i) == (u64x4(
            [first, second][i / 4],
        )[i % 4] == u64::MAX) by {
            let marked = |bits: u32, i: int| bits_of_u32(bits)[i];
            assert(i % 4 == 0 || i % 4 == 1 || i % 4 == 2 || i % 4 == 3);
            assert(marked(low, i) == bits_of_u32(low)[i] && marked(high, i % 4) == bits_of_u32(high)[i % 4]);
            assert(marked(low, i % 4) == bits_of_u32(low)[i % 4]);
            let row = i as u8;
            four_bits_of_each(low, high, row);
        }
    }
    marks
}

/// Which bits the number has that takes four bits from `low` and then four from `high`.
proof fn four_bits_of_each(low: u32, high: u32, i: u8)
    requires
        i < 8,
        i >= 4 ==> (low >> i as u32) & 1 != 1,
    ensures
        i < 4 ==> ((((low | (high << 4)) as u8) >> i) & 1 == 1 <==> (low >> i as u32) & 1 == 1),
        i >= 4 ==> ((((low | (high << 4)) as u8) >> i) & 1 == 1 <==> (high >> (i - 4) as u32) & 1 == 1),
{
    assert(i < 4 ==> ((((low | (high << 4)) as u8) >> i) & 1 == 1 <==> (low >> i as u32) & 1 == 1)) by (bit_vector);
    if i >= 4 {
        let j = (i - 4) as u32;
        assert((((low | (high << 4)) as u8) >> i) & 1 == 1 <==> (high >> j) & 1 == 1) by (bit_vector)
            requires
                4 <= i < 8,
                j == sub(i, 4) as u32,
                (low >> i as u32) & 1 != 1,
        ;
    }
}

} // verus!
