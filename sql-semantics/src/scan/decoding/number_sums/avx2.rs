//! Adds up packed numbers with the instructions of x86_64.

#[cfg(verus_only)]
use super::{a_group_is_there, add_small_to_bits, sum_of_packed, sum_with_next_group};
#[cfg(verus_only)]
use crate::facts::differences::{add_to_bits, small_numbers_are_their_bits};
use crate::scan::decoding::constant_width::ConstantWidthReader;
#[cfg(verus_only)]
use crate::scan::decoding::constant_width::{LOADED_BYTES, are_in_four_bytes, number_of_group};
#[cfg(verus_only)]
use crate::scan::decoding::packed_numbers::GROUP_LEN;
#[cfg(verus_only)]
use crate::scan::delta_encoding::bits_of;
use crate::simd::avx2::{
    _mm256_add_epu64, _mm256_and_epi64, _mm256_set1_epu64, _mm256_srli_epi64, _mm256_storeu_epu64,
};
#[cfg(verus_only)]
use crate::simd::avx2::{u32x8, u64_has_bits_of_u32, u64x4};
use vstd::prelude::*;

verus! {

/// Does what `add_up_packed` does.
#[inline(always)]
pub fn add_up_at_once<const WIDTH: u32>(
    bytes: &[u8],
    first_group: usize,
    group_count: usize,
) -> (sum: u64)
    requires
        are_in_four_bytes(WIDTH),
        first_group + group_count <= u32::MAX,
        (first_group + group_count) * WIDTH + LOADED_BYTES <= bytes.len(),
    ensures
        sum == bits_of(
            sum_of_packed(
                bytes@,
                WIDTH as nat,
                GROUP_LEN * first_group,
                (GROUP_LEN * group_count) as nat,
            ),
        ),
{
    let width = WIDTH as usize;
    let reader = ConstantWidthReader::<WIDTH>::create();
    proof {
        small_numbers_are_their_bits(0);
    }
    let low_halves = _mm256_set1_epu64(0xffff_ffff);
    let mut even_sums = _mm256_set1_epu64(0);
    let mut odd_sums = _mm256_set1_epu64(0);
    let ghost mut added = Seq::new(8, |i: int| 0int);
    for group in 0..group_count
        invariant
            width == WIDTH,
            are_in_four_bytes(WIDTH),
            first_group + group_count <= u32::MAX,
            (first_group + group_count) * WIDTH + LOADED_BYTES <= bytes.len(),
            reader.is_valid(),
            forall|i: int| 0 <= i < 4 ==> #[trigger] u64x4(low_halves)[i] == 0xffff_ffff,
            added.len() == 8,
            forall|i: int|
                0 <= i < 4 ==> #[trigger] u64x4(even_sums)[i] == bits_of(added[2 * i]),
            forall|i: int|
                0 <= i < 4 ==> #[trigger] u64x4(odd_sums)[i] == bits_of(added[2 * i + 1]),
            super::sum_of_eight(added) == sum_of_packed(
                bytes@,
                WIDTH as nat,
                GROUP_LEN * first_group,
                (GROUP_LEN * group) as nat,
            ),
    {
        let place = first_group + group;
        proof {
            a_group_is_there(WIDTH, first_group, group_count, group);
        }
        let start = place * width;
        let numbers = reader.read(bytes, start);
        let even = _mm256_and_epi64(numbers, low_halves);
        let odd = _mm256_srli_epi64::<32>(numbers);
        let ghost (even_before, odd_before) = (even_sums, odd_sums);
        even_sums = _mm256_add_epu64(even_sums, even);
        odd_sums = _mm256_add_epu64(odd_sums, odd);
        proof {
            sum_with_next_group(bytes@, WIDTH, first_group, group, start);
            let before = added;
            added = Seq::new(8, |i: int| before[i] + number_of_group(bytes@, WIDTH, start, i));
            u64_has_bits_of_u32(numbers);
            assert forall|i: int| 0 <= i < 4 implies #[trigger] u64x4(even_sums)[i] == bits_of(
                added[2 * i],
            ) by {
                let (low, high) = (u32x8(numbers)[2 * i], u32x8(numbers)[2 * i + 1]);
                two_halves(u64x4(numbers)[i], low, high);
                assert(u64x4(even_before)[i] == bits_of(before[2 * i]));
                add_small_to_bits(before[2 * i], low as u64);
            }
            assert forall|i: int| 0 <= i < 4 implies #[trigger] u64x4(odd_sums)[i] == bits_of(
                added[2 * i + 1],
            ) by {
                let (low, high) = (u32x8(numbers)[2 * i], u32x8(numbers)[2 * i + 1]);
                two_halves(u64x4(numbers)[i], low, high);
                assert(u64x4(odd_before)[i] == bits_of(before[2 * i + 1]));
                add_small_to_bits(before[2 * i + 1], high as u64);
            }
        }
    }
    let mut sums = [0u64;4];
    let pairs = _mm256_add_epu64(even_sums, odd_sums);
    _mm256_storeu_epu64(&mut sums, 0, pairs);
    proof {
        let (even, odd) = (u64x4(even_sums), u64x4(odd_sums));
        assert(even[0] == bits_of(added[0]) && odd[0] == bits_of(added[1]));
        assert(even[1] == bits_of(added[2]) && odd[1] == bits_of(added[3]));
        assert(even[2] == bits_of(added[4]) && odd[2] == bits_of(added[5]));
        assert(even[3] == bits_of(added[6]) && odd[3] == bits_of(added[7]));
        add_to_bits(added[0], added[1]);
        add_to_bits(added[2], added[3]);
        add_to_bits(added[4], added[5]);
        add_to_bits(added[6], added[7]);
        let start = 0int;
        let first = added[0] + added[1];
        let second = added[2] + added[3];
        let third = added[4] + added[5];
        let fourth = added[6] + added[7];
        assert(sums[start + 0] == u64x4(pairs)[0] && sums[0] == bits_of(first));
        assert(sums[start + 1] == u64x4(pairs)[1] && sums[1] == bits_of(second));
        assert(sums[start + 2] == u64x4(pairs)[2] && sums[2] == bits_of(third));
        assert(sums[start + 3] == u64x4(pairs)[3] && sums[3] == bits_of(fourth));
        add_to_bits(first, second);
        add_to_bits(third, fourth);
        add_to_bits(first + second, third + fourth);
    }
    sums[0].wrapping_add(sums[1]).wrapping_add(sums[2].wrapping_add(sums[3]))
}

/// A lane of 64 bits is taken apart into the two of 32 bits that it has.
proof fn two_halves(both: u64, low: u32, high: u32)
    requires
        both == low as u64 | (high as u64) << 32,
    ensures
        both & 0xffff_ffff == low as u64,
        both >> 32 == high as u64,
{
    assert(both & 0xffff_ffff == low as u64 && both >> 32 == high as u64) by (bit_vector)
        requires
            both == low as u64 | (high as u64) << 32,
    ;
}

} // verus!
