//! Adds up packed numbers with the instructions of aarch64.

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
#[cfg(verus_only)]
use crate::simd::neon::{u32x4, u64x2};
use crate::simd::neon::{vaddq_u64, vaddvq_u64, vdupq_n_u64, vpaddlq_u32};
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
    let mut low_sums = vdupq_n_u64(0);
    let mut high_sums = vdupq_n_u64(0);
    let ghost mut added = seq![0int, 0, 0, 0];
    for group in 0..group_count
        invariant
            width == WIDTH,
            are_in_four_bytes(WIDTH),
            first_group + group_count <= u32::MAX,
            (first_group + group_count) * WIDTH + LOADED_BYTES <= bytes.len(),
            reader.is_valid(),
            added.len() == 4,
            u64x2(low_sums)[0] == bits_of(added[0]),
            u64x2(low_sums)[1] == bits_of(added[1]),
            u64x2(high_sums)[0] == bits_of(added[2]),
            u64x2(high_sums)[1] == bits_of(added[3]),
            added[0] + added[1] + added[2] + added[3] == sum_of_packed(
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
        let (low, high) = reader.read(bytes, start);
        let low_pairs = vpaddlq_u32(low);
        let high_pairs = vpaddlq_u32(high);
        low_sums = vaddq_u64(low_sums, low_pairs);
        high_sums = vaddq_u64(high_sums, high_pairs);
        proof {
            sum_with_next_group(bytes@, WIDTH, first_group, group, start);
            let numbers = Seq::new(8, |i: int| number_of_group(bytes@, WIDTH, start, i));
            let before = added;
            added =
            seq![
                before[0] + (numbers[0] + numbers[1]),
                before[1] + (numbers[2] + numbers[3]),
                before[2] + (numbers[4] + numbers[5]),
                before[3] + (numbers[6] + numbers[7]),
            ];
            assert(u32x4(low)[0] == numbers[0] && u32x4(low)[1] == numbers[1]);
            assert(u32x4(low)[2] == numbers[2] && u32x4(low)[3] == numbers[3]);
            assert(u32x4(high)[0] == numbers[4] && u32x4(high)[1] == numbers[5]);
            assert(u32x4(high)[2] == numbers[6] && u32x4(high)[3] == numbers[7]);
            add_small_to_bits(before[0], u64x2(low_pairs)[0]);
            add_small_to_bits(before[1], u64x2(low_pairs)[1]);
            add_small_to_bits(before[2], u64x2(high_pairs)[0]);
            add_small_to_bits(before[3], u64x2(high_pairs)[1]);
        }
    }
    proof {
        add_to_bits(added[0], added[2]);
        add_to_bits(added[1], added[3]);
        add_to_bits(added[0] + added[2], added[1] + added[3]);
    }
    vaddvq_u64(vaddq_u64(low_sums, high_sums))
}

} // verus!
