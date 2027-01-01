//! Adds up packed numbers with the instructions of aarch64.

use super::find_places;
#[cfg(verus_only)]
use super::{
    LOADED_BYTES, a_group_is_there, add_small_to_bits, are_in_four_bytes, four_bytes_have_number,
    number_is_in_loaded_bytes, number_of_group, place_of, sum_of_packed, sum_with_next_group,
};
#[cfg(verus_only)]
use crate::facts::differences::{add_to_bits, small_numbers_are_their_bits};
#[cfg(verus_only)]
use crate::facts::packed_bits::number_is_bounded;
use crate::scan::decoding::packed_numbers::{GROUP_LEN, create_mask};
#[cfg(verus_only)]
use crate::scan::delta_encoding::bits_of;
#[cfg(verus_only)]
use crate::simd::neon::{i32x4, u8x16, u32x4, u64x2};
use crate::simd::neon::{
    int32x4_t, uint8x16_t, uint32x4_t, vaddq_u64, vaddvq_u64, vandq_u32, vdupq_n_u32, vdupq_n_u64,
    vld1q_s32, vld1q_u8, vpaddlq_u32, vqtbl1q_u8, vreinterpretq_u32_u8, vshlq_u32,
};
#[cfg(verus_only)]
use vstd::arithmetic::power2::lemma2_to64;
#[cfg(verus_only)]
use vstd::bits::low_bits_mask;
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
    let places = find_places(WIDTH);
    // The instruction that moves bits up moves them down by a negative number.
    let mut moves = [0i32;GROUP_LEN];
    for i in 0..GROUP_LEN
        invariant
            are_in_four_bytes(WIDTH),
            forall|earlier: int|
                0 <= earlier < i ==> #[trigger] moves[earlier] == -(earlier * WIDTH % 8),
    {
        proof {
            number_is_in_loaded_bytes(WIDTH, i as int);
        }
        moves[i] = -((i * WIDTH as usize % 8) as i32);
    }
    proof {
        small_numbers_are_their_bits(0);
        mask_is_short(WIDTH);
    }
    let low_places = vld1q_u8(&places, 0);
    let high_places = vld1q_u8(&places, 16);
    let low_moves = vld1q_s32(&moves, 0);
    let high_moves = vld1q_s32(&moves, 4);
    let mask = vdupq_n_u32(create_mask(WIDTH) as u32);
    let mut low_sums = vdupq_n_u64(0);
    let mut high_sums = vdupq_n_u64(0);
    let ghost mut added = seq![0int, 0, 0, 0];
    proof {
        assert forall|i: int, byte: int| 0 <= i < 4 && 0 <= byte < 4 implies {
            &&& #[trigger] u8x16(low_places)[4 * i + byte] == place_of(WIDTH, 0 + i) + byte
                < LOADED_BYTES
            &&& u8x16(high_places)[4 * i + byte] == place_of(WIDTH, 4 + i) + byte < LOADED_BYTES
        } by {
            assert(places[4 * i + byte] == place_of(WIDTH, i) + byte);
            assert(places[4 * (4 + i) + byte] == place_of(WIDTH, 4 + i) + byte);
            assert(u8x16(high_places)[4 * i + byte] == places[16 + (4 * i + byte)]);
        }
        assert forall|i: int| 0 <= i < 4 implies {
            &&& #[trigger] i32x4(low_moves)[i] == -((0 + i) * WIDTH % 8)
            &&& i32x4(high_moves)[i] == -((4 + i) * WIDTH % 8)
        } by {
            assert(moves[i] == -(i * WIDTH % 8));
            assert(moves[4 + i] == -((4 + i) * WIDTH % 8));
        }
        assert(say_where(low_places, low_moves, WIDTH, 0));
        assert(say_where(high_places, high_moves, WIDTH, 4)) by {
            assert forall|i: int, byte: int|
                0 <= i < 4 && 0 <= byte < 4 implies #[trigger] u8x16(high_places)[4 * i + byte]
                == place_of(WIDTH, 4 + i) + byte < LOADED_BYTES by {
                assert(u8x16(low_places)[4 * i + byte] == place_of(WIDTH, 0 + i) + byte);
            }
            assert forall|i: int| 0 <= i < 4 implies #[trigger] i32x4(high_moves)[i] == -((4 + i)
                * WIDTH % 8) by {
                assert(i32x4(low_moves)[i] == -((0 + i) * WIDTH % 8));
            }
        }
    }
    for group in 0..group_count
        invariant
            width == WIDTH,
            are_in_four_bytes(WIDTH),
            first_group + group_count <= u32::MAX,
            (first_group + group_count) * WIDTH + LOADED_BYTES <= bytes.len(),
            say_where(low_places, low_moves, WIDTH, 0),
            say_where(high_places, high_moves, WIDTH, 4),
            forall|i: int|
                0 <= i < 4 ==> #[trigger] u32x4(mask)[i] == low_bits_mask(WIDTH as nat),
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
        let middle = start + width / 2;
        let group_start = Ghost(start);
        let low = read_four(
            bytes,
            start,
            low_places,
            low_moves,
            mask,
            WIDTH,
            group_start,
            Ghost(0),
        );
        let high = read_four(
            bytes,
            middle,
            high_places,
            high_moves,
            mask,
            WIDTH,
            group_start,
            Ghost(4),
        );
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

proof fn mask_is_short(width: u32)
    requires
        width <= 32,
    ensures
        low_bits_mask(width as nat) <= u32::MAX,
{
    lemma2_to64();
    if width < 32 {
        vstd::arithmetic::power2::lemma_pow2_strictly_increases(width as nat, 32);
    }
}

/// Whether the registers say where the four numbers from the one at `first` on are.
spec fn say_where(places: uint8x16_t, moves: int32x4_t, width: u32, first: int) -> bool {
    &&& forall|i: int, byte: int|
        0 <= i < 4 && 0 <= byte < 4 ==> #[trigger] u8x16(places)[4 * i + byte] == place_of(
            width,
            first + i,
        ) + byte < LOADED_BYTES
    &&& forall|i: int|
        0 <= i < 4 ==> #[trigger] i32x4(moves)[i] == -((first + i) * width % 8)
}

/// Reads the numbers of the group that starts with the byte at `start`, from the one at `first` on.
/// Their bytes are loaded from `loaded_from` on.
#[inline(always)]
fn read_four(
    bytes: &[u8],
    loaded_from: usize,
    places: uint8x16_t,
    moves: int32x4_t,
    mask: uint32x4_t,
    width: u32,
    start: Ghost<usize>,
    first: Ghost<int>,
) -> (numbers: uint32x4_t)
    requires
        are_in_four_bytes(width),
        start@ + width + LOADED_BYTES <= bytes.len(),
        first@ == 0 || first@ == 4,
        loaded_from == start@ + first@ / 4 * (width as int / 2),
        say_where(places, moves, width, first@),
        forall|i: int| 0 <= i < 4 ==> #[trigger] u32x4(mask)[i] == low_bits_mask(width as nat),
    ensures
        forall|i: int|
            0 <= i < 4 ==> #[trigger] u32x4(numbers)[i] == number_of_group(
                bytes@,
                width,
                start@,
                first@ + i,
            ),
{
    let loaded = vld1q_u8(bytes, loaded_from);
    let picked = vqtbl1q_u8(loaded, places);
    let lanes = vreinterpretq_u32_u8(picked);
    let numbers = vandq_u32(vshlq_u32(lanes, moves), mask);
    proof {
        assert forall|i: int| 0 <= i < 4 implies #[trigger] u32x4(numbers)[i] == number_of_group(
            bytes@,
            width,
            start@,
            first@ + i,
        ) by {
            let in_group = first@ + i;
            let in_page = loaded_from + place_of(width, in_group);
            number_is_in_loaded_bytes(width, in_group);
            let four = u8x16(picked)@.subrange(4 * i, 4 * i + 4);
            assert forall|byte: int| 0 <= byte < 4 implies four[byte] == bytes@[in_page + byte] by {
                let place = place_of(width, in_group) + byte;
                assert(u8x16(places)[4 * i + byte] == place);
                assert(u8x16(picked)[4 * i + byte] == u8x16(loaded)[place]);
            }
            assert(four =~= bytes@.subrange(in_page, in_page + 4));
            number_is_bounded(four);
            lemma2_to64();
            let lane = u32x4(lanes)[i];
            assert(lane << 0u32 == lane >> 0u32) by (bit_vector);
            four_bytes_have_number(bytes@, width, start@, in_group, lane, u32x4(mask)[i]);
        }
    }
    numbers
}

} // verus!
