//! Reads a group with the instructions of aarch64.

use super::find_places;
#[cfg(verus_only)]
use super::{
    LOADED_BYTES, are_in_four_bytes, four_bytes_have_number, mask_is_short,
    number_is_in_loaded_bytes, number_of_group, place_of,
};
#[cfg(verus_only)]
use crate::facts::packed_bits::number_is_bounded;
use crate::scan::decoding::packed_numbers::{GROUP_LEN, create_mask};
#[cfg(verus_only)]
use crate::simd::neon::{i32x4, u8x16, u32x4};
use crate::simd::neon::{
    int32x4_t, uint8x16_t, uint32x4_t, vandq_u32, vdupq_n_u32, vld1q_s32, vld1q_u8, vqtbl1q_u8,
    vreinterpretq_u32_u8, vshlq_u32, vst1q_u32,
};
#[cfg(verus_only)]
use vstd::arithmetic::power2::lemma2_to64;
#[cfg(verus_only)]
use vstd::bits::low_bits_mask;
use vstd::prelude::*;

verus! {

/// Reads groups of numbers that have `WIDTH` bits each.
pub struct ConstantWidthReader<const WIDTH: u32> {
    /// Where the bytes of the first four numbers are.
    low_places: uint8x16_t,
    /// Where those of the last four are, in the bytes that are loaded for these.
    high_places: uint8x16_t,
    /// How far the first four are moved up, by negative numbers.
    low_moves: int32x4_t,
    high_moves: int32x4_t,
    mask: uint32x4_t,
}

impl<const WIDTH: u32> ConstantWidthReader<WIDTH> {
    pub closed spec fn is_valid(&self) -> bool {
        &&& are_in_four_bytes(WIDTH)
        &&& say_where(self.low_places, self.low_moves, WIDTH, 0)
        &&& say_where(self.high_places, self.high_moves, WIDTH, 4)
        &&& forall|i: int|
            0 <= i < 4 ==> #[trigger] u32x4(self.mask)[i] == low_bits_mask(WIDTH as nat)
    }

    #[inline(always)]
    pub fn create() -> (reader: Self)
        requires
            are_in_four_bytes(WIDTH),
        ensures
            reader.is_valid(),
    {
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
            mask_is_short(WIDTH);
        }
        let low_places = vld1q_u8(&places, 0);
        let high_places = vld1q_u8(&places, 16);
        let low_moves = vld1q_s32(&moves, 0);
        let high_moves = vld1q_s32(&moves, 4);
        let mask = vdupq_n_u32(create_mask(WIDTH) as u32);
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
                assert forall|i: int| 0 <= i < 4 implies #[trigger] i32x4(high_moves)[i] == -((4
                    + i) * WIDTH % 8) by {
                    assert(i32x4(low_moves)[i] == -((0 + i) * WIDTH % 8));
                }
            }
        }
        ConstantWidthReader { low_places, high_places, low_moves, high_moves, mask }
    }

    /// The first and the last four numbers of the group that starts with the byte at `start`. There
    /// have to be some more bytes after it.
    #[inline(always)]
    pub fn read(&self, bytes: &[u8], start: usize) -> (numbers: (uint32x4_t, uint32x4_t))
        requires
            self.is_valid(),
            start + WIDTH + LOADED_BYTES <= bytes.len(),
        ensures
            forall|i: int|
                0 <= i < 4 ==> #[trigger] u32x4(numbers.0)[i] == number_of_group(
                    bytes@,
                    WIDTH,
                    start,
                    0 + i,
                ),
            forall|i: int|
                0 <= i < 4 ==> #[trigger] u32x4(numbers.1)[i] == number_of_group(
                    bytes@,
                    WIDTH,
                    start,
                    4 + i,
                ),
    {
        let middle = start + WIDTH as usize / 2;
        let mask = self.mask;
        let group_start = Ghost(start);
        let low = read_four(
            bytes,
            start,
            self.low_places,
            self.low_moves,
            mask,
            WIDTH,
            group_start,
            Ghost(0),
        );
        let high = read_four(
            bytes,
            middle,
            self.high_places,
            self.high_moves,
            mask,
            WIDTH,
            group_start,
            Ghost(4),
        );
        (low, high)
    }

    /// Writes these numbers to the places from `first` on.
    #[inline(always)]
    pub fn unpack(&self, bytes: &[u8], start: usize, numbers: &mut [u32], first: usize)
        requires
            self.is_valid(),
            start + WIDTH + LOADED_BYTES <= bytes.len(),
            first + GROUP_LEN <= old(numbers).len(),
        ensures
            final(numbers).len() == old(numbers).len(),
            forall|i: int|
                0 <= i < final(numbers).len() ==> #[trigger] final(numbers)[i] == if first <= i
                    < first + GROUP_LEN {
                    number_of_group(bytes@, WIDTH, start, i - first) as u32
                } else {
                    old(numbers)[i]
                },
    {
        let (low, high) = self.read(bytes, start);
        vst1q_u32(numbers, first, low);
        let ghost with_low = numbers@;
        vst1q_u32(numbers, first + 4, high);
        proof {
            assert forall|i: int| 0 <= i < numbers.len() implies #[trigger] numbers[i] == if first
                <= i < first + GROUP_LEN {
                number_of_group(bytes@, WIDTH, start, i - first) as u32
            } else {
                old(numbers)[i]
            } by {
                let in_group = i - first;
                if 0 <= in_group < 4 {
                    assert(numbers[i] == with_low[i]);
                    assert(with_low[first + in_group] == u32x4(low)[in_group]);
                } else if 4 <= in_group < GROUP_LEN {
                    assert(numbers[first + 4 + (in_group - 4)] == u32x4(high)[in_group - 4]);
                } else {
                    assert(numbers[i] == with_low[i]);
                }
            }
        }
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
