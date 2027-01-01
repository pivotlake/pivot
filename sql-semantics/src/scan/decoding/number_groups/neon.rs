//! Reads a group with the instructions of aarch64.

use super::find_places;
#[cfg(verus_only)]
use super::{LOADED_BYTES, MOST_BITS, bits_before, first_byte, number_is_in_four_bytes};
#[cfg(verus_only)]
use crate::facts::packed_bits::number_at_bit;
#[cfg(verus_only)]
use crate::scan::decoding::packed_numbers::GROUP_LEN;
use crate::scan::decoding::packed_numbers::create_mask;
#[cfg(verus_only)]
use crate::simd::neon::{i32x4, u8x16, u32x4};
use crate::simd::neon::{
    int32x4_t, uint8x16_t, uint32x4_t, vandq_u32, vdupq_n_u32, vld1q_s32, vld1q_u8, vmaxq_u32,
    vmaxvq_u32, vminq_u32, vqtbl1q_u8, vreinterpretq_u32_u8, vshlq_u32, vst1q_u32,
};
#[cfg(verus_only)]
use vstd::bits::low_bits_mask;
use vstd::prelude::*;

verus! {

/// Reads groups of numbers that have `width` bits each. Those that are larger than `most` become
/// `most`.
pub struct GroupReader {
    /// Where the bytes for the first and the last four numbers of a group are.
    places: uint8x16_t,
    later_places: uint8x16_t,
    /// How far these are moved up. All are negative or 0.
    moves: int32x4_t,
    later_moves: int32x4_t,
    mask: uint32x4_t,
    most_of_lanes: uint32x4_t,
    width: u32,
    most: u32,
}

/// Whether the registers say where the four numbers from the one at `first` on are.
spec fn say_where(places: uint8x16_t, moves: int32x4_t, width: u32, first: int) -> bool {
    &&& forall|i: int, byte: int|
        0 <= i < 4 && 0 <= byte < 4 ==> #[trigger] u8x16(places)[4 * i + byte] == first_byte(
            width,
            first + i,
        ) + byte < LOADED_BYTES
    &&& forall|i: int|
        0 <= i < 4 ==> #[trigger] i32x4(moves)[i] == -bits_before(width, first + i)
}

impl GroupReader {
    pub closed spec fn width(&self) -> u32 {
        self.width
    }

    pub closed spec fn most(&self) -> u32 {
        self.most
    }

    pub closed spec fn is_valid(&self) -> bool {
        &&& self.width <= MOST_BITS
        &&& say_where(self.places, self.moves, self.width, 0)
        &&& say_where(self.later_places, self.later_moves, self.width, 4)
        &&& forall|i: int|
            0 <= i < 4 ==> #[trigger] u32x4(self.mask)[i] == low_bits_mask(self.width as nat)
        &&& forall|i: int| 0 <= i < 4 ==> #[trigger] u32x4(self.most_of_lanes)[i] == self.most
    }

    pub fn new(width: u32, most: u32) -> (reader: Self)
        requires
            width <= MOST_BITS,
        ensures
            reader.is_valid(),
            reader.width() == width,
            reader.most() == most,
    {
        let places = find_places(width);
        let mut moves = [0i32;8];
        for i in 0..8usize
            invariant
                width <= MOST_BITS,
                forall|earlier: int|
                    0 <= earlier < i ==> #[trigger] moves[earlier] == -bits_before(width, earlier),
        {
            proof {
                super::number_is_in_loaded_bytes(width, i as int);
            }
            moves[i] = -((i * width as usize % 8) as i32);
        }
        proof {
            super::mask_is_small(width);
        }
        let reader = GroupReader {
            places: vld1q_u8(&places, 0),
            later_places: vld1q_u8(&places, 16),
            moves: vld1q_s32(&moves, 0),
            later_moves: vld1q_s32(&moves, 4),
            mask: vdupq_n_u32(create_mask(width) as u32),
            most_of_lanes: vdupq_n_u32(most),
            width,
            most,
        };
        proof {
            assert forall|i: int, byte: int| 0 <= i < 4 && 0 <= byte < 4 implies #[trigger] u8x16(
                reader.later_places,
            )[4 * i + byte] == first_byte(width, 4 + i) + byte < LOADED_BYTES by {
                assert(places[4 * (4 + i) + byte] == first_byte(width, 4 + i) + byte);
            }
        }
        reader
    }

    /// Reads the group that starts with the byte at `start`, into the places from `first` on.
    /// Returns whether all numbers are at most `most`. There have to be some more bytes after it.
    #[inline(always)]
    pub fn read(
        &self,
        bytes: &[u8],
        start: usize,
        numbers: &mut [u32],
        first: usize,
    ) -> (are_small: bool)
        requires
            self.is_valid(),
            start + self.width() + LOADED_BYTES <= bytes.len(),
            first + GROUP_LEN <= old(numbers).len(),
        ensures
            final(numbers).len() == old(numbers).len(),
            forall|i: int|
                0 <= i < final(numbers).len() && !(first <= i < first + GROUP_LEN)
                    ==> #[trigger] final(numbers)[i] == old(numbers)[i],
            forall|i: int|
                0 <= i < GROUP_LEN ==> #[trigger] final(numbers)[first + i] <= self.most(),
            are_small ==> forall|i: int|
                0 <= i < GROUP_LEN ==> #[trigger] final(numbers)[first + i] == number_at_bit(
                    bytes@,
                    (8 * start + i * self.width()) as nat,
                    self.width() as nat,
                ),
    {
        let loaded = vld1q_u8(bytes, start);
        let low = self.read_four(loaded, self.places, self.moves, Ghost(bytes@), start, Ghost(0));
        let high = self.read_four(
            loaded,
            self.later_places,
            self.later_moves,
            Ghost(bytes@),
            start,
            Ghost(4),
        );
        let larger = vmaxq_u32(low, high);
        let largest = vmaxvq_u32(larger);
        vst1q_u32(numbers, first, vminq_u32(low, self.most_of_lanes));
        let ghost with_low = numbers@;
        vst1q_u32(numbers, first + 4, vminq_u32(high, self.most_of_lanes));
        proof {
            assert forall|i: int| 0 <= i < GROUP_LEN implies {
                let read = if i < 4 { u32x4(low)[i] } else { u32x4(high)[i - 4] };
                &&& #[trigger] numbers[first + i] <= self.most
                &&& numbers[first + i] <= read
                &&& read <= self.most ==> numbers[first + i] == read
                &&& read <= largest
            } by {
                let lane = i % 4;
                assert(lane == 0 || lane == 1 || lane == 2 || lane == 3);
                assert(u32x4(larger)[lane] <= largest);
                if i < 4 {
                    assert(numbers[first + i] == with_low[first + i]);
                } else {
                    assert(numbers[first + 4 + lane] == numbers[first + i]);
                }
            }
        }
        largest <= self.most
    }

    /// Four of the numbers, from the one at `first` on.
    #[inline(always)]
    fn read_four(
        &self,
        loaded: uint8x16_t,
        places: uint8x16_t,
        moves: int32x4_t,
        bytes: Ghost<Seq<u8>>,
        start: usize,
        first: Ghost<int>,
    ) -> (numbers: uint32x4_t)
        requires
            self.is_valid(),
            start + self.width() + LOADED_BYTES <= bytes@.len(),
            0 <= first@ <= 4,
            say_where(places, moves, self.width(), first@),
            forall|i: int|
                0 <= i < LOADED_BYTES ==> #[trigger] u8x16(loaded)[i] == bytes@[start + i],
        ensures
            forall|i: int|
                0 <= i < 4 ==> #[trigger] u32x4(numbers)[i] == number_at_bit(
                    bytes@,
                    (8 * start + (first@ + i) * self.width()) as nat,
                    self.width() as nat,
                ),
    {
        let picked = vqtbl1q_u8(loaded, places);
        let lanes = vreinterpretq_u32_u8(picked);
        let moved = vshlq_u32(lanes, moves);
        let numbers = vandq_u32(moved, self.mask);
        proof {
            let width = self.width();
            assert forall|i: int| 0 <= i < 4 implies #[trigger] u32x4(numbers)[i] == number_at_bit(
                bytes@,
                (8 * start + (first@ + i) * width) as nat,
                width as nat,
            ) by {
                let in_page = start + first_byte(width, first@ + i);
                super::number_is_in_loaded_bytes(width, first@ + i);
                let four = u8x16(picked)@.subrange(4 * i, 4 * i + 4);
                assert forall|byte: int| 0 <= byte < 4 implies four[byte] == bytes@[in_page
                    + byte] by {
                    assert(u8x16(places)[4 * i + byte] == first_byte(width, first@ + i) + byte);
                    assert(u8x16(picked)[4 * i + byte] == u8x16(loaded)[first_byte(
                        width,
                        first@ + i,
                    ) + byte]);
                }
                assert(four =~= bytes@.subrange(in_page, in_page + 4));
                crate::facts::packed_bits::number_is_bounded(four);
                vstd::arithmetic::power2::lemma2_to64();
                let lane = u32x4(lanes)[i];
                assert(lane << 0u32 == lane >> 0u32) by (bit_vector);
                number_is_in_four_bytes(
                    bytes@,
                    start as int,
                    width,
                    first@ + i,
                    lane,
                    u32x4(self.mask)[i],
                );
            }
        }
        numbers
    }
}

} // verus!
