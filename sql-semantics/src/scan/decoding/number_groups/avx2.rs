//! Reads a group with the instructions of x86_64.

use super::find_places;
#[cfg(verus_only)]
use super::{LOADED_BYTES, MOST_BITS, bits_before, first_byte, number_is_in_four_bytes};
#[cfg(verus_only)]
use crate::facts::packed_bits::number_at_bit;
#[cfg(verus_only)]
use crate::scan::decoding::packed_numbers::GROUP_LEN;
use crate::scan::decoding::packed_numbers::create_mask;
use crate::simd::avx2::{
    __m256i, _mm256_and_epi32, _mm256_broadcastsi128_epu8, _mm256_cmpeq_epu32, _mm256_loadu_epu8,
    _mm256_loadu_epu32, _mm256_min_epu32, _mm256_movemask_epi32, _mm256_set1_epu32,
    _mm256_shuffle_epi8, _mm256_srlv_epi32, _mm256_storeu_epu32,
};
#[cfg(verus_only)]
use crate::simd::avx2::{u8x32, u32_has_bits_of_u8, u32x8};
#[cfg(verus_only)]
use crate::simd::bits::bits_of_u32;
#[cfg(verus_only)]
use vstd::bits::low_bits_mask;
use vstd::prelude::*;

verus! {

/// Reads groups of numbers that have `width` bits each. Those that are larger than `most` become
/// `most`.
pub struct GroupReader {
    /// Where the bytes for each number of a group are.
    places: __m256i,
    /// How far these are moved down.
    moves: __m256i,
    mask: __m256i,
    most_of_lanes: __m256i,
    width: u32,
    most: u32,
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
        &&& forall|i: int, byte: int|
            0 <= i < 8 && 0 <= byte < 4 ==> #[trigger] u8x32(self.places)[4 * i + byte]
                == first_byte(self.width, i) + byte < LOADED_BYTES
        &&& forall|i: int|
            0 <= i < 8 ==> #[trigger] u32x8(self.moves)[i] == bits_before(self.width, i)
        &&& forall|i: int|
            0 <= i < 8 ==> #[trigger] u32x8(self.mask)[i] == low_bits_mask(self.width as nat)
        &&& forall|i: int| 0 <= i < 8 ==> #[trigger] u32x8(self.most_of_lanes)[i] == self.most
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
        let mut moves = [0u32;8];
        for i in 0..8usize
            invariant
                width <= MOST_BITS,
                forall|earlier: int|
                    0 <= earlier < i ==> #[trigger] moves[earlier] == bits_before(width, earlier),
        {
            proof {
                super::number_is_in_loaded_bytes(width, i as int);
            }
            moves[i] = (i * width as usize % 8) as u32;
        }
        proof {
            super::mask_is_small(width);
        }
        GroupReader {
            places: _mm256_loadu_epu8(&places, 0),
            moves: _mm256_loadu_epu32(&moves, 0),
            mask: _mm256_set1_epu32(create_mask(width) as u32),
            most_of_lanes: _mm256_set1_epu32(most),
            width,
            most,
        }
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
        let loaded = _mm256_broadcastsi128_epu8(bytes, start);
        let lanes = _mm256_shuffle_epi8(loaded, self.places);
        let moved = _mm256_srlv_epi32(lanes, self.moves);
        let read = _mm256_and_epi32(moved, self.mask);
        let small = _mm256_min_epu32(read, self.most_of_lanes);
        let marks = _mm256_movemask_epi32(_mm256_cmpeq_epu32(read, small));
        _mm256_storeu_epu32(numbers, first, small);
        proof {
            let width = self.width();
            u32_has_bits_of_u8(lanes);
            assert forall|i: int| 0 <= i < 8 implies #[trigger] u32x8(read)[i] == number_at_bit(
                bytes@,
                (8 * start + i * width) as nat,
                width as nat,
            ) by {
                let in_page = start + first_byte(width, i);
                super::number_is_in_loaded_bytes(width, i);
                let four = u8x32(lanes)@.subrange(4 * i, 4 * i + 4);
                assert forall|byte: int| 0 <= byte < 4 implies four[byte] == bytes@[in_page
                    + byte] by {
                    let at = 4 * i + byte;
                    let place = first_byte(width, i) + byte;
                    assert(u8x32(self.places)[4 * i + byte] == place);
                    assert(at / 16 == 0 || at / 16 == 1);
                    assert(u8x32(lanes)[at] == u8x32(loaded)[at / 16 * 16 + place]);
                }
                assert(four =~= bytes@.subrange(in_page, in_page + 4));
                crate::facts::packed_bits::number_is_bounded(four);
                vstd::arithmetic::power2::lemma2_to64();
                number_is_in_four_bytes(
                    bytes@,
                    start as int,
                    width,
                    i,
                    u32x8(lanes)[i],
                    u32x8(self.mask)[i],
                );
            }
            if marks == 0xff {
                assert forall|i: int| 0 <= i < 8 implies #[trigger] u32x8(small)[i] == u32x8(
                    read,
                )[i] by {
                    let bit = i as u32;
                    assert((0xffu32 >> bit) & 1 == 1) by (bit_vector)
                        requires
                            bit < 8,
                    ;
                    assert(bits_of_u32(marks)[i]);
                    assert(0u32 >> 31 == 0) by (bit_vector);
                }
            }
        }
        marks == 0xff
    }
}

} // verus!
