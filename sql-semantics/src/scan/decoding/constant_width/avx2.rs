//! Reads a group with the instructions of x86_64.

use super::find_places;
#[cfg(verus_only)]
use super::{
    LOADED_BYTES, are_in_four_bytes, four_bytes_have_number, mask_is_short,
    number_is_in_loaded_bytes, number_of_group, place_of,
};
#[cfg(verus_only)]
use crate::facts::packed_bits::number_is_bounded;
use crate::scan::decoding::packed_numbers::{GROUP_LEN, create_mask};
use crate::simd::avx2::{
    __m256i, _mm256_and_epi32, _mm256_loadu_epu8, _mm256_loadu_epu32, _mm256_loadu2_epu8,
    _mm256_set1_epu32, _mm256_shuffle_epi8, _mm256_srlv_epi32, _mm256_storeu_epu32,
};
#[cfg(verus_only)]
use crate::simd::avx2::{u8x32, u32_has_bits_of_u8, u32x8};
#[cfg(verus_only)]
use vstd::arithmetic::power2::lemma2_to64;
#[cfg(verus_only)]
use vstd::bits::low_bits_mask;
use vstd::prelude::*;

verus! {

/// Reads groups of numbers that have `WIDTH` bits each.
pub struct ConstantWidthReader<const WIDTH: u32> {
    /// Where the bytes for each number are. Each half is for the bytes that are loaded into the
    /// same half.
    places: __m256i,
    /// How far these are moved down.
    moves: __m256i,
    mask: __m256i,
}

impl<const WIDTH: u32> ConstantWidthReader<WIDTH> {
    pub closed spec fn is_valid(&self) -> bool {
        &&& are_in_four_bytes(WIDTH)
        &&& forall|i: int, byte: int|
            0 <= i < 8 && 0 <= byte < 4 ==> #[trigger] u8x32(self.places)[4 * i + byte]
                == place_of(WIDTH, i) + byte < LOADED_BYTES
        &&& forall|i: int| 0 <= i < 8 ==> #[trigger] u32x8(self.moves)[i] == i * WIDTH % 8
        &&& forall|i: int|
            0 <= i < 8 ==> #[trigger] u32x8(self.mask)[i] == low_bits_mask(WIDTH as nat)
    }

    #[inline(always)]
    pub fn create() -> (reader: Self)
        requires
            are_in_four_bytes(WIDTH),
        ensures
            reader.is_valid(),
    {
        let places = find_places(WIDTH);
        let mut moves = [0u32;GROUP_LEN];
        for i in 0..GROUP_LEN
            invariant
                are_in_four_bytes(WIDTH),
                forall|earlier: int|
                    0 <= earlier < i ==> #[trigger] moves[earlier] == earlier * WIDTH % 8,
        {
            proof {
                number_is_in_loaded_bytes(WIDTH, i as int);
            }
            moves[i] = (i * WIDTH as usize % 8) as u32;
        }
        proof {
            mask_is_short(WIDTH);
        }
        ConstantWidthReader {
            places: _mm256_loadu_epu8(&places, 0),
            moves: _mm256_loadu_epu32(&moves, 0),
            mask: _mm256_set1_epu32(create_mask(WIDTH) as u32),
        }
    }

    /// The numbers of the group that starts with the byte at `start`. There have to be some more
    /// bytes after it.
    #[inline(always)]
    pub fn read(&self, bytes: &[u8], start: usize) -> (numbers: __m256i)
        requires
            self.is_valid(),
            start + WIDTH + LOADED_BYTES <= bytes.len(),
        ensures
            forall|i: int|
                0 <= i < 8 ==> #[trigger] u32x8(numbers)[i] == number_of_group(
                    bytes@,
                    WIDTH,
                    start,
                    i,
                ),
    {
        let loaded = _mm256_loadu2_epu8(bytes, start + WIDTH as usize / 2, start);
        let lanes = _mm256_shuffle_epi8(loaded, self.places);
        let numbers = _mm256_and_epi32(_mm256_srlv_epi32(lanes, self.moves), self.mask);
        proof {
            u32_has_bits_of_u8(lanes);
            assert forall|i: int| 0 <= i < 8 implies #[trigger] u32x8(numbers)[i]
                == number_of_group(bytes@, WIDTH, start, i) by {
                number_is_in_loaded_bytes(WIDTH, i);
                let in_page = start + i / 4 * (WIDTH as int / 2) + place_of(WIDTH, i);
                let four = u8x32(lanes)@.subrange(4 * i, 4 * i + 4);
                assert forall|byte: int| 0 <= byte < 4 implies four[byte] == bytes@[in_page
                    + byte] by {
                    let at = 4 * i + byte;
                    let place = place_of(WIDTH, i) + byte;
                    assert(u8x32(self.places)[4 * i + byte] == place);
                    assert(at / 16 == i / 4);
                    assert(u8x32(lanes)[at] == u8x32(loaded)[at / 16 * 16 + place]);
                }
                assert(four =~= bytes@.subrange(in_page, in_page + 4));
                number_is_bounded(four);
                lemma2_to64();
                four_bytes_have_number(
                    bytes@,
                    WIDTH,
                    start,
                    i,
                    u32x8(lanes)[i],
                    u32x8(self.mask)[i],
                );
            }
        }
        numbers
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
        let group = self.read(bytes, start);
        _mm256_storeu_epu32(numbers, first, group);
        proof {
            assert forall|i: int| first <= i < first + GROUP_LEN implies #[trigger] numbers[i]
                == number_of_group(bytes@, WIDTH, start, i - first) as u32 by {
                assert(numbers[first + (i - first)] == u32x8(group)[i - first]);
            }
        }
    }
}

} // verus!
