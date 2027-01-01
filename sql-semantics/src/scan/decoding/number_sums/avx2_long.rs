//! Adds up packed numbers of up to 57 bits with the instructions of x86_64.

#[cfg(verus_only)]
use super::{
    a_group_is_there, add_small_to_bits, sum_of_eight, sum_of_packed, sum_with_next_group,
};
#[cfg(verus_only)]
use crate::facts::differences::{add_to_bits, small_numbers_are_their_bits};
#[cfg(verus_only)]
use crate::facts::packed_bits::{bits_are_shifted_out, number_is_bounded, number_is_in_window};
#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
#[cfg(verus_only)]
use crate::scan::decoding::constant_width::{LOADED_BYTES, number_of_group};
#[cfg(verus_only)]
use crate::scan::decoding::packed_numbers::GROUP_LEN;
use crate::scan::decoding::packed_numbers::create_mask;
#[cfg(verus_only)]
use crate::scan::delta_encoding::bits_of;
use crate::simd::avx2::{
    __m256i, _mm256_add_epu64, _mm256_and_epi64, _mm256_loadu_epu8, _mm256_loadu_epu64,
    _mm256_loadu2_epu8, _mm256_set1_epu64, _mm256_shuffle_epi8, _mm256_srlv_epi64,
    _mm256_storeu_epu64,
};
#[cfg(verus_only)]
use crate::simd::avx2::{u8x32, u64_has_bits_of_u8, u64x4};
#[cfg(verus_only)]
use vstd::arithmetic::power2::lemma2_to64;
#[cfg(verus_only)]
use vstd::bits::low_bits_mask;
use vstd::prelude::*;

verus! {

/// Whether `add_up_long_at_once` can read numbers with so many bits. Each of them then ends in the
/// eight bytes from the one that it starts in on.
pub open spec fn are_in_eight_bytes(width: u32) -> bool {
    0 < width <= MOST_BITS_OF_LONG
}

pub const MOST_BITS_OF_LONG: u32 = 57;

/// Does what `add_up_packed` does. This is for numbers that have too many bits for
/// `add_up_at_once`. It loads 16 bytes for two of them that are next to each other.
#[inline(always)]
pub fn add_up_long_at_once<const WIDTH: u32>(
    bytes: &[u8],
    first_group: usize,
    group_count: usize,
) -> (sum: u64)
    requires
        are_in_eight_bytes(WIDTH),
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
    let first_places = find_places_of_four(WIDTH, 0);
    let last_places = find_places_of_four(WIDTH, 1);
    let mask = _mm256_set1_epu64(create_mask(WIDTH));
    let mut first_sums = _mm256_set1_epu64(0);
    let mut last_sums = _mm256_set1_epu64(0);
    let ghost mut added = Seq::new(8, |i: int| 0int);
    proof {
        small_numbers_are_their_bits(0);
    }
    for group in 0..group_count
        invariant
            width == WIDTH,
            are_in_eight_bytes(WIDTH),
            first_group + group_count <= u32::MAX,
            (first_group + group_count) * WIDTH + LOADED_BYTES <= bytes.len(),
            first_places.are_for(WIDTH, 0),
            last_places.are_for(WIDTH, 1),
            forall|i: int|
                0 <= i < 4 ==> #[trigger] u64x4(mask)[i] == low_bits_mask(WIDTH as nat),
            added.len() == 8,
            forall|i: int| 0 <= i < 4 ==> #[trigger] u64x4(first_sums)[i] == bits_of(added[i]),
            forall|i: int|
                0 <= i < 4 ==> #[trigger] u64x4(last_sums)[i] == bits_of(added[4 + i]),
            sum_of_eight(added) == sum_of_packed(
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
        let first = read_four(bytes, start, first_places, mask, WIDTH, 0);
        let last = read_four(bytes, start, last_places, mask, WIDTH, 1);
        let ghost (first_before, last_before) = (first_sums, last_sums);
        first_sums = _mm256_add_epu64(first_sums, first);
        last_sums = _mm256_add_epu64(last_sums, last);
        proof {
            sum_with_next_group(bytes@, WIDTH, first_group, group, start);
            let before = added;
            added = Seq::new(8, |i: int| before[i] + number_of_group(bytes@, WIDTH, start, i));
            assert forall|i: int| 0 <= i < 4 implies #[trigger] u64x4(first_sums)[i] == bits_of(
                added[i],
            ) by {
                assert(u64x4(first_before)[i] == bits_of(before[i]));
                add_small_to_bits(before[i], u64x4(first)[i]);
            }
            assert forall|i: int| 0 <= i < 4 implies #[trigger] u64x4(last_sums)[i] == bits_of(
                added[4 + i],
            ) by {
                assert(u64x4(last_before)[i] == bits_of(before[4 + i]));
                add_small_to_bits(before[4 + i], u64x4(last)[i]);
            }
        }
    }
    let mut sums = [0u64;4];
    let pairs = _mm256_add_epu64(first_sums, last_sums);
    _mm256_storeu_epu64(&mut sums, 0, pairs);
    proof {
        let (first, last) = (u64x4(first_sums), u64x4(last_sums));
        assert(first[0] == bits_of(added[0]) && last[0] == bits_of(added[4 + 0int]));
        assert(first[1] == bits_of(added[1]) && last[1] == bits_of(added[4 + 1int]));
        assert(first[2] == bits_of(added[2]) && last[2] == bits_of(added[4 + 2int]));
        assert(first[3] == bits_of(added[3]) && last[3] == bits_of(added[4 + 3int]));
        add_to_bits(added[0], added[4]);
        add_to_bits(added[1], added[5]);
        add_to_bits(added[2], added[6]);
        add_to_bits(added[3], added[7]);
        let start = 0int;
        assert(sums[start + 0] == u64x4(pairs)[0] && sums[0] == bits_of(added[0] + added[4]));
        assert(sums[start + 1] == u64x4(pairs)[1] && sums[1] == bits_of(added[1] + added[5]));
        assert(sums[start + 2] == u64x4(pairs)[2] && sums[2] == bits_of(added[2] + added[6]));
        assert(sums[start + 3] == u64x4(pairs)[3] && sums[3] == bits_of(added[3] + added[7]));
        let (low, high) = (added[0] + added[4], added[1] + added[5]);
        add_to_bits(low, high);
        add_to_bits(added[2] + added[6], added[3] + added[7]);
        add_to_bits(low + high, added[2] + added[6] + (added[3] + added[7]));
    }
    sums[0].wrapping_add(sums[1]).wrapping_add(sums[2].wrapping_add(sums[3]))
}

/// Where the numbers of the first half of a group are, or those of the other one.
#[derive(Clone, Copy)]
struct PlacesOfFour {
    /// Of the eight bytes for each number.
    places: __m256i,
    /// How many bits are before the number in these.
    moves: __m256i,
}

impl PlacesOfFour {
    spec fn are_for(&self, width: u32, half: int) -> bool {
        &&& forall|i: int, byte: int|
            0 <= i < 4 && 0 <= byte < 8 ==> #[trigger] u8x32(self.places)[8 * i + byte]
                == place_in_pair(width, 4 * half + i) + byte < LOADED_BYTES
        &&& forall|i: int|
            0 <= i < 4 ==> #[trigger] u64x4(self.moves)[i] == (4 * half + i) * width % 8
    }
}

/// Where the first byte of the number at `i` of a group is in the bytes that are loaded for it and
/// the one that it is a pair with.
spec fn place_in_pair(width: u32, i: int) -> int {
    i * width / 8 - i / 2 * 2 * width / 8
}

proof fn number_is_in_bytes_of_pair(width: u32, i: int)
    requires
        are_in_eight_bytes(width),
        0 <= i < GROUP_LEN,
    ensures
        0 <= i * width <= 7 * width,
        0 <= place_in_pair(width, i) <= LOADED_BYTES - 8,
        i * width % 8 + width <= 64,
        0 <= i / 2 * 2 * width <= 6 * width,
{
    let pair = i / 2 * 2;
    assert(i == pair || i == pair + 1);
    assert(0 <= i * width <= 7 * width && 0 <= pair * width <= 6 * width) by (nonlinear_arith)
        requires
            0 <= i <= 7,
            0 <= pair <= 6,
    ;
    assert(i == pair + 1 ==> i * width == pair * width + width) by (nonlinear_arith);
}

#[inline(always)]
fn find_places_of_four(width: u32, half: usize) -> (found: PlacesOfFour)
    requires
        are_in_eight_bytes(width),
        half < 2,
    ensures
        found.are_for(width, half as int),
{
    let mut places = [0u8;32];
    let mut moves = [0u64;4];
    // The compiler knows all of these before the query runs, as long as this loop has few rounds.
    for i in 0..4usize
        invariant
            are_in_eight_bytes(width),
            half < 2,
            forall|earlier: int, byte: int|
                0 <= earlier < i && 0 <= byte < 8 ==> #[trigger] places[8 * earlier + byte]
                    == place_in_pair(width, 4 * half + earlier) + byte < LOADED_BYTES,
            forall|earlier: int|
                0 <= earlier < i ==> #[trigger] moves[earlier] == (4 * half + earlier) * width % 8,
    {
        let number = 4 * half + i;
        proof {
            number_is_in_bytes_of_pair(width, number as int);
        }
        let ghost before = places;
        let place = (number * width as usize / 8 - number / 2 * 2 * width as usize / 8) as u8;
        places[8 * i] = place;
        places[8 * i + 1] = place + 1;
        places[8 * i + 2] = place + 2;
        places[8 * i + 3] = place + 3;
        places[8 * i + 4] = place + 4;
        places[8 * i + 5] = place + 5;
        places[8 * i + 6] = place + 6;
        places[8 * i + 7] = place + 7;
        moves[i] = (number * width as usize % 8) as u64;
        proof {
            assert forall|earlier: int, byte: int|
                0 <= earlier < i + 1 && 0 <= byte < 8 implies #[trigger] places[8 * earlier + byte]
                == place_in_pair(width, 4 * half + earlier) + byte < LOADED_BYTES by {
                if earlier < i {
                    assert(places[8 * earlier + byte] == before[8 * earlier + byte]);
                } else {
                    assert(byte == 0 || byte == 1 || byte == 2 || byte == 3 || byte == 4 || byte
                        == 5 || byte == 6 || byte == 7);
                }
            }
        }
    }
    PlacesOfFour { places: _mm256_loadu_epu8(&places, 0), moves: _mm256_loadu_epu64(&moves, 0) }
}

/// The numbers of one half of the group that starts with the byte at `start`.
#[inline(always)]
fn read_four(
    bytes: &[u8],
    start: usize,
    four: PlacesOfFour,
    mask: __m256i,
    width: u32,
    half: usize,
) -> (numbers: __m256i)
    requires
        are_in_eight_bytes(width),
        half < 2,
        start + width + LOADED_BYTES <= bytes.len(),
        four.are_for(width, half as int),
        forall|i: int| 0 <= i < 4 ==> #[trigger] u64x4(mask)[i] == low_bits_mask(width as nat),
    ensures
        forall|i: int|
            0 <= i < 4 ==> #[trigger] u64x4(numbers)[i] == number_of_group(
                bytes@,
                width,
                start,
                4 * half + i,
            ),
{
    proof {
        number_is_in_bytes_of_pair(width, 4 * half as int);
        number_is_in_bytes_of_pair(width, 4 * half + 2);
    }
    let first_pair = start + 4 * half * width as usize / 8;
    let second_pair = start + (4 * half + 2) * width as usize / 8;
    let loaded = _mm256_loadu2_epu8(bytes, second_pair, first_pair);
    let lanes = _mm256_shuffle_epi8(loaded, four.places);
    let numbers = _mm256_and_epi64(_mm256_srlv_epi64(lanes, four.moves), mask);
    proof {
        u64_has_bits_of_u8(lanes);
        assert forall|i: int| 0 <= i < 4 implies #[trigger] u64x4(numbers)[i] == number_of_group(
            bytes@,
            width,
            start,
            4 * half + i,
        ) by {
            let number = 4 * half + i;
            number_is_in_bytes_of_pair(width, number);
            let in_page = start + number * width / 8;
            let eight = u8x32(lanes)@.subrange(8 * i, 8 * i + 8);
            assert forall|byte: int| 0 <= byte < 8 implies eight[byte] == bytes@[in_page
                + byte] by {
                let at = 8 * i + byte;
                let place = place_in_pair(width, number) + byte;
                assert(u8x32(four.places)[8 * i + byte] == place);
                assert(at / 16 == i / 2);
                assert(number / 2 * 2 == 4 * half + i / 2 * 2);
                assert(u8x32(lanes)[at] == u8x32(loaded)[at / 16 * 16 + place]);
            }
            assert(eight =~= bytes@.subrange(in_page, in_page + 8));
            let first_bit = (8 * start + number * width) as nat;
            number_is_in_window(bytes@, width as nat, first_bit, in_page as nat, eight);
            number_is_bounded(eight);
            lemma2_to64();
            let (lane, skipped) = (u64x4(lanes)[i], u64x4(four.moves)[i]);
            assert(lane == number_of(eight));
            assert(skipped == first_bit - 8 * in_page);
            bits_are_shifted_out(lane, skipped, width as nat);
        }
    }
    numbers
}

} // verus!
