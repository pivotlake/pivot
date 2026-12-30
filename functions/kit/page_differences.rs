//! Reads a page that has the differences between its numbers a part at a time, for a column
//! whose numbers have 32 bits.
//!
//! A number of such a page is the sum of all differences before it, so every difference has to
//! be added up, but nothing has to be written for a part of which no number is wanted: a
//! `DifferenceCursor` either reads the numbers of the next part, which it keeps, or only adds
//! up its differences. Only the low 32 bits of a number are calculated, as the numbers of a
//! 32-bit column have no others. There is no array of the numbers of a page: a reader that
//! tests every number takes them a part at a time (`keep_number_at`, `find_kept_from`), and a
//! reader of some rows asks for the numbers at their places (`read_numbers_at_places`).
//!
//! The differences of a part are packed with as few bits as they need. Four of them are taken
//! out with a handful of instructions that work on 16 bytes at once, if they have at most 25
//! bits each, and are added up in the same registers: the four after them only wait for the
//! sum of these four. Wider ones are read one after the other. The instructions are those of
//! `sql_semantics::simd::neon`, so a function with this file builds on aarch64 only.
//!
//! When a page is opened, its blocks are gone through once without reading their differences,
//! so that the page is known to be what `numbers_from_differences` describes before a number of
//! it is used. A page whose parts have more than `NUMBERS_AT_ONCE` numbers is not read here:
//! `DifferenceCursor::open` returns `None` for it.

use dispatch::UnaryError;
use sql_semantics::facts::packed_bits::{
    bits_are_shifted_out, number_at_bit, number_is_bounded, number_is_in_window,
    number_of_two_parts,
};
use sql_semantics::pipeline::bytes::number_of;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::scan::decoding::packed_numbers::read_long_packed_number;
use sql_semantics::scan::decoding::varints::{read_signed_varint, read_varint, skip_bytes};
use sql_semantics::scan::delta_encoding::{
    DeltaHeader, add_differences, bits_of, delta_header, differences_in_blocks,
    differences_in_parts, numbers_from_differences, signed_varint, smaller_of, sum_of_first,
};
use sql_semantics::scan::page_encoding::{after, packed_number, unpack};
use sql_semantics::simd::bits::find_u32;
use sql_semantics::simd::neon::{
    i32x4, int32x4_t, u8x16, u32x4, uint8x16_t, uint32x4_t, vaddq_u32, vaddvq_u32, vandq_u32,
    vdupq_laneq_u32, vdupq_n_u32, vextq_u32, vld1q_s32, vld1q_u8, vqtbl1q_u8, vreinterpretq_u32_u8,
    vshlq_u32, vst1q_u32,
};
use sql_semantics::simd::prefetch::prefetch;
use vstd::arithmetic::div_mod::{
    lemma_add_mod_noop, lemma_mod_bound, lemma_mod_mod, lemma_mul_mod_noop_right,
};
use vstd::arithmetic::power2::{
    lemma_pow2_pos, lemma_pow2_strictly_increases, lemma2_to64, lemma2_to64_rest, pow2,
};
use vstd::bits::low_bits_mask;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

/// The most bits of a number that is taken out together with three others: with up to 7 bits
/// before it, it has to be in four bytes.
const MAX_SHUFFLED_WIDTH: u32 = 25;

/// The most numbers that a part of a page can have that is read here.
pub const NUMBERS_AT_ONCE: usize = 256;

/// The 32 lowest bits of `number`.
pub open spec fn low_bits(number: int) -> u32 {
    (number % 0x1_0000_0000) as u32
}

/// Adding the low bits of two numbers gives the low bits of their sum.
proof fn low_bits_add_up(left: int, right: int)
    ensures
        low_bits(left).wrapping_add(low_bits(right)) == low_bits(left + right),
{
    lemma_add_mod_noop(left, right, 0x1_0000_0000);
}

proof fn small_number_is_its_low_bits(number: u32)
    ensures
        low_bits(number as int) == number,
{
}

/// Leaving out the high bits of a number leaves its low bits.
proof fn low_bits_of_long_number(number: u64)
    ensures
        number as u32 == low_bits(number as int),
{
    assert(number as u32 == number % 0x1_0000_0000) by (bit_vector);
}

proof fn low_bits_of_signed_number(number: i64)
    ensures
        number as u32 == low_bits(number as int),
{
    let bits = number as u64;
    assert(number >= 0 ==> number as u64 == number) by (bit_vector);
    assert(number < 0 ==> number as u64 == number + 0x1_0000_0000_0000_0000) by (bit_vector);
    assert(number as u32 == bits as u32) by (bit_vector)
        requires
            bits == number as u64,
    ;
    low_bits_of_long_number(bits);
    assert((number + 0x1_0000_0000_0000_0000) % 0x1_0000_0000 == number as int % 0x1_0000_0000);
}

/// The mask with the `width` lowest bits is one bit moved up, less 1.
proof fn mask_is_a_moved_bit(width: nat)
    requires
        width <= MAX_SHUFFLED_WIDTH,
    ensures
        low_bits_mask(width) == (1u64 << (width as u64)) - 1,
        low_bits_mask(width) < 0x200_0000,
{
    vstd::bits::lemma_u64_pow2_no_overflow(width);
    vstd::bits::lemma_u64_shl_is_mul(1, width as u64);
    lemma_pow2_strictly_increases(width, 26);
    lemma_pow2_pos(width);
    lemma2_to64();
}

/// A number of at most 25 bits is in the four bytes from the one with its first bit on.
proof fn number_is_in_four_bytes(bytes: Seq<u8>, first_bit: nat, width: nat, word: u32, mask: u32)
    requires
        width <= MAX_SHUFFLED_WIDTH,
        first_bit / 8 + 4 <= bytes.len(),
        word == number_of(bytes.subrange((first_bit / 8) as int, (first_bit / 8 + 4) as int)),
        mask == low_bits_mask(width),
    ensures
        (word >> ((first_bit % 8) as u32)) & mask == number_at_bit(bytes, first_bit, width),
{
    let start = first_bit / 8;
    let shift = first_bit % 8;
    let end = if start + 8 <= bytes.len() {
        start + 8
    } else {
        bytes.len()
    };
    let window = bytes.subrange(start as int, end as int);
    number_is_in_window(bytes, width, first_bit, start, window);
    let low = window.take(4);
    let high = window.skip(4);
    assert(low =~= bytes.subrange(start as int, (start + 4) as int));
    number_of_two_parts(window, 4);
    number_is_bounded(low);
    number_is_bounded(high);
    lemma2_to64();
    assert(8 * high.len() == 0 || 8 * high.len() == 8 || 8 * high.len() == 16 || 8 * high.len()
        == 24 || 8 * high.len() == 32);
    let low_number = number_of(low) as u64;
    let high_number = number_of(high) as u64;
    assert(pow2(32) * number_of(high) == high_number * 0x1_0000_0000);
    let whole = (low_number + high_number * 0x1_0000_0000) as u64;
    assert(whole == number_of(window));
    bits_are_shifted_out(whole, shift as u64, width);
    mask_is_a_moved_bit(width);
    let mask_of_whole = low_bits_mask(width) as u64;
    let shift_of_whole = shift as u64;
    let shift_of_word = shift as u32;
    let long_width = width as u64;
    assert(((word >> shift_of_word) & mask) as u64 == (whole >> shift_of_whole) & mask_of_whole)
        by (bit_vector)
        requires
            word as u64 == low_number,
            low_number < 0x1_0000_0000,
            high_number < 0x1_0000_0000,
            whole == low_number + high_number * 0x1_0000_0000,
            shift_of_whole < 8,
            shift_of_word as u64 == shift_of_whole,
            long_width <= 25,
            mask_of_whole == (1u64 << long_width) - 1,
            mask as u64 == mask_of_whole,
    ;
}

/// What a multiple of a width is for one of four numbers.
proof fn multiple_of_width(k: int, width: int)
    requires
        0 <= k < 4,
    ensures
        k * width == if k == 0 {
            0
        } else if k == 1 {
            width
        } else if k == 2 {
            2 * width
        } else {
            3 * width
        },
{
    assert(0 * width == 0 && 1 * width == width && 2 * width == width + width && 3 * width == width
        + width + width) by (nonlinear_arith);
}

/// Where four numbers of `width` bits each are in 16 bytes, the first of them `skipped` bits
/// after the first byte.
struct FourPlaces {
    /// Which of the 16 bytes each of the four bytes is that a number is in.
    positions: uint8x16_t,
    /// By how many bits each number has to be moved down, as a negative number.
    shifts: int32x4_t,
    /// The bits that a number has.
    masks: uint32x4_t,
}

impl FourPlaces {
    spec fn is_of(&self, width: nat, skipped: nat) -> bool {
        &&& width <= MAX_SHUFFLED_WIDTH
        &&& skipped < 8
        &&& forall|i: int|
            0 <= i < 16 ==> #[trigger] u8x16(self.positions)[i] == (skipped + (i / 4) * width) / 8
                + i % 4
        &&& forall|k: int|
            0 <= k < 4 ==> #[trigger] i32x4(self.shifts)[k] == -(((skipped + k * width) % 8) as int)
        &&& forall|k: int| 0 <= k < 4 ==> #[trigger] u32x4(self.masks)[k] == low_bits_mask(width)
    }
}

/// Finds where four numbers of `width` bits are, the first of them `skipped` bits after a byte.
fn find_four_places(width: u32, skipped: u32) -> (places: FourPlaces)
    requires
        width <= MAX_SHUFFLED_WIDTH,
        skipped < 8,
    ensures
        places.is_of(width as nat, skipped as nat),
{
    proof {
        mask_is_a_moved_bit(width as nat);
    }
    let mask = ((1u64 << width) - 1) as u32;
    let second_bit = skipped + width;
    let third_bit = skipped + 2 * width;
    let fourth_bit = skipped + 3 * width;
    let first = (skipped / 8) as u8;
    let second = (second_bit / 8) as u8;
    let third = (third_bit / 8) as u8;
    let fourth = (fourth_bit / 8) as u8;
    let positions: [u8; 16] = [
        first,
        first + 1,
        first + 2,
        first + 3,
        second,
        second + 1,
        second + 2,
        second + 3,
        third,
        third + 1,
        third + 2,
        third + 3,
        fourth,
        fourth + 1,
        fourth + 2,
        fourth + 3,
    ];
    let shifts: [i32; 4] = [
        -((skipped % 8) as i32),
        -((second_bit % 8) as i32),
        -((third_bit % 8) as i32),
        -((fourth_bit % 8) as i32),
    ];
    let places = FourPlaces {
        positions: vld1q_u8(&positions, 0),
        shifts: vld1q_s32(&shifts, 0),
        masks: vdupq_n_u32(mask),
    };
    proof {
        assert forall|i: int| 0 <= i < 16 implies #[trigger] u8x16(places.positions)[i] == (skipped
            + (i / 4) * width) / 8 + i % 4 by {
            assert(u8x16(places.positions)[i] == positions[0 + i]);
            multiple_of_width(i / 4, width as int);
            assert(i == 0 || i == 1 || i == 2 || i == 3 || i == 4 || i == 5 || i == 6 || i == 7 || i
                == 8 || i == 9 || i == 10 || i == 11 || i == 12 || i == 13 || i == 14 || i == 15);
            assert(positions[0] == first && positions[1] == first + 1 && positions[2] == first + 2
                && positions[3] == first + 3);
            assert(positions[4] == second && positions[5] == second + 1 && positions[6] == second
                + 2 && positions[7] == second + 3);
            assert(positions[8] == third && positions[9] == third + 1 && positions[10] == third + 2
                && positions[11] == third + 3);
            assert(positions[12] == fourth && positions[13] == fourth + 1 && positions[14] == fourth
                + 2 && positions[15] == fourth + 3);
        }
        assert forall|k: int| 0 <= k < 4 implies #[trigger] i32x4(places.shifts)[k] == -(((skipped
            + k * width) % 8) as int) by {
            assert(i32x4(places.shifts)[k] == shifts[0 + k]);
            multiple_of_width(k, width as int);
            assert(k == 0 || k == 1 || k == 2 || k == 3);
        }
    }
    places
}

/// The four bytes that were chosen for the number at `k` of four are the bytes from `byte` on
/// of the 16 that were loaded from `start` on.
proof fn chosen_bytes_are_of_number(
    bytes: Seq<u8>,
    start: int,
    loaded: [u8; 16],
    positions: [u8; 16],
    chosen: [u8; 16],
    k: int,
    byte: int,
)
    requires
        0 <= k < 4,
        0 <= byte <= 12,
        0 <= start,
        start + 16 <= bytes.len(),
        forall|i: int| 0 <= i < 16 ==> #[trigger] loaded[i] == bytes[start + i],
        forall|i: int|
            0 <= i < 16 ==> #[trigger] chosen[i] == if positions[i] < 16 {
                loaded[positions[i] as int]
            } else {
                0u8
            },
        positions[4 * k] == byte,
        positions[4 * k + 1] == byte + 1,
        positions[4 * k + 2] == byte + 2,
        positions[4 * k + 3] == byte + 3,
    ensures
        chosen@.subrange(4 * k, 4 * k + 4) =~= bytes.subrange(start + byte, start + byte + 4),
{
    let four = chosen@.subrange(4 * k, 4 * k + 4);
    let wanted = bytes.subrange(start + byte, start + byte + 4);
    assert(four.len() == 4 && wanted.len() == 4);
    assert forall|place: int| 0 <= place < 4 implies four[place] == wanted[place] by {
        let i = 4 * k + place;
        assert(positions[i] == byte + place);
        assert(chosen[i] == loaded[byte + place]);
        assert(loaded[byte + place] == bytes[start + (byte + place)]);
    }
}

/// The four numbers of `width` bits whose bits start `skipped` bits after the byte at `start`.
#[inline(always)]
fn unpack_four(
    bytes: &[u8],
    start: usize,
    places: &FourPlaces,
    width: Ghost<nat>,
    skipped: Ghost<nat>,
) -> (numbers: uint32x4_t)
    requires
        places.is_of(width@, skipped@),
        start + 16 <= bytes.len(),
    ensures
        forall|k: int|
            0 <= k < 4 ==> #[trigger] u32x4(numbers)[k] == number_at_bit(
                bytes@,
                (8 * start + skipped@ + k * width@) as nat,
                width@,
            ),
{
    let loaded = vld1q_u8(bytes, start);
    let chosen = vqtbl1q_u8(loaded, places.positions);
    let words = vreinterpretq_u32_u8(chosen);
    let moved = vshlq_u32(words, places.shifts);
    let numbers = vandq_u32(moved, places.masks);
    proof {
        assert forall|k: int| 0 <= k < 4 implies #[trigger] u32x4(numbers)[k] == number_at_bit(
            bytes@,
            (8 * start + skipped@ + k * width@) as nat,
            width@,
        ) by {
            assert(k == 0 || k == 1 || k == 2 || k == 3);
            multiple_of_width(k, width@ as int);
            let offset = (skipped@ + k * width@) as nat;
            let byte = offset / 8;
            let shift = offset % 8;
            let first_bit = (8 * start + offset) as nat;
            assert(offset <= 82);
            assert(byte <= 10);
            assert(first_bit / 8 == start + byte && first_bit % 8 == shift);
            let four = u8x16(chosen)@.subrange(4 * k, 4 * k + 4);
            assert forall|place: int| 0 <= place < 4 implies #[trigger] u8x16(places.positions)[4
                * k + place] == byte + place by {
                let i = 4 * k + place;
                assert(i / 4 == k && i % 4 == place);
            }
            assert(u8x16(places.positions)[4 * k + 0] == byte + 0);
            assert(u8x16(places.positions)[4 * k + 1] == byte + 1);
            assert(u8x16(places.positions)[4 * k + 2] == byte + 2);
            assert(u8x16(places.positions)[4 * k + 3] == byte + 3);
            chosen_bytes_are_of_number(
                bytes@,
                start as int,
                u8x16(loaded),
                u8x16(places.positions),
                u8x16(chosen),
                k,
                byte as int,
            );
            assert(four =~= bytes@.subrange(start + byte, start + byte + 4));
            let word = u32x4(words)[k];
            assert(word == find_u32(u8x16(chosen), k));
            number_is_bounded(four);
            lemma2_to64();
            assert(word == number_of(four));
            let mask = u32x4(places.masks)[k];
            number_is_in_four_bytes(bytes@, first_bit, width@, word, mask);
            assert(i32x4(places.shifts)[k] == -(shift as int));
            let low_shift = shift as u32;
            assert(u32x4(moved)[k] == word >> low_shift) by {
                if shift == 0 {
                    assert(word << 0u32 == word >> 0u32) by (bit_vector);
                }
            }
        }
    }
    numbers
}

/// The sum of the first `count` numbers of `width` bits in `bytes`.
pub open spec fn sum_of_packed(bytes: Seq<u8>, width: nat, count: nat) -> int
    decreases count,
{
    if count == 0 {
        0
    } else {
        sum_of_packed(bytes, width, (count - 1) as nat) + packed_number(bytes, width, count - 1)
    }
}

/// A number of at most 25 bits is below what the 26th bit is worth.
proof fn packed_number_is_small(bytes: Seq<u8>, width: nat, i: int)
    requires
        width <= MAX_SHUFFLED_WIDTH,
    ensures
        packed_number(bytes, width, i) < 0x200_0000,
{
    lemma_pow2_pos(width);
    lemma_pow2_strictly_increases(width, 26);
    lemma2_to64();
    let moved = number_of(bytes) / pow2((i * width) as nat);
    lemma_mod_bound(moved as int, pow2(width) as int);
}

/// The low bits of the sum of the first `count` numbers of `width` bits in `bytes`. Nothing is
/// written for it.
fn sum_packed(bytes: &[u8], width: u32, count: usize) -> (sum: u32)
    requires
        width <= 64,
        count <= NUMBERS_AT_ONCE,
        count * width <= 8 * bytes.len(),
    ensures
        sum == low_bits(sum_of_packed(bytes@, width as nat, count as nat)),
{
    let mut done: usize = 0;
    let mut sum: u32 = 0;
    if width <= MAX_SHUFFLED_WIDTH {
        let low_places = find_four_places(width, 0);
        let high_skipped = (4 * width) % 8;
        let high_places = find_four_places(width, high_skipped);
        let high_start = (4 * width / 8) as usize;
        let group_len = width as usize;
        let mut start: usize = 0;
        let mut low_sums = vdupq_n_u32(0);
        let mut high_sums = vdupq_n_u32(0);
        proof {
            assert(count * width <= NUMBERS_AT_ONCE * 64) by (nonlinear_arith)
                requires
                    count <= NUMBERS_AT_ONCE,
                    width <= 64,
            ;
        }
        while done + 8 <= count && bytes.len() - start >= high_start + 16
            invariant
                width <= MAX_SHUFFLED_WIDTH,
                low_places.is_of(width as nat, 0),
                high_places.is_of(width as nat, high_skipped as nat),
                8 * high_start + high_skipped == 4 * width,
                group_len == width,
                count <= NUMBERS_AT_ONCE,
                count * width <= 8 * bytes.len(),
                done <= count,
                8 * start == done * width,
                start <= bytes.len(),
                forall|k: int| 0 <= k < 4 ==> 8 * #[trigger] u32x4(low_sums)[k] <= done * 0x1ff_ffff,
                forall|k: int|
                    0 <= k < 4 ==> 8 * #[trigger] u32x4(high_sums)[k] <= done * 0x1ff_ffff,
                u32x4(low_sums)[0] + u32x4(low_sums)[1] + u32x4(low_sums)[2] + u32x4(low_sums)[3]
                    + u32x4(high_sums)[0] + u32x4(high_sums)[1] + u32x4(high_sums)[2] + u32x4(
                    high_sums,
                )[3] == sum_of_packed(bytes@, width as nat, done as nat),
            decreases count - done,
        {
            let first_four = unpack_four(bytes, start, &low_places, Ghost(width as nat), Ghost(0));
            let last_four = unpack_four(
                bytes,
                start + high_start,
                &high_places,
                Ghost(width as nat),
                Ghost(high_skipped as nat),
            );
            let ghost low_before = low_sums;
            let ghost high_before = high_sums;
            low_sums = vaddq_u32(low_sums, first_four);
            high_sums = vaddq_u32(high_sums, last_four);
            proof {
                let all = bytes@;
                let bits = width as nat;
                assert forall|k: int| 0 <= k < 4 implies #[trigger] u32x4(first_four)[k]
                    == packed_number(all, bits, done + k) by {
                    assert((done + k) * width == 8 * start + k * width) by (nonlinear_arith)
                        requires
                            8 * start == done * width,
                    ;
                }
                assert forall|k: int| 0 <= k < 4 implies #[trigger] u32x4(last_four)[k]
                    == packed_number(all, bits, done + 4 + k) by {
                    assert((done + 4 + k) * width == 8 * (start + high_start) + high_skipped + k
                        * width) by (nonlinear_arith)
                        requires
                            8 * start == done * width,
                            8 * high_start + high_skipped == 4 * width,
                    ;
                }
                assert forall|k: int| 0 <= k < 4 implies #[trigger] u32x4(low_sums)[k] == u32x4(
                    low_before,
                )[k] + packed_number(all, bits, done + k) && 8 * u32x4(low_sums)[k] <= (done + 8)
                    * 0x1ff_ffff by {
                    packed_number_is_small(all, bits, done + k);
                    assert(u32x4(first_four)[k] == packed_number(all, bits, done + k));
                }
                assert forall|k: int| 0 <= k < 4 implies #[trigger] u32x4(high_sums)[k] == u32x4(
                    high_before,
                )[k] + packed_number(all, bits, done + 4 + k) && 8 * u32x4(high_sums)[k] <= (done
                    + 8) * 0x1ff_ffff by {
                    packed_number_is_small(all, bits, done + 4 + k);
                    assert(u32x4(last_four)[k] == packed_number(all, bits, done + 4 + k));
                }
                assert(u32x4(low_sums)[0] == u32x4(low_before)[0] + packed_number(
                    all,
                    bits,
                    done + 0,
                ));
                assert(u32x4(low_sums)[1] == u32x4(low_before)[1] + packed_number(
                    all,
                    bits,
                    done + 1,
                ));
                assert(u32x4(low_sums)[2] == u32x4(low_before)[2] + packed_number(
                    all,
                    bits,
                    done + 2,
                ));
                assert(u32x4(low_sums)[3] == u32x4(low_before)[3] + packed_number(
                    all,
                    bits,
                    done + 3,
                ));
                assert(u32x4(high_sums)[0] == u32x4(high_before)[0] + packed_number(
                    all,
                    bits,
                    done + 4 + 0,
                ));
                assert(u32x4(high_sums)[1] == u32x4(high_before)[1] + packed_number(
                    all,
                    bits,
                    done + 4 + 1,
                ));
                assert(u32x4(high_sums)[2] == u32x4(high_before)[2] + packed_number(
                    all,
                    bits,
                    done + 4 + 2,
                ));
                assert(u32x4(high_sums)[3] == u32x4(high_before)[3] + packed_number(
                    all,
                    bits,
                    done + 4 + 3,
                ));
                eight_more_are_summed(all, bits, done as nat);
                assert((done + 8) * width == done * width + 8 * width) by (nonlinear_arith);
                assert((done + 8) * width <= count * width) by (nonlinear_arith)
                    requires
                        done + 8 <= count,
                ;
            }
            done += 8;
            start += group_len;
        }
        let low_sum = vaddvq_u32(low_sums);
        let high_sum = vaddvq_u32(high_sums);
        sum = low_sum.wrapping_add(high_sum);
        proof {
            let low_total = u32x4(low_sums)[0] + u32x4(low_sums)[1] + u32x4(low_sums)[2] + u32x4(
                low_sums,
            )[3];
            let high_total = u32x4(high_sums)[0] + u32x4(high_sums)[1] + u32x4(high_sums)[2]
                + u32x4(high_sums)[3];
            assert(low_sum == low_total);
            assert(high_sum == high_total);
            small_number_is_its_low_bits(low_sum);
            small_number_is_its_low_bits(high_sum);
            low_bits_add_up(low_total, high_total);
        }
    }
    while done < count
        invariant
            width <= 64,
            count <= NUMBERS_AT_ONCE,
            count * width <= 8 * bytes.len(),
            done <= count,
            sum == low_bits(sum_of_packed(bytes@, width as nat, done as nat)),
        decreases count - done,
    {
        proof {
            assert((done + 1) * width <= count * width) by (nonlinear_arith)
                requires
                    done + 1 <= count,
            ;
        }
        let number = read_long_packed_number(bytes, width, done);
        proof {
            low_bits_add_up(sum_of_packed(bytes@, width as nat, done as nat), number as int);
        }
        sum = sum.wrapping_add((number % 0x1_0000_0000) as u32);
        done += 1;
    }
    sum
}

/// The sum of eight more numbers is that of the numbers before them and these eight.
proof fn eight_more_are_summed(bytes: Seq<u8>, width: nat, done: nat)
    ensures
        sum_of_packed(bytes, width, done + 8) == sum_of_packed(bytes, width, done) + packed_number(
            bytes,
            width,
            done as int + 0,
        ) + packed_number(bytes, width, done as int + 1) + packed_number(
            bytes,
            width,
            done as int + 2,
        ) + packed_number(bytes, width, done as int + 3) + packed_number(
            bytes,
            width,
            done as int + 4 + 0,
        ) + packed_number(bytes, width, done as int + 4 + 1) + packed_number(
            bytes,
            width,
            done as int + 4 + 2,
        ) + packed_number(bytes, width, done as int + 4 + 3),
{
    let first = done as int;
    assert(sum_of_packed(bytes, width, done + 1) == sum_of_packed(bytes, width, done)
        + packed_number(bytes, width, first + 0));
    assert(sum_of_packed(bytes, width, done + 2) == sum_of_packed(bytes, width, done + 1)
        + packed_number(bytes, width, first + 1));
    assert(sum_of_packed(bytes, width, done + 3) == sum_of_packed(bytes, width, done + 2)
        + packed_number(bytes, width, first + 2));
    assert(sum_of_packed(bytes, width, done + 4) == sum_of_packed(bytes, width, done + 3)
        + packed_number(bytes, width, first + 3));
    assert(sum_of_packed(bytes, width, done + 5) == sum_of_packed(bytes, width, done + 4)
        + packed_number(bytes, width, first + 4 + 0));
    assert(sum_of_packed(bytes, width, done + 6) == sum_of_packed(bytes, width, done + 5)
        + packed_number(bytes, width, first + 4 + 1));
    assert(sum_of_packed(bytes, width, done + 7) == sum_of_packed(bytes, width, done + 6)
        + packed_number(bytes, width, first + 4 + 2));
    assert(sum_of_packed(bytes, width, done + 8) == sum_of_packed(bytes, width, done + 7)
        + packed_number(bytes, width, first + 4 + 3));
}

/// The low bits of the number of a page at `place`: of its first number and all differences
/// before that place.
pub open spec fn number_at(first_number: int, differences: Seq<int>, place: nat) -> u32 {
    low_bits(first_number + sum_of_first(differences, place))
}

/// The numbers that differences lead to have these low bits.
proof fn numbers_have_low_bits(first_number: int, differences: Seq<int>, place: nat)
    requires
        place <= differences.len(),
    ensures
        add_differences(first_number, differences)[place as int] as u32 == number_at(
            first_number,
            differences,
            place,
        ),
{
    let number = first_number + sum_of_first(differences, place);
    let bits = bits_of(number);
    lemma2_to64();
    lemma2_to64_rest();
    lemma_mod_mod(number, 0x1_0000_0000, 0x1_0000_0000);
    assert(0x1_0000_0000int * 0x1_0000_0000int == 0x1_0000_0000_0000_0000int);
    low_bits_of_long_number(bits);
}

/// `after` twice is `after` once.
proof fn after_is_after(bytes: Seq<u8>, first: nat, second: nat)
    ensures
        after(after(bytes, first), second) == after(bytes, first + second),
{
    if first <= bytes.len() && second <= bytes.len() - first {
        assert(bytes.skip(first as int).skip(second as int) =~= bytes.skip((first + second) as int));
    } else if first <= bytes.len() {
    } else {
        assert(after(Seq::<u8>::empty(), second) =~= Seq::<u8>::empty());
    }
}

/// Nothing is after the end.
proof fn nothing_is_after_the_end(bytes: Seq<u8>, count: nat)
    requires
        bytes.len() <= count,
    ensures
        after(bytes, count) == after(bytes, bytes.len()),
{
    assert(bytes.skip(bytes.len() as int) =~= Seq::<u8>::empty());
}

/// The parts of a block have as many differences as are asked for, if the block has enough
/// parts for them.
proof fn parts_have_all(bytes: Seq<u8>, widths: Seq<u8>, part_len: nat, smallest: int, count: nat)
    requires
        differences_in_parts(bytes, widths, part_len, smallest, count) is Some,
        count <= part_len * widths.len(),
    ensures
        differences_in_parts(bytes, widths, part_len, smallest, count)->Some_0.0.len() == count,
    decreases widths.len(),
{
    if widths.len() == 0 || count == 0 {
        assert(part_len * 0 == 0);
    } else {
        let width = widths[0] as nat;
        let len = part_len * width / 8;
        let count_here = smaller_of(part_len, count);
        assert(part_len * (widths.len() - 1) == part_len * widths.len() - part_len)
            by (nonlinear_arith);
        assert(part_len * (widths.len() - 1) >= 0) by (nonlinear_arith)
            requires
                widths.len() >= 1,
        ;
        parts_have_all(
            after(bytes, len),
            widths.drop_first(),
            part_len,
            smallest,
            (count - count_here) as nat,
        );
    }
}

/// The blocks of a page have as many differences as are asked for.
proof fn blocks_have_all(bytes: Seq<u8>, part_len: nat, part_count: nat, count: nat)
    requires
        differences_in_blocks(bytes, part_len, part_count, count) is Some,
    ensures
        differences_in_blocks(bytes, part_len, part_count, count)->Some_0.0.len() == count,
    decreases count,
{
    if count > 0 {
        let (smallest, smallest_len) = signed_varint(bytes)->Some_0;
        let widths = after(bytes, smallest_len);
        let parts = after(widths, part_count);
        let count_here = smaller_of(part_len * part_count, count);
        let taken = widths.take(part_count as int);
        parts_have_all(parts, taken, part_len, smallest, count_here);
        let (here, len) = differences_in_parts(parts, taken, part_len, smallest, count_here)->Some_0;
        blocks_have_all(after(parts, len), part_len, part_count, (count - count_here) as nat);
    }
}

/// Whether the blocks from the byte at `at` on have the differences from the one at `passed`
/// on.
#[verifier::opaque]
pub open spec fn are_blocks_from(
    bytes: Seq<u8>,
    at: nat,
    part_len: nat,
    part_count: nat,
    differences: Seq<int>,
    passed: nat,
) -> bool {
    &&& passed <= differences.len()
    &&& differences_in_blocks(
        after(bytes, at),
        part_len,
        part_count,
        (differences.len() - passed) as nat,
    ) matches Some((rest, _)) && rest == differences.skip(passed as int)
}

/// Whether the parts from the byte at `at` on, which have the widths `widths`, have the next
/// `block_left` differences from the one at `passed` on, and the blocks after them the others.
#[verifier::opaque]
pub open spec fn are_parts_from(
    bytes: Seq<u8>,
    at: nat,
    widths: Seq<u8>,
    part_len: nat,
    part_count: nat,
    smallest: int,
    block_left: nat,
    differences: Seq<int>,
    passed: nat,
) -> bool {
    &&& passed + block_left <= differences.len()
    &&& differences_in_parts(after(bytes, at), widths, part_len, smallest, block_left) matches Some(
        (here, len),
    ) && {
        &&& here == differences.subrange(passed as int, (passed + block_left) as int)
        &&& are_blocks_from(bytes, at + len, part_len, part_count, differences, passed + block_left)
    }
}

/// How many differences the next block has of those from the one at `passed` on.
pub open spec fn differences_of_block(
    part_len: nat,
    part_count: nat,
    differences: Seq<int>,
    passed: nat,
) -> nat {
    smaller_of(part_len * part_count, (differences.len() - passed) as nat)
}

/// What a block starts with, if it has differences: its smallest difference and the widths of
/// its parts, and then the parts.
proof fn a_block_starts(
    bytes: Seq<u8>,
    at: nat,
    part_len: nat,
    part_count: nat,
    differences: Seq<int>,
    passed: nat,
)
    requires
        are_blocks_from(bytes, at, part_len, part_count, differences, passed),
        passed < differences.len(),
        0 < part_len,
        0 < part_count,
    ensures
        signed_varint(after(bytes, at)) matches Some((smallest, smallest_len)) && {
            let widths_at = at + smallest_len;
            let block_left = differences_of_block(part_len, part_count, differences, passed);
            &&& widths_at + part_count <= bytes.len()
            &&& block_left > 0
            &&& are_parts_from(
                bytes,
                widths_at + part_count,
                bytes.subrange(widths_at as int, (widths_at + part_count) as int),
                part_len,
                part_count,
                smallest,
                block_left,
                differences,
                passed,
            )
        },
{
    reveal(are_blocks_from);
    reveal(are_parts_from);
    let block = after(bytes, at);
    let left = (differences.len() - passed) as nat;
    let (smallest, smallest_len) = signed_varint(block)->Some_0;
    let widths = after(block, smallest_len);
    let parts = after(widths, part_count);
    let block_left = smaller_of(part_len * part_count, left);
    let widths_at = at + smallest_len;
    assert(part_len * part_count > 0) by (nonlinear_arith)
        requires
            part_len > 0,
            part_count > 0,
    ;
    assert(part_count <= widths.len());
    assert(at <= bytes.len());
    assert(smallest_len <= block.len());
    assert(widths =~= bytes.skip(widths_at as int));
    assert(parts =~= bytes.skip((widths_at + part_count) as int));
    assert(parts == after(bytes, widths_at + part_count));
    let taken = widths.take(part_count as int);
    assert(taken =~= bytes.subrange(widths_at as int, (widths_at + part_count) as int));
    parts_have_all(parts, taken, part_len, smallest, block_left);
    let (here, len) = differences_in_parts(parts, taken, part_len, smallest, block_left)->Some_0;
    after_is_after(bytes, widths_at + part_count, len);
    let later = differences_in_blocks(
        after(parts, len),
        part_len,
        part_count,
        (left - block_left) as nat,
    )->Some_0.0;
    let rest = differences.skip(passed as int);
    assert(here + later == rest);
    assert(here =~= differences.subrange(passed as int, (passed + block_left) as int)) by {
        assert forall|i: int| 0 <= i < block_left implies here[i] == differences[passed + i] by {
            assert((here + later)[i] == rest[i]);
        }
    }
    assert(later =~= differences.skip((passed + block_left) as int)) by {
        blocks_have_all(after(parts, len), part_len, part_count, (left - block_left) as nat);
        assert forall|i: int| 0 <= i < later.len() implies later[i] == differences[passed
            + block_left + i] by {
            assert((here + later)[block_left + i] == rest[block_left + i]);
        }
    }
}

/// Where the part after one that starts at `at` and has `len` bytes starts.
pub open spec fn end_of_part(bytes: Seq<u8>, at: nat, len: nat) -> nat {
    if at + len <= bytes.len() {
        at + len
    } else {
        bytes.len()
    }
}

/// What the next part of a block is that has differences left: as many numbers of the width
/// that the block says for it as it has differences, which are these numbers and the smallest
/// difference of the block. The other parts follow it.
proof fn a_part_follows(
    bytes: Seq<u8>,
    at: nat,
    widths: Seq<u8>,
    part_len: nat,
    part_count: nat,
    smallest: int,
    block_left: nat,
    differences: Seq<int>,
    passed: nat,
)
    requires
        are_parts_from(
            bytes,
            at,
            widths,
            part_len,
            part_count,
            smallest,
            block_left,
            differences,
            passed,
        ),
        block_left > 0,
        at <= bytes.len(),
    ensures
        widths.len() > 0,
        ({
            let width = widths[0] as nat;
            let count_here = smaller_of(part_len, block_left);
            &&& width <= 64
            &&& count_here * width <= 8 * (bytes.len() - at)
            &&& forall|i: int|
                0 <= i < count_here ==> #[trigger] differences[passed + i] == smallest
                    + packed_number(after(bytes, at), width, i)
            &&& are_parts_from(
                bytes,
                end_of_part(bytes, at, part_len * width / 8),
                widths.drop_first(),
                part_len,
                part_count,
                smallest,
                (block_left - count_here) as nat,
                differences,
                passed + count_here,
            )
        }),
{
    reveal(are_blocks_from);
    reveal(are_parts_from);
    let part = after(bytes, at);
    let (here, all_len) = differences_in_parts(part, widths, part_len, smallest, block_left)->Some_0;
    assert(here.len() == block_left);
    let width = widths[0] as nat;
    let len = part_len * width / 8;
    let count_here = smaller_of(part_len, block_left);
    let left = (block_left - count_here) as nat;
    let (later, later_len) = differences_in_parts(
        after(part, len),
        widths.drop_first(),
        part_len,
        smallest,
        left,
    )->Some_0;
    let numbers = unpack(part, width, count_here);
    let first = numbers.map_values(|number: nat| smallest + number);
    assert(here == first + later);
    assert(all_len == len + later_len);
    assert forall|i: int| 0 <= i < count_here implies #[trigger] differences[passed + i] == smallest
        + packed_number(part, width, i) by {
        assert(here[i] == first[i]);
        assert(first[i] == smallest + numbers[i]);
    }
    assert(later =~= differences.subrange(
        (passed + count_here) as int,
        (passed + block_left) as int,
    )) by {
        assert(later.len() == left);
        assert forall|i: int| 0 <= i < left implies later[i] == differences[passed + count_here
            + i] by {
            assert(here[count_here + i] == later[i]);
        }
    }
    let end = end_of_part(bytes, at, len);
    after_is_after(bytes, at, len);
    if at + len > bytes.len() {
        nothing_is_after_the_end(bytes, at + len);
        nothing_is_after_the_end(bytes, at + len + later_len);
        nothing_is_after_the_end(bytes, end + later_len);
    }
    assert(after(bytes, end) == after(part, len));
    assert(after(bytes, end + later_len) == after(bytes, at + all_len));
}

/// A block that has differences left has a part left.
proof fn a_part_is_left(
    bytes: Seq<u8>,
    at: nat,
    widths: Seq<u8>,
    part_len: nat,
    part_count: nat,
    smallest: int,
    block_left: nat,
    differences: Seq<int>,
    passed: nat,
)
    requires
        are_parts_from(
            bytes,
            at,
            widths,
            part_len,
            part_count,
            smallest,
            block_left,
            differences,
            passed,
        ),
        block_left > 0,
    ensures
        widths.len() > 0,
{
    reveal(are_parts_from);
    let here = differences_in_parts(
        after(bytes, at),
        widths,
        part_len,
        smallest,
        block_left,
    )->Some_0.0;
    assert(here.len() == block_left);
}

/// After the last difference of a block comes the next block.
proof fn a_block_follows(
    bytes: Seq<u8>,
    at: nat,
    widths: Seq<u8>,
    part_len: nat,
    part_count: nat,
    smallest: int,
    differences: Seq<int>,
    passed: nat,
)
    requires
        are_parts_from(bytes, at, widths, part_len, part_count, smallest, 0, differences, passed),
    ensures
        are_blocks_from(bytes, at, part_len, part_count, differences, passed),
{
    reveal(are_parts_from);
}

/// The sum of the differences up to the end of a part is that of those before it, and of the
/// numbers of the part with the smallest difference of its block added to each.
proof fn differences_of_part_add_up(
    differences: Seq<int>,
    passed: nat,
    count: nat,
    smallest: int,
    part: Seq<u8>,
    width: nat,
)
    requires
        passed + count <= differences.len(),
        forall|i: int|
            0 <= i < count ==> #[trigger] differences[passed + i] == smallest + packed_number(
                part,
                width,
                i,
            ),
    ensures
        sum_of_first(differences, passed + count) == sum_of_first(differences, passed) + count
            * smallest + sum_of_packed(part, width, count),
    decreases count,
{
    if count > 0 {
        differences_of_part_add_up(differences, passed, (count - 1) as nat, smallest, part, width);
        assert(differences[passed + (count - 1)] == smallest + packed_number(
            part,
            width,
            count - 1,
        ));
        assert(count * smallest == (count - 1) * smallest + smallest) by (nonlinear_arith);
    } else {
        assert(count * smallest == 0) by (nonlinear_arith)
            requires
                count == 0,
        ;
    }
}

/// What a page starts with, see `DeltaHeader`.
struct PageStart {
    part_len: usize,
    part_count: usize,
    count: u64,
    first_number: i64,
}

/// Reads what the page starts with, and returns in how many bytes that is.
fn read_page_start(bytes: &[u8]) -> (result: Result<(PageStart, usize), UnaryError>)
    ensures
        result matches Ok((start, len)) ==> {
            &&& len <= bytes.len()
            &&& 0 < start.part_len <= u32::MAX
            &&& 0 < start.part_count <= u32::MAX
            &&& delta_header(bytes@) == Some(
                DeltaHeader {
                    part_len: start.part_len as nat,
                    part_count: start.part_count as nat,
                    count: start.count as nat,
                    first_number: start.first_number as int,
                    len: len as nat,
                },
            )
        },
{
    let (block_len, len) = read_varint(bytes)?;
    let rest = skip_bytes(bytes, len);
    let (part_count, part_count_len) = read_varint(rest)?;
    let rest = skip_bytes(rest, part_count_len);
    let (count, count_len) = read_varint(rest)?;
    let rest = skip_bytes(rest, count_len);
    let (first_number, first_number_len) = read_signed_varint(rest)?;
    proof {
        let second_end = (len + part_count_len) as nat;
        assert(after(bytes@, 0) =~= bytes@);
        after_is_after(bytes@, len as nat, part_count_len as nat);
        after_is_after(bytes@, second_end, count_len as nat);
    }
    if part_count == 0 || block_len == 0 || block_len > u32::MAX as u64 || part_count > u32::MAX
        as u64 || block_len % part_count != 0 {
        return Err(create_error("a page has blocks of an unknown size"));
    }
    let part_len = (block_len / part_count) as usize;
    if part_len % 32 != 0 {
        return Err(create_error("a page has blocks of an unknown size"));
    }
    proof {
        assert(part_len > 0) by (nonlinear_arith)
            requires
                part_len == block_len / part_count,
                block_len % part_count == 0,
                block_len > 0,
                part_count > 0,
        ;
        assert(part_len <= block_len) by (nonlinear_arith)
            requires
                part_len == block_len / part_count,
                part_count > 0,
        ;
    }
    let start = PageStart { part_len, part_count: part_count as usize, count, first_number };
    Ok((start, len + part_count_len + count_len + first_number_len))
}

/// The most bytes that a part can have that is read here.
const MAX_PART_BYTES: u64 = 2048;

/// Goes through the parts of a block that has `count` differences, without reading these: the
/// widths of the parts are in the bytes from `widths_at` up to `parts_at`, where the parts
/// start. Returns in how many bytes the parts are. Fails if a part is not in the page.
fn check_parts(
    bytes: &[u8],
    widths_at: usize,
    parts_at: usize,
    part_len: usize,
    part_count: usize,
    count: usize,
    smallest: Ghost<int>,
) -> (result: Result<u64, UnaryError>)
    requires
        widths_at + part_count == parts_at,
        parts_at <= bytes.len(),
        0 < part_len <= NUMBERS_AT_ONCE,
        part_count <= u32::MAX,
    ensures
        result matches Ok(len) ==> differences_in_parts(
            after(bytes@, parts_at as nat),
            bytes@.subrange(widths_at as int, parts_at as int),
            part_len as nat,
            smallest@,
            count as nat,
        ) matches Some((_, parts_len)) && parts_len == len,
{
    let ghost widths = bytes@.subrange(widths_at as int, parts_at as int);
    let ghost all = differences_in_parts(
        after(bytes@, parts_at as nat),
        widths,
        part_len as nat,
        smallest@,
        count as nat,
    );
    let room = (bytes.len() - parts_at) as u64;
    let mut part: usize = 0;
    let mut left = count;
    let mut len: u64 = 0;
    proof {
        assert(widths.skip(0) =~= widths);
    }
    while part < part_count && left > 0
        invariant
            widths == bytes@.subrange(widths_at as int, parts_at as int),
            widths_at + part_count == parts_at,
            parts_at <= bytes.len(),
            room == bytes.len() - parts_at,
            0 < part_len <= NUMBERS_AT_ONCE,
            part_count <= u32::MAX,
            part <= part_count,
            len <= part * MAX_PART_BYTES,
            all == differences_in_parts(
                after(bytes@, parts_at as nat),
                widths,
                part_len as nat,
                smallest@,
                count as nat,
            ),
            differences_in_parts(
                after(bytes@, (parts_at + len) as nat),
                widths.skip(part as int),
                part_len as nat,
                smallest@,
                left as nat,
            ) matches Some((_, later_len)) ==> all matches Some((_, all_len)) && all_len == len
                + later_len,
        decreases part_count - part,
    {
        let width = bytes[widths_at + part] as usize;
        if width > 64 {
            return Err(create_error("a number has more than 64 bits"));
        }
        let count_here = if part_len < left {
            part_len
        } else {
            left
        };
        let room_left = if len <= room {
            room - len
        } else {
            0
        };
        proof {
            assert(count_here * width <= NUMBERS_AT_ONCE * 64) by (nonlinear_arith)
                requires
                    count_here <= NUMBERS_AT_ONCE,
                    width <= 64,
            ;
            assert(part_len * width <= NUMBERS_AT_ONCE * 64) by (nonlinear_arith)
                requires
                    part_len <= NUMBERS_AT_ONCE,
                    width <= 64,
            ;
        }
        if ((count_here * width + 7) / 8) as u64 > room_left {
            return Err(create_error("a page ends before a block does"));
        }
        let ghost part_bytes = after(bytes@, (parts_at + len) as nat);
        let ghost widths_left = widths.skip(part as int);
        let ghost len_before = len;
        let part_bytes_len = (part_len * width / 8) as u64;
        left -= count_here;
        len += part_bytes_len;
        part += 1;
        proof {
            assert(widths_left[0] == bytes[widths_at + part - 1]);
            assert(widths_left.drop_first() =~= widths.skip(part as int));
            assert(part_bytes.len() == room_left);
            after_is_after(bytes@, (parts_at + len_before) as nat, part_bytes_len as nat);
        }
    }
    Ok(len)
}

/// Goes through the blocks from the byte at `at` on that have `count` differences, without
/// reading these. Fails unless the bytes are what such blocks have to be.
fn check_blocks(bytes: &[u8], at: usize, part_len: usize, part_count: usize, count: usize) -> (result:
    Result<(), UnaryError>)
    requires
        at <= bytes.len(),
        0 < part_len <= NUMBERS_AT_ONCE,
        0 < part_count <= u32::MAX,
    ensures
        result is Ok ==> differences_in_blocks(
            after(bytes@, at as nat),
            part_len as nat,
            part_count as nat,
            count as nat,
        ) is Some,
{
    let ghost all = differences_in_blocks(
        after(bytes@, at as nat),
        part_len as nat,
        part_count as nat,
        count as nat,
    );
    let mut at = at;
    let mut left = count;
    while left > 0
        invariant
            at <= bytes.len(),
            0 < part_len <= NUMBERS_AT_ONCE,
            0 < part_count <= u32::MAX,
            differences_in_blocks(
                after(bytes@, at as nat),
                part_len as nat,
                part_count as nat,
                left as nat,
            ) is Some ==> all is Some,
        decreases left,
    {
        let ghost block = after(bytes@, at as nat);
        let ghost left_before = left;
        let (smallest, smallest_len) = read_signed_varint(skip_bytes(bytes, at))?;
        let widths_at = at + smallest_len;
        if bytes.len() - widths_at < part_count {
            return Err(create_error("a page ends before a block does"));
        }
        let parts_at = widths_at + part_count;
        proof {
            assert(part_len * part_count <= NUMBERS_AT_ONCE * u32::MAX) by (nonlinear_arith)
                requires
                    part_len <= NUMBERS_AT_ONCE,
                    part_count <= u32::MAX,
            ;
            assert(part_len * part_count > 0) by (nonlinear_arith)
                requires
                    part_len > 0,
                    part_count > 0,
            ;
        }
        let block_len = part_len as u64 * part_count as u64;
        let count_here = if block_len < left as u64 {
            block_len as usize
        } else {
            left
        };
        let len = check_parts(
            bytes,
            widths_at,
            parts_at,
            part_len,
            part_count,
            count_here,
            Ghost(smallest as int),
        )?;
        left -= count_here;
        let ghost parts_end = (parts_at + len) as nat;
        at = if len <= (bytes.len() - parts_at) as u64 {
            parts_at + len as usize
        } else {
            bytes.len()
        };
        proof {
            let widths = after(block, smallest_len as nat);
            let parts = after(widths, part_count as nat);
            after_is_after(bytes@, (widths_at - smallest_len) as nat, smallest_len as nat);
            after_is_after(bytes@, widths_at as nat, part_count as nat);
            assert(widths =~= bytes@.skip(widths_at as int));
            assert(widths.take(part_count as int) =~= bytes@.subrange(
                widths_at as int,
                parts_at as int,
            ));
            after_is_after(bytes@, parts_at as nat, len as nat);
            if parts_end > bytes.len() {
                nothing_is_after_the_end(bytes@, parts_end);
            }
            assert(after(parts, len as nat) == after(bytes@, at as nat));
        }
    }
    Ok(())
}

/// Where a block starts whose parts are read next.
struct BlockStart {
    /// Where the widths of its parts are.
    widths_at: usize,
    /// Where its first part is.
    parts_at: usize,
    /// How many differences it has.
    block_left: usize,
    /// The low bits of its smallest difference.
    smallest: u32,
    smallest_of_block: Ghost<int>,
}

/// Reads what the block at `at` starts with, which has the differences from the one at
/// `passed` on, of which `left` are left.
fn find_block(
    bytes: &[u8],
    at: usize,
    part_len: usize,
    part_count: usize,
    left: usize,
    differences: Ghost<Seq<int>>,
    passed: Ghost<nat>,
) -> (result: Result<BlockStart, UnaryError>)
    requires
        at <= bytes.len(),
        0 < part_len <= NUMBERS_AT_ONCE,
        0 < part_count <= u32::MAX,
        0 < left,
        left == differences@.len() - passed@,
        are_blocks_from(
            bytes@,
            at as nat,
            part_len as nat,
            part_count as nat,
            differences@,
            passed@,
        ),
    ensures
        result matches Ok(block) ==> {
            &&& block.widths_at + part_count == block.parts_at
            &&& block.parts_at <= bytes.len()
            &&& 0 < block.block_left <= left
            &&& block.smallest == low_bits(block.smallest_of_block@)
            &&& are_parts_from(
                bytes@,
                block.parts_at as nat,
                bytes@.subrange(block.widths_at as int, block.parts_at as int),
                part_len as nat,
                part_count as nat,
                block.smallest_of_block@,
                block.block_left as nat,
                differences@,
                passed@,
            )
        },
{
    let (smallest, smallest_len) = read_signed_varint(skip_bytes(bytes, at))?;
    proof {
        a_block_starts(
            bytes@,
            at as nat,
            part_len as nat,
            part_count as nat,
            differences@,
            passed@,
        );
        low_bits_of_signed_number(smallest);
        assert(part_len * part_count <= NUMBERS_AT_ONCE * u32::MAX) by (nonlinear_arith)
            requires
                part_len <= NUMBERS_AT_ONCE,
                part_count <= u32::MAX,
        ;
    }
    let widths_at = at + smallest_len;
    let parts_at = widths_at + part_count;
    let block_len = part_len as u64 * part_count as u64;
    let block_left = if block_len < left as u64 {
        block_len as usize
    } else {
        left
    };
    Ok(
        BlockStart {
            widths_at,
            parts_at,
            block_left,
            smallest: smallest as u32,
            smallest_of_block: Ghost(smallest as int),
        },
    )
}

/// The sums of the differences up to each of four that follow each other, where each of them
/// is the smallest difference of its block and one of `numbers`.
proof fn four_differences_add_up(
    differences: Seq<int>,
    place: nat,
    smallest: int,
    numbers: Seq<int>,
)
    requires
        numbers.len() == 4,
        place + 4 <= differences.len(),
        forall|k: int| 0 <= k < 4 ==> #[trigger] differences[place + k] == smallest + numbers[k],
    ensures
        sum_of_first(differences, place + 1) == sum_of_first(differences, place) + smallest
            + numbers[0],
        sum_of_first(differences, place + 2) == sum_of_first(differences, place) + 2 * smallest
            + numbers[0] + numbers[1],
        sum_of_first(differences, place + 3) == sum_of_first(differences, place) + 3 * smallest
            + numbers[0] + numbers[1] + numbers[2],
        sum_of_first(differences, place + 4) == sum_of_first(differences, place) + 4 * smallest
            + numbers[0] + numbers[1] + numbers[2] + numbers[3],
{
    let at = place as int;
    assert(differences[at + 0] == smallest + numbers[0]);
    assert(differences[at + 1] == smallest + numbers[1]);
    assert(differences[at + 2] == smallest + numbers[2]);
    assert(differences[at + 3] == smallest + numbers[3]);
    assert(sum_of_first(differences, place + 1) == sum_of_first(differences, place)
        + differences[at + 0]);
    assert(sum_of_first(differences, place + 2) == sum_of_first(differences, place + 1)
        + differences[at + 1]);
    assert(sum_of_first(differences, place + 3) == sum_of_first(differences, place + 2)
        + differences[at + 2]);
    assert(sum_of_first(differences, place + 4) == sum_of_first(differences, place + 3)
        + differences[at + 3]);
}

/// The four numbers that follow the one that `carry` has in each lane: each is the one before
/// it with a number of `four` and the smallest difference added. The second register has the
/// last of them in each lane. It does not wait for the four numbers themselves, only for their
/// sum, so the numbers after them can be added up meanwhile.
#[inline(always)]
fn add_up_four(
    four: uint32x4_t,
    smallest: uint32x4_t,
    carry: uint32x4_t,
    before: Ghost<int>,
    smallest_of_block: Ghost<int>,
    numbers: Ghost<Seq<int>>,
) -> (sums: (uint32x4_t, uint32x4_t))
    requires
        numbers@.len() == 4,
        forall|k: int| 0 <= k < 4 ==> #[trigger] u32x4(four)[k] == low_bits(numbers@[k]),
        forall|k: int| 0 <= k < 4 ==> #[trigger] u32x4(smallest)[k] == low_bits(smallest_of_block@),
        forall|k: int| 0 <= k < 4 ==> #[trigger] u32x4(carry)[k] == low_bits(before@),
    ensures
        u32x4(sums.0)[0] == low_bits(before@ + smallest_of_block@ + numbers@[0]),
        u32x4(sums.0)[1] == low_bits(
            before@ + 2 * smallest_of_block@ + numbers@[0] + numbers@[1],
        ),
        u32x4(sums.0)[2] == low_bits(
            before@ + 3 * smallest_of_block@ + numbers@[0] + numbers@[1] + numbers@[2],
        ),
        u32x4(sums.0)[3] == low_bits(
            before@ + 4 * smallest_of_block@ + numbers@[0] + numbers@[1] + numbers@[2] + numbers@[3],
        ),
        forall|k: int|
            0 <= k < 4 ==> #[trigger] u32x4(sums.1)[k] == low_bits(
                before@ + 4 * smallest_of_block@ + numbers@[0] + numbers@[1] + numbers@[2]
                    + numbers@[3],
            ),
{
    let zero = vdupq_n_u32(0);
    let differences = vaddq_u32(four, smallest);
    let one_up = vextq_u32::<3>(zero, differences);
    let pairs = vaddq_u32(differences, one_up);
    let two_up = vextq_u32::<2>(zero, pairs);
    let from_first = vaddq_u32(pairs, two_up);
    let last = vdupq_laneq_u32::<3>(from_first);
    let sums = vaddq_u32(from_first, carry);
    let next_carry = vaddq_u32(carry, last);
    proof {
        let first = numbers@[0] + smallest_of_block@;
        let second = numbers@[1] + smallest_of_block@;
        let third = numbers@[2] + smallest_of_block@;
        let fourth = numbers@[3] + smallest_of_block@;
        low_bits_add_up(numbers@[0], smallest_of_block@);
        low_bits_add_up(numbers@[1], smallest_of_block@);
        low_bits_add_up(numbers@[2], smallest_of_block@);
        low_bits_add_up(numbers@[3], smallest_of_block@);
        assert(u32x4(differences)[0] == low_bits(first));
        assert(u32x4(differences)[1] == low_bits(second));
        assert(u32x4(differences)[2] == low_bits(third));
        assert(u32x4(differences)[3] == low_bits(fourth));
        assert(u32x4(zero)[2] == 0 && u32x4(zero)[3] == 0);
        assert(u32x4(one_up)[0] == 0);
        assert(u32x4(one_up)[1] == low_bits(first));
        assert(u32x4(one_up)[2] == low_bits(second));
        assert(u32x4(one_up)[3] == low_bits(third));
        low_bits_add_up(second, first);
        low_bits_add_up(third, second);
        low_bits_add_up(fourth, third);
        assert(u32x4(pairs)[0] == low_bits(first));
        assert(u32x4(pairs)[1] == low_bits(second + first));
        assert(u32x4(pairs)[2] == low_bits(third + second));
        assert(u32x4(pairs)[3] == low_bits(fourth + third));
        assert(u32x4(two_up)[0] == 0);
        assert(u32x4(two_up)[1] == 0);
        assert(u32x4(two_up)[2] == low_bits(first));
        assert(u32x4(two_up)[3] == low_bits(second + first));
        low_bits_add_up(third + second, first);
        low_bits_add_up(fourth + third, second + first);
        assert(u32x4(from_first)[0] == low_bits(first));
        assert(u32x4(from_first)[1] == low_bits(second + first));
        assert(u32x4(from_first)[2] == low_bits(third + second + first));
        assert(u32x4(from_first)[3] == low_bits(fourth + third + (second + first)));
        low_bits_add_up(first, before@);
        low_bits_add_up(second + first, before@);
        low_bits_add_up(third + second + first, before@);
        low_bits_add_up(fourth + third + (second + first), before@);
        assert(u32x4(sums)[0] == low_bits(first + before@));
        assert(u32x4(sums)[1] == low_bits(second + first + before@));
        assert(u32x4(sums)[2] == low_bits(third + second + first + before@));
        assert(u32x4(sums)[3] == low_bits(fourth + third + (second + first) + before@));
        assert(first + before@ == before@ + smallest_of_block@ + numbers@[0]);
        assert(second + first + before@ == before@ + 2 * smallest_of_block@ + numbers@[0]
            + numbers@[1]);
        assert(third + second + first + before@ == before@ + 3 * smallest_of_block@ + numbers@[0]
            + numbers@[1] + numbers@[2]);
        assert(fourth + third + (second + first) + before@ == before@ + 4 * smallest_of_block@
            + numbers@[0] + numbers@[1] + numbers@[2] + numbers@[3]);
        low_bits_add_up(before@, fourth + third + (second + first));
        assert forall|k: int| 0 <= k < 4 implies #[trigger] u32x4(next_carry)[k] == low_bits(
            before@ + 4 * smallest_of_block@ + numbers@[0] + numbers@[1] + numbers@[2] + numbers@[3],
        ) by {
            assert(u32x4(last)[k] == u32x4(from_first)[3]);
            assert(before@ + (fourth + third + (second + first)) == before@ + 4
                * smallest_of_block@ + numbers@[0] + numbers@[1] + numbers@[2] + numbers@[3]);
        }
    }
    (sums, next_carry)
}

/// How many bytes ahead of the numbers that are unpacked the page is asked for from memory. It is
/// too large for the caches, and the processor asks for the next bytes itself only up to the end
/// of a 4 KB piece of memory.
const BYTES_AHEAD: usize = 1024;

/// Reads the numbers that follow `last` from a part, as many as `numbers` has places: each is
/// the one before it with the smallest difference of the block and a number of `width` bits of
/// `bytes` added. Returns the last one of them.
fn add_up_packed(
    numbers: &mut [u32],
    bytes: &[u8],
    width: u32,
    last: u32,
    smallest: u32,
    first_number: Ghost<int>,
    differences: Ghost<Seq<int>>,
    passed: Ghost<nat>,
    smallest_of_block: Ghost<int>,
) -> (new_last: u32)
    requires
        width <= 64,
        old(numbers).len() <= NUMBERS_AT_ONCE,
        old(numbers).len() * width <= 8 * bytes.len(),
        passed@ + old(numbers).len() <= differences@.len(),
        last == number_at(first_number@, differences@, passed@),
        smallest == low_bits(smallest_of_block@),
        forall|i: int|
            0 <= i < old(numbers).len() ==> #[trigger] differences@[passed@ + i]
                == smallest_of_block@ + packed_number(bytes@, width as nat, i),
    ensures
        final(numbers).len() == old(numbers).len(),
        new_last == number_at(
            first_number@,
            differences@,
            (passed@ + old(numbers).len()) as nat,
        ),
        forall|i: int|
            0 <= i < final(numbers).len() ==> #[trigger] final(numbers)[i] == number_at(
                first_number@,
                differences@,
                (passed@ + i + 1) as nat,
            ),
{
    let len = numbers.len();
    let mut last = last;
    let mut done: usize = 0;
    if width <= MAX_SHUFFLED_WIDTH {
        let low_places = find_four_places(width, 0);
        let high_skipped = (4 * width) % 8;
        let high_places = find_four_places(width, high_skipped);
        let high_start = (4 * width / 8) as usize;
        let group_len = width as usize;
        let mut start: usize = 0;
        let smallest_in_lanes = vdupq_n_u32(smallest);
        let mut carry = vdupq_n_u32(last);
        proof {
            assert(len * width <= NUMBERS_AT_ONCE * 64) by (nonlinear_arith)
                requires
                    len <= NUMBERS_AT_ONCE,
                    width <= 64,
            ;
        }
        while done + 8 <= len && bytes.len() - start >= high_start + 16
            invariant
                width <= MAX_SHUFFLED_WIDTH,
                low_places.is_of(width as nat, 0),
                high_places.is_of(width as nat, high_skipped as nat),
                8 * high_start + high_skipped == 4 * width,
                group_len == width,
                len == numbers.len() == old(numbers).len(),
                len <= NUMBERS_AT_ONCE,
                len * width <= 8 * bytes.len(),
                done <= len,
                8 * start == done * width,
                start <= bytes.len(),
                passed@ + len <= differences@.len(),
                forall|k: int|
                    0 <= k < 4 ==> #[trigger] u32x4(smallest_in_lanes)[k] == low_bits(
                        smallest_of_block@,
                    ),
                forall|k: int|
                    0 <= k < 4 ==> #[trigger] u32x4(carry)[k] == number_at(
                        first_number@,
                        differences@,
                        (passed@ + done) as nat,
                    ),
                forall|i: int|
                    0 <= i < len ==> #[trigger] differences@[passed@ + i] == smallest_of_block@
                        + packed_number(bytes@, width as nat, i),
                forall|i: int|
                    0 <= i < done ==> #[trigger] numbers[i] == number_at(
                        first_number@,
                        differences@,
                        (passed@ + i + 1) as nat,
                    ),
            decreases len - done,
        {
            prefetch(bytes, start.wrapping_add(BYTES_AHEAD));
            let first_four = unpack_four(bytes, start, &low_places, Ghost(width as nat), Ghost(0));
            let last_four = unpack_four(
                bytes,
                start + high_start,
                &high_places,
                Ghost(width as nat),
                Ghost(high_skipped as nat),
            );
            let ghost place = (passed@ + done) as nat;
            let ghost before = first_number@ + sum_of_first(differences@, place);
            let ghost low_numbers = Seq::new(
                4,
                |k: int| packed_number(bytes@, width as nat, done + k) as int,
            );
            let ghost high_numbers = Seq::new(
                4,
                |k: int| packed_number(bytes@, width as nat, done + 4 + k) as int,
            );
            let ghost middle = before + 4 * smallest_of_block@ + low_numbers[0] + low_numbers[1]
                + low_numbers[2] + low_numbers[3];
            proof {
                assert forall|k: int| 0 <= k < 4 implies #[trigger] u32x4(first_four)[k]
                    == low_bits(low_numbers[k]) by {
                    assert((done + k) * width == 8 * start + k * width) by (nonlinear_arith)
                        requires
                            8 * start == done * width,
                    ;
                    small_number_is_its_low_bits(u32x4(first_four)[k]);
                }
                assert forall|k: int| 0 <= k < 4 implies #[trigger] u32x4(last_four)[k]
                    == low_bits(high_numbers[k]) by {
                    assert((done + 4 + k) * width == 8 * (start + high_start) + high_skipped + k
                        * width) by (nonlinear_arith)
                        requires
                            8 * start == done * width,
                            8 * high_start + high_skipped == 4 * width,
                    ;
                    small_number_is_its_low_bits(u32x4(last_four)[k]);
                }
                assert forall|k: int| 0 <= k < 4 implies #[trigger] differences@[place + k]
                    == smallest_of_block@ + low_numbers[k] by {
                    assert(differences@[passed@ + (done + k)] == smallest_of_block@
                        + packed_number(bytes@, width as nat, done + k));
                }
                assert forall|k: int| 0 <= k < 4 implies #[trigger] differences@[(place + 4) + k]
                    == smallest_of_block@ + high_numbers[k] by {
                    assert(differences@[passed@ + (done + 4 + k)] == smallest_of_block@
                        + packed_number(bytes@, width as nat, done + 4 + k));
                }
                four_differences_add_up(differences@, place, smallest_of_block@, low_numbers);
                four_differences_add_up(differences@, place + 4, smallest_of_block@, high_numbers);
            }
            let (low_sums, low_carry) = add_up_four(
                first_four,
                smallest_in_lanes,
                carry,
                Ghost(before),
                smallest_of_block,
                Ghost(low_numbers),
            );
            let (high_sums, high_carry) = add_up_four(
                last_four,
                smallest_in_lanes,
                low_carry,
                Ghost(middle),
                smallest_of_block,
                Ghost(high_numbers),
            );
            let ghost earlier = numbers@;
            vst1q_u32(numbers, done, low_sums);
            let ghost between = numbers@;
            vst1q_u32(numbers, done + 4, high_sums);
            carry = high_carry;
            proof {
                assert(middle == first_number@ + sum_of_first(differences@, place + 4));
                assert forall|i: int| 0 <= i < done + 8 implies #[trigger] numbers[i] == number_at(
                    first_number@,
                    differences@,
                    (passed@ + i + 1) as nat,
                ) by {
                    if i < done {
                        assert(numbers[i] == earlier[i]);
                    } else if i < done + 4 {
                        let k = i - done;
                        assert(numbers[i] == between[done + k]);
                        assert(between[done + k] == u32x4(low_sums)[k]);
                        assert(k == 0 || k == 1 || k == 2 || k == 3);
                        assert((passed@ + i + 1) as nat == place + (k + 1));
                    } else {
                        let k = i - done - 4;
                        assert(numbers[(done + 4) + k] == u32x4(high_sums)[k]);
                        assert(k == 0 || k == 1 || k == 2 || k == 3);
                        assert((passed@ + i + 1) as nat == (place + 4) + (k + 1));
                    }
                }
                assert((passed@ + (done + 8)) as nat == (place + 4) + 4);
                assert((done + 8) * width == done * width + 8 * width) by (nonlinear_arith);
                assert((done + 8) * width <= len * width) by (nonlinear_arith)
                    requires
                        done + 8 <= len,
                ;
            }
            done += 8;
            start += group_len;
        }
        if done > 0 {
            last = numbers[done - 1];
        }
    }
    while done < len
        invariant
            width <= 64,
            len == numbers.len() == old(numbers).len(),
            len <= NUMBERS_AT_ONCE,
            len * width <= 8 * bytes.len(),
            done <= len,
            passed@ + len <= differences@.len(),
            last == number_at(first_number@, differences@, (passed@ + done) as nat),
            smallest == low_bits(smallest_of_block@),
            forall|i: int|
                0 <= i < len ==> #[trigger] differences@[passed@ + i] == smallest_of_block@
                    + packed_number(bytes@, width as nat, i),
            forall|i: int|
                0 <= i < done ==> #[trigger] numbers[i] == number_at(
                    first_number@,
                    differences@,
                    (passed@ + i + 1) as nat,
                ),
        decreases len - done,
    {
        proof {
            assert((done + 1) * width <= len * width) by (nonlinear_arith)
                requires
                    done + 1 <= len,
            ;
        }
        let number = read_long_packed_number(bytes, width, done);
        let packed = (number % 0x1_0000_0000) as u32;
        proof {
            let before = first_number@ + sum_of_first(differences@, (passed@ + done) as nat);
            assert(differences@[passed@ + done] == smallest_of_block@ + number);
            assert(sum_of_first(differences@, (passed@ + done + 1) as nat) == sum_of_first(
                differences@,
                (passed@ + done) as nat,
            ) + differences@[passed@ + done]);
            low_bits_add_up(smallest_of_block@, number as int);
            low_bits_add_up(before, smallest_of_block@ + number);
        }
        last = last.wrapping_add(smallest.wrapping_add(packed));
        numbers[done] = last;
        done += 1;
    }
    last
}

/// Reads the numbers that follow `last` from a part into the first places of `kept`, and
/// returns the last one of them.
fn read_part(
    kept: &mut [u32; NUMBERS_AT_ONCE],
    part_bytes: &[u8],
    width: u32,
    count: usize,
    last: u32,
    smallest: u32,
    first_number: Ghost<int>,
    differences: Ghost<Seq<int>>,
    passed: Ghost<nat>,
    smallest_of_block: Ghost<int>,
) -> (new_last: u32)
    requires
        width <= 64,
        count <= NUMBERS_AT_ONCE,
        count * width <= 8 * part_bytes.len(),
        passed@ + count <= differences@.len(),
        last == number_at(first_number@, differences@, passed@),
        smallest == low_bits(smallest_of_block@),
        forall|i: int|
            0 <= i < count ==> #[trigger] differences@[passed@ + i] == smallest_of_block@
                + packed_number(part_bytes@, width as nat, i),
    ensures
        new_last == number_at(first_number@, differences@, (passed@ + count) as nat),
        forall|i: int|
            0 <= i < count ==> #[trigger] final(kept)[i] == number_at(
                first_number@,
                differences@,
                (passed@ + i + 1) as nat,
            ),
{
    let (numbers, _) = kept.split_at_mut(count);
    add_up_packed(
        numbers,
        part_bytes,
        width,
        last,
        smallest,
        first_number,
        differences,
        passed,
        smallest_of_block,
    )
}

/// Passes the numbers that follow `last` in a part, and returns the last one of them. With
/// `keeps`, they are read into the first places of `kept`, which stays as it is otherwise.
fn pass_part(
    kept: &mut [u32; NUMBERS_AT_ONCE],
    part_bytes: &[u8],
    width: u32,
    count: usize,
    last: u32,
    smallest: u32,
    keeps: bool,
    first_number: Ghost<int>,
    differences: Ghost<Seq<int>>,
    passed: Ghost<nat>,
    smallest_of_block: Ghost<int>,
) -> (new_last: u32)
    requires
        width <= 64,
        count <= NUMBERS_AT_ONCE,
        count * width <= 8 * part_bytes.len(),
        passed@ + count <= differences@.len(),
        last == number_at(first_number@, differences@, passed@),
        smallest == low_bits(smallest_of_block@),
        forall|i: int|
            0 <= i < count ==> #[trigger] differences@[passed@ + i] == smallest_of_block@
                + packed_number(part_bytes@, width as nat, i),
    ensures
        new_last == number_at(first_number@, differences@, (passed@ + count) as nat),
        !keeps ==> *final(kept) == *old(kept),
        keeps ==> forall|i: int|
            0 <= i < count ==> #[trigger] final(kept)[i] == number_at(
                first_number@,
                differences@,
                (passed@ + i + 1) as nat,
            ),
{
    if keeps {
        return read_part(
            kept,
            part_bytes,
            width,
            count,
            last,
            smallest,
            first_number,
            differences,
            passed,
            smallest_of_block,
        );
    }
    let sum = sum_packed(part_bytes, width, count);
    proof {
        assert(count * smallest <= NUMBERS_AT_ONCE * u32::MAX) by (nonlinear_arith)
            requires
                count <= NUMBERS_AT_ONCE,
                smallest <= u32::MAX,
        ;
    }
    let product = ((count as u64 * smallest as u64) % 0x1_0000_0000) as u32;
    proof {
        differences_of_part_add_up(
            differences@,
            passed@,
            count as nat,
            smallest_of_block@,
            part_bytes@,
            width as nat,
        );
        let before = first_number@ + sum_of_first(differences@, passed@);
        let smallest_sum = count * smallest_of_block@;
        lemma_mul_mod_noop_right(count as int, smallest_of_block@, 0x1_0000_0000);
        assert(product == low_bits(smallest_sum));
        low_bits_add_up(before, smallest_sum);
        low_bits_add_up(
            before + smallest_sum,
            sum_of_packed(part_bytes@, width as nat, count as nat),
        );
    }
    last.wrapping_add(product).wrapping_add(sum)
}

/// Where the numbers of a page were read up to. It keeps the numbers that it read last.
pub struct DifferenceCursor {
    part_len: usize,
    part_count: usize,
    /// How many numbers the page has.
    count: usize,
    /// How many of them were passed.
    place: usize,
    /// The low bits of the last number that was passed.
    last: u32,
    /// Where the bytes of the next part start.
    at: usize,
    /// Where the widths of the parts of its block are.
    widths_at: usize,
    /// Which part of its block the next part is.
    part: usize,
    /// How many differences of that block were not passed.
    block_left: usize,
    /// The low bits of the smallest difference of that block.
    smallest: u32,
    /// The low bits of the numbers that were read last.
    kept: [u32; NUMBERS_AT_ONCE],
    /// Which number of the page the first of them is.
    kept_first: usize,
    kept_count: usize,
    first_number: Ghost<int>,
    /// The differences of the whole page.
    differences: Ghost<Seq<int>>,
    smallest_of_block: Ghost<int>,
}

impl DifferenceCursor {
    /// How many numbers of the page were passed.
    pub closed spec fn place(&self) -> nat {
        self.place as nat
    }

    /// How many numbers the page has.
    pub closed spec fn count(&self) -> nat {
        self.count as nat
    }

    /// Which number of the page the first one is that is kept.
    pub closed spec fn kept_first(&self) -> nat {
        self.kept_first as nat
    }

    /// How many numbers are kept.
    pub closed spec fn kept_count(&self) -> nat {
        self.kept_count as nat
    }

    /// The number at `i` of those that are kept.
    pub closed spec fn kept(&self, i: int) -> u32 {
        self.kept[i]
    }

    /// How many numbers are passed next.
    pub closed spec fn next_count(&self) -> nat {
        if self.place < self.count {
            smaller_of(self.part_len as nat, self.block_left as nat)
        } else {
            0
        }
    }

    /// Whether the cursor is before a part of `bytes` that has differences.
    spec fn is_at_part(&self, bytes: Seq<u8>) -> bool {
        &&& self.part < self.part_count
        &&& self.widths_at + self.part_count <= bytes.len()
        &&& self.at <= bytes.len()
        &&& 0 < self.block_left
        &&& self.place + self.block_left <= self.count
        &&& self.smallest == low_bits(self.smallest_of_block@)
        &&& are_parts_from(
            bytes,
            self.at as nat,
            bytes.subrange(self.widths_at + self.part, self.widths_at + self.part_count),
            self.part_len as nat,
            self.part_count as nat,
            self.smallest_of_block@,
            self.block_left as nat,
            self.differences@,
            (self.place - 1) as nat,
        )
    }

    /// Whether this is a cursor in the page with the bytes `bytes`.
    pub closed spec fn is_in(&self, bytes: Seq<u8>) -> bool {
        let differences = self.differences@;
        let numbers = numbers_from_differences(bytes);
        &&& numbers is Some
        &&& numbers->Some_0.0.len() == self.count
        &&& 0 < self.part_len <= NUMBERS_AT_ONCE
        &&& 0 < self.part_count <= u32::MAX
        &&& self.count <= u32::MAX
        &&& self.place <= self.count
        &&& self.count > 0 ==> numbers->Some_0.0 == add_differences(self.first_number@, differences)
        &&& self.count > 0 ==> differences.len() + 1 == self.count
        &&& self.count > 0 ==> self.place >= 1
        &&& self.count > 0 ==> self.last == number_at(
            self.first_number@,
            differences,
            (self.place - 1) as nat,
        )
        &&& self.place < self.count ==> self.is_at_part(bytes)
        &&& self.kept_first + self.kept_count <= self.place
        &&& self.kept_count <= NUMBERS_AT_ONCE
        &&& forall|i: int|
            0 <= i < self.kept_count ==> #[trigger] self.kept[i] == number_at(
                self.first_number@,
                differences,
                (self.kept_first + i) as nat,
            )
    }

    /// Whether the numbers that are kept are those of the page with the bytes `bytes`.
    pub open spec fn keeps_numbers_of(&self, bytes: Seq<u8>) -> bool {
        numbers_from_differences(bytes) matches Some((all, _)) && {
            &&& all.len() == self.count()
            &&& self.place() <= self.count()
            &&& self.kept_first() + self.kept_count() <= self.place()
            &&& self.kept_count() <= NUMBERS_AT_ONCE
            &&& self.place() < self.count() ==> 0 < self.next_count() <= NUMBERS_AT_ONCE
                && self.place() + self.next_count() <= self.count()
            &&& forall|i: int|
                0 <= i < self.kept_count() ==> #[trigger] self.kept(i) == all[self.kept_first()
                    + i] as u32
        }
    }

    /// A cursor in a page keeps numbers of that page.
    pub proof fn cursor_keeps_numbers(&self, bytes: Seq<u8>)
        requires
            self.is_in(bytes),
        ensures
            self.keeps_numbers_of(bytes),
    {
        let all = numbers_from_differences(bytes)->Some_0.0;
        assert forall|i: int| 0 <= i < self.kept_count() implies #[trigger] self.kept(i)
            == all[self.kept_first() + i] as u32 by {
            numbers_have_low_bits(
                self.first_number@,
                self.differences@,
                (self.kept_first + i) as nat,
            );
        }
    }

    /// Opens the page with the bytes `bytes`: it keeps the first number, if the page has one.
    /// `None` if the parts of the page have more numbers than are read at once here.
    pub fn open(bytes: &[u8]) -> (result: Result<Option<Self>, UnaryError>)
        ensures
            result matches Ok(Some(cursor)) ==> cursor.is_in(bytes@),
    {
        let (start, header_len) = read_page_start(bytes)?;
        if start.count > u32::MAX as u64 {
            return Err(create_error("a page has more numbers than rows"));
        }
        if start.part_len > NUMBERS_AT_ONCE {
            return Ok(None);
        }
        let part_len = start.part_len;
        let part_count = start.part_count;
        let count = start.count as usize;
        let mut kept = [0u32;NUMBERS_AT_ONCE];
        if count == 0 {
            let cursor = DifferenceCursor {
                part_len,
                part_count,
                count,
                place: 0,
                last: 0,
                at: 0,
                widths_at: 0,
                part: 0,
                block_left: 0,
                smallest: 0,
                kept,
                kept_first: 0,
                kept_count: 0,
                first_number: Ghost(0),
                differences: Ghost(Seq::empty()),
                smallest_of_block: Ghost(0),
            };
            return Ok(Some(cursor));
        }
        check_blocks(bytes, header_len, part_len, part_count, count - 1)?;
        let ghost first_number = start.first_number as int;
        let ghost differences = differences_in_blocks(
            after(bytes@, header_len as nat),
            part_len as nat,
            part_count as nat,
            (count - 1) as nat,
        )->Some_0.0;
        proof {
            blocks_have_all(
                after(bytes@, header_len as nat),
                part_len as nat,
                part_count as nat,
                (count - 1) as nat,
            );
            low_bits_of_signed_number(start.first_number);
            assert(differences.skip(0) =~= differences);
            reveal(are_blocks_from);
        }
        let last = start.first_number as u32;
        kept[0] = last;
        if count == 1 {
            let cursor = DifferenceCursor {
                part_len,
                part_count,
                count,
                place: 1,
                last,
                at: 0,
                widths_at: 0,
                part: 0,
                block_left: 0,
                smallest: 0,
                kept,
                kept_first: 0,
                kept_count: 1,
                first_number: Ghost(first_number),
                differences: Ghost(differences),
                smallest_of_block: Ghost(0),
            };
            return Ok(Some(cursor));
        }
        let block = find_block(
            bytes,
            header_len,
            part_len,
            part_count,
            count - 1,
            Ghost(differences),
            Ghost(0),
        )?;
        let cursor = DifferenceCursor {
            part_len,
            part_count,
            count,
            place: 1,
            last,
            at: block.parts_at,
            widths_at: block.widths_at,
            part: 0,
            block_left: block.block_left,
            smallest: block.smallest,
            kept,
            kept_first: 0,
            kept_count: 1,
            first_number: Ghost(first_number),
            differences: Ghost(differences),
            smallest_of_block: block.smallest_of_block,
        };
        Ok(Some(cursor))
    }

    /// How many numbers the page has.
    pub fn find_count(&self) -> (count: usize)
        ensures
            count == self.count(),
    {
        self.count
    }

    /// How many numbers are passed next: those of the next part.
    pub fn find_next_count(&self) -> (count: usize)
        ensures
            count == self.next_count(),
    {
        if self.place < self.count {
            if self.part_len < self.block_left {
                self.part_len
            } else {
                self.block_left
            }
        } else {
            0
        }
    }

    /// Passes the numbers of the next part. With `keeps`, these are read and kept; otherwise
    /// their differences are only added up, and the numbers that were kept stay.
    pub fn pass_next(&mut self, bytes: &[u8], keeps: bool) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_in(bytes@),
            old(self).place() < old(self).count(),
        ensures
            result is Ok ==> {
                &&& final(self).is_in(bytes@)
                &&& final(self).count() == old(self).count()
                &&& final(self).place() == old(self).place() + old(self).next_count()
                &&& keeps ==> final(self).kept_first() == old(self).place()
                &&& keeps ==> final(self).kept_count() == old(self).next_count()
            },
    {
        let ghost first_number = self.first_number@;
        let ghost differences = self.differences@;
        let ghost passed = (self.place - 1) as nat;
        let ghost smallest_of_block = self.smallest_of_block@;
        let ghost widths = bytes@.subrange(
            self.widths_at + self.part,
            self.widths_at + self.part_count,
        );
        let ghost old_kept = self.kept;
        let page_len = bytes.len();
        proof {
            a_part_follows(
                bytes@,
                self.at as nat,
                widths,
                self.part_len as nat,
                self.part_count as nat,
                smallest_of_block,
                self.block_left as nat,
                differences,
                passed,
            );
        }
        let width = bytes[self.widths_at + self.part] as u32;
        let count_here = if self.part_len < self.block_left {
            self.part_len
        } else {
            self.block_left
        };
        let part_bytes = skip_bytes(bytes, self.at);
        proof {
            assert(widths[0] == bytes[self.widths_at + self.part]);
            assert(count_here * width <= NUMBERS_AT_ONCE * 64) by (nonlinear_arith)
                requires
                    count_here <= NUMBERS_AT_ONCE,
                    width <= 64,
            ;
            assert(self.part_len * width <= NUMBERS_AT_ONCE * 64) by (nonlinear_arith)
                requires
                    self.part_len <= NUMBERS_AT_ONCE,
                    width <= 64,
            ;
        }
        let last = pass_part(
            &mut self.kept,
            part_bytes,
            width,
            count_here,
            self.last,
            self.smallest,
            keeps,
            Ghost(first_number),
            Ghost(differences),
            Ghost(passed),
            Ghost(smallest_of_block),
        );
        let len = self.part_len * width as usize / 8;
        let next_at = if len <= page_len - self.at {
            self.at + len
        } else {
            page_len
        };
        let block_left = self.block_left - count_here;
        let place = self.place + count_here;
        let ghost next_widths = widths.drop_first();
        let ghost next_passed = (passed + count_here) as nat;
        proof {
            assert(next_widths =~= bytes@.subrange(
                self.widths_at + self.part + 1,
                self.widths_at + self.part_count,
            ));
        }
        if block_left == 0 && place < self.count {
            proof {
                a_block_follows(
                    bytes@,
                    next_at as nat,
                    next_widths,
                    self.part_len as nat,
                    self.part_count as nat,
                    smallest_of_block,
                    differences,
                    next_passed,
                );
            }
            let block = find_block(
                bytes,
                next_at,
                self.part_len,
                self.part_count,
                self.count - place,
                Ghost(differences),
                Ghost(next_passed),
            )?;
            self.widths_at = block.widths_at;
            self.at = block.parts_at;
            self.part = 0;
            self.block_left = block.block_left;
            self.smallest = block.smallest;
            self.smallest_of_block = block.smallest_of_block;
            proof {
                assert(bytes@.subrange(block.widths_at as int, block.parts_at as int) =~= bytes@.subrange(
                    self.widths_at + self.part,
                    self.widths_at + self.part_count,
                ));
            }
        } else {
            proof {
                if block_left > 0 {
                    a_part_is_left(
                        bytes@,
                        next_at as nat,
                        next_widths,
                        self.part_len as nat,
                        self.part_count as nat,
                        smallest_of_block,
                        block_left as nat,
                        differences,
                        next_passed,
                    );
                }
            }
            self.at = next_at;
            self.part += 1;
            self.block_left = block_left;
        }
        if keeps {
            self.kept_first = self.place;
            self.kept_count = count_here;
        }
        self.last = last;
        self.place = place;
        proof {
            assert forall|i: int| 0 <= i < self.kept_count implies #[trigger] self.kept[i]
                == number_at(first_number, differences, (self.kept_first + i) as nat) by {
                if !keeps {
                    assert(self.kept[i] == old_kept[i]);
                }
            }
        }
        Ok(())
    }

    /// Passes parts until the number at `target` of the page is kept. Fails if the page has no
    /// such number, or if it was passed and is not kept. The parts before its part are only
    /// added up.
    pub fn keep_number_at(&mut self, bytes: &[u8], target: usize) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            old(self).is_in(bytes@),
        ensures
            result is Ok ==> {
                &&& final(self).is_in(bytes@)
                &&& final(self).kept_first() <= target
                &&& target < final(self).kept_first() + final(self).kept_count()
            },
    {
        let count = self.count;
        if target >= count {
            return Err(create_error("a page has less values than rows"));
        }
        loop
            invariant
                self.is_in(bytes@),
                self.count == count,
                target < count,
            ensures
                self.is_in(bytes@),
                self.kept_first <= target < self.kept_first + self.kept_count,
            decreases count - self.place,
        {
            if self.kept_first <= target && target - self.kept_first < self.kept_count {
                break ;
            }
            if target < self.place {
                return Err(create_error("the rows of a page are not read in order"));
            }
            let keeps = target - self.place < self.find_next_count();
            proof {
                self.cursor_keeps_numbers(bytes@);
            }
            self.pass_next(bytes, keeps)?;
        }
        Ok(())
    }

    /// The low bits of the numbers that are kept, from the one at `target` of the page on.
    pub fn find_kept_from(&self, target: usize, bytes: Ghost<Seq<u8>>) -> (numbers: &[u32])
        requires
            self.is_in(bytes@),
            self.kept_first() <= target < self.kept_first() + self.kept_count(),
        ensures
            numbers.len() == self.kept_first() + self.kept_count() - target,
            numbers_from_differences(bytes@) matches Some((all, _)) && target + numbers.len()
                <= all.len() && forall|j: int|
                0 <= j < numbers.len() ==> #[trigger] numbers[j] == all[target + j] as u32,
    {
        let from = target - self.kept_first;
        let numbers = slice_subrange(self.kept.as_slice(), from, self.kept_count);
        proof {
            self.cursor_keeps_numbers(bytes@);
            let all = numbers_from_differences(bytes@)->Some_0.0;
            assert forall|j: int| 0 <= j < numbers.len() implies #[trigger] numbers[j] == all[target
                + j] as u32 by {
                assert(numbers[j] == self.kept[from + j]);
                assert(self.kept(from + j) == self.kept[from + j]);
            }
        }
        numbers
    }

    /// Passes parts until the number at `target` of the page is kept, and reads its low bits.
    fn find_number_at(&mut self, bytes: &[u8], target: usize) -> (result: Result<u32, UnaryError>)
        requires
            old(self).is_in(bytes@),
        ensures
            result matches Ok(number) ==> {
                &&& final(self).is_in(bytes@)
                &&& numbers_from_differences(bytes@) matches Some((all, _)) && target < all.len()
                    && number == all[target as int] as u32
            },
    {
        self.keep_number_at(bytes, target)?;
        proof {
            self.cursor_keeps_numbers(bytes@);
            assert(self.kept(target - self.kept_first) == self.kept[target - self.kept_first]);
        }
        Ok(self.kept[target - self.kept_first])
    }

    /// Reads the low bits of the number at `target` of the page. The numbers have to be asked
    /// for in the order of the page: it fails for one before the part that was read last, or if
    /// the page has no number at `target`. The parts in between are only added up.
    #[inline(always)]
    pub fn read_number_at(&mut self, bytes: &[u8], target: usize) -> (result: Result<
        u32,
        UnaryError,
    >)
        requires
            old(self).is_in(bytes@),
        ensures
            result matches Ok(number) ==> {
                &&& final(self).is_in(bytes@)
                &&& numbers_from_differences(bytes@) matches Some((all, _)) && target < all.len()
                    && number == all[target as int] as u32
            },
    {
        if self.kept_first <= target && target - self.kept_first < self.kept_count {
            proof {
                self.cursor_keeps_numbers(bytes@);
                assert(self.kept(target - self.kept_first) == self.kept[target - self.kept_first]);
            }
            return Ok(self.kept[target - self.kept_first]);
        }
        self.find_number_at(bytes, target)
    }
}

/// Reads the low bits of the number of the page at the place `start + place_of_row[k]`, for
/// each `k` for which `place_of_row[k]` is not `u32::MAX`. The places have to ascend, and none
/// can be before a number that was passed and is not kept. It fails otherwise, or if the page
/// has no number at such a place.
pub fn read_numbers_at_places(
    cursor: &mut DifferenceCursor,
    bytes: &[u8],
    start: usize,
    place_of_row: &[u32],
    number_of_row: &mut [u32],
) -> (result: Result<(), UnaryError>)
    requires
        old(cursor).is_in(bytes@),
        place_of_row.len() == old(number_of_row).len(),
    ensures
        final(number_of_row).len() == place_of_row.len(),
        result is Ok ==> {
            &&& final(cursor).is_in(bytes@)
            &&& numbers_from_differences(bytes@) matches Some((all, _)) && forall|k: int|
                0 <= k < place_of_row.len() && #[trigger] place_of_row[k] != u32::MAX ==> {
                    &&& start + place_of_row[k] < all.len()
                    &&& final(number_of_row)[k] == all[start + place_of_row[k]] as u32
                }
        },
{
    let row_count = place_of_row.len();
    let ghost all = numbers_from_differences(bytes@)->Some_0.0;
    proof {
        cursor.cursor_keeps_numbers(bytes@);
    }
    let mut k: usize = 0;
    while k < row_count
        invariant
            k <= row_count == place_of_row.len() == number_of_row.len(),
            cursor.is_in(bytes@),
            numbers_from_differences(bytes@) matches Some((numbers, _)) && numbers == all,
            forall|j: int|
                0 <= j < k && #[trigger] place_of_row[j] != u32::MAX ==> {
                    &&& start + place_of_row[j] < all.len()
                    &&& number_of_row[j] == all[start + place_of_row[j]] as u32
                },
        decreases row_count - k,
    {
        if place_of_row[k] != u32::MAX {
            let Some(target) = start.checked_add(place_of_row[k] as usize) else {
                return Err(create_error("a page has less values than rows"));
            };
            let number = cursor.read_number_at(bytes, target)?;
            let ghost earlier = number_of_row@;
            number_of_row[k] = number;
            proof {
                assert forall|j: int| 0 <= j < k + 1 && #[trigger] place_of_row[j] != u32::MAX implies {
                    &&& start + place_of_row[j] < all.len()
                    &&& number_of_row[j] == all[start + place_of_row[j]] as u32
                } by {
                    if j < k {
                        assert(number_of_row[j] == earlier[j]);
                    }
                }
            }
        }
        k += 1;
    }
    Ok(())
}

} // verus!
