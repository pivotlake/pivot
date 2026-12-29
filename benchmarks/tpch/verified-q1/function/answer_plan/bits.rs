//! How a number is in the bits of a few bytes.

use sql_semantics::facts::packed_bits::bits_are_shifted_out;
use sql_semantics::facts::packed_bits::number_at_bit;
use sql_semantics::facts::packed_bits::number_is_in_window;
use sql_semantics::facts::packed_bits::number_of_two_parts;
use sql_semantics::pipeline::bytes::number_of;
use sql_semantics::scan::page_encoding::packed_number;
use vstd::arithmetic::div_mod::lemma_hoist_over_denominator;
use vstd::arithmetic::div_mod::lemma_mod_bound;
use vstd::arithmetic::div_mod::lemma_mod_multiples_vanish;
use vstd::arithmetic::mul::lemma_mul_is_associative;
use vstd::arithmetic::mul::lemma_mul_is_commutative;
use vstd::arithmetic::power2::lemma2_to64;
use vstd::arithmetic::power2::lemma_pow2_adds;
use vstd::arithmetic::power2::lemma_pow2_pos;
use vstd::arithmetic::power2::lemma_pow2_strictly_increases;
use vstd::arithmetic::power2::pow2;
use vstd::bits::lemma_u32_shl_is_mul;
use vstd::bits::low_bits_mask;
use vstd::prelude::*;

verus! {

/// The number that two bytes are, the less significant one of which comes first.
pub proof fn two_bytes_are_a_number(bytes: Seq<u8>)
    requires
        bytes.len() == 2,
    ensures
        number_of(bytes) == bytes[0] as nat + 256 * bytes[1] as nat,
{
    let rest = bytes.drop_first();
    assert(rest.drop_first().len() == 0);
    assert(number_of(rest.drop_first()) == 0);
    assert(number_of(rest) == rest[0] as nat + 256 * number_of(rest.drop_first()));
    assert(number_of(bytes) == bytes[0] as nat + 256 * number_of(rest));
    assert(rest[0] == bytes[1]);
}

/// The number that the two bytes of `row` are, in bytes that have two for each row.
pub open spec fn pair_at(bytes: Seq<u8>, row: int) -> int {
    bytes[2 * row] as int + 256 * (bytes[2 * row + 1] as int)
}

/// The number that eight bytes are, the least significant one of which comes first.
pub proof fn eight_bytes_are_a_number(bytes: Seq<u8>)
    requires
        bytes.len() == 8,
    ensures
        number_of(bytes) == bytes[0] as nat + 0x100 * bytes[1] as nat + 0x1_0000 * bytes[2] as nat + 0x100_0000
            * bytes[3] as nat + 0x1_0000_0000 * bytes[4] as nat + 0x100_0000_0000 * bytes[5] as nat
            + 0x1_0000_0000_0000 * bytes[6] as nat + 0x100_0000_0000_0000 * bytes[7] as nat,
{
    let first = bytes.drop_first();
    let second = first.drop_first();
    let third = second.drop_first();
    let fourth = third.drop_first();
    let fifth = fourth.drop_first();
    let sixth = fifth.drop_first();
    let seventh = sixth.drop_first();
    assert(seventh.drop_first().len() == 0);
    assert(number_of(seventh.drop_first()) == 0);
    assert(number_of(seventh) == seventh[0] as nat + 256 * number_of(seventh.drop_first()));
    assert(number_of(sixth) == sixth[0] as nat + 256 * number_of(seventh));
    assert(number_of(fifth) == fifth[0] as nat + 256 * number_of(sixth));
    assert(number_of(fourth) == fourth[0] as nat + 256 * number_of(fifth));
    assert(number_of(third) == third[0] as nat + 256 * number_of(fourth));
    assert(number_of(second) == second[0] as nat + 256 * number_of(third));
    assert(number_of(first) == first[0] as nat + 256 * number_of(second));
    assert(number_of(bytes) == bytes[0] as nat + 256 * number_of(first));
    assert(first[0] == bytes[1]);
    assert(second[0] == bytes[2]);
    assert(third[0] == bytes[3]);
    assert(fourth[0] == bytes[4]);
    assert(fifth[0] == bytes[5]);
    assert(sixth[0] == bytes[6]);
    assert(seventh[0] == bytes[7]);
}

/// The 64 bits that were read from bytes with two for each row have the numbers of four rows.
pub proof fn four_pairs_are_read(bytes: Seq<u8>, row: int, number: u64)
    requires
        0 <= row,
        2 * row + 8 <= bytes.len(),
        number == number_of(bytes.subrange(2 * row, 2 * row + 8)),
    ensures
        number & 0xffff == pair_at(bytes, row),
        (number >> 16) & 0xffff == pair_at(bytes, row + 1),
        (number >> 32) & 0xffff == pair_at(bytes, row + 2),
        (number >> 48) & 0xffff == pair_at(bytes, row + 3),
{
    let read = bytes.subrange(2 * row, 2 * row + 8);
    eight_bytes_are_a_number(read);
    let b0 = read[0] as u64;
    let b1 = read[1] as u64;
    let b2 = read[2] as u64;
    let b3 = read[3] as u64;
    let b4 = read[4] as u64;
    let b5 = read[5] as u64;
    let b6 = read[6] as u64;
    let b7 = read[7] as u64;
    assert(read[0] == bytes[2 * row] && read[1] == bytes[2 * row + 1]);
    assert(read[2] == bytes[2 * (row + 1)] && read[3] == bytes[2 * (row + 1) + 1]);
    assert(read[4] == bytes[2 * (row + 2)] && read[5] == bytes[2 * (row + 2) + 1]);
    assert(read[6] == bytes[2 * (row + 3)] && read[7] == bytes[2 * (row + 3) + 1]);
    assert(number & 0xffff == b0 + 256 * b1 && (number >> 16) & 0xffff == b2 + 256 * b3 && (number >> 32) & 0xffff
        == b4 + 256 * b5 && (number >> 48) & 0xffff == b6 + 256 * b7) by (bit_vector)
        requires
            b0 < 256,
            b1 < 256,
            b2 < 256,
            b3 < 256,
            b4 < 256,
            b5 < 256,
            b6 < 256,
            b7 < 256,
            number == b0 + 0x100 * b1 + 0x1_0000 * b2 + 0x100_0000 * b3 + 0x1_0000_0000 * b4 + 0x100_0000_0000 * b5
                + 0x1_0000_0000_0000 * b6 + 0x100_0000_0000_0000 * b7,
    ;
}

/// A number that ends at most 16 bits after the start of the byte with its first bit is in that
/// byte and the one after it.
pub proof fn number_is_in_two_bytes(bytes: Seq<u8>, width: nat, first_bit: nat, place: int)
    requires
        first_bit % 8 + width <= 16,
        place == first_bit / 8,
        place + 2 <= bytes.len(),
    ensures
        number_at_bit(bytes, first_bit, width) == (bytes[place] as nat + 256 * bytes[place + 1] as nat) / pow2(
            first_bit % 8,
        ) % pow2(width),
{
    let skipped = first_bit % 8;
    let end = if place + 8 <= bytes.len() {
        place + 8
    } else {
        bytes.len() as int
    };
    let window = bytes.subrange(place, end);
    number_is_in_window(bytes, width, first_bit, place as nat, window);
    number_of_two_parts(window, 2);
    let pair = window.take(2);
    two_bytes_are_a_number(pair);
    assert(pair[0] == bytes[place] && pair[1] == bytes[place + 1]);
    let low = number_of(pair) as int;
    let high = number_of(window.skip(2)) as int;
    let above = (16 - skipped - width) as nat;
    lemma_pow2_pos(skipped);
    lemma_pow2_pos(width);
    lemma_pow2_adds(width, above);
    lemma_pow2_adds(skipped, width + above);
    let factor = pow2(width) * pow2(above);
    assert(pow2(16) == pow2(skipped) * factor);
    lemma_mul_is_associative(pow2(skipped) as int, factor as int, high);
    lemma_mul_is_commutative(pow2(skipped) as int, factor * high);
    lemma_hoist_over_denominator(low, factor * high, pow2(skipped));
    lemma_mul_is_associative(pow2(width) as int, pow2(above) as int, high);
    lemma_mod_multiples_vanish(pow2(above) * high, low / pow2(skipped) as int, pow2(width) as int);
}

/// The two bytes of each of `count` numbers, from number `from` of `numbers` on, low byte first.
pub open spec fn pairs_of(numbers: Seq<nat>, from: int, count: int) -> Seq<u8> {
    Seq::new(
        (2 * count) as nat,
        |i: int|
            if i % 2 == 0 {
                (numbers[from + i / 2] % 256) as u8
            } else {
                (numbers[from + i / 2] / 256) as u8
            },
    )
}

/// The two bytes of a number that fits them are that number.
pub proof fn pair_is_its_number(numbers: Seq<nat>, from: int, count: int, j: int)
    requires
        0 <= j < count,
        numbers[from + j] < 65536,
    ensures
        pair_at(pairs_of(numbers, from, count), j) == numbers[from + j],
{
    let pairs = pairs_of(numbers, from, count);
    assert((2 * j) % 2 == 0 && (2 * j) / 2 == j && (2 * j + 1) % 2 == 1 && (2 * j + 1) / 2 == j);
    assert(pairs[2 * j] == (numbers[from + j] % 256) as u8);
    assert(pairs[2 * j + 1] == (numbers[from + j] / 256) as u8);
}

/// A pair of bytes is the same with more bytes after it.
pub proof fn earlier_pair_is_kept(before: Seq<u8>, more: Seq<u8>, i: int)
    requires
        0 <= i,
        2 * i + 1 < before.len(),
    ensures
        pair_at(before + more, i) == pair_at(before, i),
{
    assert((before + more)[2 * i] == before[2 * i]);
    assert((before + more)[2 * i + 1] == before[2 * i + 1]);
}

/// A pair of bytes is the same with `row_count` pairs before it.
pub proof fn later_pair_is_kept(before: Seq<u8>, more: Seq<u8>, row_count: int, j: int)
    requires
        before.len() == 2 * row_count,
        0 <= j,
        2 * j + 1 < more.len(),
    ensures
        pair_at(before + more, row_count + j) == pair_at(more, j),
{
    assert((before + more)[2 * (row_count + j)] == more[2 * j]);
    assert((before + more)[2 * (row_count + j) + 1] == more[2 * j + 1]);
}

/// A number of 12 bits is in the byte with its first bit and the one after it: in the lowest bits
/// if it is one of the even numbers, and four bits above them otherwise.
pub proof fn twelve_bits_are_in_two_bytes(bytes: Seq<u8>, half: int, is_odd: bool)
    requires
        0 <= half,
        3 * half + (if is_odd { 1int } else { 0int }) + 2 <= bytes.len(),
    ensures
        ({
            let i = 2 * half + (if is_odd { 1int } else { 0int });
            let place = 3 * half + (if is_odd { 1int } else { 0int });
            packed_number(bytes, 12, i) == (if is_odd {
                (bytes[place] as nat + 256 * bytes[place + 1] as nat) / 16 % 4096
            } else {
                (bytes[place] as nat + 256 * bytes[place + 1] as nat) % 4096
            })
        }),
{
    let i = 2 * half + (if is_odd { 1int } else { 0int });
    let place = 3 * half + (if is_odd { 1int } else { 0int });
    let first_bit = (i * 12) as nat;
    lemma2_to64();
    assert(packed_number(bytes, 12, i) == number_at_bit(bytes, first_bit, 12));
    assert(first_bit == 8 * place + (if is_odd { 4int } else { 0int }));
    assert(first_bit / 8 == place);
    number_is_in_two_bytes(bytes, 12, first_bit, place);
    let pair = bytes[place] as nat + 256 * bytes[place + 1] as nat;
    let skipped = pow2(first_bit % 8);
    assert(number_at_bit(bytes, first_bit, 12) == pair / skipped % pow2(12));
    assert(pow2(12) == 4096);
    if is_odd {
        assert(first_bit % 8 == 4);
        assert(skipped == 16);
        assert(pair / skipped == pair / 16) by (nonlinear_arith)
            requires
                skipped == 16,
        ;
    } else {
        assert(first_bit % 8 == 0);
        assert(skipped == 1);
        assert(pair / skipped == pair) by (nonlinear_arith)
            requires
                skipped == 1,
        ;
    }
}

/// The 64 bits that were read where group `group` of eight numbers of 12 bits starts have the
/// first four of them.
pub proof fn four_twelves_are_read(bytes: Seq<u8>, group: int, low: u64)
    requires
        0 <= group,
        12 * group + 8 <= bytes.len(),
        low == number_of(bytes.subrange(12 * group, 12 * group + 8)),
    ensures
        low & 0xfff == packed_number(bytes, 12, 8 * group),
        (low >> 12) & 0xfff == packed_number(bytes, 12, 8 * group + 1),
        (low >> 24) & 0xfff == packed_number(bytes, 12, 8 * group + 2),
        (low >> 36) & 0xfff == packed_number(bytes, 12, 8 * group + 3),
{
    let at = 12 * group;
    let read = bytes.subrange(at, at + 8);
    eight_bytes_are_a_number(read);
    let b0 = read[0] as u64;
    let b1 = read[1] as u64;
    let b2 = read[2] as u64;
    let b3 = read[3] as u64;
    let b4 = read[4] as u64;
    let b5 = read[5] as u64;
    let b6 = read[6] as u64;
    let b7 = read[7] as u64;
    assert(read[0] == bytes[at] && read[1] == bytes[at + 1] && read[2] == bytes[at + 2]);
    assert(read[3] == bytes[at + 3] && read[4] == bytes[at + 4] && read[5] == bytes[at + 5]);
    twelve_bits_are_in_two_bytes(bytes, 4 * group, false);
    twelve_bits_are_in_two_bytes(bytes, 4 * group, true);
    twelve_bits_are_in_two_bytes(bytes, 4 * group + 1, false);
    twelve_bits_are_in_two_bytes(bytes, 4 * group + 1, true);
    assert(low & 0xfff == (b0 + 256 * b1) % 4096 && (low >> 12) & 0xfff == (b1 + 256 * b2) / 16 % 4096 && (low >> 24)
        & 0xfff == (b3 + 256 * b4) % 4096 && (low >> 36) & 0xfff == (b4 + 256 * b5) / 16 % 4096) by (bit_vector)
        requires
            b0 < 256,
            b1 < 256,
            b2 < 256,
            b3 < 256,
            b4 < 256,
            b5 < 256,
            b6 < 256,
            b7 < 256,
            low == b0 + 0x100 * b1 + 0x1_0000 * b2 + 0x100_0000 * b3 + 0x1_0000_0000 * b4 + 0x100_0000_0000 * b5
                + 0x1_0000_0000_0000 * b6 + 0x100_0000_0000_0000 * b7,
    ;
}

/// The 64 bits that were read four bytes after where group `group` of eight numbers of 12 bits
/// starts have the last four of them above their lowest 16 bits.
pub proof fn last_four_twelves_are_read(bytes: Seq<u8>, group: int, high: u64)
    requires
        0 <= group,
        12 * group + 12 <= bytes.len(),
        high == number_of(bytes.subrange(12 * group + 4, 12 * group + 12)),
    ensures
        (high >> 16) & 0xfff == packed_number(bytes, 12, 8 * group + 4),
        (high >> 28) & 0xfff == packed_number(bytes, 12, 8 * group + 5),
        (high >> 40) & 0xfff == packed_number(bytes, 12, 8 * group + 6),
        (high >> 52) & 0xfff == packed_number(bytes, 12, 8 * group + 7),
{
    let at = 12 * group;
    let read = bytes.subrange(at + 4, at + 12);
    eight_bytes_are_a_number(read);
    let h0 = read[0] as u64;
    let h1 = read[1] as u64;
    let h2 = read[2] as u64;
    let h3 = read[3] as u64;
    let h4 = read[4] as u64;
    let h5 = read[5] as u64;
    let h6 = read[6] as u64;
    let h7 = read[7] as u64;
    assert(read[2] == bytes[at + 6] && read[3] == bytes[at + 7] && read[4] == bytes[at + 8]);
    assert(read[5] == bytes[at + 9] && read[6] == bytes[at + 10] && read[7] == bytes[at + 11]);
    twelve_bits_are_in_two_bytes(bytes, 4 * group + 2, false);
    twelve_bits_are_in_two_bytes(bytes, 4 * group + 2, true);
    twelve_bits_are_in_two_bytes(bytes, 4 * group + 3, false);
    twelve_bits_are_in_two_bytes(bytes, 4 * group + 3, true);
    assert((high >> 16) & 0xfff == (h2 + 256 * h3) % 4096 && (high >> 28) & 0xfff == (h3 + 256 * h4) / 16 % 4096 && (high
        >> 40) & 0xfff == (h5 + 256 * h6) % 4096 && (high >> 52) & 0xfff == (h6 + 256 * h7) / 16 % 4096) by (bit_vector)
        requires
            h0 < 256,
            h1 < 256,
            h2 < 256,
            h3 < 256,
            h4 < 256,
            h5 < 256,
            h6 < 256,
            h7 < 256,
            high == h0 + 0x100 * h1 + 0x1_0000 * h2 + 0x100_0000 * h3 + 0x1_0000_0000 * h4 + 0x100_0000_0000 * h5
                + 0x1_0000_0000_0000 * h6 + 0x100_0000_0000_0000 * h7,
    ;
}

/// The byte after the one with the first bit of a number adds nothing to it if the number ends in
/// its first byte.
pub proof fn high_byte_is_masked(low_part: u8, high: u8, low_move: i8, high_move: i8, width: nat, mask: u8)
    requires
        -8 < low_move <= 0,
        high_move == if low_move == 0 {
            7int
        } else {
            8 + low_move
        },
        width == 1 || width == 2 || width == 4,
        width - low_move <= 8,
        mask == pow2(width) - 1,
    ensures
        (low_part | (high << (high_move as u8))) & mask == low_part & mask,
{
    lemma2_to64();
    let moved = high_move as u8;
    assert((low_part | (high << moved)) & mask == low_part & mask) by (bit_vector)
        requires
            (mask == 1 && 1 <= moved < 8) || (mask == 3 && 2 <= moved < 8) || (mask == 15 && 4 <= moved < 8),
    ;
}

/// A number that is in the last byte of all is what the bits of that byte say.
pub proof fn number_is_in_last_byte(bytes: Seq<u8>, width: nat, first_bit: nat, place: int)
    requires
        first_bit % 8 + width <= 8,
        place == first_bit / 8,
        place + 1 == bytes.len(),
    ensures
        number_at_bit(bytes, first_bit, width) == (bytes[place] as nat) / pow2(first_bit % 8) % pow2(width),
{
    let window = bytes.subrange(place, bytes.len() as int);
    number_is_in_window(bytes, width, first_bit, place as nat, window);
    assert(window.len() == 1);
    assert(window.drop_first() =~= Seq::<u8>::empty());
    assert(number_of(window.drop_first()) == 0);
    assert(number_of(window) == window[0] as nat + 256 * number_of(window.drop_first()));
}

/// A number that ends at most 32 bits after the start of the byte with its first bit is in that
/// byte and the three after it.
pub proof fn number_is_in_four_bytes(bytes: Seq<u8>, width: nat, first_bit: nat, place: int)
    requires
        first_bit % 8 + width <= 32,
        place == first_bit / 8,
        place + 4 <= bytes.len(),
    ensures
        number_at_bit(bytes, first_bit, width) == number_of(bytes.subrange(place, place + 4)) / pow2(first_bit % 8)
            % pow2(width),
{
    let skipped = first_bit % 8;
    let end = if place + 8 <= bytes.len() {
        place + 8
    } else {
        bytes.len() as int
    };
    let window = bytes.subrange(place, end);
    number_is_in_window(bytes, width, first_bit, place as nat, window);
    number_of_two_parts(window, 4);
    let quad = window.take(4);
    assert(quad =~= bytes.subrange(place, place + 4));
    let low = number_of(quad) as int;
    let high = number_of(window.skip(4)) as int;
    let above = (32 - skipped - width) as nat;
    lemma_pow2_pos(skipped);
    lemma_pow2_pos(width);
    lemma_pow2_adds(width, above);
    lemma_pow2_adds(skipped, width + above);
    let factor = pow2(width) * pow2(above);
    assert(pow2(32) == pow2(skipped) * factor);
    assert(8 * 4 == 32);
    lemma_mul_is_associative(pow2(skipped) as int, factor as int, high);
    lemma_mul_is_commutative(pow2(skipped) as int, factor * high);
    lemma_hoist_over_denominator(low, factor * high, pow2(skipped));
    lemma_mul_is_associative(pow2(width) as int, pow2(above) as int, high);
    lemma_mod_multiples_vanish(pow2(above) * high, low / pow2(skipped) as int, pow2(width) as int);
}

/// What a processor does to take a number out of four bytes that it has as one number of 32 bits:
/// it moves them down by as many bits as come before the number, and keeps as many bits as the
/// number has.
pub proof fn quad_is_moved(quad: u32, quad_move: i32, width: nat, mask: u32)
    requires
        -8 < quad_move <= 0,
        width <= 32,
        mask == pow2(width) - 1,
    ensures
        ({
            let moved = if quad_move >= 0 {
                quad << (quad_move as u32)
            } else {
                quad >> ((-quad_move) as u32)
            };
            (moved & mask) as nat == quad as nat / pow2((-quad_move) as nat) % pow2(width)
        }),
{
    let shift: u32 = (-quad_move) as u32;
    let moved: u32 = if quad_move >= 0 {
        quad << (quad_move as u32)
    } else {
        quad >> shift
    };
    assert(moved == quad >> shift) by {
        if quad_move == 0 {
            assert(quad << 0u32 == quad >> 0u32) by (bit_vector);
        }
    }
    bits_are_shifted_out(quad as u64, shift as u64, width);
    lemma_pow2_pos(width);
    lemma2_to64();
    if width < 32 {
        lemma_pow2_strictly_increases(width, 32);
    }
    assert(low_bits_mask(width) == mask as nat);
    assert(((quad >> shift) & mask) as u64 == ((quad as u64) >> (shift as u64)) & (mask as u64)) by (bit_vector)
        requires
            shift < 32,
    ;
}

/// The bits that are set in a mask for numbers of at most 25 bits, which are less than 2^25.
pub proof fn wide_mask_has_the_low_bits(width: u32)
    requires
        width <= 25,
    ensures
        1u32 << width >= 1,
        ((1u32 << width) - 1) as nat == pow2(width as nat) - 1,
        pow2(width as nat) <= 0x200_0000,
{
    lemma_pow2_pos(width as nat);
    lemma2_to64();
    if width < 25 {
        lemma_pow2_strictly_increases(width as nat, 25);
    }
    lemma_u32_shl_is_mul(1u32, width);
}

/// What a processor does to take a number of at most 7 bits out of two bytes: it moves the first
/// byte down by as many bits as come before the number, moves the second one up to where the
/// first one ends, and keeps as many bits as the number has.
pub proof fn two_bytes_are_moved(low: u8, high: u8, low_move: i8, high_move: i8, width: nat, mask: u8)
    requires
        -8 < low_move <= 0,
        high_move == if low_move == 0 {
            7int
        } else {
            8 + low_move
        },
        1 <= width <= 7,
        mask == pow2(width) - 1,
    ensures
        ({
            let low_part = if low_move >= 0 {
                low << (low_move as u8)
            } else {
                low >> ((-low_move) as u8)
            };
            ((low_part | (high << (high_move as u8))) & mask) as nat == (low as nat + 256 * high as nat) / pow2(
                (-low_move) as nat,
            ) % pow2(width)
        }),
{
    let shift: u8 = (-low_move) as u8;
    let high_shift: u8 = high_move as u8;
    let low_part: u8 = if low_move >= 0 {
        low << (low_move as u8)
    } else {
        low >> shift
    };
    assert(low_part == low >> shift) by {
        if low_move == 0 {
            assert(low << 0u8 == low >> 0u8) by (bit_vector);
        }
    }
    let pair: u64 = (low as u64) | ((high as u64) << 8);
    assert(pair == low as u64 + 256 * (high as u64)) by (bit_vector)
        requires
            pair == (low as u64) | ((high as u64) << 8),
    ;
    bits_are_shifted_out(pair, shift as u64, width);
    lemma_pow2_pos(width);
    lemma2_to64();
    if width < 7 {
        lemma_pow2_strictly_increases(width, 7);
    }
    assert(low_bits_mask(width) == mask as nat);
    assert(((low_part | (high << high_shift)) & mask) as u64 == (pair >> (shift as u64)) & (mask as u64))
        by (bit_vector)
        requires
            pair == (low as u64) | ((high as u64) << 8),
            low_part == low >> shift,
            shift < 8,
            mask < 128,
            (shift == 0 && high_shift == 7) || (shift != 0 && high_shift == 8 - shift),
    ;
}

/// What a processor does to take a number out of two bytes that it has as one number of 16 bits:
/// it moves them down by as many bits as come before the number, and keeps as many bits as the
/// number has.
pub proof fn pair_is_moved(low: u8, high: u8, pair: u16, pair_move: i16, width: nat, mask: u16)
    requires
        pair == low as nat + 256 * high as nat,
        -8 < pair_move <= 0,
        width <= 16,
        mask == pow2(width) - 1,
    ensures
        ({
            let moved = if pair_move >= 0 {
                pair << (pair_move as u16)
            } else {
                pair >> ((-pair_move) as u16)
            };
            (moved & mask) as nat == (low as nat + 256 * high as nat) / pow2((-pair_move) as nat) % pow2(width)
        }),
{
    let shift: u16 = (-pair_move) as u16;
    let moved: u16 = if pair_move >= 0 {
        pair << (pair_move as u16)
    } else {
        pair >> shift
    };
    assert(moved == pair >> shift) by {
        if pair_move == 0 {
            assert(pair << 0u16 == pair >> 0u16) by (bit_vector);
        }
    }
    bits_are_shifted_out(pair as u64, shift as u64, width);
    lemma_pow2_pos(width);
    lemma2_to64();
    if width < 16 {
        lemma_pow2_strictly_increases(width, 16);
    }
    assert(low_bits_mask(width) == mask as nat);
    assert(((pair >> shift) & mask) as u64 == ((pair as u64) >> (shift as u64)) & (mask as u64)) by (bit_vector)
        requires
            shift < 16,
    ;
}

/// A number of at most 25 bits is less than 2^25.
pub proof fn wide_number_is_small(bytes: Seq<u8>, width: nat, i: int)
    requires
        width <= 25,
    ensures
        packed_number(bytes, width, i) < 0x200_0000,
{
    lemma_pow2_pos(width);
    lemma2_to64();
    if width < 25 {
        lemma_pow2_strictly_increases(width, 25);
    }
    lemma_mod_bound((number_of(bytes) / pow2((i * width) as nat)) as int, pow2(width) as int);
}

/// A number of at most 12 bits is less than 4096.
pub proof fn packed_number_fits_twelve_bits(bytes: Seq<u8>, width: nat, i: int)
    requires
        width <= 12,
    ensures
        packed_number(bytes, width, i) < 4096,
{
    lemma_pow2_pos(width);
    lemma2_to64();
    if width < 12 {
        lemma_pow2_strictly_increases(width, 12);
    }
    lemma_mod_bound((number_of(bytes) / pow2((i * width) as nat)) as int, pow2(width) as int);
}

/// The bits that are set in a mask for numbers of at most 12 bits.
pub proof fn short_mask_has_the_low_bits(width: u32)
    requires
        width <= 12,
    ensures
        1u32 << width >= 1,
        (((1u32 << width) - 1) as u16) as nat == pow2(width as nat) - 1,
{
    lemma_pow2_pos(width as nat);
    lemma2_to64();
    if width < 12 {
        lemma_pow2_strictly_increases(width as nat, 12);
    }
    lemma_u32_shl_is_mul(1u32, width);
}

/// A number of at most 8 bits fits in a byte.
pub proof fn packed_number_fits_a_byte(bytes: Seq<u8>, width: nat, i: int)
    requires
        width <= 8,
    ensures
        packed_number(bytes, width, i) < 256,
{
    lemma_pow2_pos(width);
    lemma2_to64();
    if width < 8 {
        lemma_pow2_strictly_increases(width, 8);
    }
    lemma_mod_bound((number_of(bytes) / pow2((i * width) as nat)) as int, pow2(width) as int);
}

/// The bits that are set in a mask for numbers of at most 8 bits.
pub proof fn mask_has_the_low_bits(width: u32)
    requires
        width <= 8,
    ensures
        1u32 << width >= 1,
        (((1u32 << width) - 1) as u8) as nat == pow2(width as nat) - 1,
{
    lemma2_to64();
    if width == 0 {
        assert(1u32 << 0u32 == 1) by (bit_vector);
    } else if width == 1 {
        assert(1u32 << 1u32 == 2) by (bit_vector);
    } else if width == 2 {
        assert(1u32 << 2u32 == 4) by (bit_vector);
    } else if width == 3 {
        assert(1u32 << 3u32 == 8) by (bit_vector);
    } else if width == 4 {
        assert(1u32 << 4u32 == 16) by (bit_vector);
    } else if width == 5 {
        assert(1u32 << 5u32 == 32) by (bit_vector);
    } else if width == 6 {
        assert(1u32 << 6u32 == 64) by (bit_vector);
    } else if width == 7 {
        assert(1u32 << 7u32 == 128) by (bit_vector);
    } else {
        assert(1u32 << 8u32 == 256) by (bit_vector);
    }
}

} // verus!
