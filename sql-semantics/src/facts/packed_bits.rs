//! Where the bits of a number are in the bytes of a page.

use crate::pipeline::bitmaps::is_bit_set;
use crate::pipeline::bytes::number_of;
use crate::scan::page_encoding::packed_number;
use vstd::arithmetic::div_mod::{
    lemma_breakdown, lemma_div_denominator, lemma_div_multiples_vanish_fancy,
    lemma_hoist_over_denominator, lemma_mod_multiples_vanish, lemma_small_mod,
};
use vstd::arithmetic::mul::{lemma_mul_is_associative, lemma_mul_is_commutative};
use vstd::arithmetic::power2::{
    lemma_pow2_adds, lemma_pow2_pos, lemma_pow2_strictly_increases, lemma2_to64, lemma2_to64_rest,
    pow2,
};
use vstd::bits::{
    lemma_u64_low_bits_mask_is_mod, lemma_u64_shl_is_mul, lemma_u64_shr_is_div, low_bits_mask,
};
use vstd::prelude::*;

verus! {

pub proof fn number_is_bounded(bytes: Seq<u8>)
    ensures
        number_of(bytes) < pow2(8 * bytes.len()),
    decreases bytes.len(),
{
    lemma2_to64();
    if bytes.len() > 0 {
        let rest = bytes.drop_first();
        number_is_bounded(rest);
        lemma_pow2_adds(8, 8 * rest.len());
        assert(8 + 8 * rest.len() == 8 * bytes.len());
    }
}

/// The bytes after the first `count` are the more significant part of the number.
pub proof fn number_of_two_parts(bytes: Seq<u8>, count: nat)
    requires
        count <= bytes.len(),
    ensures
        number_of(bytes) == number_of(bytes.take(count as int)) + pow2(8 * count) * number_of(
            bytes.skip(count as int),
        ),
    decreases count,
{
    lemma2_to64();
    if count == 0 {
        assert(bytes.skip(0) =~= bytes);
        assert(number_of(bytes.take(0)) == 0);
        let unit = pow2(8 * count);
        assert(unit == 1);
        assert(unit * number_of(bytes) == number_of(bytes)) by (nonlinear_arith)
            requires
                unit == 1,
        ;
    } else {
        let rest = bytes.drop_first();
        let fewer = (count - 1) as nat;
        number_of_two_parts(rest, fewer);
        let first = bytes.take(count as int);
        assert(first.drop_first() =~= rest.take(fewer as int));
        assert(bytes.skip(count as int) =~= rest.skip(fewer as int));
        let last = number_of(bytes.skip(count as int)) as int;
        lemma_pow2_adds(8, 8 * fewer);
        assert(8 + 8 * fewer == 8 * count);
        lemma_mul_is_associative(256, pow2(8 * fewer) as int, last);
        assert(number_of(first) == bytes[0] + 256 * number_of(first.drop_first()));
        assert(pow2(8 * count) * last == 256 * (pow2(8 * fewer) * last));
    }
}

/// Leaving out bytes at the start is a division.
pub proof fn number_after(bytes: Seq<u8>, count: nat)
    requires
        count <= bytes.len(),
    ensures
        number_of(bytes) / pow2(8 * count) == number_of(bytes.skip(count as int)),
{
    let first = bytes.take(count as int);
    number_of_two_parts(bytes, count);
    number_is_bounded(first);
    lemma_div_multiples_vanish_fancy(
        number_of(bytes.skip(count as int)) as int,
        number_of(first) as int,
        pow2(8 * count) as int,
    );
}

/// The number that the `width` bits from `first_bit` on are.
pub open spec fn number_at_bit(bytes: Seq<u8>, first_bit: nat, width: nat) -> nat {
    number_of(bytes) / pow2(first_bit) % pow2(width)
}

/// Bits that are whole bytes are the number that those bytes are.
pub proof fn number_of_whole_bytes(bytes: Seq<u8>, start: nat, count: nat)
    requires
        start + count <= bytes.len(),
    ensures
        number_at_bit(bytes, 8 * start, 8 * count) == number_of(
            bytes.subrange(start as int, start as int + count),
        ),
{
    let rest = bytes.skip(start as int);
    let number = rest.take(count as int);
    let unit = pow2(8 * count);
    lemma_pow2_pos(8 * count);
    number_after(bytes, start);
    number_of_two_parts(rest, count);
    number_is_bounded(number);
    lemma_mod_multiples_vanish(
        number_of(rest.skip(count as int)) as int,
        number_of(number) as int,
        unit as int,
    );
    lemma_small_mod(number_of(number), unit);
    assert(number =~= bytes.subrange(start as int, start as int + count));
}

/// A number is a part with its lowest bits, and one with the others.
pub proof fn number_has_two_parts(bytes: Seq<u8>, first_bit: nat, low_width: nat, high_width: nat)
    ensures
        number_at_bit(bytes, first_bit, low_width + high_width) == number_at_bit(
            bytes,
            first_bit,
            low_width,
        ) + pow2(low_width) * number_at_bit(bytes, first_bit + low_width, high_width),
{
    let shifted = number_of(bytes) / pow2(first_bit);
    lemma_pow2_pos(first_bit);
    lemma_pow2_pos(low_width);
    lemma_pow2_pos(high_width);
    lemma_pow2_adds(low_width, high_width);
    lemma_pow2_adds(first_bit, low_width);
    lemma_breakdown(shifted as int, pow2(low_width) as int, pow2(high_width) as int);
    lemma_div_denominator(
        number_of(bytes) as int,
        pow2(first_bit) as int,
        pow2(low_width) as int,
    );
}

/// It takes the bytes from the one with the first bit on to read a number, and 8 of them are
/// enough for up to 57 bits.
pub proof fn number_is_in_window(
    bytes: Seq<u8>,
    width: nat,
    first_bit: nat,
    start: nat,
    window: Seq<u8>,
)
    requires
        8 * start <= first_bit,
        first_bit - 8 * start + width <= 64,
        start <= bytes.len(),
        window == bytes.subrange(
            start as int,
            if start + 8 <= bytes.len() {
                start + 8int
            } else {
                bytes.len() as int
            },
        ),
    ensures
        number_at_bit(bytes, first_bit, width) == number_of(window) / pow2(
            (first_bit - 8 * start) as nat,
        ) % pow2(width),
{
    let skipped = (first_bit - 8 * start) as nat;
    let rest = bytes.skip(start as int);
    lemma_pow2_pos(8 * start);
    lemma_pow2_pos(skipped);
    lemma_pow2_pos(width);
    number_after(bytes, start);
    lemma_pow2_adds(8 * start, skipped);
    lemma_div_denominator(
        number_of(bytes) as int,
        pow2(8 * start) as int,
        pow2(skipped) as int,
    );
    assert(8 * start + skipped == first_bit);
    if start + 8 <= bytes.len() {
        assert(window =~= rest.take(8));
        number_of_two_parts(rest, 8);
        let low = number_of(window) as int;
        let high = number_of(rest.skip(8)) as int;
        // The bits above the window start `above` places after those of the number.
        let above = (64 - skipped - width) as nat;
        lemma_pow2_adds(width, above);
        lemma_pow2_adds(skipped, width + above);
        let factor = pow2(width) * pow2(above);
        lemma_mul_is_associative(pow2(skipped) as int, factor as int, high);
        lemma_mul_is_commutative(pow2(skipped) as int, factor * high);
        lemma_hoist_over_denominator(low, factor * high, pow2(skipped));
        lemma_mul_is_associative(pow2(width) as int, pow2(above) as int, high);
        lemma_mod_multiples_vanish(
            pow2(above) * high,
            low / pow2(skipped) as int,
            pow2(width) as int,
        );
    } else {
        assert(window =~= rest);
    }
}

/// Four bytes, from the one with the first bit on, are enough for a number that ends in them. This
/// is how a processor takes it out of these.
pub proof fn number_is_in_four_bytes(
    bytes: Seq<u8>,
    width: nat,
    first_bit: nat,
    four: u32,
    mask: u32,
)
    requires
        first_bit % 8 + width <= 32,
        first_bit / 8 + 8 <= bytes.len(),
        mask == low_bits_mask(width),
        four == number_of(bytes.subrange(first_bit as int / 8, first_bit as int / 8 + 4)),
    ensures
        (four >> (first_bit % 8) as u32) & mask == number_at_bit(bytes, first_bit, width),
{
    let start = first_bit / 8;
    let shift = (first_bit % 8) as u64;
    let window = bytes.subrange(start as int, start + 8int);
    number_is_in_window(bytes, width, first_bit, start, window);
    number_of_two_parts(window, 4);
    lemma2_to64();
    lemma2_to64_rest();
    assert(window.take(4) =~= bytes.subrange(start as int, start + 4int));
    number_is_bounded(window);
    number_is_bounded(window.skip(4));
    let eight = number_of(window) as u64;
    let later = number_of(window.skip(4)) as u64;
    bits_are_shifted_out(eight, shift, width);
    let long_mask = mask as u64;
    mask_ends_in_four_bytes(width, shift);
    assert((four >> shift as u32) & mask == (eight >> shift) & long_mask) by (bit_vector)
        requires
            shift < 8,
            long_mask == mask as u64,
            long_mask << shift <= 0xffff_ffff,
            later <= 0xffff_ffff,
            eight == add(four as u64, mul(0x1_0000_0000, later)),
    ;
}

proof fn mask_ends_in_four_bytes(width: nat, shift: u64)
    requires
        shift + width <= 32,
    ensures
        low_bits_mask(width) <= 0xffff_ffff,
        (low_bits_mask(width) as u64) << shift <= 0xffff_ffff,
{
    let mask = low_bits_mask(width);
    lemma2_to64();
    lemma_pow2_pos(shift as nat);
    lemma_pow2_adds(width, shift as nat);
    if shift + width < 32 {
        lemma_pow2_strictly_increases((shift + width) as nat, 32);
    }
    if width < 32 {
        lemma_pow2_strictly_increases(width, 32);
    }
    assert(mask * pow2(shift as nat) < pow2(width) * pow2(shift as nat)) by (nonlinear_arith)
        requires
            mask < pow2(width),
            0 < pow2(shift as nat),
    ;
    lemma_u64_shl_is_mul(mask as u64, shift);
}

proof fn later_bytes_do_not_change_a_bit(byte: u8, later: nat, i: nat)
    requires
        i < 8,
    ensures
        (byte + 256 * later) / pow2(i) as int % 2 == byte as int / pow2(i) as int % 2,
{
    let power = pow2(i) as int;
    let above = (7 - i) as nat;
    let high = pow2(above) * later;
    lemma2_to64();
    lemma_pow2_pos(i);
    lemma_pow2_adds(1, above);
    lemma_pow2_adds(i, 1 + above);
    lemma_mul_is_associative(2, pow2(above) as int, later as int);
    lemma_mul_is_associative(power, pow2(1 + above) as int, later as int);
    assert(byte + 256 * later == byte + power * (2 * high));
    lemma_mul_is_commutative(power, 2 * high as int);
    lemma_hoist_over_denominator(byte as int, 2 * high as int, power as nat);
    lemma_mod_multiples_vanish(high as int, byte as int / power, 2);
}

/// A number with one bit is that bit of its byte.
pub proof fn number_is_a_bit(bytes: Seq<u8>, i: nat)
    requires
        i < 8 * bytes.len(),
    ensures
        packed_number(bytes, 1, i as int) <= 1,
        (packed_number(bytes, 1, i as int) == 1) == is_bit_set(bytes, i as int),
{
    let start = i / 8;
    let skipped = i % 8;
    let rest = bytes.skip(start as int);
    let byte = bytes[start as int];
    let later = number_of(rest.drop_first());
    lemma2_to64();
    lemma_pow2_pos(8 * start);
    lemma_pow2_pos(skipped);
    number_after(bytes, start);
    lemma_pow2_adds(8 * start, skipped);
    lemma_div_denominator(
        number_of(bytes) as int,
        pow2(8 * start) as int,
        pow2(skipped) as int,
    );
    assert(8 * start + skipped == i);
    assert(rest[0] == byte);
    assert(number_of(rest) == byte + 256 * later);
    later_bytes_do_not_change_a_bit(byte, later, skipped);
    let shift = skipped as u8;
    assert((byte >> shift) & 1 == (byte >> shift) % 2) by (bit_vector);
    vstd::bits::lemma_u8_shr_is_div(byte, shift);
}

/// How a processor takes the bits out.
pub proof fn bits_are_shifted_out(number: u64, shift: u64, width: nat)
    requires
        shift < 64,
        width < 64,
    ensures
        (number >> shift) & (low_bits_mask(width) as u64) == number as nat / pow2(shift as nat)
            % pow2(width),
{
    lemma_u64_shr_is_div(number, shift);
    lemma_u64_low_bits_mask_is_mod(number >> shift, width);
    lemma_pow2_strictly_increases(width, 64);
    lemma2_to64();
}

} // verus!
