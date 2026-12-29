//! Which bits of a number are set.

use crate::facts::packed_bits::{
    number_at_bit, number_has_two_parts, number_is_a_bit, number_is_bounded,
};
use crate::pipeline::bitmaps::is_bit_set;
use crate::pipeline::bytes::number_of;
use crate::scan::page_encoding::packed_number;
use vstd::arithmetic::div_mod::lemma_fundamental_div_mod_converse;
use vstd::arithmetic::power2::{lemma_pow2_adds, lemma_pow2_pos, lemma2_to64, pow2};
use vstd::bits::{
    lemma_u64_pow2_no_overflow, lemma_u64_shl_is_mul, lemma_u64_shr_is_div, low_bits_mask,
};
use vstd::prelude::*;

verus! {

pub open spec fn has_bit(word: u64, i: int) -> bool {
    (word >> (i as u64)) & 1 == 1
}

proof fn bit_is_a_remainder(word: u64, i: nat)
    requires
        i < 64,
    ensures
        has_bit(word, i as int) == (word as nat / pow2(i) % 2 == 1),
{
    let shifted = word >> (i as u64);
    lemma_u64_shr_is_div(word, i as u64);
    assert(shifted & 1 == shifted % 2) by (bit_vector);
}

/// The bits of a number are those of the bytes that it was read from.
pub proof fn bits_of_number_are_those_of_bytes(
    number: u64,
    bytes: Seq<u8>,
    first_bit: nat,
    width: nat,
    i: nat,
)
    requires
        i < 64,
        width < 64,
        first_bit + width <= 8 * bytes.len(),
        number == number_at_bit(bytes, first_bit, width),
        number < pow2(width),
    ensures
        has_bit(number, i as int) == (i < width && is_bit_set(bytes, (first_bit + i) as int)),
{
    lemma2_to64();
    lemma_pow2_pos(i);
    bit_is_a_remainder(number, i);
    if i < width {
        let high = number_at_bit(bytes, first_bit + i, (width - i) as nat);
        number_has_two_parts(bytes, first_bit, i, (width - i) as nat);
        number_has_two_parts(bytes, first_bit + i, 1, (width - i - 1) as nat);
        let low = number_at_bit(bytes, first_bit, i);
        assert(low < pow2(i)) by {
            vstd::arithmetic::div_mod::lemma_mod_bound(
                (number_of(bytes) / pow2(first_bit)) as int,
                pow2(i) as int,
            );
        }
        assert(pow2(i) * high == high * pow2(i)) by (nonlinear_arith);
        lemma_fundamental_div_mod_converse(number as int, pow2(i) as int, high as int, low as int);
        number_is_a_bit(bytes, first_bit + i);
        assert(packed_number(bytes, 1, (first_bit + i) as int) == number_at_bit(
            bytes,
            first_bit + i,
            1,
        ));
    } else {
        lemma_pow2_adds(width, (i - width) as nat);
        lemma_pow2_pos((i - width) as nat);
        assert(pow2(width) <= pow2(i)) by (nonlinear_arith)
            requires
                pow2(i) == pow2(width) * pow2((i - width) as nat),
                pow2((i - width) as nat) >= 1,
        ;
        lemma_fundamental_div_mod_converse(number as int, pow2(i) as int, 0, number as int);
    }
}

/// The bits of 8 bytes are those of the number that they are.
pub proof fn bits_of_bytes_are_those_of_number(number: u64, bytes: Seq<u8>, i: nat)
    requires
        i < 64,
        bytes.len() == 8,
        number == number_of(bytes),
    ensures
        is_bit_set(bytes, i as int) == has_bit(number, i as int),
{
    lemma2_to64();
    number_is_a_bit(bytes, i);
    bit_is_a_remainder(number, i);
}

/// A mask has its lowest bits set.
pub proof fn bits_of_mask(mask: u64, width: u32, i: int)
    requires
        width < 64,
        mask == low_bits_mask(width as nat),
        0 <= i < 64,
    ensures
        has_bit(mask, i) == (i < width),
{
    let bit = i as u64;
    let long_width = width as u64;
    lemma_u64_pow2_no_overflow(width as nat);
    lemma_u64_shl_is_mul(1, long_width);
    lemma2_to64();
    lemma_pow2_pos(width as nat);
    assert(mask == ((1u64 << long_width) - 1) as u64);
    assert((mask >> bit) & 1 == 1 <==> bit < long_width) by (bit_vector)
        requires
            mask == ((1u64 << long_width) - 1) as u64,
            long_width < 64,
            bit < 64,
    ;
}

/// `more` bits follow the first `filled` ones of `word`, as far as there is room.
pub proof fn bits_of_filled_word(word: u64, more: u64, filled: u32, i: int)
    requires
        filled < 64,
        0 <= i < 64,
    ensures
        has_bit(word | (more << filled), i) == (has_bit(word, i) || (i >= filled && has_bit(
            more,
            i - filled,
        ))),
{
    let bit = i as u64;
    let start = filled as u64;
    let both = word | (more << filled);
    let own = (bit - start) as u64;
    assert(((both >> bit) & 1 == 1) == ((word >> bit) & 1 == 1 || (bit >= start && (more >> own) & 1
        == 1))) by (bit_vector)
        requires
            both == word | (more << filled),
            start == filled as u64,
            own == (bit - start) as u64,
            start < 64,
            bit < 64,
    ;
}

/// Without its first `count` bits, a word starts with the next ones.
pub proof fn bits_of_shifted_word(word: u64, count: u32, i: int)
    requires
        count < 64,
        0 <= i < 64,
    ensures
        has_bit(word >> count, i) == (i + count < 64 && has_bit(word, i + count)),
{
    let bit = i as u64;
    let start = count as u64;
    let own = (bit + start) as u64;
    let shifted = word >> count;
    assert(((shifted >> bit) & 1 == 1) == (own < 64 && (word >> own) & 1 == 1)) by (bit_vector)
        requires
            shifted == word >> count,
            start == count as u64,
            own == (bit + start) as u64,
            start < 64,
            bit < 64,
    ;
}

pub proof fn zero_has_no_bits(i: int)
    requires
        0 <= i < 64,
    ensures
        !has_bit(0, i),
{
    let bit = i as u64;
    assert((0u64 >> bit) & 1 == 0) by (bit_vector);
}

} // verus!
