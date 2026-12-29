//! Reads numbers that start with the most significant byte, which is how a decimal is stored that
//! has more digits than 64 bits have room for.

#[cfg(verus_only)]
use crate::facts::packed_bits::{number_is_bounded, number_of_two_parts};
#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
use crate::pipeline::bytes::read_reversed_u128;
#[cfg(verus_only)]
use crate::scan::page_encoding::signed_number_of;
#[cfg(verus_only)]
use vstd::arithmetic::power2::{
    lemma_pow2_adds, lemma_pow2_strictly_increases, lemma2_to64, lemma2_to64_rest, pow2,
};
#[cfg(verus_only)]
use vstd::bits::lemma_u128_shr_is_div;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

/// Reads the number whose `len` bytes start at `start`. This is faster if there are 16 bytes from
/// there on.
#[inline(always)]
pub fn read_signed_number_at(bytes: &[u8], start: usize, len: usize) -> (number: i128)
    requires
        0 < len <= 16,
        start + len <= bytes.len(),
    ensures
        number == signed_number_of(bytes@.subrange(start as int, start + len)),
{
    if bytes.len() - start < 16 {
        return read_signed_number(slice_subrange(bytes, start, start + len));
    }
    let with_later_bytes = read_reversed_u128(bytes, start);
    let later_bits = 8 * (16 - len) as u32;
    proof {
        let all = bytes@.subrange(start as int, start + 16);
        assert(all.take(len as int) =~= bytes@.subrange(start as int, start + len));
        a_shift_leaves_later_bytes_out(all, len as int, with_later_bytes, later_bits);
    }
    (with_later_bytes as i128) >> later_bits
}

/// `number` are all 16 `bytes`, of which only the first `len` are wanted.
proof fn a_shift_leaves_later_bytes_out(bytes: Seq<u8>, len: int, number: u128, later_bits: u32)
    requires
        bytes.len() == 16,
        0 < len <= 16,
        number == number_of(bytes.reverse()),
        later_bits == 8 * (16 - len),
    ensures
        (number as i128) >> later_bits == signed_number_of(bytes.take(len)),
{
    let wanted = bytes.take(len);
    let later = bytes.skip(len);
    let first = number_of(wanted.reverse()) as int;
    let last = number_of(later.reverse()) as int;
    let unit = pow2(later_bits as nat) as int;
    assert(bytes.reverse().take(16 - len) =~= later.reverse());
    assert(bytes.reverse().skip(16 - len) =~= wanted.reverse());
    number_of_two_parts(bytes.reverse(), (16 - len) as nat);
    number_is_bounded(later.reverse());
    assert(number == last + unit * first);
    lemma_pow2_adds(later_bits as nat, (8 * len) as nat);
    lemma2_to64();
    lemma2_to64_rest();
    lemma_pow2_adds(64, 64);
    lemma_pow2_adds(8, 120);
    assert(pow2(128) == 0x1_0000_0000_0000_0000_0000_0000_0000_0000) by {
        assert(0x1_0000_0000_0000_0000 * 0x1_0000_0000_0000_0000
            == 0x1_0000_0000_0000_0000_0000_0000_0000_0000) by (compute_only);
    }
    // The first byte says whether the number is negative.
    assert(bytes.reverse().skip(15) =~= seq![bytes[0]]);
    number_of_two_parts(bytes.reverse(), 15);
    number_is_bounded(bytes.reverse().take(15));
    reveal_with_fuel(number_of, 2);
    let first_unit = pow2(120) as int;
    let is_negative = bytes[0] >= 128;
    assert(is_negative == (number >= 0x8000_0000_0000_0000_0000_0000_0000_0000)) by {
        assert(first_unit == 0x100_0000_0000_0000_0000_0000_0000_0000);
        assert(bytes[0] >= 128 ==> first_unit * bytes[0] >= first_unit * 128) by (nonlinear_arith)
            requires
                first_unit > 0,
        ;
        assert(bytes[0] <= 127 ==> first_unit * bytes[0] <= first_unit * 127) by (nonlinear_arith)
            requires
                first_unit > 0,
        ;
    }
    assert(wanted[0] == bytes[0]);
    lemma_u128_shr_is_div(number, later_bits as u128);
    lemma_u128_shr_is_div(!number, later_bits as u128);
    assert(!number == u128::MAX - number) by (bit_vector);
    let shifted = (number as i128) >> later_bits;
    let bits = later_bits as u128;
    assert(number < 0x8000_0000_0000_0000_0000_0000_0000_0000 ==> shifted == (number >> bits))
        by (bit_vector)
        requires
            shifted == (number as i128) >> later_bits,
            bits == later_bits as u128,
            later_bits < 128,
    ;
    assert(number >= 0x8000_0000_0000_0000_0000_0000_0000_0000 ==> shifted == -1 - ((!number)
        >> bits)) by (bit_vector)
        requires
            shifted == (number as i128) >> later_bits,
            bits == later_bits as u128,
            later_bits < 128,
    ;
    assert(number as int / unit == first) by (nonlinear_arith)
        requires
            number == last + unit * first,
            0 <= last < unit,
    ;
    let most = pow2((8 * len) as nat) as int;
    assert((u128::MAX - number) as int / unit == most - 1 - first) by (nonlinear_arith)
        requires
            number == last + unit * first,
            0 <= last < unit,
            unit * most == u128::MAX + 1,
    ;
}

pub fn read_signed_number(bytes: &[u8]) -> (number: i128)
    requires
        0 < bytes.len() <= 16,
    ensures
        number == signed_number_of(bytes@),
{
    let mut number = bytes[0] as i8 as i128;
    let mut len: usize = 1;
    proof {
        let first = bytes@.take(1);
        let byte = bytes[0];
        assert(first =~= Seq::empty().push(byte));
        number_with_next_byte(Seq::empty(), byte);
        lemma2_to64();
        assert(byte < 128 ==> byte as i8 == byte) by (bit_vector);
        assert(byte >= 128 ==> byte as i8 == byte - 256) by (bit_vector);
    }
    while len < bytes.len()
        invariant
            0 < len <= bytes.len() <= 16,
            number == signed_number_of(bytes@.take(len as int)),
            -pow2((8 * len - 1) as nat) <= number < pow2((8 * len - 1) as nat),
        decreases bytes.len() - len,
    {
        proof {
            let earlier = bytes@.take(len as int);
            let next = bytes[len as int];
            assert(bytes@.take(len + 1) =~= earlier.push(next));
            number_with_next_byte(earlier, next);
            lemma2_to64();
            lemma2_to64_rest();
            lemma_pow2_adds(8, (8 * len - 1) as nat);
            lemma_pow2_adds(63, 64);
            if 8 * len + 7 < 127 {
                lemma_pow2_strictly_increases((8 * len + 7) as nat, 127);
            }
            assert(0x8000_0000_0000_0000 * 0x1_0000_0000_0000_0000
                == 0x8000_0000_0000_0000_0000_0000_0000_0000) by (compute_only);
        }
        number = number * 256 + bytes[len] as i128;
        len += 1;
    }
    proof {
        assert(bytes@.take(len as int) =~= bytes@);
    }
    number
}

proof fn number_with_next_byte(earlier: Seq<u8>, next: u8)
    ensures
        number_of(earlier.push(next).reverse()) == 256 * number_of(earlier.reverse()) + next,
        earlier.len() > 0 ==> signed_number_of(earlier.push(next)) == 256 * signed_number_of(
            earlier,
        ) + next,
{
    let reversed = earlier.push(next).reverse();
    assert(reversed.drop_first() =~= earlier.reverse());
    assert(reversed[0] == next);
    lemma_pow2_adds(8, 8 * earlier.len());
    lemma2_to64();
    assert(8 + 8 * earlier.len() == 8 * earlier.push(next).len());
}

} // verus!
