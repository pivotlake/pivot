//! Reads numbers that start with the most significant byte, which is how a decimal is stored that
//! has more digits than 64 bits have room for.

#[cfg(verus_only)]
use crate::facts::packed_bits::{number_is_bounded, number_of_two_parts};
#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
use crate::pipeline::bytes::read_reversed_u64;
#[cfg(verus_only)]
use crate::scan::page_encoding::signed_number_of;
#[cfg(verus_only)]
use vstd::arithmetic::power2::{
    lemma_pow2_adds, lemma_pow2_strictly_increases, lemma2_to64, lemma2_to64_rest, pow2,
};
#[cfg(verus_only)]
use vstd::bits::lemma_u64_shr_is_div;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

/// Reads the number whose `len` bytes start at `start`. This is faster if there are 8 bytes from
/// there on.
#[inline(always)]
pub fn read_signed_number_at(bytes: &[u8], start: usize, len: usize) -> (number: i128)
    requires
        0 < len <= 16,
        start + len <= bytes.len(),
    ensures
        number == signed_number_of(bytes@.subrange(start as int, start + len)),
{
    if len > 8 {
        let high = read_short_signed_number_at(bytes, start, len - 8);
        let low = read_reversed_u64(bytes, start + len - 8);
        proof {
            let all = bytes@.subrange(start as int, start + len);
            let high_len = len - 8;
            assert(all.take(high_len) =~= bytes@.subrange(start as int, start + high_len));
            assert(all.skip(high_len) =~= bytes@.subrange(start + high_len, start + high_len + 8));
            signed_number_has_two_parts(all);
        }
        return high as i128 * 0x1_0000_0000_0000_0000 + low as i128;
    }
    if bytes.len() - start < 8 {
        return read_signed_number(slice_subrange(bytes, start, start + len));
    }
    read_short_signed_number_at(bytes, start, len) as i128
}

/// The same for a number with 8 bytes at the most, if there are 8 from `start` on.
#[inline(always)]
fn read_short_signed_number_at(bytes: &[u8], start: usize, len: usize) -> (number: i64)
    requires
        0 < len <= 8,
        start + 8 <= bytes.len(),
    ensures
        number == signed_number_of(bytes@.subrange(start as int, start + len)),
{
    let with_later_bytes = read_reversed_u64(bytes, start);
    let later_bits = 8 * (8 - len) as u32;
    proof {
        let all = bytes@.subrange(start as int, start + 8);
        assert(all.take(len as int) =~= bytes@.subrange(start as int, start + len));
        a_shift_leaves_later_bytes_out(all, len as int, with_later_bytes, later_bits);
    }
    (with_later_bytes as i64) >> later_bits
}

/// The last 8 bytes are a number of their own, and those before them say how often 2^64 is in it.
proof fn signed_number_has_two_parts(bytes: Seq<u8>)
    requires
        8 < bytes.len() <= 16,
    ensures
        signed_number_of(bytes) == signed_number_of(bytes.take(bytes.len() - 8))
            * 0x1_0000_0000_0000_0000 + number_of(bytes.skip(bytes.len() - 8).reverse()),
{
    let high_len = bytes.len() - 8;
    let high = bytes.take(high_len);
    assert(bytes.reverse().take(8) =~= bytes.skip(high_len).reverse());
    assert(bytes.reverse().skip(8) =~= high.reverse());
    number_of_two_parts(bytes.reverse(), 8);
    lemma2_to64();
    lemma_pow2_adds(64, (8 * high_len) as nat);
    assert(high[0] == bytes[0]);
    assert(64 + 8 * high_len == 8 * bytes.len());
    let unit = 0x1_0000_0000_0000_0000int;
    let number = number_of(high.reverse()) as int;
    let most = pow2(8 * high.len()) as int;
    assert((number - most) * unit == unit * number - unit * most) by (nonlinear_arith);
}

/// `number` are all 8 `bytes`, of which only the first `len` are wanted.
proof fn a_shift_leaves_later_bytes_out(bytes: Seq<u8>, len: int, number: u64, later_bits: u32)
    requires
        bytes.len() == 8,
        0 < len <= 8,
        number == number_of(bytes.reverse()),
        later_bits == 8 * (8 - len),
    ensures
        (number as i64) >> later_bits == signed_number_of(bytes.take(len)),
{
    let wanted = bytes.take(len);
    let later = bytes.skip(len);
    let first = number_of(wanted.reverse()) as int;
    let last = number_of(later.reverse()) as int;
    let unit = pow2(later_bits as nat) as int;
    assert(bytes.reverse().take(8 - len) =~= later.reverse());
    assert(bytes.reverse().skip(8 - len) =~= wanted.reverse());
    number_of_two_parts(bytes.reverse(), (8 - len) as nat);
    number_is_bounded(later.reverse());
    assert(number == last + unit * first);
    lemma_pow2_adds(later_bits as nat, (8 * len) as nat);
    lemma2_to64();
    lemma2_to64_rest();
    // The first byte says whether the number is negative.
    assert(bytes.reverse().skip(7) =~= seq![bytes[0]]);
    number_of_two_parts(bytes.reverse(), 7);
    number_is_bounded(bytes.reverse().take(7));
    reveal_with_fuel(number_of, 2);
    let first_unit = pow2(56) as int;
    assert((bytes[0] >= 128) == (number >= 0x8000_0000_0000_0000)) by {
        assert(first_unit == 0x100_0000_0000_0000);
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
    lemma_u64_shr_is_div(number, later_bits as u64);
    lemma_u64_shr_is_div(!number, later_bits as u64);
    assert(!number == u64::MAX - number) by (bit_vector);
    let shifted = (number as i64) >> later_bits;
    let bits = later_bits as u64;
    assert(number < 0x8000_0000_0000_0000 ==> shifted == (number >> bits)) by (bit_vector)
        requires
            shifted == (number as i64) >> later_bits,
            bits == later_bits as u64,
            later_bits < 64,
    ;
    assert(number >= 0x8000_0000_0000_0000 ==> shifted == -1 - ((!number) >> bits)) by (bit_vector)
        requires
            shifted == (number as i64) >> later_bits,
            bits == later_bits as u64,
            later_bits < 64,
    ;
    assert(number as int / unit == first) by (nonlinear_arith)
        requires
            number == last + unit * first,
            0 <= last < unit,
    ;
    let most = pow2((8 * len) as nat) as int;
    assert((u64::MAX - number) as int / unit == most - 1 - first) by (nonlinear_arith)
        requires
            number == last + unit * first,
            0 <= last < unit,
            unit * most == u64::MAX + 1,
    ;
}

/// The number that all of `bytes` are.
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

/// Whether the number is not much further away from zero than `size`.
pub open spec fn is_long_within(number: i64, size: u64) -> bool {
    -size - 1 <= number <= size
}

/// Makes `size` large enough for this number too.
#[inline(always)]
pub fn add_long_to_size(number: i64, size: u64) -> (larger: u64)
    ensures
        size <= larger,
        is_long_within(number, larger),
{
    // This is the number itself, or how far it is below -1.
    let own_size = (number ^ (number >> 63)) as u64;
    let larger = size | own_size;
    proof {
        assert(size <= larger && own_size <= larger) by (bit_vector)
            requires
                larger == size | own_size,
        ;
        assert(number >= 0 ==> own_size == number) by (bit_vector)
            requires
                own_size == (number ^ (number >> 63)) as u64,
        ;
        assert(number < 0 ==> own_size == -1 - number) by (bit_vector)
            requires
                own_size == (number ^ (number >> 63)) as u64,
        ;
    }
    larger
}

} // verus!
