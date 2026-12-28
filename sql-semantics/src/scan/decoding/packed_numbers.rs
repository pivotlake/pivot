//! Reads numbers that have as few bits as they need, one after the other.

#[cfg(verus_only)]
use crate::facts::packed_bits::{
    bits_are_shifted_out, number_at_bit, number_has_two_parts, number_is_bounded,
    number_is_in_window,
};
#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
use crate::pipeline::bytes::read_u64;
#[cfg(verus_only)]
use crate::scan::page_encoding::packed_number;
#[cfg(verus_only)]
use vstd::arithmetic::power2::{lemma_pow2_strictly_increases, lemma2_to64, pow2};
#[cfg(verus_only)]
use vstd::bits::low_bits_mask;
use vstd::prelude::*;

verus! {

/// The most bits that levels and positions in a dictionary can have.
pub const MAX_WIDTH: u32 = 32;

/// The most bits that can be read at once, wherever they start.
const MAX_WIDTH_AT_ONCE: u32 = 57;

/// The mask with the `width` lowest bits set.
#[inline(always)]
fn create_mask(width: u32) -> (mask: u64)
    requires
        width <= MAX_WIDTH_AT_ONCE,
    ensures
        mask == low_bits_mask(width as nat),
{
    proof {
        vstd::bits::lemma_u64_pow2_no_overflow(width as nat);
        vstd::bits::lemma_u64_shl_is_mul(1, width as u64);
        lemma_pow2_strictly_increases(width as nat, 64);
        lemma2_to64();
    }
    (1u64 << width) - 1
}

/// The number that the `width` bits from `first_bit` on are.
#[inline(always)]
fn read_number_at_bit(bytes: &[u8], width: u32, first_bit: usize) -> (number: u64)
    requires
        width <= MAX_WIDTH_AT_ONCE,
        first_bit + width <= 8 * bytes.len(),
    ensures
        number == number_at_bit(bytes@, first_bit as nat, width as nat),
        number < pow2(width as nat),
{
    let start = first_bit / 8;
    let shift = (first_bit % 8) as u64;
    let window = if start + 8 <= bytes.len() {
        read_u64(bytes, start)
    } else {
        read_last_bytes(bytes, start)
    };
    proof {
        let all = bytes@;
        let end = if start + 8 <= all.len() {
            start + 8
        } else {
            all.len() as int
        };
        number_is_in_window(
            all,
            width as nat,
            first_bit as nat,
            start as nat,
            all.subrange(start as int, end),
        );
        bits_are_shifted_out(window, shift, width as nat);
        vstd::arithmetic::power2::lemma_pow2_pos(width as nat);
    }
    (window >> shift) & create_mask(width)
}

/// The number at `i` of those in `bytes`, which have `width` bits each.
#[inline(always)]
pub fn read_packed_number(bytes: &[u8], width: u32, i: usize) -> (number: u32)
    requires
        width <= MAX_WIDTH,
        i <= u32::MAX,
        (i + 1) * width <= 8 * bytes.len(),
    ensures
        number == packed_number(bytes@, width as nat, i as int),
{
    proof {
        assert(i * width <= u32::MAX * MAX_WIDTH) by (nonlinear_arith)
            requires
                i <= u32::MAX,
                width <= MAX_WIDTH,
        ;
        assert((i + 1) * width == i * width + width) by (nonlinear_arith);
        lemma_pow2_strictly_increases(width as nat, 33);
        lemma2_to64();
    }
    read_number_at_bit(bytes, width, i * width as usize) as u32
}

/// The same for numbers that can have up to 64 bits.
#[inline(always)]
pub fn read_long_packed_number(bytes: &[u8], width: u32, i: usize) -> (number: u64)
    requires
        width <= 64,
        i <= u32::MAX,
        (i + 1) * width <= 8 * bytes.len(),
    ensures
        number == packed_number(bytes@, width as nat, i as int),
{
    proof {
        assert(i * width <= u32::MAX * 64) by (nonlinear_arith)
            requires
                i <= u32::MAX,
                width <= 64,
        ;
        assert((i + 1) * width == i * width + width) by (nonlinear_arith);
    }
    let first_bit = i * width as usize;
    if width <= MAX_WIDTH_AT_ONCE {
        return read_number_at_bit(bytes, width, first_bit);
    }
    let low = read_number_at_bit(bytes, 32, first_bit);
    let high = read_number_at_bit(bytes, width - 32, first_bit + 32);
    proof {
        number_has_two_parts(bytes@, first_bit as nat, 32, (width - 32) as nat);
        lemma2_to64();
        if width < 64 {
            lemma_pow2_strictly_increases((width - 32) as nat, 32);
        }
    }
    low + high * 0x1_0000_0000
}

/// The number that the bytes from `start` on are, of which there are less than 8.
#[cold]
fn read_last_bytes(bytes: &[u8], start: usize) -> (number: u64)
    requires
        start <= bytes.len() < start + 8,
    ensures
        number == number_of(bytes@.subrange(start as int, bytes.len() as int)),
{
    let mut number = 0;
    let mut next = bytes.len();
    while next > start
        invariant
            start <= next <= bytes.len() < start + 8,
            number == number_of(bytes@.subrange(next as int, bytes.len() as int)),
        decreases next,
    {
        let ghost later = bytes@.subrange(next as int, bytes.len() as int);
        next -= 1;
        let ghost all = bytes@.subrange(next as int, bytes.len() as int);
        proof {
            assert(all.drop_first() =~= later);
            assert(all[0] == bytes[next as int]);
            number_is_bounded(all);
            if all.len() < 8 {
                lemma_pow2_strictly_increases(8 * all.len(), 64);
            }
            lemma2_to64();
        }
        number = number * 256 + bytes[next] as u64;
    }
    number
}

} // verus!
