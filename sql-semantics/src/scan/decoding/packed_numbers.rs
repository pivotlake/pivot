//! Reads numbers that have as few bits as they need, one after the other.

#[cfg(verus_only)]
use crate::facts::packed_bits::{
    bits_are_shifted_out, number_is_bounded, packed_number_is_in_window,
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

/// The most bits a number can have. Parquet has no page with more.
pub const MAX_WIDTH: u32 = 32;

/// The mask with the `width` lowest bits set.
#[inline(always)]
fn create_mask(width: u32) -> (mask: u64)
    requires
        width <= MAX_WIDTH,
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
    }
    let first_bit = i * width as usize;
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
        packed_number_is_in_window(
            all,
            width as nat,
            i as nat,
            start as nat,
            all.subrange(start as int, end),
        );
        bits_are_shifted_out(window, shift, width as nat);
        lemma_pow2_strictly_increases(width as nat, 33);
        lemma2_to64();
        vstd::arithmetic::power2::lemma_pow2_pos(width as nat);
    }
    ((window >> shift) & create_mask(width)) as u32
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
