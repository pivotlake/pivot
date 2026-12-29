//! How many rows of a page have a value, counted from the levels of many rows at once. A row
//! has a value if its level is one, in a column whose values are not nested.
//!
//! A reader of pages uses it to find the value of a row without decoding the rows before it.

use sql_semantics::pipeline::bytes::number_of;
use sql_semantics::scan::decoding::packed_numbers::read_packed_number;
use sql_semantics::scan::page_encoding::{count_values, packed_number, repeat};
use vstd::arithmetic::div_mod::{
    lemma_div_denominator, lemma_fundamental_div_mod, lemma_fundamental_div_mod_converse,
    lemma_hoist_over_denominator, lemma_mod_breakdown, lemma_mod_mod, lemma_mod_multiples_vanish,
    lemma_small_mod,
};
use vstd::arithmetic::power2::{lemma_pow2_adds, lemma_pow2_pos, lemma_pow2_unfold, lemma2_to64, pow2};
use vstd::bits::{
    lemma_u64_low_bits_mask_is_mod, lemma_u64_pow2_no_overflow, lemma_u64_shl_is_mul,
    lemma_u64_shr_is_div, low_bits_mask, nat_count_ones,
};
use vstd::prelude::*;

verus! {

/// How many of `levels` are one.
pub open spec fn count_ones(levels: Seq<nat>) -> nat
    decreases levels.len(),
{
    if levels.len() == 0 {
        0
    } else {
        count_ones(levels.drop_last()) + if levels.last() == 1 {
            1nat
        } else {
            0
        }
    }
}

pub proof fn ones_of_both(first: Seq<nat>, second: Seq<nat>)
    ensures
        count_ones(first + second) == count_ones(first) + count_ones(second),
    decreases second.len(),
{
    if second.len() == 0 {
        assert(first + second =~= first);
    } else {
        ones_of_both(first, second.drop_last());
        assert((first + second).drop_last() =~= first + second.drop_last());
    }
}

/// There are no more ones than levels.
pub proof fn ones_are_at_most_all(levels: Seq<nat>)
    ensures
        count_ones(levels) <= levels.len(),
    decreases levels.len(),
{
    if levels.len() > 0 {
        ones_are_at_most_all(levels.drop_last());
    }
}

/// The ones of a level that is there several times.
pub proof fn ones_of_a_repeated_level(level: nat, count: nat)
    ensures
        count_ones(repeat(level, count)) == if level == 1 {
            count
        } else {
            0
        },
    decreases count,
{
    if count > 0 {
        ones_of_a_repeated_level(level, (count - 1) as nat);
        assert(repeat(level, count).drop_last() =~= repeat(level, (count - 1) as nat));
    }
}

/// The rows up to `to` have the values of those up to `from`, and one for each level in between
/// that is one.
pub proof fn values_are_counted_in_parts(levels: Seq<nat>, from: int, to: int)
    requires
        0 <= from <= to <= levels.len(),
    ensures
        count_values(levels, 1, to as nat) == count_values(levels, 1, from as nat) + count_ones(
            levels.subrange(from, to),
        ),
    decreases to - from,
{
    if from < to {
        values_are_counted_in_parts(levels, from, to - 1);
        assert(levels.subrange(from, to).drop_last() =~= levels.subrange(from, to - 1));
    }
}

/// The lowest `count` bits of a number, the least significant one first.
pub open spec fn low_bits(number: nat, count: nat) -> Seq<nat> {
    Seq::new(count, |j: int| number / pow2(j as nat) % 2)
}

/// As many of the lowest bits are set as `count_ones` says of the number that they are.
pub proof fn ones_of_low_bits(number: nat, count: nat)
    ensures
        count_ones(low_bits(number, count)) == nat_count_ones(number % pow2(count)),
    decreases count,
{
    let bits = low_bits(number, count);
    lemma2_to64();
    if count == 0 {
        assert(number % 1 == 0);
    } else {
        let rest = (count - 1) as nat;
        let others = low_bits(number / 2, rest);
        ones_of_low_bits(number / 2, rest);
        assert(bits.subrange(1, count as int) =~= others) by {
            assert forall|j: int| 0 <= j < rest implies bits[1 + j] == #[trigger] others[j] by {
                lemma_pow2_pos(j as nat);
                lemma_pow2_adds(1, j as nat);
                lemma_div_denominator(number as int, 2, pow2(j as nat) as int);
            }
        }
        let first = seq![bits[0]];
        assert(bits =~= first + bits.subrange(1, count as int));
        ones_of_both(first, bits.subrange(1, count as int));
        assert(first.drop_last() =~= Seq::<nat>::empty());
        assert(first.last() == bits[0]);
        assert(count_ones(first.drop_last()) == 0);
        assert(count_ones(first) == if bits[0] == 1 {
            1nat
        } else {
            0
        });
        assert(pow2(0) == 1);
        assert(bits[0] == number / pow2(0) % 2);
        assert(bits[0] == number % 2);
        // The number that the lowest bits are has the same lowest bit, and the others follow it.
        let low = number % pow2(count);
        lemma_pow2_pos(rest);
        lemma_pow2_unfold(count);
        lemma_mod_mod(number as int, 2, pow2(rest) as int);
        lemma_mod_breakdown(number as int, 2, pow2(rest) as int);
        assert(low % 2 == number % 2);
        let high = (number / 2) % pow2(rest);
        assert(low == 2 * high + number % 2);
        lemma_fundamental_div_mod_converse(low as int, 2, high as int, (number % 2) as int);
        assert(low / 2 == high);
        if low < 2 {
            assert(high == 0);
            assert(nat_count_ones(0) == 0);
        }
    }
}

/// A bit of a number is the same bit of the part of the number that it is in.
proof fn a_bit_is_in_its_part(number: nat, start: nat, bit: nat, width: nat)
    requires
        bit < width,
    ensures
        number / pow2(start + bit) % 2 == (number / pow2(start) % pow2(width)) / pow2(bit) % 2,
{
    let shifted = number / pow2(start);
    let part = shifted % pow2(width);
    let divisor = pow2(bit);
    lemma_pow2_pos(start);
    lemma_pow2_pos(bit);
    lemma_pow2_pos(width);
    lemma_pow2_adds(start, bit);
    lemma_div_denominator(number as int, pow2(start) as int, divisor as int);
    assert(number / pow2(start + bit) == shifted / divisor);
    let quotient = shifted / pow2(width);
    lemma_fundamental_div_mod(shifted as int, pow2(width) as int);
    let rest = (width - bit) as nat;
    lemma_pow2_adds(bit, rest);
    lemma_pow2_unfold(rest);
    let half = pow2((rest - 1) as nat);
    let above = half * quotient;
    assert(shifted == part + (2 * above) * divisor) by (nonlinear_arith)
        requires
            shifted == pow2(width) * quotient + part,
            pow2(width) == divisor * (2 * half),
            above == half * quotient,
    ;
    lemma_hoist_over_denominator(part as int, (2 * above) as int, divisor);
    assert(shifted / divisor == part / divisor + 2 * above);
    lemma_mod_multiples_vanish(above as int, (part / divisor) as int, 2);
}

/// The levels at the places from `from` up to `to` of `bytes` that have one bit for each.
pub open spec fn packed_levels(bytes: Seq<u8>, from: int, to: int) -> Seq<nat> {
    Seq::new((to - from) as nat, |j: int| packed_number(bytes, 1, from + j))
}

/// The levels of a part of a word of 32 are the lowest bits of the word without those before.
proof fn levels_are_bits_of_their_word(bytes: Seq<u8>, word_index: nat, first_bit: nat, count: nat)
    requires
        first_bit + count <= 32,
    ensures
        packed_levels(
            bytes,
            (32 * word_index + first_bit) as int,
            (32 * word_index + first_bit + count) as int,
        ) == low_bits(packed_number(bytes, 32, word_index as int) / pow2(first_bit), count),
{
    let from = 32 * word_index + first_bit;
    let word = packed_number(bytes, 32, word_index as int);
    let levels = packed_levels(bytes, from as int, (from + count) as int);
    let bits = low_bits(word / pow2(first_bit), count);
    lemma2_to64();
    assert forall|j: int| 0 <= j < count implies #[trigger] levels[j] == bits[j] by {
        let bit = (first_bit + j) as nat;
        a_bit_is_in_its_part(number_of(bytes), 32 * word_index, bit, 32);
        assert(((from + j) * 1) as nat == 32 * word_index + bit);
        assert((word_index * 32) as nat == 32 * word_index);
        lemma_pow2_pos(first_bit);
        lemma_pow2_pos(j as nat);
        lemma_pow2_adds(first_bit, j as nat);
        lemma_div_denominator(word as int, pow2(first_bit) as int, pow2(j as nat) as int);
    }
    assert(levels =~= bits);
}

/// Whether the bit at `j` of `bits` is set. The bit at 0 is the least significant one.
pub open spec fn is_bit_set(bits: u32, j: nat) -> bool {
    bits as nat / pow2(j) % 2 == 1
}

/// How many of the lowest `count` bits are set.
pub open spec fn ones_below(bits: u32, count: nat) -> nat {
    count_ones(low_bits(bits as nat, count))
}

/// One more bit is one more that can be set.
pub proof fn ones_with_one_more_bit(bits: u32, j: nat)
    ensures
        ones_below(bits, j + 1) == ones_below(bits, j) + if is_bit_set(bits, j) {
            1nat
        } else {
            0
        },
{
    let more = low_bits(bits as nat, j + 1);
    assert(more.drop_last() =~= low_bits(bits as nat, j));
    assert(more.last() == bits as nat / pow2(j) % 2);
}

/// Whether the bit at `j` is set.
#[inline(always)]
pub fn has_bit(bits: u32, j: usize) -> (is_set: bool)
    requires
        j < 32,
    ensures
        is_set == is_bit_set(bits, j as nat),
{
    let shifted = (bits as u64) >> (j as u64);
    proof {
        lemma_u64_shr_is_div(bits as u64, j as u64);
        assert(shifted & 1 == shifted % 2) by (bit_vector);
    }
    shifted & 1 == 1
}

/// Counts the bits that are set of the lowest `count`.
#[inline(always)]
pub fn count_ones_below(bits: u32, count: usize) -> (ones: usize)
    requires
        count <= 32,
    ensures
        ones == ones_below(bits, count as nat),
        ones <= count,
{
    let wide = bits as u64;
    let wide_count = count as u64;
    proof {
        lemma_u64_pow2_no_overflow(count as nat);
        lemma_u64_shl_is_mul(1, wide_count);
    }
    let part = wide & ((1u64 << wide_count) - 1);
    proof {
        assert((1u64 << wide_count) - 1 == low_bits_mask(count as nat));
        lemma_u64_low_bits_mask_is_mod(wide, count as nat);
        ones_of_low_bits(bits as nat, count as nat);
        ones_are_at_most_all(low_bits(bits as nat, count as nat));
        assert(nat_count_ones(part as nat) <= 32);
    }
    part.count_ones() as usize
}

/// A number whose 32 lowest bits are all set, or none of them, has that bit everywhere.
pub proof fn bits_of_a_repeated_level(is_set: bool, count: nat)
    requires
        count <= 32,
    ensures
        low_bits(
            if is_set {
                u32::MAX as nat
            } else {
                0
            },
            count,
        ) == repeat(
            if is_set {
                1nat
            } else {
                0
            },
            count,
        ),
{
    let number: u32 = if is_set {
        u32::MAX
    } else {
        0
    };
    let level: nat = if is_set {
        1
    } else {
        0
    };
    assert forall|j: int| 0 <= j < count implies #[trigger] low_bits(number as nat, count)[j]
        == level by {
        let shift = j as u64;
        lemma_u64_shr_is_div(number as u64, shift);
        if is_set {
            assert((0xffff_ffffu64 >> shift) % 2 == 1) by (bit_vector)
                requires
                    shift < 32,
            ;
        } else {
            assert((0u64 >> shift) % 2 == 0) by (bit_vector);
        }
    }
    assert(low_bits(number as nat, count) =~= repeat(level, count));
}

/// Reads the levels from the place `next` on, up to the place `to` or the end of their word of
/// 32 levels. Returns the place after them, and their bits: the level at `next` is the least
/// significant one.
#[inline(always)]
pub fn read_packed_levels(bytes: &[u8], next: usize, to: usize) -> (result: (usize, u32))
    requires
        next < to <= u32::MAX,
        to <= 8 * bytes.len(),
    ensures
        next < result.0 <= to,
        result.0 - next <= 32,
        forall|count: nat|
            count <= result.0 - next ==> #[trigger] low_bits(result.1 as nat, count)
                == packed_levels(bytes@, next as int, next + count),
{
    let word_index = next / 32;
    let first_bit = (next % 32) as u64;
    let word_end = (word_index + 1) * 32;
    if (word_index + 1) * 4 <= bytes.len() {
        let end = if to < word_end {
            to
        } else {
            word_end
        };
        let word = read_packed_number(bytes, 32, word_index) as u64;
        let count = (end - next) as u64;
        proof {
            lemma_u64_pow2_no_overflow(count as nat);
            lemma_u64_shl_is_mul(1, count);
        }
        let part = (word >> first_bit) & ((1u64 << count) - 1);
        proof {
            let shifted = word as nat / pow2(first_bit as nat);
            lemma_u64_shr_is_div(word, first_bit);
            assert((1u64 << count) - 1 == low_bits_mask(count as nat));
            lemma_u64_low_bits_mask_is_mod(word >> first_bit, count as nat);
            assert(part == shifted % pow2(count as nat));
            assert(next == 32 * word_index + first_bit);
            lemma2_to64();
            let mask = ((1u64 << count) - 1) as u64;
            assert((word >> first_bit) & mask <= 0xffff_ffffu64) by (bit_vector)
                requires
                    word <= 0xffff_ffffu64,
            ;
            assert forall|some: nat| some <= count implies #[trigger] low_bits(part as nat, some)
                == packed_levels(bytes@, next as int, next + some) by {
                levels_are_bits_of_their_word(
                    bytes@,
                    word_index as nat,
                    first_bit as nat,
                    some,
                );
                assert forall|j: int| 0 <= j < some implies #[trigger] low_bits(
                    part as nat,
                    some,
                )[j] == low_bits(shifted, some)[j] by {
                    a_bit_is_in_its_part(shifted, 0, j as nat, count as nat);
                }
                assert(low_bits(part as nat, some) =~= low_bits(shifted, some));
            }
        }
        (end, part as u32)
    } else {
        let level = read_packed_number(bytes, 1, next);
        proof {
            lemma2_to64();
            assert(level < 2);
            assert(low_bits(level as nat, 0) =~= packed_levels(bytes@, next as int, next + 0));
            assert(low_bits(level as nat, 1)[0] == level as nat / pow2(0) % 2);
            assert(packed_levels(bytes@, next as int, next + 1)[0] == packed_number(
                bytes@,
                1,
                next + 0,
            ));
            assert(low_bits(level as nat, 1) =~= packed_levels(bytes@, next as int, next + 1));
        }
        (next + 1, level)
    }
}

/// Counts the levels that are one, at the places from `from` up to `to`.
#[inline]
pub fn count_packed_ones(bytes: &[u8], from: usize, to: usize) -> (ones: usize)
    requires
        from <= to <= u32::MAX,
        to <= 8 * bytes.len(),
    ensures
        ones == count_ones(packed_levels(bytes@, from as int, to as int)),
        ones <= to - from,
{
    let mut next = from;
    let mut ones: usize = 0;
    assert(packed_levels(bytes@, from as int, from as int) =~= Seq::empty());
    while next < to
        invariant
            from <= next <= to <= u32::MAX,
            to <= 8 * bytes.len(),
            ones == count_ones(packed_levels(bytes@, from as int, next as int)),
            ones <= next - from,
        decreases to - next,
    {
        let ghost counted = packed_levels(bytes@, from as int, next as int);
        let word_index = next / 32;
        let first_bit = (next % 32) as u64;
        let word_end = (word_index + 1) * 32;
        let has_whole_word = (word_index + 1) * 4 <= bytes.len();
        let end = if has_whole_word {
            if to < word_end {
                to
            } else {
                word_end
            }
        } else {
            next + 1
        };
        let found = if has_whole_word {
            let word = read_packed_number(bytes, 32, word_index) as u64;
            let count = (end - next) as u64;
            proof {
                lemma_u64_pow2_no_overflow(count as nat);
                lemma_u64_shl_is_mul(1, count);
            }
            let part = (word >> first_bit) & ((1u64 << count) - 1);
            proof {
                let shifted = word as nat / pow2(first_bit as nat);
                lemma_u64_shr_is_div(word, first_bit);
                assert((1u64 << count) - 1 == low_bits_mask(count as nat));
                lemma_u64_low_bits_mask_is_mod(word >> first_bit, count as nat);
                assert(part == shifted % pow2(count as nat));
                levels_are_bits_of_their_word(
                    bytes@,
                    word_index as nat,
                    first_bit as nat,
                    count as nat,
                );
                ones_of_low_bits(shifted, count as nat);
                ones_are_at_most_all(low_bits(shifted, count as nat));
                assert(next == 32 * word_index + first_bit);
                assert(packed_levels(bytes@, next as int, end as int) == low_bits(
                    shifted,
                    count as nat,
                ));
                assert(nat_count_ones(part as nat) == count_ones(
                    packed_levels(bytes@, next as int, end as int),
                ));
                assert(nat_count_ones(part as nat) <= 32);
            }
            part.count_ones() as usize
        } else {
            let level = read_packed_number(bytes, 1, next);
            proof {
                let one = packed_levels(bytes@, next as int, next + 1);
                assert(one.drop_last() =~= Seq::<nat>::empty());
                assert(one.last() == level);
                assert(count_ones(one.drop_last()) == 0);
            }
            if level == 1 {
                1
            } else {
                0
            }
        };
        proof {
            let more = packed_levels(bytes@, next as int, end as int);
            assert(found == count_ones(more));
            assert(packed_levels(bytes@, from as int, end as int) =~= counted + more);
            ones_of_both(counted, more);
            ones_are_at_most_all(more);
        }
        ones = ones + found;
        next = end;
    }
    ones
}

} // verus!
