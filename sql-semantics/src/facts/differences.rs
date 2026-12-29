//! Facts about pages that have the differences between their numbers, see `delta_encoding`.

use crate::scan::delta_encoding::{
    add_differences, bits_of, delta_header, differences_in_blocks, differences_in_parts,
    number_from_differences, numbers_from_differences, signed_varint, smaller_of, sum_of_first,
};
use crate::scan::page_encoding::{after, unpack};
use vstd::arithmetic::div_mod::{lemma_add_mod_noop, lemma_mul_mod_noop};
use vstd::arithmetic::power2::lemma2_to64_rest;
use vstd::prelude::*;

verus! {

/// The number after the first `count` differences.
pub open spec fn number_after(first_number: int, differences: Seq<int>, count: nat) -> u64 {
    bits_of(first_number + sum_of_first(differences, count))
}

pub proof fn bytes_after_both(bytes: Seq<u8>, first: nat, second: nat)
    ensures
        after(after(bytes, first), second) == after(bytes, first + second),
{
    assert(after(after(bytes, first), second) =~= after(bytes, first + second));
}

/// The sum of the first numbers only depends on these.
pub proof fn sums_are_equal(left: Seq<int>, right: Seq<int>, count: nat)
    requires
        count <= left.len(),
        count <= right.len(),
        forall|i: int| 0 <= i < count ==> left[i] == right[i],
    ensures
        sum_of_first(left, count) == sum_of_first(right, count),
    decreases count,
{
    if count > 0 {
        sums_are_equal(left, right, (count - 1) as nat);
    }
}

pub proof fn bits_of_signed(number: i64)
    ensures
        number as u64 == bits_of(number as int),
{
    lemma2_to64_rest();
    assert(number >= 0 ==> number as u64 == number) by (bit_vector);
    assert(number < 0 ==> number as u64 == number + 0x1_0000_0000_0000_0000) by (bit_vector);
}

pub proof fn small_numbers_are_their_bits(number: u64)
    ensures
        bits_of(number as int) == number,
{
    lemma2_to64_rest();
}

/// Adding the bits of two numbers gives the bits of their sum.
pub proof fn add_to_bits(left: int, right: int)
    ensures
        bits_of(left).wrapping_add(bits_of(right)) == bits_of(left + right),
{
    let modulus = 0x1_0000_0000_0000_0000int;
    lemma2_to64_rest();
    lemma_add_mod_noop(left, right, modulus);
}

/// The bits of `number` times `count`.
pub proof fn bits_of_product(number: i64, count: u64)
    ensures
        (number as u64).wrapping_mul(count) == bits_of(number * count),
{
    let modulus = 0x1_0000_0000_0000_0000int;
    lemma2_to64_rest();
    bits_of_signed(number);
    lemma_mul_mod_noop(number as int, count as int, modulus);
    lemma_mul_mod_noop(number as u64 as int, count as int, modulus);
}

/// If each of `count` differences is `most` at the most, the number after them is not further away
/// from the one before them than that.
pub proof fn number_stays_close(
    first_number: int,
    all: Seq<int>,
    start: nat,
    count: nat,
    near: int,
    most: int,
)
    requires
        start + count <= all.len(),
        0 <= near,
        0 <= most,
        near + count * most <= i64::MAX,
        -near - 1 <= number_after(first_number, all, start) as i64 <= near,
        forall|i: int| 0 <= i < count ==> -most <= #[trigger] all[start + i] <= most,
    ensures
        ({
            let limit = near + count * most;
            -limit - 1 <= number_after(first_number, all, start + count) as i64 <= limit
        }),
    decreases count,
{
    if count > 0 {
        let earlier = (count - 1) as nat;
        assert(count * most == earlier * most + most) by (nonlinear_arith)
            requires
                count == earlier + 1,
        ;
        number_stays_close(first_number, all, start, earlier, near, most);
        let before = number_after(first_number, all, start + earlier);
        let difference = all[(start + earlier) as int];
        let after = (before as i64 + difference) as i64;
        add_to_bits(first_number + sum_of_first(all, start + earlier), difference);
        bits_of_signed(before as i64);
        add_to_bits(before as i64 as int, difference);
        bits_of_signed(after);
        assert((before as i64) as u64 == before) by (bit_vector);
        assert((after as u64) as i64 == after) by (bit_vector);
    } else {
        assert(count * most == 0) by (nonlinear_arith)
            requires
                count == 0,
        ;
    }
}

/// The first `count` differences from the start of a part on, and where these end. `widths` are
/// those of the parts that are left in the block.
pub open spec fn differences_from_part(
    bytes: Seq<u8>,
    widths: Seq<u8>,
    part_len: nat,
    part_count: nat,
    smallest: int,
    count: nat,
) -> Option<(Seq<int>, nat)>
    decreases widths.len(),
{
    if count == 0 {
        Some((Seq::empty(), 0))
    } else if widths.len() == 0 {
        differences_in_blocks(bytes, part_len, part_count, count)
    } else {
        let width = widths[0] as nat;
        let len = part_len * width / 8;
        let here = smaller_of(part_len, count);
        let later = differences_from_part(
            after(bytes, len),
            widths.drop_first(),
            part_len,
            part_count,
            smallest,
            (count - here) as nat,
        );
        match later {
            Some((later, later_len)) if width <= 64 && here * width <= 8 * bytes.len() => {
                let differences = unpack(bytes, width, here).map_values(
                    |number: nat| smallest + number,
                );
                Some((differences + later, len + later_len))
            },
            _ => None,
        }
    }
}

/// These are the ones in the parts, and then the ones in the blocks after them.
proof fn parts_come_before_blocks(
    bytes: Seq<u8>,
    widths: Seq<u8>,
    part_len: nat,
    part_count: nat,
    smallest: int,
    count: nat,
)
    requires
        part_len > 0,
    ensures
        differences_from_part(bytes, widths, part_len, part_count, smallest, count) matches Some(
            (all, len),
        ) ==> {
            let here = smaller_of(widths.len() * part_len, count);
            &&& differences_in_parts(bytes, widths, part_len, smallest, here) matches Some(
                (first, first_len),
            ) && {
                &&& differences_in_blocks(
                    after(bytes, first_len),
                    part_len,
                    part_count,
                    (count - here) as nat,
                ) matches Some((later, later_len)) && {
                    &&& all == first + later
                    &&& len == first_len + later_len
                }
            }
        },
    decreases widths.len(),
{
    let all = differences_from_part(bytes, widths, part_len, part_count, smallest, count);
    assert(after(bytes, 0) =~= bytes);
    if all is None {
    } else if widths.len() == 0 || count == 0 {
        let (all, _) = all->0;
        assert(widths.len() * part_len == 0 || count == 0) by (nonlinear_arith)
            requires
                widths.len() == 0 || count == 0,
        ;
        assert(Seq::<int>::empty() + all =~= all);
    } else {
        let width = widths[0] as nat;
        let len = part_len * width / 8;
        let first_count = smaller_of(part_len, count);
        let rest = widths.drop_first();
        let count_left = (count - first_count) as nat;
        parts_come_before_blocks(
            after(bytes, len),
            rest,
            part_len,
            part_count,
            smallest,
            count_left,
        );
        assert(widths.len() * part_len == rest.len() * part_len + part_len) by (nonlinear_arith)
            requires
                widths.len() == rest.len() + 1,
        ;
        let here = smaller_of(widths.len() * part_len, count);
        let rest_here = smaller_of(rest.len() * part_len, count_left);
        assert(rest_here == here - first_count);
        assert(smaller_of(part_len, here) == first_count);
        let in_rest = differences_in_parts(after(bytes, len), rest, part_len, smallest, rest_here);
        let (later_parts, parts_len) = in_rest->0;
        bytes_after_both(bytes, len, parts_len);
        let blocks = differences_in_blocks(
            after(after(bytes, len), parts_len),
            part_len,
            part_count,
            (count_left - rest_here) as nat,
        );
        let (later, _) = blocks->0;
        let first = unpack(bytes, width, first_count).map_values(|number: nat| smallest + number);
        assert(first + (later_parts + later) =~= (first + later_parts) + later);
    }
}

/// The differences from the start of a block on are those from the start of its first part on.
pub proof fn a_block_starts_with_a_part(
    bytes: Seq<u8>,
    part_len: nat,
    part_count: nat,
    smallest: int,
    smallest_len: nat,
    count: nat,
)
    requires
        count > 0,
        part_len > 0,
        part_count > 0,
        signed_varint(bytes) == Some((smallest, smallest_len)),
        part_count <= after(bytes, smallest_len).len(),
    ensures
        differences_from_part(
            after(bytes, smallest_len + part_count),
            after(bytes, smallest_len).take(part_count as int),
            part_len,
            part_count,
            smallest,
            count,
        ) matches Some((all, len)) ==> differences_in_blocks(bytes, part_len, part_count, count)
            == Some((all, smallest_len + part_count + len)),
{
    let widths = after(bytes, smallest_len).take(part_count as int);
    let parts = after(bytes, smallest_len + part_count);
    bytes_after_both(bytes, smallest_len, part_count);
    parts_come_before_blocks(parts, widths, part_len, part_count, smallest, count);
    assert(part_count * part_len == part_len * part_count) by (nonlinear_arith);
    assert(part_len * part_count > 0) by (nonlinear_arith)
        requires
            part_len > 0,
            part_count > 0,
    ;
}

proof fn fewer_differences_in_parts(
    bytes: Seq<u8>,
    widths: Seq<u8>,
    part_len: nat,
    smallest: int,
    count: nat,
    fewer: nat,
)
    requires
        fewer <= count,
        differences_in_parts(bytes, widths, part_len, smallest, count) is Some,
    ensures
        ({
            let (all, _) = differences_in_parts(bytes, widths, part_len, smallest, count)->0;
            &&& all.len() == smaller_of(widths.len() * part_len, count)
            &&& differences_in_parts(bytes, widths, part_len, smallest, fewer) matches Some(
                (first, _),
            ) && first == all.take(smaller_of(all.len(), fewer) as int)
        }),
    decreases widths.len(),
{
    let (all, _) = differences_in_parts(bytes, widths, part_len, smallest, count)->0;
    if widths.len() == 0 || count == 0 {
        assert(widths.len() * part_len >= 0) by (nonlinear_arith);
        assert(widths.len() == 0 ==> widths.len() * part_len == 0);
        assert(all.take(0) =~= Seq::empty());
    } else {
        let width = widths[0] as nat;
        let len = part_len * width / 8;
        let here = smaller_of(part_len, count);
        let fewer_here = smaller_of(part_len, fewer);
        let rest = widths.drop_first();
        fewer_differences_in_parts(
            after(bytes, len),
            rest,
            part_len,
            smallest,
            (count - here) as nat,
            (fewer - fewer_here) as nat,
        );
        assert(widths.len() * part_len == rest.len() * part_len + part_len) by (nonlinear_arith)
            requires
                widths.len() == rest.len() + 1,
        ;
        assert(fewer_here * width <= here * width) by (nonlinear_arith)
            requires
                fewer_here <= here,
        ;
        let taken = all.take(smaller_of(all.len(), fewer) as int);
        if fewer == 0 {
            assert(taken =~= Seq::empty());
        } else {
            let (first, _) = differences_in_parts(bytes, widths, part_len, smallest, fewer)->0;
            assert(first =~= taken);
        }
    }
}

/// A page has the first differences, no matter how many follow.
proof fn fewer_differences_in_blocks(
    bytes: Seq<u8>,
    part_len: nat,
    part_count: nat,
    count: nat,
    fewer: nat,
)
    requires
        fewer <= count,
        differences_in_blocks(bytes, part_len, part_count, count) is Some,
    ensures
        ({
            let (all, _) = differences_in_blocks(bytes, part_len, part_count, count)->0;
            &&& all.len() == count
            &&& differences_in_blocks(bytes, part_len, part_count, fewer) matches Some((first, _))
                && first == all.take(fewer as int)
        }),
    decreases count,
{
    let (all, _) = differences_in_blocks(bytes, part_len, part_count, count)->0;
    if count == 0 {
        assert(all.take(0) =~= Seq::empty());
    } else {
        let (smallest, smallest_len) = signed_varint(bytes)->0;
        let widths = after(bytes, smallest_len);
        let parts = after(widths, part_count);
        let here = smaller_of(part_len * part_count, count);
        let fewer_here = smaller_of(part_len * part_count, fewer);
        let first_widths = widths.take(part_count as int);
        fewer_differences_in_parts(parts, first_widths, part_len, smallest, here, fewer_here);
        assert(part_count * part_len == part_len * part_count) by (nonlinear_arith);
        let (in_parts, len) = differences_in_parts(
            parts,
            first_widths,
            part_len,
            smallest,
            here,
        )->0;
        fewer_differences_in_blocks(
            after(parts, len),
            part_len,
            part_count,
            (count - here) as nat,
            0,
        );
        assert(first_widths.len() == part_count);
        assert(in_parts.len() == here);
        if fewer == 0 {
            assert(all.take(0) =~= Seq::empty());
        } else if fewer <= here {
            assert(fewer_here == fewer);
            let (first, first_len) = differences_in_parts(
                parts,
                first_widths,
                part_len,
                smallest,
                fewer,
            )->0;
            assert(first + Seq::<int>::empty() =~= all.take(fewer as int));
            let later = differences_in_blocks(after(parts, first_len), part_len, part_count, 0);
            assert(later == Some((Seq::<int>::empty(), 0nat)));
        } else {
            fewer_differences_in_blocks(
                after(parts, len),
                part_len,
                part_count,
                (count - here) as nat,
                (fewer - here) as nat,
            );
            assert(in_parts.take(here as int) =~= in_parts);
            let (first, _) = differences_in_blocks(bytes, part_len, part_count, fewer)->0;
            assert(first =~= all.take(fewer as int));
        }
    }
}

/// `number_from_differences` has the same numbers as `numbers_from_differences`.
pub proof fn a_page_has_each_number(bytes: Seq<u8>, i: nat)
    ensures
        numbers_from_differences(bytes) matches Some((numbers, _)) ==> (i < numbers.len()
            ==> number_from_differences(bytes, i) == Some(numbers[i as int])),
{
    if numbers_from_differences(bytes) is Some {
        let (numbers, _) = numbers_from_differences(bytes)->0;
        if i < numbers.len() {
            a_page_has_the_number(bytes, i);
        }
    }
}

proof fn a_page_has_the_number(bytes: Seq<u8>, i: nat)
    requires
        numbers_from_differences(bytes) matches Some((numbers, _)) && i < numbers.len(),
    ensures
        numbers_from_differences(bytes) matches Some((numbers, _)) && number_from_differences(
            bytes,
            i,
        ) == Some(numbers[i as int]),
{
    let header = delta_header(bytes)->0;
    let blocks = after(bytes, header.len);
    let count = (header.count - 1) as nat;
    let (part_len, part_count) = (header.part_len, header.part_count);
    fewer_differences_in_blocks(blocks, part_len, part_count, count, count);
    let (all, _) = differences_in_blocks(blocks, part_len, part_count, count)->0;
    let (numbers, _) = numbers_from_differences(bytes)->0;
    assert(numbers == add_differences(header.first_number, all));
    fewer_differences_in_blocks(blocks, part_len, part_count, count, i);
    sums_are_equal(all.take(i as int), all, i);
}

} // verus!
