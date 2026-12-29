//! Numbers that are the sums of differences, as the 32 bits that a processor adds them up in.

use sql_semantics::scan::delta_encoding::add_differences;
use sql_semantics::scan::delta_encoding::bits_of;
use sql_semantics::scan::delta_encoding::sum_of_first;
use vstd::arithmetic::div_mod::lemma_add_mod_noop;
use vstd::arithmetic::div_mod::lemma_small_mod;
use vstd::arithmetic::power2::lemma2_to64_rest;
use vstd::prelude::*;

verus! {

/// The lowest 32 bits of `number`.
pub open spec fn short_of(number: int) -> u32 {
    (number % 0x1_0000_0000) as u32
}

/// The lowest 32 bits of the number after the first `count` differences.
pub open spec fn short_after(first_number: int, differences: Seq<int>, count: nat) -> u32 {
    short_of(first_number + sum_of_first(differences, count))
}

/// The lowest 32 bits of the first number and of the number after each difference.
pub open spec fn shorts_from(first_number: int, differences: Seq<int>) -> Seq<u32> {
    Seq::new(differences.len() + 1, |j: int| short_after(first_number, differences, j as nat))
}

/// What a processor adds in 32 bits is the lowest 32 bits of the sum.
pub proof fn sum_of_shorts_is_short(left: u32, right: u32)
    ensures
        left.wrapping_add(right) == short_of(left + right),
{
    if left + right > u32::MAX {
        assert((left + right) % 0x1_0000_0000 == left + right - 0x1_0000_0000);
    } else {
        lemma_small_mod((left + right) as nat, 0x1_0000_0000);
    }
}

/// The lowest 32 bits of a sum only depend on the lowest 32 bits of what is added up.
pub proof fn short_of_sum(left: int, right: int)
    ensures
        short_of(short_of(left) + short_of(right)) == short_of(left + right),
        short_of(short_of(left) + right) == short_of(left + right),
        short_of(left + short_of(right)) == short_of(left + right),
{
    lemma_add_mod_noop(left, right, 0x1_0000_0000);
    lemma_add_mod_noop(left % 0x1_0000_0000, right, 0x1_0000_0000);
    lemma_add_mod_noop(left, right % 0x1_0000_0000, 0x1_0000_0000);
    lemma_small_mod((left % 0x1_0000_0000) as nat, 0x1_0000_0000);
    lemma_small_mod((right % 0x1_0000_0000) as nat, 0x1_0000_0000);
}

/// The lowest 32 bits of a number that can be negative are what a processor keeps of it.
pub proof fn signed_is_short(number: i64)
    ensures
        number as u32 == short_of(number as int),
{
    let low = number as u32;
    let high = (number >> 32) as i32;
    assert(number == (high as i64) * 0x1_0000_0000 + (low as i64)) by (bit_vector)
        requires
            low == number as u32,
            high == (number >> 32) as i32,
    ;
    assert((high * 0x1_0000_0000 + low) % 0x1_0000_0000 == low) by {
        vstd::arithmetic::div_mod::lemma_mod_multiples_vanish(high as int, low as int, 0x1_0000_0000);
        lemma_small_mod(low as nat, 0x1_0000_0000);
    }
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

pub proof fn sums_depend_on_first(first: Seq<int>, last: Seq<int>, count: nat)
    requires
        count <= first.len(),
    ensures
        sum_of_first(first + last, count) == sum_of_first(first, count),
{
    sums_are_equal(first + last, first, count);
}

/// The sum of all numbers of a sequence and the first of those that come after it.
pub proof fn sum_of_joined(first: Seq<int>, last: Seq<int>, count: nat)
    requires
        count <= last.len(),
    ensures
        sum_of_first(first + last, first.len() + count) == sum_of_first(first, first.len()) + sum_of_first(last, count),
    decreases count,
{
    if count == 0 {
        sums_depend_on_first(first, last, first.len());
    } else {
        sum_of_joined(first, last, (count - 1) as nat);
        assert((first + last)[first.len() + count - 1] == last[count - 1]);
    }
}

/// The sum with one more number.
pub proof fn sum_has_one_more(numbers: Seq<int>, count: nat)
    ensures
        sum_of_first(numbers, count + 1) == sum_of_first(numbers, count) + numbers[count as int],
{
}

/// Whether each difference is small enough that a number below 2^24 before it and the lowest 32
/// bits of the number after it say what that number is.
pub open spec fn are_small_differences(differences: Seq<int>) -> bool {
    forall|i: int| 0 <= i < differences.len() ==> -0x4000_0000 <= #[trigger] differences[i] < 0x4400_0000
}

/// If the lowest 32 bits of each number are below 2^24, these are the numbers.
pub proof fn small_shorts_are_the_numbers(first_number: int, differences: Seq<int>, count: nat)
    requires
        0 <= first_number < 0x100_0000,
        are_small_differences(differences),
        count <= differences.len(),
        forall|i: int| 0 <= i <= count ==> #[trigger] short_after(first_number, differences, i as nat) < 0x100_0000,
    ensures
        0 <= first_number + sum_of_first(differences, count) < 0x100_0000,
        short_after(first_number, differences, count) == first_number + sum_of_first(differences, count),
        bits_of(first_number + sum_of_first(differences, count)) == first_number + sum_of_first(differences, count),
    decreases count,
{
    lemma2_to64_rest();
    if count == 0 {
        lemma_small_mod(first_number as nat, 0x1_0000_0000);
        lemma_small_mod(first_number as nat, 0x1_0000_0000_0000_0000);
    } else {
        small_shorts_are_the_numbers(first_number, differences, (count - 1) as nat);
        let before = first_number + sum_of_first(differences, (count - 1) as nat);
        let difference = differences[count - 1];
        let number = before + difference;
        assert(number == first_number + sum_of_first(differences, count));
        let last = count as int;
        assert(short_after(first_number, differences, last as nat) < 0x100_0000);
        if number < 0 {
            assert(number % 0x1_0000_0000 == number + 0x1_0000_0000);
            assert(false);
        }
        lemma_small_mod(number as nat, 0x1_0000_0000);
        lemma_small_mod(number as nat, 0x1_0000_0000_0000_0000);
    }
}

/// If the lowest 32 bits of each number of a page are below 2^24, the page has them as numbers.
pub proof fn small_shorts_are_the_page(first_number: int, differences: Seq<int>, shorts: Seq<u32>)
    requires
        0 <= first_number < 0x100_0000,
        are_small_differences(differences),
        shorts.len() > differences.len(),
        forall|i: int|
            0 <= i <= differences.len() ==> (#[trigger] shorts[i]) < 0x100_0000 && shorts[i] == short_after(
                first_number,
                differences,
                i as nat,
            ),
    ensures
        forall|i: int|
            0 <= i <= differences.len() ==> #[trigger] add_differences(first_number, differences)[i] == shorts[i],
{
    assert forall|i: int| 0 <= i <= differences.len() implies #[trigger] add_differences(first_number, differences)[i]
        == shorts[i] by {
        assert forall|j: int| 0 <= j <= i implies #[trigger] short_after(first_number, differences, j as nat)
            < 0x100_0000 by {
            assert(shorts[j] < 0x100_0000);
        }
        small_shorts_are_the_numbers(first_number, differences, i as nat);
    }
}

} // verus!
