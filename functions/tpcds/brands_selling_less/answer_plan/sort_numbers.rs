//! Sorts a short list of numbers in place. Each number is moved past the larger ones before it,
//! which takes few steps for a list of some tens of numbers and many for a long one: the steps
//! grow with the square of the length.

use vstd::prelude::*;
use vstd::seq_lib::{to_multiset_contains, to_multiset_update};

verus! {

/// Whether no number is before a smaller one.
pub open spec fn are_sorted(numbers: Seq<i64>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < numbers.len() ==> numbers[i] <= numbers[j]
}

/// A list with two of its numbers in each other's place has the same numbers as often.
proof fn exchanged_numbers_are_the_same(numbers: Seq<i64>, first: int, second: int)
    requires
        0 <= first < numbers.len(),
        0 <= second < numbers.len(),
    ensures
        numbers.update(first, numbers[second]).update(second, numbers[first]).to_multiset()
            == numbers.to_multiset(),
{
    let half = numbers.update(first, numbers[second]);
    let exchanged = half.update(second, numbers[first]);
    to_multiset_update(numbers, first, numbers[second]);
    to_multiset_update(half, second, numbers[first]);
    to_multiset_contains(numbers, numbers[first]);
    to_multiset_contains(numbers, numbers[second]);
    assert(numbers.contains(numbers[first]));
    assert(numbers.contains(numbers[second]));
    assert(half[second] == numbers[second]);
    assert(exchanged.to_multiset() =~= numbers.to_multiset());
}

/// A list and one with the same numbers as often have the same numbers.
pub proof fn same_numbers_are_contained(numbers: Seq<i64>, others: Seq<i64>, number: i64)
    requires
        numbers.to_multiset() == others.to_multiset(),
    ensures
        numbers.contains(number) == others.contains(number),
{
    to_multiset_contains(numbers, number);
    to_multiset_contains(others, number);
}

/// Sorts the numbers. The list has the same numbers after it, each as often as before.
pub fn sort_numbers(numbers: &mut Vec<i64>)
    ensures
        are_sorted(final(numbers)@),
        final(numbers)@.to_multiset() == old(numbers)@.to_multiset(),
        final(numbers)@.len() == old(numbers)@.len(),
{
    let count = numbers.len();
    let mut end = 1;
    while end < count
        invariant
            numbers@.len() == count,
            1 <= end,
            numbers@.to_multiset() == old(numbers)@.to_multiset(),
            forall|i: int, j: int| 0 <= i <= j < end && j < count ==> numbers@[i] <= numbers@[j],
        decreases count - end,
    {
        // The place at `gap` is free for `number`: the larger numbers before it move up by one.
        let number = numbers[end];
        let mut gap = end;
        proof {
            assert(numbers@.update(gap as int, number) =~= numbers@);
        }
        while gap > 0 && numbers[gap - 1] > number
            invariant
                numbers@.len() == count,
                gap <= end < count,
                numbers@.update(gap as int, number).to_multiset() == old(numbers)@.to_multiset(),
                forall|i: int, j: int|
                    0 <= i <= j <= end && i != gap && j != gap ==> numbers@[i] <= numbers@[j],
                forall|j: int| gap < j <= end ==> numbers@[j] > number,
            decreases gap,
        {
            let ghost before = numbers@;
            let larger = numbers[gap - 1];
            numbers.set(gap, larger);
            proof {
                let whole = before.update(gap as int, number);
                exchanged_numbers_are_the_same(whole, gap as int, gap - 1);
                assert(numbers@.update(gap - 1, number) =~= whole.update(
                    gap as int,
                    whole[gap - 1],
                ).update(gap - 1, whole[gap as int]));
            }
            gap -= 1;
        }
        numbers.set(gap, number);
        end += 1;
    }
}

} // verus!
