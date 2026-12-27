//! Sorts counts: the largest first, and services with the same count by name.

#[cfg(verus_only)]
use super::super::log_counts::count_table::row_of_count;
use super::super::log_counts::service_counts::ServiceCounts;
#[cfg(verus_only)]
use super::super::log_counts::service_counts::{ServiceCount, text_value};
#[cfg(verus_only)]
use crate::sql::expression::{Expression, evaluate};
#[cfg(verus_only)]
use crate::sql::order::{SortKey, comes_before};
#[cfg(verus_only)]
use crate::sql::value::{Row, Value, is_text_before};
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// `ORDER BY count DESC, service`
pub open spec fn largest_count_first() -> Seq<SortKey> {
    seq![
        SortKey {
            expression: Expression::Column(1),
            is_descending: true,
            has_nulls_first: false,
        },
        SortKey {
            expression: Expression::Column(0),
            is_descending: false,
            has_nulls_first: false,
        },
    ]
}

/// The order of the counts, without the definitions of a plan.
spec fn is_before(count: ServiceCount, other: ServiceCount) -> bool {
    ||| count.count > other.count
    ||| count.count == other.count && is_service_before(
        text_value(count.service),
        text_value(other.service),
    )
}

spec fn is_service_before(service: Value, other: Value) -> bool {
    match (service, other) {
        (Value::Text(service), Value::Text(other)) => is_text_before(service, other),
        (Value::Text(_), Value::Null) => true,
        _ => false,
    }
}

proof fn is_before_is_the_order_of_the_plan(count: ServiceCount, other: ServiceCount)
    ensures
        comes_before(
            largest_count_first(),
            row_of_count()(count),
            row_of_count()(other),
        ) == is_before(count, other),
{
    let keys = largest_count_first();
    let (row, other_row) = (row_of_count()(count), row_of_count()(other));
    reveal_with_fuel(comes_before, 3);
    assert(evaluate(keys[0].expression, row) == Value::Integer(count.count as int));
    assert(evaluate(keys[0].expression, other_row) == Value::Integer(other.count as int));
    assert(keys.drop_first()[0] == keys[1]);
    assert(evaluate(keys[1].expression, row) == text_value(count.service));
    assert(evaluate(keys[1].expression, other_row) == text_value(other.service));
    assert(keys.drop_first().drop_first().len() == 0);
    if let (Value::Text(service), Value::Text(other)) = (
        text_value(count.service),
        text_value(other.service),
    ) {
        a_text_is_not_before_itself(service);
    }
}

proof fn a_text_is_not_before_itself(text: Seq<u8>)
    ensures
        !is_text_before(text, text),
    decreases text.len(),
{
    if text.len() > 0 {
        a_text_is_not_before_itself(text.drop_first());
    }
}

/// If `first` is not after `second`, and `second` not after `third`, then `first` is not
/// after `third`.
proof fn texts_have_an_order(first: Seq<u8>, second: Seq<u8>, third: Seq<u8>)
    requires
        !is_text_before(second, first),
        !is_text_before(third, second),
    ensures
        !is_text_before(third, first),
    decreases first.len(),
{
    if first.len() > 0 && second.len() > 0 && third.len() > 0 && first[0] == second[0] && second[0]
        == third[0] {
        texts_have_an_order(first.drop_first(), second.drop_first(), third.drop_first());
    }
}

proof fn counts_have_an_order(first: ServiceCount, second: ServiceCount, third: ServiceCount)
    requires
        !is_before(second, first),
        !is_before(third, second),
    ensures
        !is_before(third, first),
{
    let (one, two, three) = (
        text_value(first.service),
        text_value(second.service),
        text_value(third.service),
    );
    if let (Value::Text(one), Value::Text(two), Value::Text(three)) = (one, two, three) {
        if !is_text_before(two, one) && !is_text_before(three, two) {
            texts_have_an_order(one, two, three);
        }
    }
}

fn compare_texts(text: &[u8], other: &[u8]) -> (is_before: bool)
    ensures
        is_before == is_text_before(text@, other@),
{
    let mut i: usize = 0;
    assert(text@.skip(0) =~= text@);
    assert(other@.skip(0) =~= other@);
    while i < text.len() && i < other.len()
        invariant
            i <= text.len(),
            i <= other.len(),
            is_text_before(text@, other@) == is_text_before(text@.skip(i as int), other@.skip(i as int)),
        decreases text.len() - i,
    {
        if text[i] != other[i] {
            return text[i] < other[i];
        }
        assert(text@.skip(i as int).drop_first() =~= text@.skip(i + 1));
        assert(other@.skip(i as int).drop_first() =~= other@.skip(i + 1));
        i += 1;
    }
    text.len() < other.len()
}

/// Whether the count at `position` comes before the one at `other`.
fn compare_counts(counts: &ServiceCounts, position: usize, other: usize) -> (result: bool)
    requires
        counts.is_consistent(),
        position < counts@.len(),
        other < counts@.len(),
    ensures
        result == is_before(counts@[position as int], counts@[other as int]),
{
    let (count, other_count) = (counts.count(position), counts.count(other));
    if count != other_count {
        return count > other_count;
    }
    match (counts.service(position), counts.service(other)) {
        (Some(service), Some(other)) => compare_texts(service, other),
        (Some(_), None) => true,
        _ => false,
    }
}

/// Whether `positions` are of counts, with none after one that it has to come before.
pub closed spec fn are_sorted(counts: Seq<ServiceCount>, positions: Seq<usize>) -> bool {
    &&& forall|i: int| 0 <= i < positions.len() ==> #[trigger] positions[i] < counts.len()
    &&& forall|i: int, j: int|
        0 <= i < j < positions.len() ==> !is_before(
            counts[#[trigger] positions[j] as int],
            counts[#[trigger] positions[i] as int],
        )
}

/// What [`are_sorted`] means for the rows to return.
pub proof fn sorted_counts_give_sorted_rows(counts: Seq<ServiceCount>, positions: Seq<usize>)
    requires
        are_sorted(counts, positions),
    ensures
        forall|i: int| 0 <= i < positions.len() ==> #[trigger] positions[i] < counts.len(),
        forall|i: int, j: int|
            0 <= i < j < positions.len() ==> !comes_before(
                largest_count_first(),
                row_of_count()(counts[#[trigger] positions[j] as int]),
                row_of_count()(counts[#[trigger] positions[i] as int]),
            ),
{
    assert forall|i: int, j: int| 0 <= i < j < positions.len() implies !comes_before(
        largest_count_first(),
        row_of_count()(counts[#[trigger] positions[j] as int]),
        row_of_count()(counts[#[trigger] positions[i] as int]),
    ) by {
        is_before_is_the_order_of_the_plan(
            counts[positions[j] as int],
            counts[positions[i] as int],
        );
    }
}

pub open spec fn positions_between(from: int, to: int) -> Seq<usize> {
    Seq::new((to - from) as nat, |i: int| (from + i) as usize)
}

/// The positions of the counts from `from` up to `to`, sorted.
pub fn sort_positions(counts: &ServiceCounts, from: usize, to: usize) -> (positions: Vec<usize>)
    requires
        counts.is_consistent(),
        from <= to <= counts@.len(),
    ensures
        are_sorted(counts@, positions@),
        positions@.to_multiset() == positions_between(from as int, to as int).to_multiset(),
    decreases to - from,
{
    if to - from <= 1 {
        let mut positions = Vec::new();
        if from < to {
            positions.push(from);
        }
        assert(positions@ =~= positions_between(from as int, to as int));
        return positions;
    }
    let middle = from + (to - from) / 2;
    let left = sort_positions(counts, from, middle);
    let right = sort_positions(counts, middle, to);
    assert(positions_between(from as int, middle as int) + positions_between(
        middle as int,
        to as int,
    ) =~= positions_between(from as int, to as int));
    proof {
        vstd::seq_lib::lemma_multiset_commutative(
            positions_between(from as int, middle as int),
            positions_between(middle as int, to as int),
        );
    }
    merge(counts, &left, &right)
}

/// Whether no count at `rest[from..]` has to come before the one at `position`.
spec fn none_is_before(
    counts: Seq<ServiceCount>,
    rest: Seq<usize>,
    from: int,
    position: usize,
) -> bool {
    forall|k: int|
        from <= k < rest.len() ==> !is_before(
            counts[#[trigger] rest[k] as int],
            counts[position as int],
        )
}

/// If the next count of `rest` is not before the one at `position`, none after it is.
proof fn the_next_decides(
    counts: Seq<ServiceCount>,
    rest: Seq<usize>,
    from: int,
    position: usize,
)
    requires
        are_sorted(counts, rest),
        0 <= from,
        from < rest.len() ==> !is_before(counts[rest[from] as int], counts[position as int]),
    ensures
        none_is_before(counts, rest, from, position),
{
    assert forall|k: int| from <= k < rest.len() implies !is_before(
        counts[#[trigger] rest[k] as int],
        counts[position as int],
    ) by {
        if k > from {
            counts_have_an_order(
                counts[position as int],
                counts[rest[from] as int],
                counts[rest[k] as int],
            );
        }
    }
}

fn merge(counts: &ServiceCounts, left: &Vec<usize>, right: &Vec<usize>) -> (merged: Vec<usize>)
    requires
        counts.is_consistent(),
        are_sorted(counts@, left@),
        are_sorted(counts@, right@),
    ensures
        are_sorted(counts@, merged@),
        merged@.to_multiset() == left@.to_multiset().add(right@.to_multiset()),
{
    let mut merged: Vec<usize> = Vec::new();
    let (mut i, mut j) = (0usize, 0usize);
    assert(left@.take(0) =~= Seq::empty());
    assert(right@.take(0) =~= Seq::empty());
    assert(merged@.to_multiset() =~= left@.take(0).to_multiset().add(right@.take(0).to_multiset()));
    while i < left.len() || j < right.len()
        invariant
            counts.is_consistent(),
            i <= left.len(),
            j <= right.len(),
            are_sorted(counts@, left@),
            are_sorted(counts@, right@),
            are_sorted(counts@, merged@),
            merged@.to_multiset() == left@.take(i as int).to_multiset().add(
                right@.take(j as int).to_multiset(),
            ),
            forall|m: int|
                0 <= m < merged.len() ==> {
                    &&& none_is_before(counts@, left@, i as int, #[trigger] merged[m])
                    &&& none_is_before(counts@, right@, j as int, merged[m])
                },
        decreases left.len() - i + right.len() - j,
    {
        let is_left_next = j >= right.len() || i < left.len() && !compare_counts(
            counts,
            right[j],
            left[i],
        );
        let ghost earlier = merged@;
        if is_left_next {
            let position = left[i];
            merged.push(position);
            proof {
                the_next_decides(counts@, right@, j as int, position);
                assert(none_is_before(counts@, left@, i + 1, position));
                assert(left@.take(i + 1) =~= left@.take(i as int).push(position));
                assert(merged@.to_multiset() =~= left@.take(i + 1).to_multiset().add(
                    right@.take(j as int).to_multiset(),
                ));
            }
            i += 1;
        } else {
            let position = right[j];
            merged.push(position);
            proof {
                if i < left.len() {
                    a_count_is_not_before_and_after(counts@[position as int], counts@[left[i as int] as int]);
                }
                the_next_decides(counts@, left@, i as int, position);
                assert(none_is_before(counts@, right@, j + 1, position));
                assert(right@.take(j + 1) =~= right@.take(j as int).push(position));
                assert(merged@.to_multiset() =~= left@.take(i as int).to_multiset().add(
                    right@.take(j + 1).to_multiset(),
                ));
            }
            j += 1;
        }
        assert forall|m: int| 0 <= m < merged.len() implies {
            &&& none_is_before(counts@, left@, i as int, #[trigger] merged[m])
            &&& none_is_before(counts@, right@, j as int, merged[m])
        } by {
            if m < earlier.len() {
                assert(merged[m] == earlier[m]);
            }
        }
        assert forall|a: int, b: int| 0 <= a < b < merged.len() implies !is_before(
            counts@[#[trigger] merged[b] as int],
            counts@[#[trigger] merged[a] as int],
        ) by {
            assert(merged[a] == earlier[a]);
            if b < earlier.len() {
                assert(merged[b] == earlier[b]);
            }
        }
    }
    assert(left@.take(left.len() as int) =~= left@);
    assert(right@.take(right.len() as int) =~= right@);
    merged
}

proof fn a_count_is_not_before_and_after(count: ServiceCount, other: ServiceCount)
    requires
        is_before(count, other),
    ensures
        !is_before(other, count),
{
    if let (Value::Text(service), Value::Text(other)) = (
        text_value(count.service),
        text_value(other.service),
    ) {
        if is_text_before(service, other) {
            a_text_is_not_before_and_after(service, other);
        }
    }
}

proof fn a_text_is_not_before_and_after(text: Seq<u8>, other: Seq<u8>)
    requires
        is_text_before(text, other),
    ensures
        !is_text_before(other, text),
    decreases text.len(),
{
    if text.len() > 0 && other.len() > 0 && text[0] == other[0] {
        a_text_is_not_before_and_after(text.drop_first(), other.drop_first());
    }
}

} // verus!
