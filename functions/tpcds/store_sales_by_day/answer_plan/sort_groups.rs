//! Sorts groups of stores by their name and then by their id, where a group without a name or
//! without an id comes after those that have one.

use super::store_lookup::{GroupKey, are_same_texts, text_value};
use sql_semantics::facts::sorted_rows::{
    bytes_are_not_before_themselves, bytes_have_an_order, different_bytes_are_in_one_order,
};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::order::{SortKey, comes_before};
use sql_semantics::sql::value::{Row, Value, are_bytes_before};
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// `ORDER BY` the first column and then the second, which are the name and the id.
pub open spec fn by_name_and_id() -> Seq<SortKey> {
    seq![
        SortKey {
            expression: Expression::Column(0),
            is_descending: false,
            has_nulls_first: false,
        },
        SortKey {
            expression: Expression::Column(1),
            is_descending: false,
            has_nulls_first: false,
        },
    ]
}

/// Whether a text or NULL comes before another.
spec fn is_text_before(text: Value, other: Value) -> bool {
    match (text, other) {
        (Value::Text(text), Value::Text(other)) => are_bytes_before(text, other),
        (Value::Text(_), Value::Null) => true,
        _ => false,
    }
}

/// The order of the groups, without the definitions of a plan.
pub closed spec fn is_before(key: GroupKey, other: GroupKey) -> bool {
    let (name, other_name) = (text_value(key.name), text_value(other.name));
    ||| is_text_before(name, other_name)
    ||| name == other_name && is_text_before(text_value(key.id), text_value(other.id))
}

/// Of two different texts, one is before the other, and only one. NULL counts as a text here.
proof fn texts_are_in_one_order(text: Option<Vec<u8>>, other: Option<Vec<u8>>)
    ensures
        text_value(text) == text_value(other) ==> !is_text_before(
            text_value(text),
            text_value(other),
        ),
        text_value(text) != text_value(other) ==> is_text_before(text_value(text), text_value(other))
            != is_text_before(text_value(other), text_value(text)),
{
    if let (Some(text), Some(other)) = (text, other) {
        if text@ == other@ {
            bytes_are_not_before_themselves(text@);
        } else {
            different_bytes_are_in_one_order(text@, other@);
        }
    }
}

proof fn texts_have_an_order(
    first: Option<Vec<u8>>,
    second: Option<Vec<u8>>,
    third: Option<Vec<u8>>,
)
    requires
        !is_text_before(text_value(second), text_value(first)),
        !is_text_before(text_value(third), text_value(second)),
    ensures
        !is_text_before(text_value(third), text_value(first)),
{
    if let (Some(first), Some(second), Some(third)) = (first, second, third) {
        bytes_have_an_order(first@, second@, third@);
    }
}

/// The order is the one of an `ORDER BY` the name and the id, for rows that start with them.
pub proof fn is_before_is_the_order_of_the_plan(
    key: GroupKey,
    other: GroupKey,
    row: Row,
    other_row: Row,
)
    requires
        row[0] == text_value(key.name),
        row[1] == text_value(key.id),
        other_row[0] == text_value(other.name),
        other_row[1] == text_value(other.id),
    ensures
        comes_before(by_name_and_id(), row, other_row) == is_before(key, other),
{
    let keys = by_name_and_id();
    reveal_with_fuel(comes_before, 3);
    assert(evaluate(keys[0].expression, row) == row[0]);
    assert(evaluate(keys[0].expression, other_row) == other_row[0]);
    assert(keys.drop_first()[0] == keys[1]);
    assert(evaluate(keys[1].expression, row) == row[1]);
    assert(evaluate(keys[1].expression, other_row) == other_row[1]);
    assert(keys.drop_first().drop_first().len() == 0);
    texts_are_in_one_order(key.name, other.name);
    texts_are_in_one_order(key.id, other.id);
}

proof fn keys_have_an_order(first: GroupKey, second: GroupKey, third: GroupKey)
    requires
        !is_before(second, first),
        !is_before(third, second),
    ensures
        !is_before(third, first),
{
    texts_are_in_one_order(first.name, second.name);
    texts_are_in_one_order(second.name, third.name);
    texts_are_in_one_order(first.name, third.name);
    texts_have_an_order(first.name, second.name, third.name);
    if text_value(first.name) == text_value(second.name) && text_value(second.name) == text_value(
        third.name,
    ) {
        texts_have_an_order(first.id, second.id, third.id);
    }
}

proof fn a_key_is_not_before_and_after(key: GroupKey, other: GroupKey)
    requires
        is_before(key, other),
    ensures
        !is_before(other, key),
{
    texts_are_in_one_order(key.name, other.name);
    texts_are_in_one_order(key.id, other.id);
}

fn compare_bytes(text: &[u8], other: &[u8]) -> (is_before: bool)
    ensures
        is_before == are_bytes_before(text@, other@),
{
    let mut i: usize = 0;
    assert(text@.skip(0) =~= text@);
    assert(other@.skip(0) =~= other@);
    while i < text.len() && i < other.len()
        invariant
            i <= text.len(),
            i <= other.len(),
            are_bytes_before(text@, other@) == are_bytes_before(
                text@.skip(i as int),
                other@.skip(i as int),
            ),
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

fn compare_texts(text: &Option<Vec<u8>>, other: &Option<Vec<u8>>) -> (is_before: bool)
    ensures
        is_before == is_text_before(text_value(*text), text_value(*other)),
{
    match (text, other) {
        (Some(text), Some(other)) => compare_bytes(text.as_slice(), other.as_slice()),
        (Some(_), None) => true,
        _ => false,
    }
}

/// Whether the group at `position` comes before the one at `other`.
fn compare_groups(groups: &Vec<GroupKey>, position: usize, other: usize) -> (result: bool)
    requires
        position < groups.len(),
        other < groups.len(),
    ensures
        result == is_before(groups[position as int], groups[other as int]),
{
    let (key, other_key) = (&groups[position], &groups[other]);
    if compare_texts(&key.name, &other_key.name) {
        return true;
    }
    are_same_texts(&key.name, &other_key.name) && compare_texts(&key.id, &other_key.id)
}

/// Whether `positions` are of groups, with none after one that it has to come before.
pub open spec fn are_sorted(groups: Seq<GroupKey>, positions: Seq<usize>) -> bool {
    &&& forall|i: int| 0 <= i < positions.len() ==> #[trigger] positions[i] < groups.len()
    &&& forall|i: int, j: int|
        0 <= i < j < positions.len() ==> !is_before(
            groups[#[trigger] positions[j] as int],
            groups[#[trigger] positions[i] as int],
        )
}

/// The positions `positions[from..to]` of groups, sorted.
pub fn sort_positions(groups: &Vec<GroupKey>, positions: &Vec<usize>, from: usize, to: usize) -> (sorted:
    Vec<usize>)
    requires
        from <= to <= positions.len(),
        forall|i: int| 0 <= i < positions.len() ==> #[trigger] positions[i] < groups.len(),
    ensures
        are_sorted(groups@, sorted@),
        sorted@.to_multiset() == positions@.subrange(from as int, to as int).to_multiset(),
    decreases to - from,
{
    if to - from <= 1 {
        let mut sorted = Vec::new();
        if from < to {
            sorted.push(positions[from]);
        }
        assert(sorted@ =~= positions@.subrange(from as int, to as int));
        return sorted;
    }
    let middle = from + (to - from) / 2;
    let left = sort_positions(groups, positions, from, middle);
    let right = sort_positions(groups, positions, middle, to);
    proof {
        let (first, second) = (
            positions@.subrange(from as int, middle as int),
            positions@.subrange(middle as int, to as int),
        );
        assert(first + second =~= positions@.subrange(from as int, to as int));
        vstd::seq_lib::lemma_multiset_commutative(first, second);
    }
    merge(groups, &left, &right)
}

/// Whether no group at `rest[from..]` has to come before the one at `position`.
spec fn none_is_before(groups: Seq<GroupKey>, rest: Seq<usize>, from: int, position: usize) -> bool {
    forall|k: int|
        from <= k < rest.len() ==> !is_before(
            groups[#[trigger] rest[k] as int],
            groups[position as int],
        )
}

/// If the next group of `rest` is not before the one at `position`, none after it is.
proof fn the_next_decides(groups: Seq<GroupKey>, rest: Seq<usize>, from: int, position: usize)
    requires
        are_sorted(groups, rest),
        0 <= from,
        from < rest.len() ==> !is_before(groups[rest[from] as int], groups[position as int]),
    ensures
        none_is_before(groups, rest, from, position),
{
    assert forall|k: int| from <= k < rest.len() implies !is_before(
        groups[#[trigger] rest[k] as int],
        groups[position as int],
    ) by {
        if k > from {
            keys_have_an_order(
                groups[position as int],
                groups[rest[from] as int],
                groups[rest[k] as int],
            );
        }
    }
}

fn merge(groups: &Vec<GroupKey>, left: &Vec<usize>, right: &Vec<usize>) -> (merged: Vec<usize>)
    requires
        are_sorted(groups@, left@),
        are_sorted(groups@, right@),
    ensures
        are_sorted(groups@, merged@),
        merged@.to_multiset() == left@.to_multiset().add(right@.to_multiset()),
{
    let mut merged: Vec<usize> = Vec::new();
    let (mut i, mut j) = (0usize, 0usize);
    assert(left@.take(0) =~= Seq::empty());
    assert(right@.take(0) =~= Seq::empty());
    assert(merged@.to_multiset() =~= left@.take(0).to_multiset().add(right@.take(0).to_multiset()));
    while i < left.len() || j < right.len()
        invariant
            i <= left.len(),
            j <= right.len(),
            are_sorted(groups@, left@),
            are_sorted(groups@, right@),
            are_sorted(groups@, merged@),
            merged@.to_multiset() == left@.take(i as int).to_multiset().add(
                right@.take(j as int).to_multiset(),
            ),
            forall|m: int|
                0 <= m < merged.len() ==> {
                    &&& none_is_before(groups@, left@, i as int, #[trigger] merged[m])
                    &&& none_is_before(groups@, right@, j as int, merged[m])
                },
        decreases left.len() - i + right.len() - j,
    {
        let is_left_next = j >= right.len() || i < left.len() && !compare_groups(
            groups,
            right[j],
            left[i],
        );
        let ghost earlier = merged@;
        if is_left_next {
            let position = left[i];
            merged.push(position);
            proof {
                the_next_decides(groups@, right@, j as int, position);
                assert(none_is_before(groups@, left@, i + 1, position));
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
                    a_key_is_not_before_and_after(
                        groups@[position as int],
                        groups@[left[i as int] as int],
                    );
                }
                the_next_decides(groups@, left@, i as int, position);
                assert(none_is_before(groups@, right@, j + 1, position));
                assert(right@.take(j + 1) =~= right@.take(j as int).push(position));
                assert(merged@.to_multiset() =~= left@.take(i as int).to_multiset().add(
                    right@.take(j + 1).to_multiset(),
                ));
            }
            j += 1;
        }
        assert forall|m: int| 0 <= m < merged.len() implies {
            &&& none_is_before(groups@, left@, i as int, #[trigger] merged[m])
            &&& none_is_before(groups@, right@, j as int, merged[m])
        } by {
            if m < earlier.len() {
                assert(merged[m] == earlier[m]);
            }
        }
        assert forall|a: int, b: int| 0 <= a < b < merged.len() implies !is_before(
            groups@[#[trigger] merged[b] as int],
            groups@[#[trigger] merged[a] as int],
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

} // verus!
