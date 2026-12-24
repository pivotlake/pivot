//! Facts about bags of rows that operator proofs need.

use crate::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The rows at `positions`, in that order.
pub open spec fn rows_at(rows: Seq<Row>, positions: Seq<u32>) -> Seq<Row> {
    positions.map_values(|position: u32| rows[position as int])
}

/// Whether `positions` lists, in ascending order, the positions below `end` of
/// the rows that pass.
pub open spec fn are_passing_positions(
    positions: Seq<u32>,
    rows: Seq<Row>,
    passes: spec_fn(Row) -> bool,
    end: int,
) -> bool {
    &&& is_ascending(positions)
    &&& forall|i: int|
        0 <= i < positions.len() ==> 0 <= #[trigger] positions[i] < end && passes(
            rows[positions[i] as int],
        )
    &&& forall|position: u32|
        position < end && #[trigger] passes(rows[position as int]) ==> positions.contains(position)
}

pub open spec fn is_ascending(positions: Seq<u32>) -> bool {
    forall|i: int, j: int| 0 <= i < j < positions.len() ==> positions[i] < positions[j]
}

/// Going one row further keeps `positions` right, once that row's position is
/// added if it passes.
pub proof fn add_passing_position(
    positions: Seq<u32>,
    rows: Seq<Row>,
    passes: spec_fn(Row) -> bool,
    position: u32,
)
    requires
        position < rows.len(),
        are_passing_positions(positions, rows, passes, position as int),
    ensures
        are_passing_positions(
            if passes(rows[position as int]) { positions.push(position) } else { positions },
            rows,
            passes,
            position + 1,
        ),
{
    let added = positions.push(position);
    assert forall|other: u32|
        other < position + 1 && #[trigger] passes(rows[other as int]) implies (if passes(
        rows[position as int],
    ) { added } else { positions }).contains(other) by {
        if other == position {
            assert(added[positions.len() as int] == position);
        } else {
            let i = choose|i: int| 0 <= i < positions.len() && positions[i] == other;
            assert(added[i] == other);
        }
    }
}

/// The rows at the passing positions are the rows that pass.
pub proof fn passing_positions_select_filter(
    positions: Seq<u32>,
    rows: Seq<Row>,
    passes: spec_fn(Row) -> bool,
)
    requires
        rows.len() <= u32::MAX,
        are_passing_positions(positions, rows, passes, rows.len() as int),
    ensures
        rows_at(rows, positions).to_multiset() == rows.to_multiset().filter(passes),
    decreases rows.len(),
{
    let selected = rows_at(rows, positions);
    if rows.len() == 0 {
        assert(selected.to_multiset() =~= rows.to_multiset().filter(passes));
    } else {
        let last = (rows.len() - 1) as u32;
        let others = rows.drop_last();
        let before = others.to_multiset();
        assert(rows == others.push(rows.last()));
        if passes(rows.last()) {
            assert(passes(rows[last as int]));
            let index = choose|i: int| 0 <= i < positions.len() && positions[i] == last;
            if index != positions.len() - 1 {
                assert(positions[index] < positions[positions.len() - 1]);
                assert(false);
            }
            let earlier = positions.drop_last();
            assert forall|position: u32|
                position < others.len() && #[trigger] passes(
                    others[position as int],
                ) implies earlier.contains(position) by {
                assert(passes(rows[position as int]));
                let i = choose|i: int| 0 <= i < positions.len() && positions[i] == position;
                assert(earlier[i] == position);
            }
            passing_positions_select_filter(earlier, others, passes);
            assert(selected =~= rows_at(others, earlier).push(rows.last()));
            assert(before.insert(rows.last()).filter(passes) =~= before.filter(passes).insert(
                rows.last(),
            ));
        } else {
            assert forall|i: int| 0 <= i < positions.len() implies #[trigger] positions[i]
                < others.len() by {
                assert(passes(rows[positions[i] as int]));
            }
            assert forall|position: u32|
                position < others.len() && #[trigger] passes(
                    others[position as int],
                ) implies positions.contains(position) by {
                assert(passes(rows[position as int]));
            }
            passing_positions_select_filter(positions, others, passes);
            assert(selected =~= rows_at(others, positions));
            assert(before.insert(rows.last()).filter(passes) =~= before.filter(passes));
        }
    }
}

/// The rows whose index is in `missing`, as a bag.
pub open spec fn missing_rows(rows: Seq<Row>, missing: Set<int>) -> Rows
    decreases rows.len(),
{
    if rows.len() == 0 {
        Multiset::empty()
    } else {
        let others = missing_rows(rows.drop_last(), missing);
        if missing.contains(rows.len() - 1) { others.insert(rows.last()) } else { others }
    }
}

pub proof fn missing_all_rows(rows: Seq<Row>, missing: Set<int>)
    requires
        forall|i: int| 0 <= i < rows.len() ==> missing.contains(i),
    ensures
        missing_rows(rows, missing) == rows.to_multiset(),
    decreases rows.len(),
{
    if rows.len() > 0 {
        missing_all_rows(rows.drop_last(), missing);
        assert(rows == rows.drop_last().push(rows.last()));
    } else {
        assert(rows.to_multiset() =~= Multiset::empty());
    }
}

pub proof fn missing_no_rows(rows: Seq<Row>, missing: Set<int>)
    requires
        missing.is_empty(),
    ensures
        missing_rows(rows, missing) == Multiset::<Row>::empty(),
    decreases rows.len(),
{
    if rows.len() > 0 {
        missing_no_rows(rows.drop_last(), missing);
    }
}

/// What is missing before the rows from `start` to `end` arrive is what is
/// missing after, and those rows.
pub proof fn missing_rows_arrive(
    rows: Seq<Row>,
    before: Set<int>,
    after: Set<int>,
    start: int,
    end: int,
)
    requires
        0 <= start <= end <= rows.len(),
        forall|i: int| start <= i < end ==> #[trigger] before.contains(i),
        forall|i: int| after.contains(i) <==> before.contains(i) && !(start <= i < end),
    ensures
        missing_rows(rows, before) == missing_rows(rows, after).add(
            rows.skip(start).take(end - start).to_multiset(),
        ),
    decreases rows.len(),
{
    let arrived = rows.skip(start).take(end - start);
    if start == end {
        assert(before =~= after);
        assert(arrived.to_multiset() =~= Multiset::empty());
        assert(missing_rows(rows, before) =~= missing_rows(rows, after).add(arrived.to_multiset()));
    } else {
        let last = rows.len() - 1;
        let others = rows.drop_last();
        if end == rows.len() {
            assert(arrived == others.skip(start).take(last - start).push(rows.last()));
            let after_last = after.insert(last);
            missing_rows_arrive(others, before, after_last, start, last);
            missing_rows_ignore_later_indexes(others, after, after_last);
        } else {
            assert(arrived == others.skip(start).take(end - start));
            missing_rows_arrive(others, before, after, start, end);
        }
        assert(missing_rows(rows, before) =~= missing_rows(rows, after).add(arrived.to_multiset()));
    }
}

proof fn missing_rows_ignore_later_indexes(rows: Seq<Row>, first: Set<int>, second: Set<int>)
    requires
        forall|i: int| 0 <= i < rows.len() ==> first.contains(i) == second.contains(i),
    ensures
        missing_rows(rows, first) == missing_rows(rows, second),
    decreases rows.len(),
{
    if rows.len() > 0 {
        missing_rows_ignore_later_indexes(rows.drop_last(), first, second);
    }
}

pub proof fn filter_keeps_all(rows: Seq<Row>, passes: spec_fn(Row) -> bool)
    requires
        forall|i: int| 0 <= i < rows.len() ==> passes(#[trigger] rows[i]),
    ensures
        rows.to_multiset().filter(passes) == rows.to_multiset(),
{
    assert forall|row: Row| rows.to_multiset().count(row) > 0 implies passes(row) by {
        assert(rows.contains(row));
    }
    assert(rows.to_multiset().filter(passes) =~= rows.to_multiset());
}

/// All the bags of `bags` in one.
pub open spec fn add_all<K>(bags: Map<K, Rows>) -> Rows
    decreases bags.dom().len(),
{
    if bags.dom().is_empty() {
        Multiset::empty()
    } else {
        let key = bags.dom().choose();
        bags[key].add(add_all(bags.remove(key)))
    }
}

pub proof fn take_one_out<K>(bags: Map<K, Rows>, key: K)
    requires
        bags.contains_key(key),
    ensures
        add_all(bags) == bags[key].add(add_all(bags.remove(key))),
    decreases bags.dom().len(),
{
    let chosen = bags.dom().choose();
    if chosen != key {
        take_one_out(bags.remove(chosen), key);
        take_one_out(bags.remove(key), chosen);
        assert(bags.remove(chosen).remove(key) =~= bags.remove(key).remove(chosen));
        assert(add_all(bags) =~= bags[key].add(add_all(bags.remove(key))));
    }
}

pub open spec fn restrict_bags<K>(
    bags: Map<K, Rows>,
    is_included: spec_fn(K) -> bool,
) -> Map<K, Rows> {
    bags.restrict(bags.dom().filter(is_included))
}

pub proof fn split_in_two<K>(bags: Map<K, Rows>, is_first: spec_fn(K) -> bool)
    ensures
        add_all(bags) == add_all(restrict_bags(bags, is_first)).add(
            add_all(restrict_bags(bags, |key: K| !is_first(key))),
        ),
    decreases bags.dom().len(),
{
    let is_second = |key: K| !is_first(key);
    let first = restrict_bags(bags, is_first);
    let second = restrict_bags(bags, is_second);
    if bags.dom().is_empty() {
        assert(first.dom() =~= Set::empty());
        assert(second.dom() =~= Set::empty());
        assert(add_all(bags) =~= add_all(first).add(add_all(second)));
    } else {
        let key = bags.dom().choose();
        let others = bags.remove(key);
        split_in_two(others, is_first);
        if is_first(key) {
            take_one_out(first, key);
            assert(first.remove(key) =~= restrict_bags(others, is_first));
            assert(second =~= restrict_bags(others, is_second));
        } else {
            take_one_out(second, key);
            assert(second.remove(key) =~= restrict_bags(others, is_second));
            assert(first =~= restrict_bags(others, is_first));
        }
        assert(add_all(bags) =~= add_all(first).add(add_all(second)));
    }
}

pub proof fn put_one_in<K>(bags: Map<K, Rows>, key: K, bag: Rows)
    requires
        !bags.contains_key(key),
    ensures
        add_all(bags.insert(key, bag)) == bag.add(add_all(bags)),
{
    take_one_out(bags.insert(key, bag), key);
    assert(bags.insert(key, bag).remove(key) =~= bags);
}

} // verus!
