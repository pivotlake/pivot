//! Facts about bags of rows that operator proofs need.

use crate::sql::value::{Row, Rows};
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

/// Two positions are at least as far from each other as their places are.
pub proof fn positions_are_apart(positions: Seq<u32>, i: int, j: int)
    requires
        is_ascending(positions),
        0 <= i <= j < positions.len(),
    ensures
        positions[j] - positions[i] >= j - i,
    decreases j - i,
{
    if i < j {
        positions_are_apart(positions, i, j - 1);
        assert(positions[j - 1] < positions[j]);
    }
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

/// The rows of all items together, where `rows_of` says which rows an item has. A row
/// can be any value here, such as one that knows its place.
pub open spec fn rows_of_items<T, V>(items: Seq<T>, rows_of: spec_fn(T) -> Multiset<V>) -> Multiset<V>
    decreases items.len(),
{
    if items.len() == 0 {
        Multiset::empty()
    } else {
        rows_of_items(items.drop_last(), rows_of).add(rows_of(items.last()))
    }
}

pub proof fn rows_of_both<T, V>(first: Seq<T>, second: Seq<T>, rows_of: spec_fn(T) -> Multiset<V>)
    ensures
        rows_of_items(first + second, rows_of) == rows_of_items(first, rows_of).add(
            rows_of_items(second, rows_of),
        ),
    decreases second.len(),
{
    if second.len() == 0 {
        assert(first + second =~= first);
        assert(rows_of_items(first, rows_of).add(Multiset::empty()) =~= rows_of_items(
            first,
            rows_of,
        ));
    } else {
        rows_of_both(first, second.drop_last(), rows_of);
        assert((first + second).drop_last() =~= first + second.drop_last());
        assert(rows_of_items(first + second, rows_of) =~= rows_of_items(first, rows_of).add(
            rows_of_items(second, rows_of),
        ));
    }
}

/// It does not matter whether the items are in one list or in several.
pub proof fn rows_of_lists<T, V>(lists: Seq<Seq<T>>, rows_of: spec_fn(T) -> Multiset<V>)
    ensures
        rows_of_items(lists.flatten_alt(), rows_of) == rows_of_items(
            lists,
            |items: Seq<T>| rows_of_items(items, rows_of),
        ),
    decreases lists.len(),
{
    if lists.len() > 0 {
        rows_of_lists(lists.drop_last(), rows_of);
        rows_of_both(lists.drop_last().flatten_alt(), lists.last(), rows_of);
    }
}

pub proof fn take_item_out<T, V>(items: Seq<T>, i: int, rows_of: spec_fn(T) -> Multiset<V>)
    requires
        0 <= i < items.len(),
    ensures
        items.remove(i).to_multiset() == items.to_multiset().remove(items[i]),
        rows_of_items(items, rows_of) == rows_of_items(items.remove(i), rows_of).add(
            rows_of(items[i]),
        ),
{
    broadcast use vstd::seq_lib::group_to_multiset_ensures;

    let before = items.take(i);
    let after = items.skip(i + 1);
    let one = seq![items[i]];
    items.to_multiset_ensures();
    assert(one.drop_last() =~= Seq::empty());
    assert(rows_of_items(one, rows_of) =~= rows_of(items[i])) by {
        reveal_with_fuel(rows_of_items, 2);
    }
    assert(items =~= before + (one + after));
    assert(items.remove(i) =~= before + after);
    rows_of_both(before, one + after, rows_of);
    rows_of_both(one, after, rows_of);
    rows_of_both(before, after, rows_of);
    assert(rows_of_items(items, rows_of) =~= rows_of_items(items.remove(i), rows_of).add(
        rows_of(items[i]),
    ));
}

/// Of fewer items there are no other rows, whatever order the items are in.
pub proof fn fewer_items_have_fewer_rows<T, V>(
    some: Seq<T>,
    all: Seq<T>,
    rows_of: spec_fn(T) -> Multiset<V>,
)
    requires
        some.to_multiset().subset_of(all.to_multiset()),
    ensures
        rows_of_items(some, rows_of).subset_of(rows_of_items(all, rows_of)),
    decreases some.len(),
{
    broadcast use vstd::seq_lib::group_to_multiset_ensures;

    if some.len() > 0 {
        let item = some.last();
        assert(some.to_multiset().contains(item));
        assert(all.to_multiset().contains(item));
        let i = all.index_of(item);
        take_item_out(some, some.len() - 1, rows_of);
        take_item_out(all, i, rows_of);
        assert(some.remove(some.len() - 1) =~= some.drop_last());
        fewer_items_have_fewer_rows(some.drop_last(), all.remove(i), rows_of);
    }
}

/// Items without rows can be left out.
pub proof fn items_without_rows_do_not_matter<T, V>(
    some: Seq<T>,
    all: Seq<T>,
    is_included: spec_fn(T) -> bool,
    rows_of: spec_fn(T) -> Multiset<V>,
)
    requires
        some.to_multiset() == all.to_multiset().filter(is_included),
        forall|item: T| !is_included(item) ==> #[trigger] rows_of(item) == Multiset::<V>::empty(),
    ensures
        rows_of_items(some, rows_of) == rows_of_items(all, rows_of),
    decreases all.len(),
{
    broadcast use vstd::seq_lib::group_to_multiset_ensures;

    if all.len() == 0 {
        if some.len() > 0 {
            assert(some.to_multiset().contains(some[0]));
        }
    } else {
        let item = all.last();
        let others = all.drop_last();
        take_item_out(all, all.len() - 1, rows_of);
        assert(all.remove(all.len() - 1) =~= others);
        assert(all.to_multiset().contains(item));
        if is_included(item) {
            assert(some.to_multiset().contains(item));
            let i = some.index_of(item);
            take_item_out(some, i, rows_of);
            assert(some.remove(i).to_multiset() =~= others.to_multiset().filter(is_included));
            items_without_rows_do_not_matter(some.remove(i), others, is_included, rows_of);
        } else {
            assert(some.to_multiset() =~= others.to_multiset().filter(is_included));
            items_without_rows_do_not_matter(some, others, is_included, rows_of);
            assert(rows_of_items(all, rows_of) =~= rows_of_items(others, rows_of));
        }
    }
}

/// Items that have the same rows, one by one, have the same rows together.
pub proof fn same_rows_of_each<T, U, V>(
    first: Seq<T>,
    rows_of_first: spec_fn(T) -> Multiset<V>,
    second: Seq<U>,
    rows_of_second: spec_fn(U) -> Multiset<V>,
)
    requires
        first.len() == second.len(),
        forall|i: int|
            0 <= i < first.len() ==> rows_of_first(#[trigger] first[i]) == rows_of_second(
                second[i],
            ),
    ensures
        rows_of_items(first, rows_of_first) == rows_of_items(second, rows_of_second),
    decreases first.len(),
{
    if first.len() > 0 {
        let (others, other) = (first.drop_last(), second.drop_last());
        assert forall|i: int| 0 <= i < others.len() implies rows_of_first(#[trigger] others[i])
            == rows_of_second(other[i]) by {
            assert(others[i] == first[i]);
        }
        same_rows_of_each(others, rows_of_first, other, rows_of_second);
        assert(rows_of_first(first[first.len() - 1]) == rows_of_second(second.last()));
    }
}

/// If no item has rows that its counterpart does not have, then all of them together do not either.
pub proof fn fewer_rows_of_each<T, U, V>(
    first: Seq<T>,
    rows_of_first: spec_fn(T) -> Multiset<V>,
    second: Seq<U>,
    rows_of_second: spec_fn(U) -> Multiset<V>,
)
    requires
        first.len() == second.len(),
        forall|i: int|
            0 <= i < first.len() ==> rows_of_first(#[trigger] first[i]).subset_of(
                rows_of_second(second[i]),
            ),
    ensures
        rows_of_items(first, rows_of_first).subset_of(rows_of_items(second, rows_of_second)),
    decreases first.len(),
{
    if first.len() > 0 {
        let (others, other) = (first.drop_last(), second.drop_last());
        assert forall|i: int| 0 <= i < others.len() implies rows_of_first(
            #[trigger] others[i],
        ).subset_of(rows_of_second(other[i])) by {
            assert(others[i] == first[i]);
        }
        fewer_rows_of_each(others, rows_of_first, other, rows_of_second);
        assert(rows_of_first(first[first.len() - 1]).subset_of(rows_of_second(second.last())));
    }
}

/// If only `lists[l]` can hold `item`, then all lists together hold it as often as that one,
/// or never if there is no such list.
pub proof fn item_is_only_in_its_list<T>(lists: Seq<Seq<T>>, l: int, item: T)
    requires
        forall|other: int|
            0 <= other < lists.len() && other != l ==> !(#[trigger] lists[other]).contains(item),
    ensures
        lists.flatten_alt().to_multiset().count(item) == if 0 <= l < lists.len() {
            lists[l].to_multiset().count(item)
        } else {
            0
        },
    decreases lists.len(),
{
    broadcast use vstd::seq_lib::group_to_multiset_ensures;

    if lists.len() > 0 {
        let earlier = lists.drop_last();
        assert forall|other: int| 0 <= other < earlier.len() && other != l implies !(
        #[trigger] earlier[other]).contains(item) by {
            assert(earlier[other] == lists[other]);
        }
        item_is_only_in_its_list(earlier, l, item);
        vstd::seq_lib::lemma_multiset_commutative(earlier.flatten_alt(), lists.last());
        assert(lists[lists.len() - 1] == lists.last());
        if l != lists.len() - 1 {
            assert(!lists.last().to_multiset().contains(item));
        }
    } else {
        assert(lists.flatten_alt() =~= Seq::empty());
        assert(!lists.flatten_alt().contains(item));
    }
}

pub proof fn filtering_a_list_filters_its_bag<T>(items: Seq<T>, is_included: spec_fn(T) -> bool)
    ensures
        items.filter(is_included).to_multiset() == items.to_multiset().filter(is_included),
    decreases items.len(),
{
    broadcast use vstd::seq_lib::group_to_multiset_ensures;

    reveal(Seq::filter);
    if items.len() == 0 {
        assert(items.filter(is_included).to_multiset() =~= items.to_multiset().filter(
            is_included,
        ));
    } else {
        filtering_a_list_filters_its_bag(items.drop_last(), is_included);
        assert(items =~= items.drop_last().push(items.last()));
        assert(items.filter(is_included).to_multiset() =~= items.to_multiset().filter(
            is_included,
        ));
    }
}

/// If one item gets more rows, all together get as many more.
pub proof fn one_item_gets_more<T, V>(
    before: Seq<T>,
    after: Seq<T>,
    i: int,
    rows_of: spec_fn(T) -> Multiset<V>,
    more: Multiset<V>,
)
    requires
        0 <= i < before.len(),
        after == before.update(i, after[i]),
        rows_of(after[i]) == rows_of(before[i]).add(more),
    ensures
        rows_of_items(after, rows_of) == rows_of_items(before, rows_of).add(more),
{
    take_item_out(before, i, rows_of);
    take_item_out(after, i, rows_of);
    assert(after.remove(i) =~= before.remove(i));
    assert(rows_of_items(after, rows_of) =~= rows_of_items(before, rows_of).add(more));
}

/// Which of `items` has `row`.
pub proof fn find_item_with_row<T, V>(
    items: Seq<T>,
    rows_of: spec_fn(T) -> Multiset<V>,
    row: V,
) -> (i: int)
    requires
        rows_of_items(items, rows_of).count(row) > 0,
    ensures
        0 <= i < items.len(),
        rows_of(items[i]).count(row) > 0,
    decreases items.len(),
{
    if rows_of(items.last()).count(row) > 0 {
        items.len() - 1
    } else {
        find_item_with_row(items.drop_last(), rows_of, row)
    }
}

pub proof fn rows_of_one_item_are_among_all<T, V>(
    items: Seq<T>,
    i: int,
    rows_of: spec_fn(T) -> Multiset<V>,
)
    requires
        0 <= i < items.len(),
    ensures
        rows_of(items[i]).subset_of(rows_of_items(items, rows_of)),
{
    take_item_out(items, i, rows_of);
}

/// It does not matter whether rows are left out of each item or of all items together.
pub proof fn filtering_each_item_filters_all<T, V>(
    items: Seq<T>,
    rows_of: spec_fn(T) -> Multiset<V>,
    is_included: spec_fn(V) -> bool,
)
    ensures
        rows_of_items(items, |item: T| rows_of(item).filter(is_included)) == rows_of_items(
            items,
            rows_of,
        ).filter(is_included),
    decreases items.len(),
{
    let filtered = |item: T| rows_of(item).filter(is_included);
    if items.len() > 0 {
        filtering_each_item_filters_all(items.drop_last(), rows_of, is_included);
    }
    assert(rows_of_items(items, filtered) =~= rows_of_items(items, rows_of).filter(is_included));
}

pub proof fn rows_of_one_item<T, V>(item: T, rows_of: spec_fn(T) -> Multiset<V>)
    ensures
        rows_of_items(seq![item], rows_of) == rows_of(item),
{
    let nothing = rows_of_items(seq![item].drop_last(), rows_of);
    assert(seq![item].drop_last().len() == 0);
    assert(nothing =~= Multiset::empty());
    assert(rows_of_items(seq![item], rows_of) =~= rows_of(item));
}

/// The same items in another order give the same values in another order.
pub proof fn values_of_the_same_items<T, V>(first: Seq<T>, second: Seq<T>, value_of: spec_fn(T) -> V)
    requires
        first.to_multiset() == second.to_multiset(),
    ensures
        first.map_values(value_of).to_multiset() == second.map_values(value_of).to_multiset(),
{
    let single = |item: T| Multiset::singleton(value_of(item));
    values_are_rows_of_items(first, value_of);
    values_are_rows_of_items(second, value_of);
    fewer_items_have_fewer_rows(first, second, single);
    fewer_items_have_fewer_rows(second, first, single);
    assert(rows_of_items(first, single) =~= rows_of_items(second, single));
}

proof fn values_are_rows_of_items<T, V>(items: Seq<T>, value_of: spec_fn(T) -> V)
    ensures
        items.map_values(value_of).to_multiset() == rows_of_items(
            items,
            |item: T| Multiset::singleton(value_of(item)),
        ),
    decreases items.len(),
{
    let single = |item: T| Multiset::singleton(value_of(item));
    if items.len() == 0 {
        assert(items.map_values(value_of).to_multiset() =~= rows_of_items(items, single));
    } else {
        let earlier = items.drop_last();
        values_are_rows_of_items(earlier, value_of);
        assert(items.map_values(value_of) =~= earlier.map_values(value_of).push(
            value_of(items.last()),
        ));
        assert(items.map_values(value_of).to_multiset() =~= rows_of_items(items, single));
    }
}

} // verus!
