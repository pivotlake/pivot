//! What is known of the items of several chains that run at the same time and send to one.

use sql_semantics::facts::arrivals::{a_list_is_part_of_all, each_item_is_in_a_list};
use sql_semantics::facts::row_bags::{
    fewer_items_have_fewer_rows, rows_of_items, rows_of_lists, take_item_out,
};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Each item of a list of lists is in one of them.
pub proof fn find_item_in_lists<T>(lists: Seq<Seq<T>>, i: int) -> (place: (int, int))
    requires
        0 <= i < lists.flatten_alt().len(),
    ensures
        0 <= place.0 < lists.len(),
        0 <= place.1 < lists[place.0].len(),
        lists[place.0][place.1] == lists.flatten_alt()[i],
{
    each_item_is_in_a_list(lists, i);
    choose|l: int, j: int|
        0 <= l < lists.len() && 0 <= j < lists[l].len() && #[trigger] lists[l][j]
            == lists.flatten_alt()[i]
}

/// What holds for every item of all lists holds for every item of each list.
pub proof fn items_of_each_list_are_alike<T>(lists: Seq<Seq<T>>, holds: spec_fn(T) -> bool)
    requires
        forall|i: int|
            0 <= i < lists.flatten_alt().len() ==> holds(#[trigger] lists.flatten_alt()[i]),
    ensures
        forall|l: int, j: int|
            0 <= l < lists.len() && 0 <= j < lists[l].len() ==> holds(#[trigger] lists[l][j]),
{
    let all = lists.flatten_alt();
    assert forall|l: int, j: int| 0 <= l < lists.len() && 0 <= j < lists[l].len() implies holds(
        #[trigger] lists[l][j],
    ) by {
        a_list_is_part_of_all(lists, l, j);
        assert(holds(all[all.index_of(lists[l][j])]));
    }
}

/// What holds for every item of each list holds for every item of all lists.
pub proof fn items_of_all_lists_are_alike<T>(lists: Seq<Seq<T>>, holds: spec_fn(T) -> bool)
    requires
        forall|l: int, j: int|
            0 <= l < lists.len() && 0 <= j < lists[l].len() ==> holds(#[trigger] lists[l][j]),
    ensures
        forall|i: int|
            0 <= i < lists.flatten_alt().len() ==> holds(#[trigger] lists.flatten_alt()[i]),
{
    assert forall|i: int| 0 <= i < lists.flatten_alt().len() implies holds(
        #[trigger] lists.flatten_alt()[i],
    ) by {
        let (l, j) = find_item_in_lists(lists, i);
        assert(holds(lists[l][j]));
    }
}

/// What holds for each item that the chains sent holds for each item that was sent on.
pub proof fn items_of_chains_are_alike<T>(
    sent: Seq<Seq<T>>,
    sent_by_chain: Seq<Seq<Seq<T>>>,
    holds: spec_fn(T) -> bool,
)
    requires
        sent.flatten_alt().to_multiset().subset_of(
            sent_by_chain.flatten_alt().flatten_alt().to_multiset(),
        ),
        forall|c: int, i: int|
            0 <= c < sent_by_chain.len() && 0 <= i < sent_by_chain[c].flatten_alt().len() ==> holds(
                #[trigger] sent_by_chain[c].flatten_alt()[i],
            ),
    ensures
        forall|i: int| 0 <= i < sent.flatten_alt().len() ==> holds(#[trigger] sent.flatten_alt()[i]),
{
    let all = sent.flatten_alt();
    let by_worker = sent_by_chain.flatten_alt();
    let from_chains = by_worker.flatten_alt();
    assert forall|i: int| 0 <= i < all.len() implies holds(#[trigger] all[i]) by {
        let item = all[i];
        assert(all.to_multiset().contains(item));
        assert(from_chains.to_multiset().contains(item));
        let (l, j) = find_item_in_lists(by_worker, from_chains.index_of(item));
        let (c, k) = find_item_in_lists(sent_by_chain, l);
        a_list_is_part_of_all(sent_by_chain[c], k, j);
        let of_chain = sent_by_chain[c].flatten_alt();
        assert(holds(of_chain[of_chain.index_of(item)]));
    }
}

/// The rows of everything that one chain sent.
pub open spec fn rows_of_chain<T, V>(rows_of: spec_fn(T) -> Multiset<V>) -> spec_fn(Seq<Seq<T>>) -> Multiset<
    V,
> {
    |sent: Seq<Seq<T>>| rows_of_items(sent.flatten_alt(), rows_of)
}

/// The rows of what was sent on are among the rows of what the chains sent, and they are all of
/// them once the chains have finished.
pub proof fn rows_of_chains_of_items<T, V>(
    sent: Seq<Seq<T>>,
    sent_by_chain: Seq<Seq<Seq<T>>>,
    rows_of: spec_fn(T) -> Multiset<V>,
    is_finished: bool,
)
    requires
        sent.flatten_alt().to_multiset().subset_of(
            sent_by_chain.flatten_alt().flatten_alt().to_multiset(),
        ),
        is_finished ==> sent.flatten_alt().to_multiset()
            == sent_by_chain.flatten_alt().flatten_alt().to_multiset(),
    ensures
        rows_of_items(sent.flatten_alt(), rows_of).subset_of(
            rows_of_items(sent_by_chain, rows_of_chain(rows_of)),
        ),
        is_finished ==> rows_of_items(sent.flatten_alt(), rows_of) == rows_of_items(
            sent_by_chain,
            rows_of_chain(rows_of),
        ),
{
    let all = sent.flatten_alt();
    let by_worker = sent_by_chain.flatten_alt();
    let from_chains = by_worker.flatten_alt();
    let of_list = |items: Seq<T>| rows_of_items(items, rows_of);
    let of_lists = |lists: Seq<Seq<T>>| rows_of_items(lists, of_list);
    rows_of_lists(by_worker, rows_of);
    rows_of_lists(sent_by_chain, of_list);
    assert forall|c: int| 0 <= c < sent_by_chain.len() implies of_lists(#[trigger] sent_by_chain[c])
        == rows_of_chain(rows_of)(sent_by_chain[c]) by {
        rows_of_lists(sent_by_chain[c], rows_of);
    }
    sql_semantics::facts::row_bags::same_rows_of_each(
        sent_by_chain,
        of_lists,
        sent_by_chain,
        rows_of_chain(rows_of),
    );
    fewer_items_have_fewer_rows(all, from_chains, rows_of);
    if is_finished {
        fewer_items_have_fewer_rows(from_chains, all, rows_of);
        assert(rows_of_items(all, rows_of) =~= rows_of_items(from_chains, rows_of));
    }
}

/// Items that each have no rows have none together.
pub proof fn items_without_rows_have_none<T, V>(items: Seq<T>, rows_of: spec_fn(T) -> Multiset<V>)
    requires
        forall|i: int| 0 <= i < items.len() ==> rows_of(#[trigger] items[i]) == Multiset::<V>::empty(),
    ensures
        rows_of_items(items, rows_of) == Multiset::<V>::empty(),
    decreases items.len(),
{
    if items.len() > 0 {
        let earlier = items.drop_last();
        assert forall|i: int| 0 <= i < earlier.len() implies rows_of(#[trigger] earlier[i])
            == Multiset::<V>::empty() by {
            assert(earlier[i] == items[i]);
        }
        items_without_rows_have_none(earlier, rows_of);
        assert(items.last() == items[items.len() - 1]);
        assert(rows_of_items(items, rows_of) =~= Multiset::<V>::empty());
    }
}

/// If only one item has rows, then these are all rows.
pub proof fn only_one_item_has_rows<T, V>(items: Seq<T>, rows_of: spec_fn(T) -> Multiset<V>, k: int)
    requires
        0 <= k < items.len(),
        forall|i: int|
            0 <= i < items.len() && i != k ==> rows_of(#[trigger] items[i]) == Multiset::<V>::empty(),
    ensures
        rows_of_items(items, rows_of) == rows_of(items[k]),
{
    let others = items.remove(k);
    take_item_out(items, k, rows_of);
    assert forall|i: int| 0 <= i < others.len() implies rows_of(#[trigger] others[i])
        == Multiset::<V>::empty() by {
        if i < k {
            assert(others[i] == items[i]);
        } else {
            assert(others[i] == items[i + 1]);
        }
    }
    items_without_rows_have_none(others, rows_of);
    assert(rows_of_items(items, rows_of) =~= rows_of(items[k]));
}

/// Lists with the same items have the same rows.
pub proof fn same_items_have_the_same_rows<T, V>(
    first: Seq<T>,
    second: Seq<T>,
    rows_of: spec_fn(T) -> Multiset<V>,
)
    requires
        first.to_multiset() == second.to_multiset(),
    ensures
        rows_of_items(first, rows_of) == rows_of_items(second, rows_of),
{
    fewer_items_have_fewer_rows(first, second, rows_of);
    fewer_items_have_fewer_rows(second, first, rows_of);
    assert(rows_of_items(first, rows_of) =~= rows_of_items(second, rows_of));
}

} // verus!
