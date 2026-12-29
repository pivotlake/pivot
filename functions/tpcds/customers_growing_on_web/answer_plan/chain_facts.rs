//! What is known of the items of two chains that run at the same time and send to one.

use sql_semantics::facts::arrivals::each_item_is_in_a_list;
use sql_semantics::facts::row_bags::{
    fewer_items_have_fewer_rows, rows_of_both, rows_of_items, rows_of_lists,
};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Two lists in one list are the first followed by the second.
pub proof fn two_lists_in_one<T>(lists: Seq<Seq<T>>)
    requires
        lists.len() == 2,
    ensures
        lists.flatten_alt() == lists[0] + lists[1],
{
    let first = lists.drop_last();
    assert(first.len() == 1);
    assert(first.drop_last().len() == 0);
    assert(first.drop_last().flatten_alt() =~= Seq::<T>::empty());
    assert(first.flatten_alt() =~= lists[0]);
    assert(lists.flatten_alt() =~= lists[0] + lists[1]);
}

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

/// What holds for each item that two chains sent holds for each item that was sent on.
pub proof fn items_of_two_chains_are_alike<T>(
    sent: Seq<Seq<T>>,
    sent_by_chain: Seq<Seq<Seq<T>>>,
    holds: spec_fn(T) -> bool,
)
    requires
        sent_by_chain.len() == 2,
        sent.flatten_alt().to_multiset().subset_of(
            sent_by_chain.flatten_alt().flatten_alt().to_multiset(),
        ),
        forall|c: int, w: int, i: int|
            0 <= c < 2 && 0 <= w < sent_by_chain[c].len() && 0 <= i < sent_by_chain[c][w].len()
                ==> holds(#[trigger] sent_by_chain[c][w][i]),
    ensures
        forall|i: int| 0 <= i < sent.flatten_alt().len() ==> holds(#[trigger] sent.flatten_alt()[i]),
        forall|w: int, i: int|
            0 <= w < sent.len() && 0 <= i < sent[w].len() ==> holds(#[trigger] sent[w][i]),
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
        assert(holds(sent_by_chain[c][k][j]));
    }
    assert forall|w: int, i: int| 0 <= w < sent.len() && 0 <= i < sent[w].len() implies holds(
        #[trigger] sent[w][i],
    ) by {
        sql_semantics::facts::arrivals::a_list_is_part_of_all(sent, w, i);
        let item = sent[w][i];
        assert(holds(all[all.index_of(item)]));
    }
}

/// The rows of what was sent on are among the rows of what the two chains sent, and they are all
/// of them once both chains have finished.
pub proof fn rows_of_two_chains_of_items<T, V>(
    sent: Seq<Seq<T>>,
    sent_by_chain: Seq<Seq<Seq<T>>>,
    rows_of: spec_fn(T) -> Multiset<V>,
    is_finished: bool,
)
    requires
        sent_by_chain.len() == 2,
        sent.flatten_alt().to_multiset().subset_of(
            sent_by_chain.flatten_alt().flatten_alt().to_multiset(),
        ),
        is_finished ==> sent.flatten_alt().to_multiset()
            == sent_by_chain.flatten_alt().flatten_alt().to_multiset(),
    ensures
        rows_of_items(sent.flatten_alt(), rows_of).subset_of(
            rows_of_items(sent_by_chain[0].flatten_alt(), rows_of).add(
                rows_of_items(sent_by_chain[1].flatten_alt(), rows_of),
            ),
        ),
        is_finished ==> rows_of_items(sent.flatten_alt(), rows_of) == rows_of_items(
            sent_by_chain[0].flatten_alt(),
            rows_of,
        ).add(rows_of_items(sent_by_chain[1].flatten_alt(), rows_of)),
{
    let all = sent.flatten_alt();
    let by_worker = sent_by_chain.flatten_alt();
    let from_chains = by_worker.flatten_alt();
    let of_list = |items: Seq<T>| rows_of_items(items, rows_of);
    two_lists_in_one(sent_by_chain);
    rows_of_lists(by_worker, rows_of);
    rows_of_lists(sent_by_chain[0], rows_of);
    rows_of_lists(sent_by_chain[1], rows_of);
    rows_of_both(sent_by_chain[0], sent_by_chain[1], of_list);
    fewer_items_have_fewer_rows(all, from_chains, rows_of);
    if is_finished {
        fewer_items_have_fewer_rows(from_chains, all, rows_of);
        assert(rows_of_items(all, rows_of) =~= rows_of_items(from_chains, rows_of));
    }
}

} // verus!
