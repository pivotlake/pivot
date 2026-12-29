//! What is known of the items of several chains that run at the same time and send to one.

use super::chain_facts::{find_item_in_lists, two_lists_in_one};
use sql_semantics::facts::row_bags::{
    fewer_items_have_fewer_rows, rows_of_both, rows_of_items, rows_of_lists,
};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Three lists in one list are the first followed by the second and the third.
pub proof fn three_lists_in_one<T>(lists: Seq<Seq<T>>)
    requires
        lists.len() == 3,
    ensures
        lists.flatten_alt() == lists[0] + lists[1] + lists[2],
{
    let first = lists.drop_last();
    two_lists_in_one(first);
    assert(lists.flatten_alt() =~= first.flatten_alt() + lists[2]);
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
        forall|c: int, w: int, i: int|
            0 <= c < sent_by_chain.len() && 0 <= w < sent_by_chain[c].len() && 0 <= i
                < sent_by_chain[c][w].len() ==> holds(#[trigger] sent_by_chain[c][w][i]),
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

/// The rows of what was sent on are among the rows of what the three chains sent, and they are
/// all of them once the chains have finished.
pub proof fn rows_of_three_chains_of_items<T, V>(
    sent: Seq<Seq<T>>,
    sent_by_chain: Seq<Seq<Seq<T>>>,
    rows_of: spec_fn(T) -> Multiset<V>,
    is_finished: bool,
)
    requires
        sent_by_chain.len() == 3,
        sent.flatten_alt().to_multiset().subset_of(
            sent_by_chain.flatten_alt().flatten_alt().to_multiset(),
        ),
        is_finished ==> sent.flatten_alt().to_multiset()
            == sent_by_chain.flatten_alt().flatten_alt().to_multiset(),
    ensures
        rows_of_items(sent.flatten_alt(), rows_of).subset_of(
            rows_of_items(sent_by_chain[0].flatten_alt(), rows_of).add(
                rows_of_items(sent_by_chain[1].flatten_alt(), rows_of),
            ).add(rows_of_items(sent_by_chain[2].flatten_alt(), rows_of)),
        ),
        is_finished ==> rows_of_items(sent.flatten_alt(), rows_of) == rows_of_items(
            sent_by_chain[0].flatten_alt(),
            rows_of,
        ).add(rows_of_items(sent_by_chain[1].flatten_alt(), rows_of)).add(
            rows_of_items(sent_by_chain[2].flatten_alt(), rows_of),
        ),
{
    let all = sent.flatten_alt();
    let by_worker = sent_by_chain.flatten_alt();
    let from_chains = by_worker.flatten_alt();
    let of_list = |items: Seq<T>| rows_of_items(items, rows_of);
    three_lists_in_one(sent_by_chain);
    rows_of_lists(by_worker, rows_of);
    rows_of_lists(sent_by_chain[0], rows_of);
    rows_of_lists(sent_by_chain[1], rows_of);
    rows_of_lists(sent_by_chain[2], rows_of);
    rows_of_both(sent_by_chain[0], sent_by_chain[1], of_list);
    rows_of_both(sent_by_chain[0] + sent_by_chain[1], sent_by_chain[2], of_list);
    fewer_items_have_fewer_rows(all, from_chains, rows_of);
    if is_finished {
        fewer_items_have_fewer_rows(from_chains, all, rows_of);
        assert(rows_of_items(all, rows_of) =~= rows_of_items(from_chains, rows_of));
    }
}

} // verus!
