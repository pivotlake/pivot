//! Facts about what a union of chains sends: `sent_by_chain[c][w]` is what worker `w` sent at
//! the end of chain `c`, and `sent[w]` what it sent at the end of the union.

use sql_semantics::facts::arrivals::{a_list_is_part_of_all, each_item_is_in_a_list};
use sql_semantics::facts::row_bags::{
    fewer_items_have_fewer_rows, rows_of_items, rows_of_lists, same_rows_of_each,
};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The rows of all items that the workers sent at the end of a chain.
pub open spec fn rows_of_chain<T, V>(rows_of: spec_fn(T) -> Multiset<V>) -> spec_fn(Seq<Seq<T>>)
    -> Multiset<V> {
    |sent: Seq<Seq<T>>| rows_of_items(sent.flatten_alt(), rows_of)
}

/// The same items have the same rows, whatever order they are in.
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

/// A finished union has sent the rows of all its chains.
pub proof fn rows_of_united_chains<T, V>(
    sent: Seq<Seq<T>>,
    sent_by_chain: Seq<Seq<Seq<T>>>,
    rows_of: spec_fn(T) -> Multiset<V>,
)
    requires
        sent.flatten_alt().to_multiset() == sent_by_chain.flatten_alt().flatten_alt().to_multiset(),
    ensures
        rows_of_items(sent.flatten_alt(), rows_of) == rows_of_items(
            sent_by_chain,
            rows_of_chain(rows_of),
        ),
{
    let by_worker = sent_by_chain.flatten_alt();
    same_items_have_the_same_rows(sent.flatten_alt(), by_worker.flatten_alt(), rows_of);
    let of_list = |items: Seq<T>| rows_of_items(items, rows_of);
    rows_of_lists(by_worker, rows_of);
    rows_of_lists(sent_by_chain, of_list);
    assert forall|c: int| 0 <= c < sent_by_chain.len() implies rows_of_items(
        #[trigger] sent_by_chain[c],
        of_list,
    ) == rows_of_chain(rows_of)(sent_by_chain[c]) by {
        rows_of_lists(sent_by_chain[c], rows_of);
    }
    same_rows_of_each(
        sent_by_chain,
        |lists: Seq<Seq<T>>| rows_of_items(lists, of_list),
        sent_by_chain,
        rows_of_chain(rows_of),
    );
}

/// Where one of the chains sent an item that the union sent.
pub proof fn find_item_of_united_chains<T>(
    sent: Seq<Seq<T>>,
    sent_by_chain: Seq<Seq<Seq<T>>>,
    w: int,
    i: int,
) -> (place: (int, int, int))
    requires
        sent.flatten_alt().to_multiset().subset_of(
            sent_by_chain.flatten_alt().flatten_alt().to_multiset(),
        ),
        0 <= w < sent.len(),
        0 <= i < sent[w].len(),
    ensures
        0 <= place.0 < sent_by_chain.len(),
        0 <= place.1 < sent_by_chain[place.0].len(),
        0 <= place.2 < sent_by_chain[place.0][place.1].len(),
        sent_by_chain[place.0][place.1][place.2] == sent[w][i],
{
    let item = sent[w][i];
    a_list_is_part_of_all(sent, w, i);
    assert(sent.flatten_alt().to_multiset().contains(item));
    let by_worker = sent_by_chain.flatten_alt();
    let all = by_worker.flatten_alt();
    assert(all.to_multiset().contains(item));
    each_item_is_in_a_list(by_worker, all.index_of(item));
    let (l, j) = choose|l: int, j: int|
        0 <= l < by_worker.len() && 0 <= j < by_worker[l].len() && #[trigger] by_worker[l][j] == item;
    each_item_is_in_a_list(sent_by_chain, l);
    let (c, k) = choose|c: int, k: int|
        0 <= c < sent_by_chain.len() && 0 <= k < sent_by_chain[c].len()
            && #[trigger] sent_by_chain[c][k] == by_worker[l];
    (c, k, j)
}

/// The rows of two items.
pub proof fn rows_of_two_items<T, V>(items: Seq<T>, rows_of: spec_fn(T) -> Multiset<V>)
    requires
        items.len() == 2,
    ensures
        rows_of_items(items, rows_of) == rows_of(items[0]).add(rows_of(items[1])),
{
    let first = items.drop_last();
    assert(rows_of_items(first.drop_last(), rows_of) == Multiset::<V>::empty());
    assert(rows_of_items(first, rows_of) =~= rows_of(items[0]));
}

/// The rows of three items.
pub proof fn rows_of_three_items<T, V>(items: Seq<T>, rows_of: spec_fn(T) -> Multiset<V>)
    requires
        items.len() == 3,
    ensures
        rows_of_items(items, rows_of) == rows_of(items[0]).add(rows_of(items[1])).add(
            rows_of(items[2]),
        ),
{
    rows_of_two_items(items.drop_last(), rows_of);
}

} // verus!
