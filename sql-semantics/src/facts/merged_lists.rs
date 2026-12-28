//! Facts about items that come from several lists into one, where those of each list stay in order.

use crate::facts::added_operators::the_first_items_are_among_all;
use crate::pipeline::channels::{is_merged_from, items_from};
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Nothing gets lost or comes twice when lists are merged.
pub proof fn merged_items_are_those_of_all_lists<T>(
    merged: Seq<T>,
    lists: Seq<Seq<T>>,
    sources: Seq<int>,
    is_finished: bool,
)
    requires
        is_merged_from(merged, lists, sources, is_finished),
    ensures
        merged.to_multiset().subset_of(lists.flatten_alt().to_multiset()),
        is_finished ==> merged.to_multiset() == lists.flatten_alt().to_multiset(),
{
    let split = split_by_source(merged, sources, lists.len());
    splitting_keeps_all_items(merged, sources, lists.len());
    assert forall|l: int| 0 <= l < lists.len() implies (#[trigger] split[l]).is_prefix_of(
        lists[l],
    ) by {
        assert(items_from(merged, sources, l).is_prefix_of(lists[l]));
    }
    first_items_are_among_all(split, lists);
    if is_finished {
        assert(split =~= lists) by {
            assert forall|l: int| 0 <= l < lists.len() implies split[l] == lists[l] by {
                assert(items_from(merged, sources, l).is_prefix_of(lists[l]));
            }
        }
    }
}

/// The items of `merged` that are from each list.
spec fn split_by_source<T>(merged: Seq<T>, sources: Seq<int>, list_count: nat) -> Seq<Seq<T>> {
    Seq::new(list_count, |l: int| items_from(merged, sources, l))
}

proof fn splitting_keeps_all_items<T>(merged: Seq<T>, sources: Seq<int>, list_count: nat)
    requires
        merged.len() <= sources.len(),
        forall|i: int| 0 <= i < merged.len() ==> 0 <= #[trigger] sources[i] < list_count,
    ensures
        split_by_source(merged, sources, list_count).flatten_alt().to_multiset()
            == merged.to_multiset(),
    decreases merged.len(),
{
    let split = split_by_source(merged, sources, list_count);
    if merged.len() == 0 {
        empty_lists_have_no_items(split);
    } else {
        let earlier = merged.drop_last();
        let earlier_split = split_by_source(earlier, sources, list_count);
        let source = sources[merged.len() - 1];
        splitting_keeps_all_items(earlier, sources, list_count);
        assert(split =~= earlier_split.update(source, earlier_split[source].push(merged.last())));
        one_list_gets_one_more(earlier_split, source, merged.last());
        assert(merged =~= earlier.push(merged.last()));
    }
}

proof fn empty_lists_have_no_items<T>(lists: Seq<Seq<T>>)
    requires
        forall|l: int| 0 <= l < lists.len() ==> (#[trigger] lists[l]).len() == 0,
    ensures
        lists.flatten_alt() == Seq::<T>::empty(),
    decreases lists.len(),
{
    if lists.len() > 0 {
        empty_lists_have_no_items(lists.drop_last());
        assert(lists.flatten_alt() =~= Seq::empty());
    }
}

proof fn one_list_gets_one_more<T>(lists: Seq<Seq<T>>, l: int, item: T)
    requires
        0 <= l < lists.len(),
    ensures
        lists.update(l, lists[l].push(item)).flatten_alt().to_multiset()
            == lists.flatten_alt().to_multiset().insert(item),
    decreases lists.len(),
{
    let next = lists.update(l, lists[l].push(item));
    let (earlier, last) = (lists.drop_last(), lists.last());
    if l == lists.len() - 1 {
        assert(next.drop_last() =~= earlier);
        assert(next.flatten_alt() =~= lists.flatten_alt().push(item));
    } else {
        one_list_gets_one_more(earlier, l, item);
        assert(next.drop_last() =~= earlier.update(l, earlier[l].push(item)));
        vstd::seq_lib::lemma_multiset_commutative(earlier.flatten_alt(), last);
        vstd::seq_lib::lemma_multiset_commutative(next.drop_last().flatten_alt(), last);
        assert(next.flatten_alt().to_multiset() =~= lists.flatten_alt().to_multiset().insert(item));
    }
}

proof fn first_items_are_among_all<T>(firsts: Seq<Seq<T>>, lists: Seq<Seq<T>>)
    requires
        firsts.len() == lists.len(),
        forall|l: int|
            0 <= l < lists.len() ==> (#[trigger] firsts[l]).is_prefix_of(lists[l]),
    ensures
        firsts.flatten_alt().to_multiset().subset_of(lists.flatten_alt().to_multiset()),
    decreases lists.len(),
{
    if lists.len() > 0 {
        let (first, all) = (firsts.drop_last(), lists.drop_last());
        first_items_are_among_all(first, all);
        assert(firsts[lists.len() - 1].is_prefix_of(lists.last()));
        the_first_items_are_among_all(firsts.last(), lists.last());
        vstd::seq_lib::lemma_multiset_commutative(first.flatten_alt(), firsts.last());
        vstd::seq_lib::lemma_multiset_commutative(all.flatten_alt(), lists.last());
    }
}

} // verus!
