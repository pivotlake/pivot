//! Facts about the items that operators on several workers send each other.

use crate::facts::row_bags::{item_is_only_in_its_list, rows_of_items};
use crate::pipeline::batch::Batch;
use crate::pipeline::chain::{
    WorkerIdOutputSpec, arrives_at_any_worker, arrives_at_its_worker, have_types,
};
use crate::pipeline::operator::{Taken, all_rows, continue_history, items_sent, items_taken};
use crate::query::rows_of_workers;
use arrow_array::RecordBatch;
use dispatch::WorkerIdOutput;
use planner::types::Type;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

pub proof fn each_item_is_in_a_list<T>(lists: Seq<Seq<T>>, i: int)
    requires
        0 <= i < lists.flatten_alt().len(),
    ensures
        exists|l: int, j: int|
            0 <= l < lists.len() && 0 <= j < lists[l].len() && #[trigger] lists[l][j]
                == lists.flatten_alt()[i],
    decreases lists.len(),
{
    if lists.len() > 0 {
        let earlier = lists.drop_last();
        let earlier_count = earlier.flatten_alt().len();
        if i < earlier_count {
            each_item_is_in_a_list(earlier, i);
            let (l, j) = choose|l: int, j: int|
                0 <= l < earlier.len() && 0 <= j < earlier[l].len() && #[trigger] earlier[l][j]
                    == earlier.flatten_alt()[i];
            assert(lists[l][j] == lists.flatten_alt()[i]);
        } else {
            assert(lists[lists.len() - 1][i - earlier_count] == lists.flatten_alt()[i]);
        }
    }
}

pub proof fn a_list_is_part_of_all<T>(lists: Seq<Seq<T>>, l: int, j: int)
    requires
        0 <= l < lists.len(),
        0 <= j < lists[l].len(),
    ensures
        lists.flatten_alt().contains(lists[l][j]),
    decreases lists.len(),
{
    let earlier = lists.drop_last();
    let earlier_items = earlier.flatten_alt();
    if l < lists.len() - 1 {
        a_list_is_part_of_all(earlier, l, j);
        let i = earlier_items.index_of(lists[l][j]);
        assert(lists.flatten_alt()[i] == lists[l][j]);
    } else {
        assert(lists.flatten_alt()[earlier_items.len() + j] == lists[l][j]);
    }
}

pub proof fn received_items_are_for_the_worker<T: WorkerIdOutput>(
    sent: Seq<Seq<T>>,
    received: Seq<Seq<T>>,
    w: int,
    is_finished: bool,
)
    requires
        arrives_at_its_worker(sent, received, is_finished),
        0 <= w < received.len(),
    ensures
        forall|i: int| 0 <= i < received[w].len() ==> (#[trigger] received[w][i]).worker() == w,
{
    let sent_to_it = sent.flatten_alt().to_multiset().filter(|item: T| item.worker() == w);
    assert forall|i: int| 0 <= i < received[w].len() implies (
    #[trigger] received[w][i]).worker() == w by {
        assert(received[w].to_multiset().contains(received[w][i]));
        assert(sent_to_it.contains(received[w][i]));
    }
}

/// If every item names one of the workers, then all items arrive.
pub proof fn all_items_arrive<T: WorkerIdOutput>(sent: Seq<Seq<T>>, received: Seq<Seq<T>>)
    requires
        arrives_at_its_worker(sent, received, true),
        forall|i: int|
            0 <= i < sent.flatten_alt().len() ==> 0 <= (#[trigger] sent.flatten_alt()[i]).worker()
                < sent.len(),
    ensures
        received.flatten_alt().to_multiset() == sent.flatten_alt().to_multiset(),
{
    let all = sent.flatten_alt();
    assert forall|item: T| #[trigger]
        received.flatten_alt().to_multiset().count(item) == all.to_multiset().count(item) by {
        let w = item.worker();
        assert forall|other: int|
            0 <= other < received.len() && other != w implies !(
        #[trigger] received[other]).contains(item) by {
            assert(received[other].to_multiset().count(item) == 0);
        }
        item_is_only_in_its_list(received, w, item);
        if 0 <= w < sent.len() {
            assert(received[w].to_multiset().count(item) == all.to_multiset().count(item));
        } else if all.contains(item) {
            assert(all[all.index_of(item)] == item);
        }
    }
    assert(received.flatten_alt().to_multiset() =~= all.to_multiset());
}

/// Sending without taking in more only adds to what was sent.
pub proof fn sending_goes_on<I, O>(history: Seq<Taken<I, O>>, sent: Seq<O>)
    requires
        history.len() > 0,
    ensures
        items_taken(continue_history(history, sent)) == items_taken(history),
        items_sent(continue_history(history, sent)) == items_sent(history) + sent,
{
    let continued = continue_history(history, sent);
    let sent_of = |taken: Taken<I, O>| taken.sent;
    assert(items_taken(continued) =~= items_taken(history));
    assert(continued.map_values(sent_of).drop_last() =~= history.map_values(sent_of).drop_last());
    assert(items_sent(continued) =~= items_sent(history) + sent);
}

/// Taking an item in without sending anything.
pub proof fn taking_in_goes_on<I, O>(history: Seq<Taken<I, O>>, item: I)
    ensures
        items_taken(history.push(Taken { item, sent: Seq::<O>::empty() })) == items_taken(
            history,
        ).push(item),
        items_sent(history.push(Taken { item, sent: Seq::<O>::empty() })) == items_sent(history),
{
    let continued = history.push(Taken { item, sent: Seq::<O>::empty() });
    let sent_of = |taken: Taken<I, O>| taken.sent;
    assert(items_taken(continued) =~= items_taken(history).push(item));
    assert(continued.map_values(sent_of).drop_last() =~= history.map_values(sent_of));
    assert(items_sent(continued) =~= items_sent(history));
}

/// Taking an item in and sending `sent` for it.
pub proof fn taking_in_and_sending_goes_on<I, O>(
    history: Seq<Taken<I, O>>,
    item: I,
    sent: Seq<O>,
)
    ensures
        items_taken(history.push(Taken { item, sent })) == items_taken(history).push(item),
        items_sent(history.push(Taken { item, sent })) == items_sent(history) + sent,
{
    let continued = history.push(Taken { item, sent });
    let sent_of = |taken: Taken<I, O>| taken.sent;
    assert(items_taken(continued) =~= items_taken(history).push(item));
    assert(continued.map_values(sent_of).drop_last() =~= history.map_values(sent_of));
    assert(items_sent(continued) =~= items_sent(history) + sent);
}

pub proof fn rows_of_one(batch: RecordBatch)
    ensures
        all_rows(seq![batch]) == batch.rows(),
{
    let lists = seq![batch].map_values(|batch: RecordBatch| batch.rows());
    assert(lists.drop_last() =~= Seq::empty());
    assert(lists.last() == batch.rows());
    assert(lists.flatten_alt() =~= batch.rows()) by {
        reveal_with_fuel(Seq::flatten_alt, 2);
    }
}

pub proof fn rows_of_two_lists(first: Seq<RecordBatch>, second: Seq<RecordBatch>)
    ensures
        all_rows(first + second) == all_rows(first) + all_rows(second),
    decreases second.len(),
{
    let rows = |batches: Seq<RecordBatch>| batches.map_values(|batch: RecordBatch| batch.rows());
    if second.len() == 0 {
        assert(first + second =~= first);
        assert(all_rows(first) =~= all_rows(first) + all_rows(second));
    } else {
        rows_of_two_lists(first, second.drop_last());
        assert(rows(first + second).drop_last() =~= rows(first + second.drop_last()));
        assert(rows(second).drop_last() =~= rows(second.drop_last()));
        assert(all_rows(first + second) =~= all_rows(first) + all_rows(second));
    }
}

/// The rows all workers sent, as rows of a list of items.
pub proof fn rows_of_workers_are_rows_of_items(sent: Seq<Seq<RecordBatch>>)
    ensures
        rows_of_workers(sent) == rows_of_items(
            sent,
            |batches: Seq<RecordBatch>| all_rows(batches).to_multiset(),
        ),
    decreases sent.len(),
{
    if sent.len() > 0 {
        rows_of_workers_are_rows_of_items(sent.drop_last());
    }
}

/// The columns of what arrives have the types of what was sent.
pub proof fn received_batches_have_types(
    sent: Seq<Seq<RecordBatch>>,
    received: Seq<Seq<RecordBatch>>,
    types: Seq<Type>,
)
    requires
        arrives_at_any_worker(sent, received, false),
        have_types(sent, types),
    ensures
        have_types(received, types),
{
    assert forall|w: int, i: int|
        0 <= w < received.len() && 0 <= i < received[w].len() implies (
    #[trigger] received[w][i]).column_types() == types by {
        let all = sent.flatten_alt();
        a_list_is_part_of_all(received, w, i);
        assert(all.to_multiset().contains(received[w][i]));
        each_item_is_in_a_list(sent, all.index_of(received[w][i]));
    }
}

} // verus!
