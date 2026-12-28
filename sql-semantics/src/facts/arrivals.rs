//! Facts about the items that operators on several workers send each other.

use crate::facts::row_bags::{
    item_is_only_in_its_list, rows_of_both, rows_of_items, rows_of_lists, same_rows_of_each,
};
use crate::pipeline::batch::Batch;
use crate::pipeline::chain::have_types;
use crate::pipeline::channels::{WorkerIdOutputSpec, arrives_at_any_worker, arrives_at_its_worker};
use crate::pipeline::operator::{Taken, all_rows, continue_history, items_sent, items_taken};
use crate::query::{arrive_in_order, rows_of_workers};
use crate::sql::value::{Row, Rows};
use arrow_array::RecordBatch;
use dispatch::WorkerIdOutput;
use planner::types::Type;
use vstd::multiset::Multiset;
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

/// The rows of a batch, which are in no order.
pub open spec fn rows_in() -> spec_fn(RecordBatch) -> Rows {
    |batch: RecordBatch| batch.rows().to_multiset()
}

/// The rows of a list of batches, as rows of a list of items.
pub proof fn rows_of_batches_are_rows_of_items(batches: Seq<RecordBatch>)
    ensures
        all_rows(batches).to_multiset() == rows_of_items(batches, rows_in()),
    decreases batches.len(),
{
    if batches.len() == 0 {
        assert(all_rows(batches) =~= Seq::empty());
        assert(all_rows(batches).to_multiset() =~= Multiset::empty());
    } else {
        let earlier = batches.drop_last();
        rows_of_batches_are_rows_of_items(earlier);
        let rows = |batches: Seq<RecordBatch>| batches.map_values(|batch: RecordBatch| batch.rows());
        assert(rows(batches).drop_last() =~= rows(earlier));
        assert(all_rows(batches) == all_rows(earlier) + batches.last().rows());
        vstd::seq_lib::lemma_multiset_commutative(all_rows(earlier), batches.last().rows());
    }
}

pub proof fn rows_of_workers_are_rows_of_batches(sent: Seq<Seq<RecordBatch>>)
    ensures
        rows_of_workers(sent) == rows_of_items(sent.flatten_alt(), rows_in()),
{
    rows_of_workers_are_rows_of_items(sent);
    assert forall|w: int| 0 <= w < sent.len() implies all_rows(#[trigger] sent[w]).to_multiset()
        == rows_of_items(sent[w], rows_in()) by {
        rows_of_batches_are_rows_of_items(sent[w]);
    }
    same_rows_of_each(
        sent,
        |batches: Seq<RecordBatch>| all_rows(batches).to_multiset(),
        sent,
        |batches: Seq<RecordBatch>| rows_of_items(batches, rows_in()),
    );
    rows_of_lists(sent, rows_in());
}

/// The rows of two chains, as those of one chain with the workers of both.
pub proof fn rows_of_two_chains(first: Seq<Seq<RecordBatch>>, second: Seq<Seq<RecordBatch>>)
    ensures
        seq![first, second].flatten_alt() == first + second,
        rows_of_workers(first + second) == rows_of_workers(first).add(rows_of_workers(second)),
{
    let rows_of = |batches: Seq<RecordBatch>| all_rows(batches).to_multiset();
    assert(seq![first, second].flatten_alt() =~= first + second) by {
        reveal_with_fuel(Seq::flatten_alt, 3);
        assert(seq![first, second].drop_last() =~= seq![first]);
        assert(seq![first].drop_last() =~= Seq::empty());
    }
    rows_of_workers_are_rows_of_items(first);
    rows_of_workers_are_rows_of_items(second);
    rows_of_workers_are_rows_of_items(first + second);
    rows_of_both(first, second, rows_of);
}

/// Rows that arrive in an order are all rows of the workers.
pub proof fn rows_in_order_are_all_rows(sent: Seq<Seq<RecordBatch>>, output: Seq<Row>)
    requires
        arrive_in_order(sent, output),
    ensures
        rows_of_workers(sent) == output.to_multiset(),
{
    let worker = choose|worker: int|
        0 <= worker < sent.len() && output == all_rows(#[trigger] sent[worker]) && forall|
            other: int,
        |
            0 <= other < sent.len() && other != worker ==> all_rows(#[trigger] sent[other]).len()
                == 0;
    rows_of_one_worker_are_all_rows(sent, worker);
}

proof fn rows_of_one_worker_are_all_rows(sent: Seq<Seq<RecordBatch>>, worker: int)
    requires
        forall|other: int|
            0 <= other < sent.len() && other != worker ==> all_rows(#[trigger] sent[other]).len()
                == 0,
    ensures
        rows_of_workers(sent) == if 0 <= worker < sent.len() {
            all_rows(sent[worker]).to_multiset()
        } else {
            Multiset::empty()
        },
    decreases sent.len(),
{
    if sent.len() > 0 {
        let (earlier, last) = (sent.drop_last(), sent.len() - 1);
        rows_of_one_worker_are_all_rows(earlier, worker);
        assert(sent.last() == sent[last]);
        if worker != last {
            assert(all_rows(sent[last]) =~= Seq::empty());
            assert(all_rows(sent[last]).to_multiset() =~= Multiset::empty());
        }
        assert(rows_of_workers(sent) =~= rows_of_workers(earlier).add(
            all_rows(sent[last]).to_multiset(),
        ));
        if worker == last {
            assert(rows_of_workers(sent) =~= all_rows(sent[last]).to_multiset());
        } else {
            assert(rows_of_workers(sent) =~= rows_of_workers(earlier));
        }
    }
}

/// If there are no rows, then they arrive in every order.
pub proof fn no_rows_arrive_in_order(sent: Seq<Seq<RecordBatch>>)
    requires
        sent.len() > 0,
        rows_of_workers(sent).len() == 0,
    ensures
        arrive_in_order(sent, Seq::empty()),
{
    assert forall|w: int| 0 <= w < sent.len() implies all_rows(#[trigger] sent[w]).len() == 0 by {
        rows_of_a_worker_are_among_all(sent, w);
    }
    assert(all_rows(sent[0]) =~= Seq::empty());
}

proof fn rows_of_a_worker_are_among_all(sent: Seq<Seq<RecordBatch>>, w: int)
    requires
        0 <= w < sent.len(),
    ensures
        all_rows(sent[w]).len() <= rows_of_workers(sent).len(),
    decreases sent.len(),
{
    if w < sent.len() - 1 {
        rows_of_a_worker_are_among_all(sent.drop_last(), w);
    }
}

} // verus!
