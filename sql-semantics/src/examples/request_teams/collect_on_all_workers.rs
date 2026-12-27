//! The chain that collects all services into a table on each worker.

use super::collect_services::{CollectServices, ServiceTable};
#[cfg(verus_only)]
use super::collect_services::{CollectServicesDefinition, are_tables_of, rows_in_table};
#[cfg(verus_only)]
use super::keyed_rows::rows_in_item;
use super::keyed_rows::{RowsForWorker, Service};
#[cfg(verus_only)]
use crate::facts::arrivals::{
    a_list_is_part_of_all, all_items_arrive, each_item_is_in_a_list,
    received_items_are_for_the_worker,
};
#[cfg(verus_only)]
use crate::facts::row_bags::same_rows_of_each;
#[cfg(verus_only)]
use crate::facts::row_bags::{fewer_items_have_fewer_rows, rows_of_items, rows_of_lists};
use crate::pipeline::chain::{Chain, VerifiedOperatorFactory};
#[cfg(verus_only)]
use crate::pipeline::chain::{
    ReturnsToWorker, arrives_at_its_worker, operator_can_send, operators_can_send,
};
#[cfg(verus_only)]
use crate::pipeline::chain_after::can_be_all_sent;
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::pipeline::verified_operator::{OperatorDefinition, Taken, VerifiedOperator};
use crate::sql::value::Rows;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// What the collecting operator of each worker does.
spec fn collecting(worker_count: nat) -> Seq<CollectServicesDefinition> {
    Seq::new(
        worker_count,
        |w: int| CollectServicesDefinition { worker: w, worker_count: worker_count as int },
    )
}

/// Creates the operator that collects services, on the worker that runs it.
fn collect_on_worker(worker: usize, worker_count: Ghost<int>) -> (factory: VerifiedOperatorFactory<
    CollectServices,
>)
    ensures
        factory.creates(
            CollectServicesDefinition { worker: worker as int, worker_count: worker_count@ },
        ),
{
    let create = move |allocator: SlabAllocator| -> (operator: CollectServices)
        ensures
            operator.invariant(),
            operator.definition() == (CollectServicesDefinition {
                worker: worker as int,
                worker_count: worker_count@,
            }),
            operator.history() == Seq::<Taken<RowsForWorker<Service>, ServiceTable>>::empty(),
        { CollectServices::create(allocator, worker, worker_count) };
    VerifiedOperatorFactory::create_on_worker(create)
}

/// The workers take in only what they accept.
proof fn received_services_are_accepted(
    items: Seq<Seq<RowsForWorker<Service>>>,
    received: Seq<Seq<RowsForWorker<Service>>>,
    w: int,
    i: int,
    is_finished: bool,
)
    requires
        forall|j: int|
            0 <= j < items.flatten_alt().len() ==> (#[trigger] items.flatten_alt()[j]).is_right(
                items.len() as int,
            ),
        arrives_at_its_worker(items, received, is_finished),
        0 <= w < received.len(),
        0 <= i < received[w].len(),
    ensures
        received[w][i].is_right(items.len() as int),
        received[w][i].worker == w,
{
    let all = items.flatten_alt();
    let item = received[w][i];
    received_items_are_for_the_worker(items, received, w, is_finished);
    assert(item.worker() == w);
    assert(received[w].to_multiset().contains(item));
    assert(all.to_multiset().contains(item));
    assert(all[all.index_of(item)] == item);
}

/// Once all workers are done, their tables have all services.
proof fn tables_have_all_services(
    items: Seq<Seq<RowsForWorker<Service>>>,
    received: Seq<Seq<RowsForWorker<Service>>>,
    sent: Seq<Seq<ServiceTable>>,
    tables: Seq<ServiceTable>,
)
    requires
        forall|j: int|
            0 <= j < items.flatten_alt().len() ==> (#[trigger] items.flatten_alt()[j]).is_right(
                items.len() as int,
            ),
        arrives_at_its_worker(items, received, true),
        operators_can_send(collecting(items.len()), received, sent, true),
        tables.to_multiset() == sent.flatten_alt().to_multiset(),
    ensures
        are_tables_of(tables, rows_of_items(items.flatten_alt(), rows_in_item()), items.len() as int),
{
    let worker_count = items.len() as int;
    let definitions = collecting(items.len());
    let all_sent = sent.flatten_alt();
    assert forall|w: int| 0 <= w < sent.len() implies are_tables_of(
        #[trigger] sent[w],
        rows_of_items(received[w], rows_in_item()),
        worker_count,
    ) by {
        assert(operator_can_send(definitions[w], received[w], sent[w], true));
    }
    assert forall|i: int| 0 <= i < tables.len() implies (#[trigger] tables[i]).is_right(
        worker_count,
    ) by {
        assert(tables.to_multiset().contains(tables[i]));
        assert(all_sent.to_multiset().contains(tables[i]));
        let j = all_sent.index_of(tables[i]);
        assert(all_sent[j] == tables[i]);
        each_item_is_in_a_list(sent, j);
    }
    same_rows_of_each(
        sent,
        |list: Seq<ServiceTable>| rows_of_items(list, rows_in_table()),
        received,
        |list: Seq<RowsForWorker<Service>>| rows_of_items(list, rows_in_item()),
    );
    rows_of_lists(sent, rows_in_table());
    rows_of_lists(received, rows_in_item::<Service>());
    have_the_same_rows(tables, all_sent, rows_in_table());
    all_items_arrive(items, received);
    have_the_same_rows(received.flatten_alt(), items.flatten_alt(), rows_in_item());
}

/// The order of items does not matter for the rows they have.
pub proof fn have_the_same_rows<T>(first: Seq<T>, second: Seq<T>, rows_of: spec_fn(T) -> Rows)
    requires
        first.to_multiset() == second.to_multiset(),
    ensures
        rows_of_items(first, rows_of) == rows_of_items(second, rows_of),
{
    fewer_items_have_fewer_rows(first, second, rows_of);
    fewer_items_have_fewer_rows(second, first, rows_of);
    assert(rows_of_items(first, rows_of) =~= rows_of_items(second, rows_of));
}

/// Returns tables with the services `services`, which are what `items` have in the end.
pub fn collect_on_all_workers(
    items: Chain<RowsForWorker<Service>>,
    services: Ghost<Rows>,
) -> (tables: Chain<ServiceTable>)
    requires
        forall|sent: Seq<Seq<RowsForWorker<Service>>>, is_finished: bool|
            sent.len() == items.worker_count() && #[trigger] items.can_send(sent, is_finished) ==> {
                let all = sent.flatten_alt();
                &&& forall|i: int|
                    0 <= i < all.len() ==> (#[trigger] all[i]).is_right(items.worker_count() as int)
                &&& is_finished ==> rows_of_items(all, rows_in_item()) == services@
            },
    ensures
        tables.worker_count() == items.worker_count(),
        forall|all: Seq<ServiceTable>| #[trigger]
            can_be_all_sent(tables, all) ==> are_tables_of(
                all,
                services@,
                items.worker_count() as int,
            ),
{
    let worker_count = items.count_workers();
    let ghost definitions = collecting(worker_count as nat);
    let mut collectors: Vec<VerifiedOperatorFactory<CollectServices>> = Vec::new();
    for worker in 0..worker_count
        invariant
            collectors.len() == worker,
            definitions == collecting(worker_count as nat),
            forall|w: int|
                0 <= w < collectors.len() ==> (#[trigger] collectors[w]).creates(definitions[w]),
    {
        collectors.push(collect_on_worker(worker, Ghost(worker_count as int)));
    }
    let channels = items.return_to_worker();
    proof {
        assert forall|sent: Seq<Seq<RowsForWorker<Service>>>, w: int, i: int|
            sent.len() == worker_count && items.can_send(sent, false) && 0 <= w < sent.len() && 0
                <= i < sent[w].len() implies channels.can_carry(#[trigger] sent[w][i]) by {
            a_list_is_part_of_all(sent, w, i);
            let all = sent.flatten_alt();
            assert(all[all.index_of(sent[w][i])].is_right(worker_count as int));
        }
        assert forall|
            sent: Seq<Seq<RowsForWorker<Service>>>,
            received: Seq<Seq<RowsForWorker<Service>>>,
            w: int,
            i: int,
        |
            sent.len() == worker_count && items.can_send(sent, false)
                && #[trigger] channels.can_deliver(sent, received, false) && 0 <= w
                < received.len() && 0 <= i < received[w].len() implies definitions[w].accepts(
            received[w].take(i),
            #[trigger] received[w][i],
        ) by {
            assert(arrives_at_its_worker(sent, received, false));
            received_services_are_accepted(sent, received, w, i, false);
        }
    }
    let tables = items.chain(channels, collectors, Ghost(definitions));
    proof {
        assert forall|all: Seq<ServiceTable>| #[trigger]
            can_be_all_sent(tables, all) implies are_tables_of(
            all,
            services@,
            worker_count as int,
        ) by {
            let sent = choose|sent: Seq<Seq<ServiceTable>>|
                {
                    &&& sent.len() == worker_count
                    &&& #[trigger] tables.can_send(sent, true)
                    &&& all.to_multiset() == sent.flatten_alt().to_multiset()
                };
            let (split, received) = choose|
                split: Seq<Seq<RowsForWorker<Service>>>,
                received: Seq<Seq<RowsForWorker<Service>>>,
            |
                {
                    &&& split.len() == worker_count
                    &&& #[trigger] items.can_send(split, true)
                    &&& #[trigger] channels.can_deliver(split, received, true)
                    &&& operators_can_send(definitions, received, sent, true)
                };
            assert(arrives_at_its_worker(split, received, true));
            tables_have_all_services(split, received, sent, all);
        }
    }
    tables
}

} // verus!
