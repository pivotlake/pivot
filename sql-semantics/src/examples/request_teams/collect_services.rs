//! The operator that collects the services of one worker into a table to look them up in.

use super::keyed_rows::{RowsForWorker, Service};
#[cfg(verus_only)]
use super::keyed_rows::{are_rows_for, rows_in_item, view_rows};
use super::match_rows::RowsByKey;
#[cfg(verus_only)]
use crate::facts::arrivals::{sending_goes_on, taking_in_goes_on};
#[cfg(verus_only)]
use crate::facts::row_bags::rows_of_items;
#[cfg(verus_only)]
use crate::pipeline::chain::worker_count;
#[cfg(verus_only)]
use crate::pipeline::operator;
#[cfg(verus_only)]
use crate::pipeline::operator::{
    OperatorDefinition, SenderSpec, UnarySpec, continue_history, is_proved, items_sent,
    items_taken, nothing_was_sent, sent_between,
};
use crate::pipeline::operator::{Taken, create_error};
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::sql::value::Rows;
#[cfg(verus_only)]
use dispatch::UnaryError;
use dispatch::{Built, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryFactory, UnaryResult};
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The services with a key of one worker.
pub struct ServiceTable {
    pub worker: usize,
    pub services: RowsByKey<Service>,
}

impl ServiceTable {
    pub open spec fn is_right(&self, worker_count: int) -> bool {
        &&& self.services.is_right()
        &&& are_rows_for(rows_in_table()(*self), self.worker as int, worker_count)
    }
}

pub open spec fn rows_in_table() -> spec_fn(ServiceTable) -> Rows {
    |table: ServiceTable| view_rows(table.services.rows@).to_multiset()
}

/// Whether `tables` together have the services `services`.
pub open spec fn are_tables_of(
    tables: Seq<ServiceTable>,
    services: Rows,
    worker_count: int,
) -> bool {
    &&& forall|i: int| 0 <= i < tables.len() ==> (#[trigger] tables[i]).is_right(worker_count)
    &&& rows_of_items(tables, rows_in_table()) == services
}

/// Sends the rows it took in as tables, by the end.
pub open spec fn collects_services(
    worker: int,
    worker_count: int,
) -> OperatorDefinition<RowsForWorker<Service>, ServiceTable> {
    OperatorDefinition {
        accepts: |earlier: Seq<RowsForWorker<Service>>, item: RowsForWorker<Service>|
            item.is_right(worker_count) && item.worker == worker,
        allows: |history: Seq<Taken<RowsForWorker<Service>, ServiceTable>>, is_finished: bool|
            is_finished ==> are_tables_of(
                items_sent(history),
                rows_of_items(items_taken(history), rows_in_item()),
                worker_count,
            ),
    }
}

pub struct CollectServices {
    allocator: SlabAllocator,
    worker: usize,
    worker_count: Ghost<int>,
    /// `None` once they were sent.
    services: Option<RowsByKey<Service>>,
    history: Ghost<Seq<Taken<RowsForWorker<Service>, ServiceTable>>>,
}

impl CollectServices {
    pub fn create(worker: usize, worker_count: Ghost<int>) -> (operator: Self)
        ensures
            operator.invariant(),
            operator.definition() == collects_services(worker as int, worker_count@),
            operator.history() == Seq::<Taken<RowsForWorker<Service>, ServiceTable>>::empty(),
    {
        let mut allocator = SlabAllocator::new(false);
        let services = RowsByKey::new(&mut allocator);
        let operator = CollectServices {
            allocator,
            worker,
            worker_count,
            services: Some(services),
            history: Ghost(Seq::empty()),
        };
        proof {
            assert(items_sent(operator.history@) =~= Seq::empty());
            assert(items_taken(operator.history@) =~= Seq::empty());
            assert(view_rows(operator.services->Some_0.rows@) =~= Seq::empty());
            assert(view_rows(operator.services->Some_0.rows@).to_multiset() =~= Multiset::empty());
        }
        operator
    }
}

#[cfg(verus_only)]
impl operator::UnarySpecImpl<RowsForWorker<Service>, ServiceTable> for CollectServices {
    closed spec fn definition(&self) -> OperatorDefinition<RowsForWorker<Service>, ServiceTable> {
        collects_services(self.worker as int, self.worker_count@)
    }

    closed spec fn invariant(&self) -> bool {
        let taken = rows_of_items(items_taken(self.history@), rows_in_item());
        match self.services {
            Some(services) => {
                &&& items_sent(self.history@) == Seq::<ServiceTable>::empty()
                &&& services.is_right()
                &&& view_rows(services.rows@).to_multiset() == taken
                &&& are_rows_for(taken, self.worker as int, self.worker_count@)
            },
            None => {
                let definition = collects_services(self.worker as int, self.worker_count@);
                self.history@.len() > 0 && (definition.allows)(self.history@, true)
            },
        }
    }

    closed spec fn history(&self) -> Seq<Taken<RowsForWorker<Service>, ServiceTable>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        self.services is Some
    }
}

impl Unary<RowsForWorker<Service>, ServiceTable> for CollectServices {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready ==> final(self).is_ready(),
    {
        self.services.is_some()
    }

    fn consume(
        &mut self,
        item: RowsForWorker<Service>,
        sender: &mut dyn Sender<ServiceTable>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = self.history@;
        let ghost taken = item;
        let Some(mut services) = self.services.take() else {
            return Err(create_error("services came after the last one"));
        };
        let ghost earlier = services.rows@;
        services.add_all(&mut self.allocator, item.rows)?;
        proof {
            let items = items_taken(before);
            assert(sent_between(sender.sent(), sender.sent()) =~= Seq::empty());
            taking_in_goes_on::<RowsForWorker<Service>, ServiceTable>(before, taken);
            assert(items.push(taken).drop_last() =~= items);
            assert(view_rows(services.rows@) =~= view_rows(earlier) + view_rows(taken.rows@));
            vstd::seq_lib::lemma_multiset_commutative(view_rows(earlier), view_rows(taken.rows@));
            self.history = Ghost(before.push(Taken { item: taken, sent: Seq::empty() }));
        }
        self.services = Some(services);
        Ok(())
    }

    fn finish(&mut self, sender: &mut dyn Sender<ServiceTable>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==>
                (final(self).definition().allows)(final(self).history(), true),
    {
        let ghost before = self.history@;
        proof {
            nothing_was_sent(before, sender.sent());
        }
        let is_empty = match &self.services {
            Some(services) => services.rows.is_empty(),
            None => true,
        };
        if is_empty {
            proof {
                if self.services is Some {
                    assert(view_rows(self.services->Some_0.rows@) =~= Seq::empty());
                    assert(rows_of_items(Seq::<ServiceTable>::empty(), rows_in_table())
                        =~= view_rows(self.services->Some_0.rows@).to_multiset());
                }
            }
            return Ok(true);
        }
        let Some(services) = self.services.take() else {
            return Ok(true);
        };
        let table = ServiceTable { worker: self.worker, services };
        let ghost sent_before = sender.sent();
        sender.send(table)?;
        proof {
            let sent = sent_between(sent_before, sender.sent());
            assert(before.len() > 0) by {
                if before.len() == 0 {
                    assert(items_taken(before) =~= Seq::empty());
                    let rows = view_rows(services.rows@);
                    assert(rows.contains(rows[0]));
                    assert(rows.to_multiset().count(rows[0]) > 0);
                }
            }
            assert(sent =~= seq![table]);
            sending_goes_on(before, sent);
            self.history = Ghost(continue_history(before, sent));
            assert(items_sent(self.history@) =~= seq![table]);
            assert(seq![table].drop_last() =~= Seq::empty());
            assert(rows_of_items(seq![table], rows_in_table()) =~= rows_in_table()(table)) by {
                reveal_with_fuel(rows_of_items, 2);
            }
        }
        Ok(true)
    }
}

/// Creates the operator that collects services, on the worker that runs it.
pub struct CollectServicesFactory {
    pub worker: usize,
    pub worker_count: Ghost<int>,
}

#[cfg(verus_only)]
impl operator::UnaryFactorySpecImpl<RowsForWorker<Service>, ServiceTable>
for CollectServicesFactory {
    open spec fn definition(&self) -> OperatorDefinition<RowsForWorker<Service>, ServiceTable> {
        collects_services(self.worker as int, self.worker_count@)
    }

    open spec fn can_build(&self) -> bool {
        true
    }
}

impl UnaryFactory<RowsForWorker<Service>, ServiceTable> for CollectServicesFactory {
    type Unary = CollectServices;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<CollectServices> {
        Built::new(CollectServices::create(self.worker, self.worker_count))
    }
}

pub proof fn collect_services_is_proved()
    ensures
        is_proved::<RowsForWorker<Service>, ServiceTable, CollectServices>(),
{
    assert forall|operator: CollectServices| #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(
        operator.history(),
        false,
    ) by {
        if operator.history@.len() == 0 {
            assert(items_taken(operator.history@) =~= Seq::empty());
        }
    }
}

} // verus!
