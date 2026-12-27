//! The operator that collects the services of one worker into a table to look them up in.

use super::keyed_rows::{RowsForWorker, Service};
#[cfg(verus_only)]
use super::keyed_rows::{are_rows_for, rows_in_item, view_rows};
use super::match_rows::RowsByKey;
#[cfg(verus_only)]
use crate::facts::arrivals::{sending_goes_on, taking_in_goes_on};
#[cfg(verus_only)]
use crate::facts::row_bags::rows_of_items;
use crate::pipeline::ring_memory::SlabAllocator;
use crate::pipeline::verified_operator::{
    OperatorDefinition, OperatorError, OperatorIO, Sender, Taken, VerifiedOperator, create_error,
};
#[cfg(verus_only)]
use crate::pipeline::verified_operator::{
    continue_history, items_sent, items_taken, nothing_was_sent, sent_between,
};
#[cfg(verus_only)]
use crate::sql::value::Rows;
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
pub ghost struct CollectServicesDefinition {
    pub worker: int,
    pub worker_count: int,
}

impl OperatorDefinition<RowsForWorker<Service>, ServiceTable> for CollectServicesDefinition {
    open spec fn accepts(
        &self,
        earlier: Seq<RowsForWorker<Service>>,
        item: RowsForWorker<Service>,
    ) -> bool {
        item.is_right(self.worker_count) && item.worker == self.worker
    }

    open spec fn allows(
        &self,
        history: Seq<Taken<RowsForWorker<Service>, ServiceTable>>,
        is_finished: bool,
    ) -> bool {
        is_finished ==> are_tables_of(
            items_sent(history),
            rows_of_items(items_taken(history), rows_in_item()),
            self.worker_count,
        )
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
    pub fn create(allocator: SlabAllocator, worker: usize, worker_count: Ghost<int>) -> (operator: Self)
        ensures
            operator.invariant(),
            operator.definition() == (CollectServicesDefinition {
                worker: worker as int,
                worker_count: worker_count@,
            }),
            operator.history() == Seq::<Taken<RowsForWorker<Service>, ServiceTable>>::empty(),
    {
        let mut allocator = allocator;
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

impl VerifiedOperator<
    RowsForWorker<Service>,
    ServiceTable,
    CollectServicesDefinition,
> for CollectServices {
    closed spec fn definition(&self) -> CollectServicesDefinition {
        CollectServicesDefinition { worker: self.worker as int, worker_count: self.worker_count@ }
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
            None => self.history@.len() > 0 && self.definition().allows(self.history@, true),
        }
    }

    closed spec fn history(&self) -> Seq<Taken<RowsForWorker<Service>, ServiceTable>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        self.services is Some
    }

    proof fn sends_what_is_defined(&self) {
        if self.history@.len() == 0 {
            assert(items_taken(self.history@) =~= Seq::empty());
        }
    }

    fn ready_for_more_work(&mut self) -> bool {
        self.services.is_some()
    }

    fn consume<S: Sender<ServiceTable>>(
        &mut self,
        item: RowsForWorker<Service>,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<(), OperatorError> {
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

    fn run<S: Sender<ServiceTable>>(
        &mut self,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<bool, OperatorError> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(false)
    }

    fn finish<S: Sender<ServiceTable>>(&mut self, sender: &mut S) -> Result<bool, OperatorError> {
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

} // verus!
