//! The operator that counts the rows of each service that its worker gets.

#[cfg(verus_only)]
use super::super::log_counts::log_rows::{is_log_row, key_is_the_service, log_row_types};
#[cfg(verus_only)]
use super::super::partial_results::passing_rows_in;
use super::super::time_range::TimeRange;
use super::count_table::{CountTable, hash_service};
#[cfg(verus_only)]
use super::count_table::{are_counts_of, are_rows_for};
use super::service_counts::ServiceCounts;
#[cfg(verus_only)]
use crate::facts::arrivals::{sending_goes_on, taking_in_goes_on};
#[cfg(verus_only)]
use crate::facts::row_bags::{one_item_gets_more, rows_of_items};
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::chain::worker_count;
use crate::pipeline::column_value::Microseconds;
#[cfg(verus_only)]
use crate::pipeline::column_value::{ColumnValue, value_or_null};
use crate::pipeline::operator::Taken;
#[cfg(verus_only)]
use crate::pipeline::operator::{
    OperatorDefinition, SenderSpec, UnarySpec, continue_history, is_proved, items_sent,
    items_taken, nothing_was_sent, sent_between,
};
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::pipeline::{chain, channels, operator};
use crate::sql::value::{Row, Rows};
use arrow_array::RecordBatch;
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryError, UnaryFactory, UnaryResult,
    WorkerIdOutput,
};
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The counts one worker has for the services that `worker` adds up.
pub struct PartialCounts {
    pub worker: usize,
    pub counts: ServiceCounts,
    /// The rows that were counted.
    pub rows: Ghost<Rows>,
}

impl PartialCounts {
    pub open spec fn is_right(&self, worker_count: int) -> bool {
        &&& self.worker < worker_count
        &&& self.counts.is_consistent()
        &&& are_counts_of(self.counts@, self.rows@)
        &&& are_rows_for(self.rows@, self.worker as int, worker_count)
    }
}

#[cfg(verus_only)]
impl channels::WorkerIdOutputSpecImpl for PartialCounts {
    open spec fn worker(&self) -> int {
        self.worker as int
    }
}

impl WorkerIdOutput for PartialCounts {
    fn worker_id(&self) -> usize {
        self.worker
    }
}

pub open spec fn rows_counted() -> spec_fn(PartialCounts) -> Rows {
    |partial: PartialCounts| partial.rows@
}

pub open spec fn rows_to_count(range: TimeRange) -> spec_fn(RecordBatch) -> Rows {
    passing_rows_in(|row: Row| range.contains_row(row))
}

/// Sends counts of the rows it took in, each row counted once.
pub open spec fn counts_services(
    range: TimeRange,
    worker_count: int,
) -> OperatorDefinition<RecordBatch, PartialCounts> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, item: RecordBatch|
            {
                &&& item.column_types() == log_row_types()
                &&& forall|i: int| 0 <= i < item.rows().len() ==>
                    is_log_row(#[trigger] item.rows()[i])
            },
        allows: |history: Seq<Taken<RecordBatch, PartialCounts>>, is_finished: bool|
            {
                let sent = items_sent(history);
                &&& forall|i: int| 0 <= i < sent.len() ==>
                    (#[trigger] sent[i]).is_right(worker_count)
                &&& is_finished ==> rows_of_items(sent, rows_counted()) == rows_of_items(
                    items_taken(history),
                    rows_to_count(range),
                )
            },
    }
}

/// Counts the rows of each service.
pub struct CountServices {
    allocator: SlabAllocator,
    range: TimeRange,
    worker_count: usize,
    /// One table for each worker, with the services that it adds up. While finishing, the
    /// last ones are taken out and sent.
    tables: Vec<CountTable>,
    has_taken_in: bool,
    history: Ghost<Seq<Taken<RecordBatch, PartialCounts>>>,
}

spec fn rows_in_table() -> spec_fn(CountTable) -> Rows {
    |table: CountTable| table.rows()
}

impl CountServices {
    pub fn create(range: TimeRange, worker_count: usize) -> (operator: Self)
        requires
            worker_count > 0,
        ensures
            operator.invariant(),
            operator.definition() == counts_services(range, worker_count as int),
            operator.history() == Seq::<Taken<RecordBatch, PartialCounts>>::empty(),
    {
        let mut allocator = SlabAllocator::new(false);
        let mut tables: Vec<CountTable> = Vec::with_capacity(worker_count);
        for worker in 0..worker_count
            invariant
                tables.len() == worker,
                rows_of_items(tables@, rows_in_table()) == Multiset::<Row>::empty(),
                forall|w: int|
                    0 <= w < tables.len() ==> {
                        &&& (#[trigger] tables[w]).is_right()
                        &&& tables[w].rows() == Multiset::<Row>::empty()
                    },
        {
            let ghost before = tables@;
            tables.push(CountTable::new(&mut allocator));
            assert(tables@.drop_last() =~= before);
            assert(rows_of_items(tables@, rows_in_table()) =~= Multiset::empty());
        }
        let operator = CountServices {
            allocator,
            range,
            worker_count,
            tables,
            has_taken_in: false,
            history: Ghost(Seq::empty()),
        };
        proof {
            let history = operator.history@;
            assert(items_sent(history) =~= Seq::empty());
            assert(items_taken(history) =~= Seq::empty());
            assert(rows_of_items(items_sent(history), rows_counted()).add(
                rows_of_items(tables@, rows_in_table()),
            ) =~= Multiset::empty());
        }
        operator
    }

    spec fn tables_are_right(&self) -> bool {
        &&& self.worker_count > 0
        &&& self.tables.len() <= self.worker_count
        &&& forall|w: int|
            0 <= w < self.tables.len() ==> {
                &&& (#[trigger] self.tables[w]).is_right()
                &&& are_rows_for(self.tables[w].rows(), w, self.worker_count as int)
            }
    }

    /// Counts one row.
    fn count_row(&mut self, time: Option<Microseconds>, service: Option<&[u8]>, row: Ghost<Row>) -> (result:
        Result<(), UnaryError>)
        requires
            old(self).tables_are_right(),
            old(self).tables.len() == old(self).worker_count,
            is_log_row(row@),
            row@[0] == value_or_null(time),
            row@[1] == value_or_null(service),
        ensures
            result is Ok ==> {
                let row = row@;
                let before = rows_of_items(old(self).tables@, rows_in_table());
                &&& final(self).tables_are_right()
                &&& final(self).tables.len() == old(self).tables.len()
                &&& final(self).worker_count == old(self).worker_count
                &&& final(self).range == old(self).range
                &&& final(self).has_taken_in == old(self).has_taken_in
                &&& final(self).history == old(self).history
                &&& rows_of_items(final(self).tables@, rows_in_table())
                    == if old(self).range.contains_row(row) {
                    before.insert(row)
                } else {
                    before
                }
            },
    {
        let ghost row = row@;
        if !self.range.contains(time) {
            return Ok(());
        }
        let hash = hash_service(service);
        let worker = ((hash >> 32) % self.worker_count as u64) as usize;
        let ghost before = self.tables@;
        let ghost more = Multiset::singleton(row);
        proof {
            key_is_the_service(row);
            assert(more.len() == 1);
        }
        self.tables[worker].add(&mut self.allocator, service, hash, 1, Ghost(more))?;
        proof {
            one_item_gets_more(before, self.tables@, worker as int, rows_in_table(), more);
            assert(rows_of_items(before, rows_in_table()).add(more) =~= rows_of_items(
                before,
                rows_in_table(),
            ).insert(row));
            assert forall|w: int| 0 <= w < self.tables.len() implies {
                &&& (#[trigger] self.tables[w]).is_right()
                &&& are_rows_for(self.tables[w].rows(), w, self.worker_count as int)
            } by {
                assert(before[w].is_right());
                assert(are_rows_for(before[w].rows(), w, self.worker_count as int));
            }
        }
        Ok(())
    }
}

impl CountServices {
    proof fn sends_what_is_defined(&self)
        requires
            self.invariant(),
        ensures
            (self.definition().allows)(self.history(), false),
            self.history().len() == 0 ==> (self.definition().allows)(self.history(), true),
    {
        if self.history@.len() == 0 {
            assert(items_sent(self.history@) =~= Seq::empty());
            assert(items_taken(self.history@) =~= Seq::empty());
        }
    }
}

#[cfg(verus_only)]
impl operator::UnarySpecImpl<RecordBatch, PartialCounts> for CountServices {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, PartialCounts> {
        counts_services(self.range, self.worker_count as int)
    }

    closed spec fn invariant(&self) -> bool {
        let sent = items_sent(self.history@);
        &&& self.tables_are_right()
        &&& forall|i: int|
            0 <= i < sent.len() ==> (#[trigger] sent[i]).is_right(self.worker_count as int)
        &&& rows_of_items(sent, rows_counted()).add(rows_of_items(self.tables@, rows_in_table()))
            == rows_of_items(items_taken(self.history@), rows_to_count(self.range))
        &&& self.has_taken_in == (self.history@.len() > 0)
        &&& !self.has_taken_in ==> self.tables.len() == self.worker_count
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, PartialCounts>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        self.tables.len() == self.worker_count
    }
}

impl Unary<RecordBatch, PartialCounts> for CountServices {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready ==> final(self).is_ready(),
    {
        self.tables.len() == self.worker_count
    }

    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<PartialCounts>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        let ghost rows = batch.rows();
        let ghost passes = |row: Row| self.range.contains_row(row);
        let ghost earlier = rows_of_items(before.tables@, rows_in_table());
        proof {
            assert(rows.take(0) =~= Seq::empty());
            assert(earlier.add(rows.take(0).to_multiset().filter(passes)) =~= earlier);
        }
        let times = batch.read_column::<Microseconds>(0);
        let services = batch.read_column::<&[u8]>(1);
        let row_count = batch.count_rows();
        for i in 0..row_count
            invariant
                row_count == rows.len(),
                times@.len() == rows.len(),
                services@.len() == rows.len(),
                forall|i: int|
                    0 <= i < rows.len() ==> {
                        &&& (#[trigger] rows[i])[0] == value_or_null(times@[i])
                        &&& rows[i][1] == value_or_null(services@[i])
                    },
                forall|i: int| 0 <= i < rows.len() ==> is_log_row(#[trigger] rows[i]),
                self.tables_are_right(),
                self.tables.len() == self.worker_count,
                self.worker_count == before.worker_count,
                self.range == before.range,
                self.has_taken_in == before.has_taken_in,
                self.history == before.history,
                passes == (|row: Row| before.range.contains_row(row)),
                rows_of_items(self.tables@, rows_in_table()) == earlier.add(
                    rows.take(i as int).to_multiset().filter(passes),
                ),
        {
            self.count_row(times.read(i), services.read(i), Ghost(rows[i as int]))?;
            proof {
                let row = rows[i as int];
                assert(rows.take(i + 1) =~= rows.take(i as int).push(row));
                assert(rows_of_items(self.tables@, rows_in_table()) =~= earlier.add(
                    rows.take(i + 1).to_multiset().filter(passes),
                ));
            }
        }
        self.has_taken_in = true;
        self.history = Ghost(before.history@.push(Taken { item: batch, sent: Seq::empty() }));
        proof {
            assert(rows.take(rows.len() as int) =~= rows);
            taking_in_goes_on(before.history@, batch);
            let taken = items_taken(before.history@);
            assert(taken.push(batch).drop_last() =~= taken);
            let sent = rows_of_items(items_sent(before.history@), rows_counted());
            assert(sent.add(rows_of_items(self.tables@, rows_in_table())) =~= rows_of_items(
                taken.push(batch),
                rows_to_count(self.range),
            ));
            assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
        }
        Ok(())
    }

    /// Sends the counts for one worker.
    fn finish(&mut self, sender: &mut dyn Sender<PartialCounts>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==>
                (final(self).definition().allows)(final(self).history(), true),
    {
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        proof {
            nothing_was_sent(self.history@, sender.sent());
            self.sends_what_is_defined();
        }
        if !self.has_taken_in {
            return Ok(true);
        }
        let Some(table) = self.tables.pop() else {
            assert(rows_of_items(items_sent(self.history@), rows_counted()).add(
                Multiset::empty(),
            ) =~= rows_of_items(items_sent(self.history@), rows_counted()));
            return Ok(true);
        };
        let ghost rows = table.rows();
        let counts = table.into_counts();
        let partial = PartialCounts { worker: self.tables.len(), counts, rows: Ghost(rows) };
        sender.send(partial)?;
        self.history = Ghost(continue_history(before.history@, seq![partial]));
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= seq![partial]);
            sending_goes_on(before.history@, seq![partial]);
            let sent = items_sent(before.history@);
            assert(before.tables@.drop_last() =~= self.tables@);
            assert(before.tables@.last() == table);
            assert((sent + seq![partial]).drop_last() =~= sent);
            assert(rows_of_items(sent + seq![partial], rows_counted()).add(
                rows_of_items(self.tables@, rows_in_table()),
            ) =~= rows_of_items(sent, rows_counted()).add(
                rows_of_items(before.tables@, rows_in_table()),
            ));
            assert forall|w: int| 0 <= w < self.tables.len() implies {
                &&& (#[trigger] self.tables[w]).is_right()
                &&& are_rows_for(self.tables[w].rows(), w, self.worker_count as int)
            } by {
                assert(self.tables[w] == before.tables[w]);
            }
        }
        Ok(false)
    }
}

/// Creates the operator that counts, on the worker that runs it.
pub struct CountServicesFactory {
    pub range: TimeRange,
    pub merging_worker_count: usize,
}

#[cfg(verus_only)]
impl operator::UnaryFactorySpecImpl<RecordBatch, PartialCounts> for CountServicesFactory {
    open spec fn definition(&self) -> OperatorDefinition<RecordBatch, PartialCounts> {
        counts_services(self.range, self.merging_worker_count as int)
    }

    open spec fn can_build(&self) -> bool {
        self.merging_worker_count > 0
    }
}

impl UnaryFactory<RecordBatch, PartialCounts> for CountServicesFactory {
    type Unary = CountServices;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<CountServices> {
        Built::new(CountServices::create(self.range, self.merging_worker_count))
    }
}

pub proof fn count_services_is_proved()
    ensures
        is_proved::<RecordBatch, PartialCounts, CountServices>(),
{
    assert forall|operator: CountServices| #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(
        operator.history(),
        false,
    ) by {
        operator.sends_what_is_defined();
    }
}

} // verus!
