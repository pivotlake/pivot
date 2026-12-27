//! The two operators that count the rows of each service: every worker counts the rows it
//! gets, and then each service is added up on one of the workers.

use super::super::locate_rows::LocatedBatch;
#[cfg(verus_only)]
use super::super::partial_results::passing_rows_in;
use super::super::time_range::TimeRange;
use super::count_table::{CountTable, hash_service};
#[cfg(verus_only)]
use super::count_table::{
    are_counts_of, are_rows_for, by_service, count_star, counts_are_the_aggregate,
    key_is_the_service, keys_of, row_of_count,
};
use super::service_counts::ServiceCounts;
#[cfg(verus_only)]
use super::service_counts::text_value;
#[cfg(verus_only)]
use crate::facts::arrivals::{rows_of_one, sending_goes_on, taking_in_goes_on};
#[cfg(verus_only)]
use crate::facts::group_bags::{have_key, no_rows_have_no_groups};
#[cfg(verus_only)]
use crate::facts::row_bags::{one_item_gets_more, rows_of_items};
use crate::pipeline::batch::{Batch, Microseconds};
#[cfg(verus_only)]
use crate::pipeline::batch::{ColumnValue, is_null_or, value_or_null};
use crate::pipeline::chain::ReturnsToWorker;
use crate::pipeline::new_column::ColumnBuilder;
use crate::pipeline::ring_memory::SlabAllocator;
use crate::pipeline::verified_operator::{
    OperatorDefinition, OperatorError, OperatorIO, Sender, Taken, VerifiedOperator,
};
#[cfg(verus_only)]
use crate::pipeline::verified_operator::{
    all_rows, continue_history, items_sent, items_taken, nothing_was_sent, sent_between,
};
#[cfg(verus_only)]
use crate::sql::aggregate::{aggregate, evaluate_group_key, select_group};
#[cfg(verus_only)]
use crate::sql::value::Value;
use crate::sql::value::{Row, Rows};
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether the row has a time and a service, either of which can be NULL.
pub open spec fn is_log_row(row: Row) -> bool {
    &&& row.len() == 2
    &&& is_null_or::<Microseconds>(row, 0)
    &&& is_null_or::<&[u8]>(row, 1)
}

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

impl ReturnsToWorker for PartialCounts {
    open spec fn worker(&self) -> int {
        self.worker as int
    }

    fn worker_id(&self) -> usize {
        self.worker
    }
}

pub open spec fn rows_counted() -> spec_fn(PartialCounts) -> Rows {
    |partial: PartialCounts| partial.rows@
}

pub open spec fn rows_to_count<B: Batch>(range: TimeRange) -> spec_fn(LocatedBatch<B>) -> Rows {
    passing_rows_in::<B>(|row: Row| range.contains_row(row))
}

/// Sends counts of the rows it took in, each row counted once.
pub ghost struct CountServicesDefinition {
    pub range: TimeRange,
    pub worker_count: int,
}

impl<B: Batch> OperatorDefinition<LocatedBatch<B>, PartialCounts> for CountServicesDefinition {
    open spec fn accepts(&self, earlier: Seq<LocatedBatch<B>>, item: LocatedBatch<B>) -> bool {
        forall|i: int| 0 <= i < item.batch.rows().len() ==> is_log_row(#[trigger] item.batch.rows()[i])
    }

    open spec fn allows(
        &self,
        history: Seq<Taken<LocatedBatch<B>, PartialCounts>>,
        is_finished: bool,
    ) -> bool {
        let sent = items_sent(history);
        &&& forall|i: int| 0 <= i < sent.len() ==> (#[trigger] sent[i]).is_right(self.worker_count)
        &&& is_finished ==> rows_of_items(sent, rows_counted()) == rows_of_items(
            items_taken(history),
            rows_to_count::<B>(self.range),
        )
    }
}

/// Counts the rows of each service.
pub struct CountServices<B: Batch> {
    allocator: SlabAllocator,
    range: TimeRange,
    worker_count: usize,
    /// One table for each worker, with the services that it adds up. While finishing, the
    /// last ones are taken out and sent.
    tables: Vec<CountTable>,
    has_taken_in: bool,
    history: Ghost<Seq<Taken<LocatedBatch<B>, PartialCounts>>>,
}

spec fn rows_in_table() -> spec_fn(CountTable) -> Rows {
    |table: CountTable| table.rows()
}

impl<B: Batch> CountServices<B> {
    pub fn create(range: TimeRange, worker_count: usize) -> (operator: Self)
        requires
            worker_count > 0,
        ensures
            operator.invariant(),
            operator.definition() == (CountServicesDefinition { range, worker_count: worker_count as int }),
            operator.history() == Seq::<Taken<LocatedBatch<B>, PartialCounts>>::empty(),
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
        Result<(), OperatorError>)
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

impl<B: Batch> VerifiedOperator<LocatedBatch<B>, PartialCounts, CountServicesDefinition> for CountServices<B> {
    closed spec fn definition(&self) -> CountServicesDefinition {
        CountServicesDefinition { range: self.range, worker_count: self.worker_count as int }
    }

    closed spec fn invariant(&self) -> bool {
        let sent = items_sent(self.history@);
        &&& self.tables_are_right()
        &&& forall|i: int|
            0 <= i < sent.len() ==> (#[trigger] sent[i]).is_right(self.worker_count as int)
        &&& rows_of_items(sent, rows_counted()).add(rows_of_items(self.tables@, rows_in_table()))
            == rows_of_items(items_taken(self.history@), rows_to_count::<B>(self.range))
        &&& self.has_taken_in == (self.history@.len() > 0)
        &&& !self.has_taken_in ==> self.tables.len() == self.worker_count
    }

    closed spec fn history(&self) -> Seq<Taken<LocatedBatch<B>, PartialCounts>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        self.tables.len() == self.worker_count
    }

    proof fn sends_what_is_defined(&self) {
        if self.history@.len() == 0 {
            assert(items_sent(self.history@) =~= Seq::empty());
            assert(items_taken(self.history@) =~= Seq::empty());
        }
    }

    fn ready_for_more_work(&mut self) -> bool {
        self.tables.len() == self.worker_count
    }

    fn consume<S: Sender<PartialCounts>>(
        &mut self,
        located: LocatedBatch<B>,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<(), OperatorError> {
        let ghost before = *self;
        let ghost rows = located.batch.rows();
        let ghost passes = |row: Row| self.range.contains_row(row);
        let ghost earlier = rows_of_items(before.tables@, rows_in_table());
        proof {
            assert(rows.take(0) =~= Seq::empty());
            assert(earlier.add(rows.take(0).to_multiset().filter(passes)) =~= earlier);
        }
        let times = located.batch.read_column::<Microseconds>(0);
        let services = located.batch.read_column::<&[u8]>(1);
        let row_count = located.batch.count_rows();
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
        self.history = Ghost(before.history@.push(Taken { item: located, sent: Seq::empty() }));
        proof {
            assert(rows.take(rows.len() as int) =~= rows);
            taking_in_goes_on(before.history@, located);
            let taken = items_taken(before.history@);
            assert(taken.push(located).drop_last() =~= taken);
            let sent = rows_of_items(items_sent(before.history@), rows_counted());
            assert(sent.add(rows_of_items(self.tables@, rows_in_table())) =~= rows_of_items(
                taken.push(located),
                rows_to_count::<B>(self.range),
            ));
            assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
        }
        Ok(())
    }

    fn run<S: Sender<PartialCounts>>(
        &mut self,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<bool, OperatorError> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(false)
    }

    /// Sends the counts for one worker.
    fn finish<S: Sender<PartialCounts>>(&mut self, sender: &mut S) -> Result<bool, OperatorError> {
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

/// Returns a row with the count of each service of all rows that were counted.
pub ghost struct MergeCountsDefinition {
    pub worker_count: int,
}

impl<B: Batch> OperatorDefinition<PartialCounts, B> for MergeCountsDefinition {
    open spec fn accepts(&self, earlier: Seq<PartialCounts>, item: PartialCounts) -> bool {
        item.is_right(self.worker_count)
    }

    open spec fn allows(
        &self,
        history: Seq<Taken<PartialCounts, B>>,
        is_finished: bool,
    ) -> bool {
        is_finished ==> all_rows(items_sent(history)).to_multiset() == aggregate(
            rows_of_items(items_taken(history), rows_counted()),
            by_service(),
            count_star(),
        )
    }
}

/// How many rows a batch of the answer has.
const ROWS_PER_BATCH: usize = 8192;

/// Adds up the counts of all workers.
pub struct MergeCounts<B: Batch> {
    table_allocator: SlabAllocator,
    answer_allocator: SlabAllocator,
    worker_count: Ghost<int>,
    table: CountTable,
    is_sent: bool,
    history: Ghost<Seq<Taken<PartialCounts, B>>>,
}

impl<B: Batch> MergeCounts<B> {
    pub fn create(worker_count: Ghost<int>) -> (operator: Self)
        ensures
            operator.invariant(),
            operator.definition() == (MergeCountsDefinition { worker_count: worker_count@ }),
            operator.history() == Seq::<Taken<PartialCounts, B>>::empty(),
    {
        let mut table_allocator = SlabAllocator::new(false);
        let table = CountTable::new(&mut table_allocator);
        let operator = MergeCounts {
            table_allocator,
            answer_allocator: SlabAllocator::new(false),
            worker_count,
            table,
            is_sent: false,
            history: Ghost(Seq::empty()),
        };
        proof {
            assert(items_sent(operator.history@) =~= Seq::empty());
            assert(items_taken(operator.history@) =~= Seq::empty());
        }
        operator
    }
}

/// Creates a batch with a row for each count from `from` up to `to`.
fn create_answer<B: Batch>(
    allocator: &mut SlabAllocator,
    counts: &ServiceCounts,
    from: usize,
    to: usize,
) -> (answer: Result<B, OperatorError>)
    requires
        counts.is_consistent(),
        from <= to <= counts@.len(),
        to - from <= ROWS_PER_BATCH,
    ensures
        answer matches Ok(answer) ==> answer.rows() == counts@.map_values(row_of_count()).subrange(
            from as int,
            to as int,
        ),
{
    let mut services = ColumnBuilder::<&[u8]>::new(allocator, to - from);
    let mut numbers = ColumnBuilder::<i64>::new(allocator, to - from);
    for i in from..to
        invariant
            counts.is_consistent(),
            from <= to <= counts@.len(),
            services.capacity() == to - from,
            numbers.capacity() == to - from,
            services@.len() == i - from,
            numbers@.len() == i - from,
            forall|j: int|
                0 <= j < i - from ==> #[trigger] services@[j] == text_value(
                    counts@[from + j].service,
                ),
            forall|j: int|
                0 <= j < i - from ==> #[trigger] numbers@[j] == Value::Integer(
                    counts@[from + j].count as int,
                ),
    {
        services.push(allocator, counts.service(i))?;
        numbers.push(allocator, Some(counts.count(i)))?;
    }
    let columns = vec![services.finish(), numbers.finish()];
    let ghost created = columns@;
    let answer = B::create(columns);
    proof {
        let expected = counts@.map_values(row_of_count()).subrange(from as int, to as int);
        assert forall|i: int| 0 <= i < to - from implies #[trigger] answer.rows()[i]
            == expected[i] by {
            assert(answer.rows()[i] =~= seq![created[0].values()[i], created[1].values()[i]]);
        }
        assert(answer.rows() =~= expected);
    }
    Ok(answer)
}

/// Sends a row for each count.
fn send_counts<B: Batch, S: Sender<B>>(
    allocator: &mut SlabAllocator,
    counts: &ServiceCounts,
    rows: Ghost<Rows>,
    sender: &mut S,
) -> (result: Result<(), OperatorError>)
    requires
        counts.is_consistent(),
        are_counts_of(counts@, rows@),
    ensures
        result is Ok ==> {
            &&& final(sender).identity() == old(sender).identity()
            &&& old(sender).sent().is_prefix_of(final(sender).sent())
            &&& all_rows(
                sent_between(old(sender).sent(), final(sender).sent()),
            ).to_multiset() == aggregate(rows@, by_service(), count_star())
        },
{
    let ghost to_send = counts@.map_values(row_of_count());
    let ghost sent_before = sender.sent();
    let ghost mut sent = Seq::<B>::empty();
    let mut from = 0;
    assert(all_rows(sent) =~= to_send.take(0));
    while from < counts.len()
        invariant
            counts.is_consistent(),
            from <= counts@.len(),
            to_send == counts@.map_values(row_of_count()),
            sender.identity() == old(sender).identity(),
            sender.sent() == sent_before + sent,
            all_rows(sent) == to_send.take(from as int),
        decreases counts@.len() - from,
    {
        let to = if counts.len() - from > ROWS_PER_BATCH {
            from + ROWS_PER_BATCH
        } else {
            counts.len()
        };
        let answer = create_answer::<B>(allocator, counts, from, to)?;
        sender.send(answer)?;
        proof {
            let earlier = sent;
            sent = sent.push(answer);
            let lists = sent.map_values(|batch: B| batch.rows());
            assert(lists.drop_last() =~= earlier.map_values(|batch: B| batch.rows()));
            assert(all_rows(sent) =~= all_rows(earlier) + answer.rows());
            assert(all_rows(sent) =~= to_send.take(to as int));
            assert(sender.sent() =~= sent_before + sent);
        }
        from = to;
    }
    proof {
        assert(to_send.take(counts@.len() as int) =~= to_send);
        assert(sent_between(sent_before, sender.sent()) =~= sent);
        counts_are_the_aggregate(counts@, rows@);
    }
    Ok(())
}

impl<B: Batch> VerifiedOperator<PartialCounts, B, MergeCountsDefinition> for MergeCounts<B> {
    closed spec fn definition(&self) -> MergeCountsDefinition {
        MergeCountsDefinition { worker_count: self.worker_count@ }
    }

    closed spec fn invariant(&self) -> bool {
        &&& self.is_sent ==> self.history@.len() > 0 && OperatorDefinition::<PartialCounts, B>::allows(
            &self.definition(),
            self.history@,
            true,
        )
        &&& !self.is_sent ==> {
            &&& self.table.is_right()
            &&& self.table.rows() == rows_of_items(items_taken(self.history@), rows_counted())
            &&& items_sent(self.history@) == Seq::<B>::empty()
        }
    }

    closed spec fn history(&self) -> Seq<Taken<PartialCounts, B>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        !self.is_sent
    }

    proof fn sends_what_is_defined(&self) {
        if self.history@.len() == 0 {
            assert(items_sent(self.history@) =~= Seq::empty());
            assert(items_taken(self.history@) =~= Seq::empty());
            no_rows_have_no_groups::<B>(by_service(), count_star());
        }
    }

    fn ready_for_more_work(&mut self) -> bool {
        !self.is_sent
    }

    fn consume<S: Sender<B>>(
        &mut self,
        partial: PartialCounts,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<(), OperatorError> {
        let ghost before = *self;
        self.table.add_all(&mut self.table_allocator, &partial.counts, Ghost(partial.rows@))?;
        self.history = Ghost(before.history@.push(Taken { item: partial, sent: Seq::empty() }));
        proof {
            taking_in_goes_on(before.history@, partial);
            let taken = items_taken(before.history@);
            assert(taken.push(partial).drop_last() =~= taken);
            assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
        }
        Ok(())
    }

    fn run<S: Sender<B>>(
        &mut self,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<bool, OperatorError> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(false)
    }

    fn finish<S: Sender<B>>(&mut self, sender: &mut S) -> Result<bool, OperatorError> {
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        if self.is_sent {
            return Ok(true);
        }
        let mut table = CountTable::new(&mut self.table_allocator);
        std::mem::swap(&mut table, &mut self.table);
        if table.is_empty() {
            proof {
                table.has_no_rows();
                no_rows_have_no_groups::<B>(by_service(), count_star());
            }
            self.table = table;
            return Ok(true);
        }
        let ghost rows = table.rows();
        proof {
            assert(before.history@.len() > 0) by {
                if before.history@.len() == 0 {
                    assert(items_taken(before.history@) =~= Seq::empty());
                    table.has_rows();
                }
            }
        }
        let counts = table.into_counts();
        send_counts(&mut self.answer_allocator, &counts, Ghost(rows), sender)?;
        self.is_sent = true;
        proof {
            let sent = sent_between(sent_before, sender.sent());
            self.history = Ghost(continue_history(before.history@, sent));
            sending_goes_on(before.history@, sent);
            assert(Seq::<B>::empty() + sent =~= sent);
        }
        Ok(true)
    }
}

} // verus!
