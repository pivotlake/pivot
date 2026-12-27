//! The two operators that count the rows of each service: every worker counts the rows it
//! gets, and then each service is added up on one of the workers.

#[cfg(verus_only)]
use super::super::hash_index::hash_of_bytes;
use super::super::hash_index::{HashIndex, are_same_bytes, hash_bytes};
use super::super::locate_rows::LocatedBatch;
#[cfg(verus_only)]
use super::super::partial_results::passing_rows_in;
use super::super::time_range::TimeRange;
#[cfg(verus_only)]
use crate::facts::arrivals::{rows_of_one, sending_goes_on, taking_in_goes_on};
#[cfg(verus_only)]
use crate::facts::group_bags::{
    a_row_for_each_key_is_the_aggregate, add_group, add_to_group, aggregate_each, are_group_keys,
    have_key, no_rows_have_no_groups,
};
#[cfg(verus_only)]
use crate::facts::row_bags::{one_item_gets_more, rows_of_items};
use crate::pipeline::batch::{Batch, Microseconds};
#[cfg(verus_only)]
use crate::pipeline::batch::{ColumnValue, is_null_or, value_or_null};
use crate::pipeline::chain::ReturnsToWorker;
use crate::pipeline::new_column::{ColumnBuilder, MAX_NEW_ROWS};
use crate::pipeline::ring_memory::SlabAllocator;
use crate::pipeline::verified_operator::{
    OperatorDefinition, OperatorError, OperatorIO, Sender, Taken, VerifiedOperator, create_error,
};
#[cfg(verus_only)]
use crate::pipeline::verified_operator::{
    all_rows, continue_history, items_sent, items_taken, nothing_was_sent, sent_between,
};
#[cfg(verus_only)]
use crate::sql::aggregate::{
    AggregateFunction, aggregate, evaluate_aggregate, evaluate_aggregates, evaluate_group_key,
    select_group,
};
#[cfg(verus_only)]
use crate::sql::expression::{Expression, evaluate};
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

/// `GROUP BY service`
pub open spec fn by_service() -> Seq<Expression> {
    seq![Expression::Column(1)]
}

/// `count(*)`
pub open spec fn count_star() -> Seq<AggregateFunction> {
    seq![AggregateFunction::CountStar]
}

proof fn key_is_the_service(row: Row)
    ensures
        evaluate_group_key(by_service(), row) == seq![row[1]],
{
    assert(evaluate_group_key(by_service(), row) =~= seq![row[1]]);
}

pub open spec fn text_value(text: Option<Vec<u8>>) -> Value {
    match text {
        Some(text) => Value::Text(text@),
        None => Value::Null,
    }
}

pub struct ServiceCount {
    /// The name in UTF-8. `None` is NULL.
    pub service: Option<Vec<u8>>,
    pub count: i64,
}

spec fn keys_of(counts: Seq<ServiceCount>) -> Seq<Row> {
    counts.map_values(|count: ServiceCount| seq![text_value(count.service)])
}

/// Whether there is one count for each service of `rows`, and it is right.
pub closed spec fn are_counts_of(counts: Seq<ServiceCount>, rows: Rows) -> bool {
    &&& are_group_keys(keys_of(counts), rows, by_service())
    &&& forall|i: int|
        0 <= i < counts.len() ==> (#[trigger] counts[i]).count == select_group(
            rows,
            by_service(),
            keys_of(counts)[i],
        ).len()
}

pub open spec fn hash_of_service(service: Value) -> u64 {
    match service {
        Value::Text(service) => hash_of_bytes(service),
        _ => 0,
    }
}

fn hash_service(service: Option<&[u8]>) -> (hash: u64)
    ensures
        hash == hash_of_service(value_or_null(service)),
{
    match service {
        Some(service) => hash_bytes(service),
        None => 0,
    }
}

pub fn as_slice(service: &Option<Vec<u8>>) -> (slice: Option<&[u8]>)
    ensures
        value_or_null(slice) == text_value(*service),
{
    match service {
        Some(service) => Some(service.as_slice()),
        None => None,
    }
}

fn is_same_service(left: Option<&[u8]>, right: Option<&[u8]>) -> (is_same: bool)
    ensures
        is_same == (value_or_null(left) == value_or_null(right)),
{
    match (left, right) {
        (Some(left), Some(right)) => are_same_bytes(left, right),
        (None, None) => true,
        _ => false,
    }
}

/// The worker that adds up the counts of the service with this hash.
pub open spec fn worker_of_hash(hash: u64, worker_count: int) -> int {
    (hash >> 32) as int % worker_count
}

/// The worker that adds up the counts of the group with this key.
pub open spec fn worker_of_group(worker_count: int) -> spec_fn(Row) -> int {
    |key: Row| worker_of_hash(hash_of_service(key[0]), worker_count)
}

/// Whether `worker` adds up the counts of all these rows.
pub open spec fn are_rows_for(rows: Rows, worker: int, worker_count: int) -> bool {
    forall|row: Row| #[trigger]
        rows.count(row) > 0 ==> worker_of_group(worker_count)(
            evaluate_group_key(by_service(), row),
        ) == worker
}

/// The counts of the services of some rows.
pub struct CountTable {
    counts: Vec<ServiceCount>,
    index: HashIndex,
    rows: Ghost<Rows>,
}

impl CountTable {
    pub closed spec fn is_right(&self) -> bool {
        &&& are_counts_of(self.counts@, self.rows@)
        &&& self.index.is_consistent()
        &&& self.index.hashes().len() == self.counts.len()
        &&& forall|i: int|
            0 <= i < self.counts.len() ==> #[trigger] self.index.hashes()[i] == hash_of_service(
                text_value(self.counts[i].service),
            )
    }

    pub closed spec fn rows(&self) -> Rows {
        self.rows@
    }

    pub fn create() -> (table: Self)
        ensures
            table.is_right(),
            table.rows() == Multiset::<Row>::empty(),
    {
        let table = CountTable {
            counts: Vec::new(),
            index: HashIndex::create(),
            rows: Ghost(Multiset::empty()),
        };
        assert(keys_of(table.counts@) =~= Seq::empty());
        table
    }

    /// Where the count of `service` is.
    fn find(&self, service: Option<&[u8]>, hash: u64) -> (found: Option<usize>)
        requires
            self.is_right(),
            hash == hash_of_service(value_or_null(service)),
        ensures
            match found {
                Some(found) => {
                    &&& found < self.counts.len()
                    &&& text_value(self.counts[found as int].service) == value_or_null(service)
                },
                None => !keys_of(self.counts@).contains(seq![value_or_null(service)]),
            },
    {
        let candidates = self.index.list_candidates(hash);
        for i in 0..candidates.len()
            invariant
                self.is_right(),
                forall|j: int|
                    0 <= j < candidates.len() ==> #[trigger] candidates[j]
                        < self.index.hashes().len(),
                forall|j: int|
                    0 <= j < i ==> text_value(
                        self.counts[(#[trigger] candidates[j]) as int].service,
                    ) != value_or_null(service),
        {
            let candidate = candidates[i];
            if is_same_service(as_slice(&self.counts[candidate].service), service) {
                return Some(candidate);
            }
        }
        proof {
            let key = seq![value_or_null(service)];
            if keys_of(self.counts@).contains(key) {
                let item = keys_of(self.counts@).index_of(key);
                assert(keys_of(self.counts@)[item][0] == key[0]);
                assert(self.index.hashes()[item] == hash);
                assert(candidates@.contains(item as usize));
                let j = candidates@.index_of(item as usize);
                assert(candidates[j] == item);
            }
        }
        None
    }

    /// Counts `more` rows of `service`.
    fn add(&mut self, service: Option<&[u8]>, hash: u64, count: i64, more: Ghost<Rows>) -> (result:
        Result<(), OperatorError>)
        requires
            old(self).is_right(),
            hash == hash_of_service(value_or_null(service)),
            count == more@.len(),
            count > 0,
            have_key(more@, by_service(), seq![value_or_null(service)]),
        ensures
            result is Ok ==> {
                &&& final(self).is_right()
                &&& final(self).rows@ == old(self).rows@.add(more@)
            },
    {
        let ghost rows = self.rows@;
        let ghost before = self.counts@;
        let ghost key = seq![value_or_null(service)];
        match self.find(service, hash) {
            Some(found) => {
                let Some(count) = self.counts[found].count.checked_add(count) else {
                    return Err(create_error("a count does not fit into 64 bits"));
                };
                self.counts[found].count = count;
                proof {
                    assert(keys_of(before)[found as int] =~= key);
                    assert(keys_of(self.counts@) =~= keys_of(before));
                    add_to_group(keys_of(before), rows, by_service(), found as int, more@);
                }
            },
            None => {
                let service = match service {
                    Some(service) => Some(vstd::slice::slice_to_vec(service)),
                    None => None,
                };
                self.counts.push(ServiceCount { service, count });
                self.index.add(hash);
                proof {
                    assert(keys_of(self.counts@) =~= keys_of(before).push(key));
                    add_group(keys_of(before), rows, by_service(), key, more@);
                    assert forall|i: int| 0 <= i < self.counts.len() implies (
                    #[trigger] self.counts[i]).count == select_group(
                        rows.add(more@),
                        by_service(),
                        keys_of(self.counts@)[i],
                    ).len() by {
                        if i < before.len() {
                            assert(self.counts[i] == before[i]);
                            assert(keys_of(self.counts@)[i] == keys_of(before)[i]);
                        }
                    }
                }
            },
        }
        self.rows = Ghost(rows.add(more@));
        Ok(())
    }
}

/// The counts one worker has for the services that `worker` adds up.
pub struct PartialCounts {
    pub worker: usize,
    pub counts: Vec<ServiceCount>,
    /// The rows that were counted.
    pub rows: Ghost<Rows>,
}

impl PartialCounts {
    pub open spec fn is_right(&self, worker_count: int) -> bool {
        &&& self.worker < worker_count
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
    range: TimeRange,
    worker_count: usize,
    /// One table for each worker, with the services that it adds up. While finishing, the
    /// last ones are taken out and sent.
    tables: Vec<CountTable>,
    has_taken_in: bool,
    history: Ghost<Seq<Taken<LocatedBatch<B>, PartialCounts>>>,
}

spec fn rows_in_table() -> spec_fn(CountTable) -> Rows {
    |table: CountTable| table.rows@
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
        let mut tables: Vec<CountTable> = Vec::with_capacity(worker_count);
        for worker in 0..worker_count
            invariant
                tables.len() == worker,
                rows_of_items(tables@, rows_in_table()) == Multiset::<Row>::empty(),
                forall|w: int|
                    0 <= w < tables.len() ==> {
                        &&& (#[trigger] tables[w]).is_right()
                        &&& tables[w].rows@ == Multiset::<Row>::empty()
                    },
        {
            let ghost before = tables@;
            tables.push(CountTable::create());
            assert(tables@.drop_last() =~= before);
            assert(rows_of_items(tables@, rows_in_table()) =~= Multiset::empty());
        }
        let operator = CountServices {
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
                &&& are_rows_for(self.tables[w].rows@, w, self.worker_count as int)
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
        self.tables[worker].add(service, hash, 1, Ghost(more))?;
        proof {
            one_item_gets_more(before, self.tables@, worker as int, rows_in_table(), more);
            assert(rows_of_items(before, rows_in_table()).add(more) =~= rows_of_items(
                before,
                rows_in_table(),
            ).insert(row));
            assert forall|w: int| 0 <= w < self.tables.len() implies {
                &&& (#[trigger] self.tables[w]).is_right()
                &&& are_rows_for(self.tables[w].rows@, w, self.worker_count as int)
            } by {
                assert(before[w].is_right());
                assert(are_rows_for(before[w].rows@, w, self.worker_count as int));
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
        let CountTable { counts, rows, .. } = table;
        let partial = PartialCounts { worker: self.tables.len(), counts, rows };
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
                &&& are_rows_for(self.tables[w].rows@, w, self.worker_count as int)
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

/// Adds up the counts of all workers.
pub struct MergeCounts<B: Batch> {
    allocator: SlabAllocator,
    worker_count: Ghost<int>,
    table: CountTable,
    is_sent: bool,
    history: Ghost<Seq<Taken<PartialCounts, B>>>,
}

impl<B: Batch> MergeCounts<B> {
    pub fn create(allocator: SlabAllocator, worker_count: Ghost<int>) -> (operator: Self)
        ensures
            operator.invariant(),
            operator.definition() == (MergeCountsDefinition { worker_count: worker_count@ }),
            operator.history() == Seq::<Taken<PartialCounts, B>>::empty(),
    {
        let operator = MergeCounts {
            allocator,
            worker_count,
            table: CountTable::create(),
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

/// The rows of the services that `keys` name.
spec fn rows_with_keys(rows: Rows, keys: Seq<Row>) -> Rows {
    rows.filter(|row: Row| keys.contains(evaluate_group_key(by_service(), row)))
}

/// The rows of one more service.
proof fn add_rows_of_key(rows: Rows, keys: Seq<Row>, i: int)
    requires
        0 <= i < keys.len(),
        keys.no_duplicates(),
    ensures
        rows_with_keys(rows, keys.take(i + 1)) == rows_with_keys(rows, keys.take(i)).add(
            select_group(rows, by_service(), keys[i]),
        ),
{
    let (some, more) = (keys.take(i), keys.take(i + 1));
    assert forall|key: Row| more.contains(key) == (some.contains(key) || key == keys[i]) by {
        if more.contains(key) {
            let j = more.index_of(key);
            assert(j < i ==> some[j] == key);
        }
        if some.contains(key) {
            assert(more[some.index_of(key)] == key);
        }
        assert(more[i] == keys[i]);
    }
    assert(!some.contains(keys[i])) by {
        if some.contains(keys[i]) {
            let j = some.index_of(keys[i]);
            assert(keys[j] == keys[i]);
        }
    }
    assert(rows_with_keys(rows, more) =~= rows_with_keys(rows, some).add(
        select_group(rows, by_service(), keys[i]),
    ));
}

impl CountTable {
    /// Adds the counts of another worker.
    pub fn add_all(&mut self, partial: &PartialCounts) -> (result: Result<(), OperatorError>)
        requires
            old(self).is_right(),
            are_counts_of(partial.counts@, partial.rows@),
        ensures
            result is Ok ==> {
                &&& final(self).is_right()
                &&& final(self).rows() == old(self).rows().add(partial.rows@)
            },
    {
        let ghost before = self.rows@;
        let ghost keys = keys_of(partial.counts@);
        let ghost rows = partial.rows@;
        proof {
            assert(rows_with_keys(rows, keys.take(0)) =~= Multiset::empty());
            assert(before.add(rows_with_keys(rows, keys.take(0))) =~= before);
        }
        for i in 0..partial.counts.len()
            invariant
                self.is_right(),
                are_counts_of(partial.counts@, rows),
                keys == keys_of(partial.counts@),
                self.rows@ == before.add(rows_with_keys(rows, keys.take(i as int))),
        {
            let ServiceCount { service, count } = &partial.counts[i];
            let ghost group = select_group(rows, by_service(), keys[i as int]);
            let service = as_slice(service);
            let hash = hash_service(service);
            assert(keys[i as int] =~= seq![value_or_null(service)]);
            self.add(service, hash, *count, Ghost(group))?;
            proof {
                add_rows_of_key(rows, keys, i as int);
                assert(self.rows@ =~= before.add(rows_with_keys(rows, keys.take(i + 1))));
            }
        }
        proof {
            assert(keys.take(keys.len() as int) =~= keys);
            assert(rows_with_keys(rows, keys) =~= rows);
        }
        Ok(())
    }

    pub fn into_counts(self) -> (counts: Vec<ServiceCount>)
        requires
            self.is_right(),
        ensures
            are_counts_of(counts@, self.rows()),
    {
        self.counts
    }
}

/// The row to return for a count.
pub open spec fn row_of_count() -> spec_fn(ServiceCount) -> Row {
    |count: ServiceCount| seq![text_value(count.service), Value::Integer(count.count as int)]
}

pub proof fn counts_are_the_aggregate(counts: Seq<ServiceCount>, rows: Rows)
    requires
        are_counts_of(counts, rows),
    ensures
        counts.map_values(row_of_count()).to_multiset() == aggregate(
            rows,
            by_service(),
            count_star(),
        ),
{
    let keys = keys_of(counts);
    let returned = counts.map_values(row_of_count());
    let expected = aggregate_each(keys, rows, by_service(), count_star());
    assert forall|i: int| 0 <= i < counts.len() implies returned[i] == #[trigger] expected[i] by {
        let group = select_group(rows, by_service(), keys[i]);
        assert(counts[i].count == group.len());
        let count = evaluate_aggregates(count_star(), group);
        assert(count =~= seq![Value::Integer(counts[i].count as int)]);
        assert(returned[i] =~= keys[i] + count);
    }
    assert(returned =~= expected);
    a_row_for_each_key_is_the_aggregate(keys, rows, by_service(), count_star());
}

/// Creates a batch with a row for each count.
fn create_answer<B: Batch>(
    allocator: &mut SlabAllocator,
    counts: Vec<ServiceCount>,
    rows: Ghost<Rows>,
) -> (answer: Result<B, OperatorError>)
    requires
        are_counts_of(counts@, rows@),
    ensures
        answer matches Ok(answer) ==> answer.rows().to_multiset() == aggregate(
            rows@,
            by_service(),
            count_star(),
        ),
{
    if counts.len() > MAX_NEW_ROWS {
        return Err(create_error("more services than a batch has rows"));
    }
    let ghost all = counts@;
    let mut services = ColumnBuilder::<&[u8]>::new(allocator, counts.len());
    let mut numbers = ColumnBuilder::<i64>::new(allocator, counts.len());
    for i in 0..counts.len()
        invariant
            all == counts@,
            services.capacity() == counts.len(),
            numbers.capacity() == counts.len(),
            services@.len() == i,
            numbers@.len() == i,
            forall|j: int| 0 <= j < i ==> #[trigger] services@[j] == text_value(all[j].service),
            forall|j: int|
                0 <= j < i ==> #[trigger] numbers@[j] == Value::Integer(all[j].count as int),
    {
        services.push(allocator, as_slice(&counts[i].service))?;
        numbers.push(allocator, Some(counts[i].count))?;
    }
    let columns = vec![services.finish(), numbers.finish()];
    let ghost created = columns@;
    let answer = B::create(columns);
    proof {
        assert forall|i: int| 0 <= i < all.len() implies answer.rows()[i] == #[trigger]
            all.map_values(row_of_count())[i] by {
            assert(answer.rows()[i] =~= seq![created[0].values()[i], created[1].values()[i]]);
        }
        assert(answer.rows() =~= all.map_values(row_of_count()));
        counts_are_the_aggregate(all, rows@);
    }
    Ok(answer)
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
            &&& self.table.rows@ == rows_of_items(items_taken(self.history@), rows_counted())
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
        self.table.add_all(&partial)?;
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
        if self.table.counts.is_empty() {
            proof {
                assert(keys_of(self.table.counts@) =~= Seq::empty());
                assert(self.table.rows@ =~= Multiset::empty()) by {
                    if self.table.rows@.len() > 0 {
                        let row = self.table.rows@.choose();
                        assert(self.table.rows@.count(row) > 0);
                    }
                }
                no_rows_have_no_groups::<B>(by_service(), count_star());
            }
            return Ok(true);
        }
        let mut table = CountTable::create();
        std::mem::swap(&mut table, &mut self.table);
        let answer = create_answer::<B>(&mut self.allocator, table.counts, table.rows)?;
        sender.send(answer)?;
        self.is_sent = true;
        self.history = Ghost(continue_history(before.history@, seq![answer]));
        proof {
            assert(before.history@.len() > 0) by {
                if before.history@.len() == 0 {
                    assert(items_taken(before.history@) =~= Seq::empty());
                    assert(select_group(
                        before.table.rows@,
                        by_service(),
                        keys_of(before.table.counts@)[0],
                    ) =~= Multiset::empty());
                }
            }
            assert(sent_between(sent_before, sender.sent()) =~= seq![answer]);
            sending_goes_on(before.history@, seq![answer]);
            assert(Seq::<B>::empty() + seq![answer] =~= seq![answer]);
            rows_of_one(answer);
        }
        Ok(true)
    }
}

} // verus!
