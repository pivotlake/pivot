//! The operator that adds up the returns of the customers of a worker, once it is known which
//! customers are wanted. It puts the returns in ranges as they come, and at the end sends the
//! sums of the wanted customers and the totals of the states.

use super::customer_lists::{MOST_RETURNS, Returned};
use super::plan_parts::{only_first, sum_and_count};
use super::range_sums::{STATE_COUNT, is_marked};
use super::returned_rows::{customer_value, have_zeros, row_of, rows_before};
use super::split_returns::{
    ReturnChunk, all_places, are_entries_for, is_entry_for, one_more_entry, rows_in_chunk,
    rows_of_entries,
};
use super::sum_batches::{
    have_sent_types, rows_of_sums, send_sums, sent_types, without_count, without_customer,
};
use super::worker_sums::{
    MOST_WORKERS, RANGE_COUNT, Range, are_ranges, is_wanted_sum, places_of, rows_of_ranges,
    state_and_sum, sum_ranges, sums_of,
};
use arrow_array::RecordBatch;
use dispatch::{OperatorIO, Sender, Unary, UnaryError, UnaryResult, WorkStatus};
use planner::types::Type;
use sql_semantics::facts::arrivals::{
    rows_in, rows_of_batches_are_rows_of_items, sending_goes_on, taking_in_goes_on,
};
use sql_semantics::facts::group_bags::no_rows_have_no_groups;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain_after::AllSent;
use sql_semantics::pipeline::column_value::value_or_null;
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, all_rows, continue_history, create_error,
    is_proved, items_sent, items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::operator::project;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The largest key a wanted customer can have.
pub const MOST_CUSTOMERS: usize = 0x1000_0000;

/// Whether one of the rows of `keys` is the key of the customer that a sum is of.
pub open spec fn is_sum_of_key(keys: Rows) -> spec_fn(Row) -> bool {
    |row: Row| row[0] is Integer && has_key(keys, row[0])
}

pub open spec fn has_key(keys: Rows, value: Value) -> bool {
    exists|key: Row| #[trigger] keys.count(key) > 0 && key[0] == value
}

/// The totals of the states of some sums: state, total and count.
pub open spec fn totals_of(sums: Rows) -> Rows {
    aggregate(project(sums, state_and_sum()), only_first(), sum_and_count())
}

/// What a worker sends for its returns: the sums of the customers with one of `keys`, and the
/// totals of the states.
pub open spec fn rows_of_worker(keys: Rows, returned: Rows) -> Rows {
    project(sums_of(returned).filter(is_sum_of_key(keys)), without_count()).add(
        project(totals_of(sums_of(returned)), without_customer()),
    )
}

/// Takes in the returns of the customers of a worker, and at the end sends their sums.
pub open spec fn sums_returns(keys: Rows, worker: int, worker_count: int) -> OperatorDefinition<
    ReturnChunk,
    RecordBatch,
> {
    OperatorDefinition {
        accepts: |earlier: Seq<ReturnChunk>, chunk: ReturnChunk|
            chunk.is_right(worker_count) && chunk.owner == worker,
        allows: |history: Seq<Taken<ReturnChunk, RecordBatch>>, is_finished: bool|
            {
                let sent = items_sent(history);
                &&& have_sent_types(sent)
                &&& is_finished ==> all_rows(sent).to_multiset() == rows_of_worker(
                    keys,
                    rows_of_items(items_taken(history), rows_in_chunk()),
                )
            },
    }
}

/// Whether each batch has the key of a customer in each row.
pub open spec fn are_key_batches(batches: Seq<RecordBatch>) -> bool {
    forall|b: int| 0 <= b < batches.len() ==> (#[trigger] batches[b]).column_types() == seq![
        Type::Int32,
    ]
}

/// Whether there is a mark for each of the keys, at one more than the key, and no other.
pub open spec fn are_marks_of(marks: Seq<bool>, keys: Rows) -> bool {
    &&& marks.len() > 0 ==> !marks[0]
    &&& forall|key: int| key >= 0 ==> #[trigger] is_marked(marks, key + 1) == has_key(
        keys,
        Value::Integer(key),
    )
    &&& forall|key: int| key < 0 ==> !#[trigger] has_key(keys, Value::Integer(key))
}

/// Marks the customers of a batch.
fn mark_batch(marks: &mut Vec<bool>, batch: &RecordBatch, Ghost(earlier): Ghost<Rows>) -> (result:
    Result<(), UnaryError>)
    requires
        are_marks_of(old(marks)@, earlier),
        batch.column_types() == seq![Type::Int32],
    ensures
        result is Ok ==> are_marks_of(final(marks)@, earlier.add(rows_in()(*batch))),
{
    let ghost rows = batch.rows();
    let keys = batch.read_column::<i32>(0);
    let row_count = batch.count_rows();
    assert(earlier.add(rows.take(0).to_multiset()) =~= earlier);
    for i in 0..row_count
        invariant
            rows == batch.rows(),
            row_count == rows.len(),
            keys@.len() == rows.len(),
            forall|row: int|
                0 <= row < rows.len() ==> (#[trigger] rows[row])[0] == value_or_null(keys@[row]),
            are_marks_of(marks@, earlier.add(rows.take(i as int).to_multiset())),
    {
        let ghost row = rows[i as int];
        let ghost seen = earlier.add(rows.take(i as int).to_multiset());
        let ghost before = marks@;
        proof {
            assert(rows.take(i + 1) =~= rows.take(i as int).push(row));
            assert(earlier.add(rows.take(i + 1).to_multiset()) =~= seen.insert(row));
            assert forall|value: Value| #[trigger] has_key(seen.insert(row), value) == (has_key(
                seen,
                value,
            ) || row[0] == value) by {
                if has_key(seen, value) {
                    let key = choose|key: Row| #[trigger] seen.count(key) > 0 && key[0] == value;
                    assert(seen.insert(row).count(key) > 0);
                }
                if row[0] == value {
                    assert(seen.insert(row).count(row) > 0);
                }
                if has_key(seen.insert(row), value) {
                    let key = choose|key: Row| #[trigger]
                        seen.insert(row).count(key) > 0 && key[0] == value;
                    assert(key == row || seen.count(key) > 0);
                }
            }
        }
        if let Some(key) = keys.read(i) {
            if key < 0 || key as usize >= MOST_CUSTOMERS {
                return Err(create_error("a customer has a key that there is no place for"));
            }
            let place = key as usize + 1;
            if place >= marks.len() {
                marks.resize(place + 1 + place / 2, false);
            }
            marks[place] = true;
            proof {
                assert forall|other: int| other >= 0 implies #[trigger] is_marked(
                    marks@,
                    other + 1,
                ) == has_key(seen.insert(row), Value::Integer(other)) by {
                    assert(is_marked(before, other + 1) == has_key(seen, Value::Integer(other)));
                    assert(row[0] == Value::Integer(key as int));
                }
            }
        }
    }
    assert(rows.take(rows.len() as int) =~= rows);
    Ok(())
}

/// Marks the wanted customers.
fn mark_customers(batches: &[RecordBatch]) -> (result: Result<Vec<bool>, UnaryError>)
    requires
        are_key_batches(batches@),
    ensures
        result matches Ok(marks) ==> are_marks_of(marks@, rows_of_items(batches@, rows_in())),
{
    let mut marks: Vec<bool> = Vec::new();
    assert(batches@.take(0) =~= Seq::empty());
    for b in 0..batches.len()
        invariant
            are_key_batches(batches@),
            are_marks_of(marks@, rows_of_items(batches@.take(b as int), rows_in())),
    {
        proof {
            assert(batches@.take(b + 1).drop_last() =~= batches@.take(b as int));
        }
        mark_batch(
            &mut marks,
            &batches[b],
            Ghost(rows_of_items(batches@.take(b as int), rows_in())),
        )?;
    }
    assert(batches@.take(batches.len() as int) =~= batches@);
    Ok(marks)
}

/// The marks say of each sum whether it is wanted.
proof fn marked_sums_are_wanted(marks: Seq<bool>, keys: Rows)
    requires
        are_marks_of(marks, keys),
    ensures
        is_wanted_sum(marks) == is_sum_of_key(keys),
{
    assert forall|row: Row| #[trigger] is_wanted_sum(marks)(row) == is_sum_of_key(keys)(row) by {
        if let Value::Integer(key) = row[0] {
            if key >= 0 {
                assert(is_marked(marks, key + 1) == has_key(keys, Value::Integer(key)));
            } else {
                assert(!has_key(keys, Value::Integer(key)));
            }
        }
    }
    assert(is_wanted_sum(marks) =~= is_sum_of_key(keys));
}

fn create_ranges(Ghost(worker): Ghost<int>, Ghost(worker_count): Ghost<int>) -> (ranges: Vec<Range>)
    ensures
        are_ranges(ranges@),
        rows_of_ranges(ranges@, worker, worker_count, RANGE_COUNT as int) == Multiset::<
            Row,
        >::empty(),
{
    let mut ranges: Vec<Range> = Vec::with_capacity(RANGE_COUNT);
    for r in 0..RANGE_COUNT
        invariant
            ranges.len() == r,
            forall|q: int| 0 <= q < r ==> (#[trigger] ranges[q]).is_right(),
            forall|q: int| 0 <= q < r ==> (#[trigger] ranges[q]).entries@.len() == 0,
    {
        ranges.push(Range { entries: Vec::new(), width: 0 });
    }
    proof {
        empty_ranges_have_no_rows(ranges@, worker, worker_count, RANGE_COUNT as int);
    }
    ranges
}

proof fn empty_ranges_have_no_rows(ranges: Seq<Range>, worker: int, worker_count: int, end: int)
    requires
        0 <= end <= ranges.len(),
        forall|q: int| 0 <= q < ranges.len() ==> (#[trigger] ranges[q]).entries@.len() == 0,
    ensures
        rows_of_ranges(ranges, worker, worker_count, end) == Multiset::<Row>::empty(),
    decreases end,
{
    if end > 0 {
        empty_ranges_have_no_rows(ranges, worker, worker_count, end - 1);
        assert(ranges[end - 1].entries@.len() == 0);
        assert(rows_of_ranges(ranges, worker, worker_count, end) =~= Multiset::<Row>::empty());
    }
}

/// One more return in a range is one more row of all ranges.
proof fn one_range_gets_more(
    before: Seq<Range>,
    after: Seq<Range>,
    worker: int,
    worker_count: int,
    range: int,
    entry: Returned,
    end: int,
)
    requires
        0 <= range < before.len(),
        0 <= end <= before.len(),
        after == before.update(range, after[range]),
        after[range].entries@ == before[range].entries@.push(entry),
    ensures
        rows_of_ranges(after, worker, worker_count, end) == if range < end {
            rows_of_ranges(before, worker, worker_count, end).insert(
                row_of(places_of(worker, worker_count, range), entry),
            )
        } else {
            rows_of_ranges(before, worker, worker_count, end)
        },
    decreases end,
{
    if end > 0 {
        one_range_gets_more(before, after, worker, worker_count, range, entry, end - 1);
        let places = places_of(worker, worker_count, end - 1);
        if range == end - 1 {
            one_more_entry(places, before[range].entries@, entry);
        } else {
            assert(after[end - 1] == before[end - 1]);
        }
        let row = row_of(places_of(worker, worker_count, range), entry);
        if range < end {
            assert(rows_of_ranges(after, worker, worker_count, end) =~= rows_of_ranges(
                before,
                worker,
                worker_count,
                end,
            ).insert(row));
        }
    }
}

/// A customer has the same number in its range as on its way.
proof fn number_stays(worker: int, worker_count: int, number: int)
    requires
        0 <= number,
        0 < worker_count,
        number % worker_count == worker,
    ensures
        ({
            let quotient = number / worker_count;
            places_of(worker, worker_count, quotient % 32).number_at(quotient / 32) == number
        }),
{
    let quotient = number / worker_count;
    let (range, place) = (quotient % 32, quotient / 32);
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(number, worker_count);
    assert(quotient == range + place * 32);
    assert(worker + range * worker_count + place * (worker_count * 32) == worker_count * quotient
        + worker) by (nonlinear_arith)
        requires
            quotient == range + place * 32,
    ;
}

/// Puts the returns of a chunk in their ranges.
fn add_chunk(
    ranges: &mut Vec<Range>,
    chunk: &ReturnChunk,
    worker: usize,
    worker_count: usize,
) -> (result: Result<(), UnaryError>)
    requires
        are_ranges(old(ranges)@),
        worker < worker_count,
        chunk.is_right(worker_count as int),
        chunk.owner == worker,
    ensures
        result is Ok ==> {
            let (own, count, end) = (worker as int, worker_count as int, RANGE_COUNT as int);
            &&& are_ranges(final(ranges)@)
            &&& rows_of_ranges(final(ranges)@, own, count, end) == rows_of_ranges(
                old(ranges)@,
                own,
                count,
                end,
            ).add(rows_in_chunk()(*chunk))
        },
{
    let ghost (own, count, end) = (worker as int, worker_count as int, RANGE_COUNT as int);
    let ghost entries = chunk.entries@;
    let ghost start = rows_of_ranges(ranges@, own, count, end);
    assert(start.add(rows_before(all_places(), entries, 0)) =~= start);
    for i in 0..chunk.entries.len()
        invariant
            entries == chunk.entries@,
            are_entries_for(entries, own, count),
            own == worker,
            count == worker_count,
            end == RANGE_COUNT,
            worker < worker_count,
            are_ranges(ranges@),
            rows_of_ranges(ranges@, own, count, end) == start.add(
                rows_before(all_places(), entries, i as int),
            ),
    {
        let entry = chunk.entries[i];
        let ghost before = ranges@;
        let quotient = entry.customer as usize / worker_count;
        let range = quotient % RANGE_COUNT;
        let place = quotient / RANGE_COUNT;
        assert(quotient <= entry.customer) by (nonlinear_arith)
            requires
                quotient == entry.customer as usize / worker_count,
                worker_count > 0,
        ;
        assert(before[range as int].is_right());
        assert(is_entry_for(entries[i as int], own, count));
        if ranges[range].entries.len() >= MOST_RETURNS {
            return Err(create_error("a worker has too many returns"));
        }
        let placed = Returned {
            customer: place as u32,
            amount: entry.amount,
            state: entry.state,
            has_amount: entry.has_amount,
        };
        let own_range = &mut ranges[range];
        own_range.entries.push(placed);
        if place >= own_range.width {
            own_range.width = place + 1;
        }
        proof {
            let after = ranges@;
            assert(after =~= before.update(range as int, after[range as int]));
            let (old_entries, new_entries) = (
                before[range as int].entries@,
                after[range as int].entries@,
            );
            assert(new_entries == old_entries.push(placed));
            assert(after[range as int].is_right()) by {
                assert forall|j: int| 0 <= j < new_entries.len() implies (
                #[trigger] new_entries[j]).customer < after[range as int].width && (
                new_entries[j].has_amount || new_entries[j].amount == 0) by {
                    if j < old_entries.len() {
                        assert(new_entries[j] == old_entries[j]);
                    }
                }
            }
            assert forall|r: int| 0 <= r < after.len() implies (#[trigger] after[r]).is_right() by {
                if r != range {
                    assert(after[r] == before[r]);
                }
            }
            one_range_gets_more(before, after, own, count, range as int, placed, end);
            number_stays(own, count, entry.customer as int);
            assert(all_places().number_at(entry.customer as int) == entry.customer);
            assert(row_of(places_of(own, count, range as int), placed) =~= row_of(
                all_places(),
                entry,
            ));
            let taken = rows_before(all_places(), entries, i as int);
            let row = row_of(all_places(), entry);
            assert(start.add(taken).insert(row) =~= start.add(taken.insert(row)));
        }
    }
    Ok(())
}

pub struct SumReturns {
    /// The marks of the wanted customers, or why they could not be read.
    marks: Result<Vec<bool>, UnaryError>,
    ranges: Vec<Range>,
    worker: usize,
    worker_count: usize,
    allocator: SlabAllocator,
    has_chunks: bool,
    is_sent: bool,
    keys: Ghost<Rows>,
    history: Ghost<Seq<Taken<ReturnChunk, RecordBatch>>>,
}

impl SumReturns {
    pub fn create(
        batches: AllSent<RecordBatch>,
        worker: usize,
        worker_count: usize,
        keys: Ghost<Rows>,
    ) -> (operator: Self)
        requires
            worker < worker_count,
            are_key_batches(batches@),
            rows_of_items(batches@, rows_in()) == keys@,
        ensures
            operator.invariant(),
            operator.definition() == sums_returns(keys@, worker as int, worker_count as int),
            operator.history() == Seq::<Taken<ReturnChunk, RecordBatch>>::empty(),
    {
        let operator = SumReturns {
            marks: mark_customers(batches.as_slice()),
            ranges: create_ranges(Ghost(worker as int), Ghost(worker_count as int)),
            worker,
            worker_count,
            allocator: SlabAllocator::new(false),
            has_chunks: false,
            is_sent: false,
            keys,
            history: Ghost(Seq::empty()),
        };
        proof {
            assert(items_sent(operator.history@) =~= Seq::empty());
            assert(items_taken(operator.history@) =~= Seq::empty());
        }
        operator
    }

    spec fn own_definition(&self) -> OperatorDefinition<ReturnChunk, RecordBatch> {
        sums_returns(self.keys@, self.worker as int, self.worker_count as int)
    }

    spec fn rows_taken(&self) -> Rows {
        rows_of_items(items_taken(self.history@), rows_in_chunk())
    }

    proof fn sends_what_is_defined(&self)
        requires
            self.invariant(),
        ensures
            (self.definition().allows)(self.history(), false),
    {
    }
}

impl operator::UnarySpecImpl<ReturnChunk, RecordBatch> for SumReturns {
    closed spec fn definition(&self) -> OperatorDefinition<ReturnChunk, RecordBatch> {
        self.own_definition()
    }

    closed spec fn invariant(&self) -> bool {
        &&& self.worker < self.worker_count
        &&& self.has_chunks == (self.history@.len() > 0)
        &&& self.marks matches Ok(marks) ==> are_marks_of(marks@, self.keys@)
        &&& are_ranges(self.ranges@)
        &&& rows_of_ranges(
            self.ranges@,
            self.worker as int,
            self.worker_count as int,
            RANGE_COUNT as int,
        ) == self.rows_taken()
        &&& have_sent_types(items_sent(self.history@))
        &&& if self.is_sent {
            (self.own_definition().allows)(self.history@, true)
        } else {
            items_sent(self.history@) == Seq::<RecordBatch>::empty()
        }
    }

    closed spec fn history(&self) -> Seq<Taken<ReturnChunk, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        !self.is_sent
    }
}

/// No returns have no sums.
proof fn no_returns_have_no_sums(keys: Rows)
    ensures
        rows_of_worker(keys, Multiset::empty()) == Multiset::<Row>::empty(),
{
    let nothing = Multiset::<Row>::empty();
    let no_rows = all_rows(Seq::<RecordBatch>::empty());
    assert(no_rows =~= Seq::<Row>::empty());
    assert(no_rows.to_multiset() =~= nothing);
    no_rows_have_no_groups(
        super::plan_parts::customer_and_state(),
        super::plan_parts::sum_of_amounts(),
    );
    no_rows_have_no_groups(only_first(), sum_and_count());
    assert(nothing.filter(is_sum_of_key(keys)) =~= nothing);
    assert(project(nothing, state_and_sum()) =~= nothing);
    assert(project(nothing, without_count()) =~= nothing);
    assert(project(nothing, without_customer()) =~= nothing);
    assert(nothing.add(nothing) =~= nothing);
}

impl Unary<ReturnChunk, RecordBatch> for SumReturns {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready ==> final(self).is_ready(),
    {
        !self.is_sent
    }

    fn consume(
        &mut self,
        chunk: ReturnChunk,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        let ghost taken = chunk;
        add_chunk(&mut self.ranges, &chunk, self.worker, self.worker_count)?;
        self.has_chunks = true;
        self.history = Ghost(before.history@.push(Taken { item: taken, sent: Seq::empty() }));
        proof {
            taking_in_goes_on(before.history@, taken);
            assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
            let chunks = items_taken(before.history@);
            assert(chunks.push(taken).drop_last() =~= chunks);
        }
        Ok(())
    }

    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==> (final(self).definition().allows)(
                final(self).history(),
                true,
            ),
    {
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        if self.is_sent {
            return Ok(true);
        }
        if !self.has_chunks {
            self.is_sent = true;
            proof {
                assert(items_taken(self.history@) =~= Seq::empty());
                assert(all_rows(Seq::<RecordBatch>::empty()) =~= Seq::<Row>::empty());
                assert(Seq::<Row>::empty().to_multiset() =~= Multiset::<Row>::empty());
                no_returns_have_no_sums(self.keys@);
            }
            return Ok(true);
        }
        if self.worker_count > MOST_WORKERS {
            return Err(create_error("there are too many workers"));
        }
        let sums = match &self.marks {
            Ok(marks) => sum_ranges(&self.ranges, self.worker, self.worker_count, marks)?,
            Err(_) => {
                return Err(create_error("the wanted customers could not be read"));
            },
        };
        let sent = send_sums(&sums, &mut self.allocator, sender)?;
        self.is_sent = true;
        self.history = Ghost(continue_history(before.history@, sent@));
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= sent@);
            sending_goes_on(before.history@, sent@);
            assert(Seq::<RecordBatch>::empty() + sent@ =~= sent@);
            rows_of_batches_are_rows_of_items(sent@);
            marked_sums_are_wanted(self.marks->Ok_0@, self.keys@);
        }
        Ok(true)
    }
}

pub proof fn sum_returns_is_proved()
    ensures
        is_proved::<ReturnChunk, RecordBatch, SumReturns>(),
{
    assert forall|operator: SumReturns| #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(
        operator.history(),
        false,
    ) by {
        operator.sends_what_is_defined();
    }
}

} // verus!
