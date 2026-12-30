//! The operator that reads the returns of the year, once the addresses are there. It looks up the
//! state of each return, and sends the return to the worker that adds up those of its customer.

use super::address_states::{
    StatePart, is_state_number, is_state_of, join_both_returned, join_with_states, joined_return,
    one_return_is_looked_up,
};
use super::address_table::{AddressTable, are_right_parts, states_in_part};
use super::customer_lists::Returned;
use super::returned_rows::{
    NO_STATE, Places, amount_value, customer_value, row_of, rows_before, state_value,
};
use arrow_array::RecordBatch;
use dispatch::{OperatorIO, Sender, Unary, UnaryError, UnaryResult, WorkStatus, WorkerIdOutput};
use planner::types::Type;
use sql_semantics::facts::arrivals::{rows_in, sending_goes_on, taking_in_and_sending_goes_on};
use sql_semantics::facts::row_bags::{one_item_gets_more, rows_of_both, rows_of_items};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain_after::{AllSent, creates_after};
use sql_semantics::pipeline::channels;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, continue_history, create_error, is_proved,
    items_sent, items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::pipeline::stored_integer::reinterpret;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// How many returns for one worker wait before they are sent.
pub const CHUNK_SIZE: usize = 1024;

/// The columns of a return: address, customer, amount and day.
pub open spec fn return_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }, Type::Int32]
}

/// Every customer at the place of its number.
pub open spec fn all_places() -> Places {
    Places { first: 0, step: 1 }
}

/// The rows of some returns whose customers have their numbers.
pub open spec fn rows_of_entries(entries: Seq<Returned>) -> Rows {
    rows_before(all_places(), entries, entries.len() as int)
}

/// Whether the worker adds up the returns of the customer of this one.
pub open spec fn is_entry_for(entry: Returned, owner: int, worker_count: int) -> bool {
    &&& entry.customer as int % worker_count == owner
    &&& is_state_number(entry.state)
    &&& entry.has_amount || entry.amount == 0
}

pub open spec fn are_entries_for(entries: Seq<Returned>, owner: int, worker_count: int) -> bool {
    forall|i: int|
        0 <= i < entries.len() ==> is_entry_for(#[trigger] entries[i], owner, worker_count)
}

/// Returns for one worker.
pub struct ReturnChunk {
    pub owner: usize,
    pub entries: Vec<Returned>,
}

impl channels::WorkerIdOutputSpecImpl for ReturnChunk {
    open spec fn worker(&self) -> int {
        self.owner as int
    }
}

impl WorkerIdOutput for ReturnChunk {
    fn worker_id(&self) -> usize {
        self.owner
    }
}

impl ReturnChunk {
    pub open spec fn is_right(&self, worker_count: int) -> bool {
        &&& self.owner < worker_count
        &&& are_entries_for(self.entries@, self.owner as int, worker_count)
    }
}

pub open spec fn rows_in_chunk() -> spec_fn(ReturnChunk) -> Rows {
    |chunk: ReturnChunk| rows_of_entries(chunk.entries@)
}

pub open spec fn are_chunks(chunks: Seq<ReturnChunk>, worker_count: int) -> bool {
    forall|i: int| 0 <= i < chunks.len() ==> (#[trigger] chunks[i]).is_right(worker_count)
}

/// The rows that the join with the addresses has for a batch.
pub open spec fn joined_rows_in(states: Rows) -> spec_fn(RecordBatch) -> Rows {
    |batch: RecordBatch| join_with_states(states, rows_in()(batch))
}

/// Sends each return with an address once, with the state of the address.
pub open spec fn splits_returns(states: Rows, worker_count: int) -> OperatorDefinition<
    RecordBatch,
    ReturnChunk,
> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, item: RecordBatch|
            item.column_types() == return_types(),
        allows: |history: Seq<Taken<RecordBatch, ReturnChunk>>, is_finished: bool|
            {
                let sent = items_sent(history);
                &&& are_chunks(sent, worker_count)
                &&& is_finished ==> rows_of_items(sent, rows_in_chunk()) == rows_of_items(
                    items_taken(history),
                    joined_rows_in(states),
                )
            },
    }
}

/// The rows of the entries that wait for one worker.
pub open spec fn rows_in_buffer() -> spec_fn(Vec<Returned>) -> Rows {
    |buffer: Vec<Returned>| rows_of_entries(buffer@)
}

pub open spec fn are_buffers(buffers: Seq<Vec<Returned>>, worker_count: int) -> bool {
    &&& buffers.len() == worker_count
    &&& forall|w: int|
        0 <= w < buffers.len() ==> are_entries_for((#[trigger] buffers[w])@, w, worker_count)
}

/// Entries that come later change nothing before them.
proof fn earlier_rows_stay(places: Places, entries: Seq<Returned>, more: Returned, end: int)
    requires
        0 <= end <= entries.len(),
    ensures
        rows_before(places, entries.push(more), end) == rows_before(places, entries, end),
    decreases end,
{
    if end > 0 {
        earlier_rows_stay(places, entries, more, end - 1);
        assert(entries.push(more)[end - 1] == entries[end - 1]);
    }
}

/// One more entry has one more row.
pub proof fn one_more_entry(places: Places, entries: Seq<Returned>, more: Returned)
    ensures
        rows_before(places, entries.push(more), entries.len() as int + 1) == rows_before(
            places,
            entries,
            entries.len() as int,
        ).insert(row_of(places, more)),
{
    earlier_rows_stay(places, entries, more, entries.len() as int);
}

proof fn empty_buffers_have_no_rows(buffers: Seq<Vec<Returned>>)
    requires
        forall|w: int| 0 <= w < buffers.len() ==> (#[trigger] buffers[w])@.len() == 0,
    ensures
        rows_of_items(buffers, rows_in_buffer()) == Multiset::<Row>::empty(),
    decreases buffers.len(),
{
    if buffers.len() > 0 {
        let earlier = buffers.drop_last();
        assert forall|w: int| 0 <= w < earlier.len() implies (#[trigger] earlier[w])@.len()
            == 0 by {
            assert(earlier[w] == buffers[w]);
        }
        empty_buffers_have_no_rows(earlier);
        assert(buffers.last() == buffers[buffers.len() - 1]);
        assert(rows_in_buffer()(buffers.last()) =~= Multiset::<Row>::empty());
        assert(rows_of_items(buffers, rows_in_buffer()) =~= Multiset::<Row>::empty());
    }
}

fn create_buffers(worker_count: usize) -> (buffers: Vec<Vec<Returned>>)
    ensures
        are_buffers(buffers@, worker_count as int),
        rows_of_items(buffers@, rows_in_buffer()) == Multiset::<Row>::empty(),
{
    let mut buffers: Vec<Vec<Returned>> = Vec::with_capacity(worker_count);
    for worker in 0..worker_count
        invariant
            buffers@.len() == worker,
            forall|w: int| 0 <= w < buffers@.len() ==> (#[trigger] buffers@[w])@.len() == 0,
    {
        buffers.push(Vec::new());
    }
    proof {
        empty_buffers_have_no_rows(buffers@);
    }
    buffers
}

proof fn rows_of_one_more_chunk(sent: Seq<ReturnChunk>, chunk: ReturnChunk)
    ensures
        rows_of_items(sent.push(chunk), rows_in_chunk()) == rows_of_items(
            sent,
            rows_in_chunk(),
        ).add(rows_in_chunk()(chunk)),
{
    assert(sent.push(chunk).drop_last() =~= sent);
}

/// Adds an entry to the buffer of its worker, and returns how many wait there.
#[inline(always)]
fn put_entry(
    buffers: &mut Vec<Vec<Returned>>,
    owner: usize,
    entry: Returned,
    Ghost(worker_count): Ghost<int>,
) -> (count: usize)
    requires
        are_buffers(old(buffers)@, worker_count),
        owner < worker_count,
        is_entry_for(entry, owner as int, worker_count),
    ensures
        are_buffers(final(buffers)@, worker_count),
        count == final(buffers)[owner as int]@.len(),
        rows_of_items(final(buffers)@, rows_in_buffer()) == rows_of_items(
            old(buffers)@,
            rows_in_buffer(),
        ).insert(row_of(all_places(), entry)),
{
    let ghost before = buffers@;
    let ghost given = before[owner as int]@;
    assert(are_entries_for(given, owner as int, worker_count));
    let buffer = &mut buffers[owner];
    buffer.push(entry);
    let count = buffer.len();
    proof {
        let after = buffers@;
        let row = row_of(all_places(), entry);
        let more = Multiset::<Row>::empty().insert(row);
        assert(after[owner as int]@ == given.push(entry));
        assert(after =~= before.update(owner as int, after[owner as int]));
        one_more_entry(all_places(), given, entry);
        assert(rows_in_buffer()(after[owner as int]) =~= rows_in_buffer()(
            before[owner as int],
        ).add(more));
        one_item_gets_more(before, after, owner as int, rows_in_buffer(), more);
        assert(rows_of_items(before, rows_in_buffer()).add(more) =~= rows_of_items(
            before,
            rows_in_buffer(),
        ).insert(row));
        assert forall|w: int| 0 <= w < after.len() implies are_entries_for(
            (#[trigger] after[w])@,
            w,
            worker_count,
        ) by {
            assert(are_entries_for(before[w]@, w, worker_count));
            if w == owner {
                assert forall|i: int| 0 <= i < after[w]@.len() implies is_entry_for(
                    #[trigger] after[w]@[i],
                    w,
                    worker_count,
                ) by {
                    if i < given.len() {
                        assert(after[w]@[i] == given[i]);
                    }
                }
            } else {
                assert(after[w] == before[w]);
            }
        }
    }
    count
}

/// Sends the entries that wait for one worker.
fn send_chunk(
    buffers: &mut Vec<Vec<Returned>>,
    owner: usize,
    capacity: usize,
    sender: &mut dyn Sender<ReturnChunk>,
    Ghost(worker_count): Ghost<int>,
) -> (result: UnaryResult<Ghost<ReturnChunk>>)
    requires
        are_buffers(old(buffers)@, worker_count),
        owner < old(buffers).len(),
    ensures
        result matches Ok(chunk) ==> {
            &&& final(sender).sent() == old(sender).sent().push(chunk@)
            &&& chunk@.is_right(worker_count)
            &&& are_buffers(final(buffers)@, worker_count)
            &&& final(buffers)@ == old(buffers)@.update(
                owner as int,
                final(buffers)@[owner as int],
            )
            &&& final(buffers)@[owner as int]@.len() == 0
            &&& rows_of_items(final(buffers)@, rows_in_buffer()).add(rows_in_chunk()(chunk@))
                == rows_of_items(old(buffers)@, rows_in_buffer())
        },
{
    let ghost before = buffers@;
    let mut entries: Vec<Returned> = Vec::with_capacity(capacity);
    core::mem::swap(&mut buffers[owner], &mut entries);
    let chunk = ReturnChunk { owner, entries };
    let ghost sent_chunk = chunk;
    proof {
        let after = buffers@;
        let more = rows_in_chunk()(chunk);
        assert(are_entries_for(before[owner as int]@, owner as int, worker_count));
        assert(after =~= before.update(owner as int, after[owner as int]));
        assert(before =~= after.update(owner as int, before[owner as int]));
        assert(rows_in_buffer()(after[owner as int]) =~= Multiset::<Row>::empty());
        assert(rows_in_buffer()(before[owner as int]) =~= rows_in_buffer()(
            after[owner as int],
        ).add(more));
        one_item_gets_more(after, before, owner as int, rows_in_buffer(), more);
        assert forall|w: int| 0 <= w < after.len() implies are_entries_for(
            (#[trigger] after[w])@,
            w,
            worker_count,
        ) by {
            if w != owner {
                assert(after[w] == before[w]);
            }
        }
    }
    sender.send(chunk)?;
    Ok(Ghost(sent_chunk))
}

/// Chunks and buffers together have the rows `all`.
spec fn have_rows(
    sent: Seq<ReturnChunk>,
    buffers: Seq<Vec<Returned>>,
    worker_count: int,
    all: Rows,
) -> bool {
    &&& are_chunks(sent, worker_count)
    &&& are_buffers(buffers, worker_count)
    &&& rows_of_items(sent, rows_in_chunk()).add(rows_of_items(buffers, rows_in_buffer())) == all
}

/// Sending a chunk changes nothing about the rows.
proof fn rows_are_sent(
    sent: Seq<ReturnChunk>,
    before: Seq<Vec<Returned>>,
    chunk: ReturnChunk,
    after: Seq<Vec<Returned>>,
    worker_count: int,
    all: Rows,
)
    requires
        have_rows(sent, before, worker_count, all),
        chunk.is_right(worker_count),
        are_buffers(after, worker_count),
        rows_of_items(after, rows_in_buffer()).add(rows_in_chunk()(chunk)) == rows_of_items(
            before,
            rows_in_buffer(),
        ),
    ensures
        have_rows(sent.push(chunk), after, worker_count, all),
{
    rows_of_one_more_chunk(sent, chunk);
    let sent_rows = rows_of_items(sent, rows_in_chunk());
    let waiting = rows_of_items(after, rows_in_buffer());
    assert(sent_rows.add(rows_in_chunk()(chunk)).add(waiting) =~= sent_rows.add(
        waiting.add(rows_in_chunk()(chunk)),
    ));
    let more = sent.push(chunk);
    assert forall|i: int| 0 <= i < more.len() implies (#[trigger] more[i]).is_right(
        worker_count,
    ) by {
        if i < sent.len() {
            assert(more[i] == sent[i]);
        }
    }
}

/// The digits of an amount are what is read of it as an integer.
proof fn digits_are_the_amount(batch: RecordBatch, with_digits: RecordBatch, i: int, digits: Option<i64>)
    requires
        batch.column_types() == return_types(),
        0 <= i < batch.rows().len(),
        value_or_null(digits) == reinterpret(batch.rows()[i][2], return_types()[2], Type::Int64),
    ensures
        batch.rows()[i][2] == amount_value(digits is Some, digits.unwrap_or(0) as int),
{
    batch.values_have_their_types();
    assert(batch.column_types()[2] == return_types()[2]);
    assert(sql_semantics::pipeline::column_type::is_null_or_value(
        batch.rows()[i],
        2,
        batch.column_types()[2],
    ));
}

/// Sends the returns of a batch on, or lets them wait.
fn split_batch(
    batch: &RecordBatch,
    table: &AddressTable,
    buffers: &mut Vec<Vec<Returned>>,
    worker_count: usize,
    sender: &mut dyn Sender<ReturnChunk>,
    Ghost(states): Ghost<Rows>,
    Ghost(sent_earlier): Ghost<Seq<ReturnChunk>>,
    Ghost(all): Ghost<Rows>,
) -> (result: UnaryResult<Ghost<Seq<ReturnChunk>>>)
    requires
        worker_count > 0,
        batch.column_types() == return_types(),
        table.are_states_of(states),
        are_address_rows(states),
        have_rows(sent_earlier, old(buffers)@, worker_count as int, all),
    ensures
        result matches Ok(sent) ==> {
            &&& final(sender).sent() == old(sender).sent() + sent@
            &&& have_rows(
                sent_earlier + sent@,
                final(buffers)@,
                worker_count as int,
                all.add(joined_rows_in(states)(*batch)),
            )
        },
{
    let ghost rows = batch.rows();
    let ghost sent_before = sender.sent();
    let ghost mut sent = Seq::<ReturnChunk>::empty();
    let with_digits = batch.reinterpret_column(2, Type::Int64)?;
    let addresses = batch.read_column::<i32>(0);
    let customers = batch.read_column::<i32>(1);
    let amounts = with_digits.read_column::<i64>(2);
    let row_count = batch.count_rows();
    proof {
        batch.values_have_their_types();
        assert(sent_before + sent =~= sent_before);
        assert(sent_earlier + sent =~= sent_earlier);
        no_returns_have_no_rows(states);
        assert(rows.take(0).to_multiset() =~= Multiset::<Row>::empty());
        assert(all.add(Multiset::<Row>::empty()) =~= all);
        assert forall|i: int| 0 <= i < rows.len() implies (#[trigger] rows[i])[2] == amount_value(
            amounts@[i] is Some,
            amounts@[i].unwrap_or(0) as int,
        ) by {
            let digits = reinterpret(rows[i][2], return_types()[2], Type::Int64);
            assert(batch.column_types()[2] == return_types()[2]);
            assert(with_digits.rows()[i] == rows[i].update(2, digits));
            assert(with_digits.rows()[i][2] == digits);
            assert(value_or_null(amounts@[i]) == with_digits.rows()[i][2]);
            digits_are_the_amount(*batch, with_digits, i, amounts@[i]);
        }
    }
    for i in 0..row_count
        invariant
            worker_count > 0,
            rows == batch.rows(),
            row_count == rows.len(),
            addresses@.len() == rows.len(),
            customers@.len() == rows.len(),
            amounts@.len() == rows.len(),
            forall|row: int|
                0 <= row < rows.len() ==> {
                    &&& (#[trigger] rows[row]).len() == 4
                    &&& rows[row][0] == value_or_null(addresses@[row])
                    &&& rows[row][1] == value_or_null(customers@[row])
                    &&& rows[row][2] == amount_value(
                        amounts@[row] is Some,
                        amounts@[row].unwrap_or(0) as int,
                    )
                },
            table.are_states_of(states),
            are_address_rows(states),
            sender.sent() == sent_before + sent,
            have_rows(
                sent_earlier + sent,
                buffers@,
                worker_count as int,
                all.add(join_with_states(states, rows.take(i as int).to_multiset())),
            ),
    {
        let ghost row = rows[i as int];
        let ghost seen = rows.take(i as int).to_multiset();
        let ghost joined = join_with_states(states, seen);
        proof {
            let one = Multiset::singleton(row);
            assert(rows.take(i + 1) =~= rows.take(i as int).push(row));
            assert(rows.take(i + 1).to_multiset() =~= seen.add(one));
            join_both_returned(states, seen, one);
        }
        let Some(address) = addresses.read(i) else {
            proof {
                one_return_is_looked_up(None, states, row);
                assert(joined.add(joined_return(None, row)) =~= joined);
            }
            continue;
        };
        let found = table.find(address, Ghost(states));
        proof {
            one_return_is_looked_up(found, states, row);
        }
        let Some(state) = found else {
            assert(joined.add(joined_return(None, row)) =~= joined);
            continue;
        };
        let customer = match customers.read(i) {
            Some(key) => {
                if key < 0 {
                    return Err(create_error("a customer has a key below zero"));
                }
                key as u32 + 1
            },
            None => 0,
        };
        let (amount, has_amount) = match amounts.read(i) {
            Some(digits) => {
                if digits < i32::MIN as i64 || digits > i32::MAX as i64 {
                    return Err(create_error("an amount has too many digits"));
                }
                (digits as i32, true)
            },
            None => (0, false),
        };
        let owner = customer as usize % worker_count;
        let entry = Returned { customer, amount, state, has_amount };
        let ghost waiting = buffers@;
        proof {
            assert(is_state_of(states, address as int, Some(state)));
        }
        let count = put_entry(buffers, owner, entry, Ghost(worker_count as int));
        proof {
            let made = row_of(all_places(), entry);
            assert(all_places().number_at(customer as int) == customer);
            assert(made =~= seq![state_value(state), row[1], row[2]]);
            let before = rows_of_items(sent_earlier + sent, rows_in_chunk());
            let waited = rows_of_items(waiting, rows_in_buffer());
            assert(joined.add(joined_return(Some(state), row)) =~= joined.insert(made));
            assert(before.add(waited.insert(made)) =~= before.add(waited).insert(made));
            assert(all.add(joined).insert(made) =~= all.add(joined.insert(made)));
        }
        if count >= CHUNK_SIZE {
            let ghost before = buffers@;
            let chunk = send_chunk(buffers, owner, CHUNK_SIZE, sender, Ghost(worker_count as int))?;
            proof {
                rows_are_sent(
                    sent_earlier + sent,
                    before,
                    chunk@,
                    buffers@,
                    worker_count as int,
                    all.add(join_with_states(states, rows.take(i + 1).to_multiset())),
                );
                assert((sent_earlier + sent).push(chunk@) =~= sent_earlier + sent.push(chunk@));
                assert((sent_before + sent).push(chunk@) =~= sent_before + sent.push(chunk@));
                sent = sent.push(chunk@);
            }
        }
    }
    assert(rows.take(rows.len() as int) =~= rows);
    Ok(Ghost(sent))
}

/// Whether each address has a key or NULL, and one more column.
pub open spec fn are_address_rows(states: Rows) -> bool {
    forall|row: Row| #[trigger]
        states.count(row) > 0 ==> row.len() == 2 && (row[0] is Integer || row[0] is Null)
}

proof fn no_returns_have_no_rows(states: Rows)
    ensures
        join_with_states(states, Multiset::empty()) == Multiset::<Row>::empty(),
{
    let nothing = Multiset::<Row>::empty();
    let conditions = super::plan_parts::is_address_of_return();
    sql_semantics::facts::joined_rows::nothing_matches(states, nothing, conditions);
    assert(join_with_states(states, nothing) =~= nothing);
}

/// Sends all entries that wait.
fn send_all_chunks(
    buffers: &mut Vec<Vec<Returned>>,
    sender: &mut dyn Sender<ReturnChunk>,
    Ghost(worker_count): Ghost<int>,
    Ghost(sent_earlier): Ghost<Seq<ReturnChunk>>,
    Ghost(all): Ghost<Rows>,
) -> (result: UnaryResult<Ghost<Seq<ReturnChunk>>>)
    requires
        have_rows(sent_earlier, old(buffers)@, worker_count, all),
    ensures
        result matches Ok(sent) ==> {
            &&& final(sender).sent() == old(sender).sent() + sent@
            &&& have_rows(sent_earlier + sent@, final(buffers)@, worker_count, all)
            &&& rows_of_items(final(buffers)@, rows_in_buffer()) == Multiset::<Row>::empty()
        },
{
    let ghost sent_before = sender.sent();
    let ghost mut sent = Seq::<ReturnChunk>::empty();
    let buffer_count = buffers.len();
    assert(sent_before + sent =~= sent_before);
    assert(sent_earlier + sent =~= sent_earlier);
    for owner in 0..buffer_count
        invariant
            buffer_count == buffers.len(),
            sender.sent() == sent_before + sent,
            have_rows(sent_earlier + sent, buffers@, worker_count, all),
            forall|w: int| 0 <= w < owner ==> (#[trigger] buffers[w])@.len() == 0,
    {
        let ghost before = buffers@;
        if buffers[owner].len() > 0 {
            let chunk = send_chunk(buffers, owner, 0, sender, Ghost(worker_count))?;
            proof {
                rows_are_sent(sent_earlier + sent, before, chunk@, buffers@, worker_count, all);
                assert((sent_earlier + sent).push(chunk@) =~= sent_earlier + sent.push(chunk@));
                assert((sent_before + sent).push(chunk@) =~= sent_before + sent.push(chunk@));
                sent = sent.push(chunk@);
            }
        }
        assert forall|w: int| 0 <= w < owner + 1 implies (#[trigger] buffers[w])@.len() == 0 by {
            if w < owner {
                assert(buffers[w] == before[w]);
            }
        }
    }
    proof {
        empty_buffers_have_no_rows(buffers@);
    }
    Ok(Ghost(sent))
}

pub struct SplitReturns {
    /// The states of the addresses, or why they could not be read.
    table: Result<AddressTable, UnaryError>,
    buffers: Vec<Vec<Returned>>,
    worker_count: usize,
    /// Whether a batch came.
    has_batches: bool,
    states: Ghost<Rows>,
    history: Ghost<Seq<Taken<RecordBatch, ReturnChunk>>>,
}

impl SplitReturns {
    pub fn create(parts: AllSent<StatePart>, worker_count: usize, states: Ghost<Rows>) -> (operator:
        Self)
        requires
            worker_count > 0,
            are_right_parts(parts@),
            rows_of_items(parts@, states_in_part()) == states@,
            are_address_rows(states@),
        ensures
            operator.invariant(),
            operator.definition() == splits_returns(states@, worker_count as int),
            operator.history() == Seq::<Taken<RecordBatch, ReturnChunk>>::empty(),
    {
        let operator = SplitReturns {
            table: AddressTable::create(parts),
            buffers: create_buffers(worker_count),
            worker_count,
            has_batches: false,
            states,
            history: Ghost(Seq::empty()),
        };
        proof {
            assert(items_sent(operator.history@) =~= Seq::empty());
            assert(items_taken(operator.history@) =~= Seq::empty());
            let nothing = Multiset::<Row>::empty();
            assert(nothing.add(nothing) =~= nothing);
        }
        operator
    }

    spec fn rows_taken(&self) -> Rows {
        rows_of_items(items_taken(self.history@), joined_rows_in(self.states@))
    }

    proof fn sends_what_is_defined(&self)
        requires
            self.invariant(),
        ensures
            (self.definition().allows)(self.history(), false),
    {
    }
}

impl operator::UnarySpecImpl<RecordBatch, ReturnChunk> for SplitReturns {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, ReturnChunk> {
        splits_returns(self.states@, self.worker_count as int)
    }

    closed spec fn invariant(&self) -> bool {
        &&& self.worker_count > 0
        &&& self.has_batches == (self.history@.len() > 0)
        &&& are_address_rows(self.states@)
        &&& self.table matches Ok(table) ==> table.are_states_of(self.states@)
        &&& have_rows(
            items_sent(self.history@),
            self.buffers@,
            self.worker_count as int,
            self.rows_taken(),
        )
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, ReturnChunk>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

impl Unary<RecordBatch, ReturnChunk> for SplitReturns {
    fn ready_for_more_work(&mut self) -> bool {
        true
    }

    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<ReturnChunk>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        let sent = match &self.table {
            Ok(table) => split_batch(
                &batch,
                table,
                &mut self.buffers,
                self.worker_count,
                sender,
                self.states,
                Ghost(items_sent(before.history@)),
                Ghost(before.rows_taken()),
            )?,
            Err(_) => {
                return Err(create_error("the states of the addresses could not be read"));
            },
        };
        self.has_batches = true;
        self.history = Ghost(before.history@.push(Taken { item: batch, sent: sent@ }));
        proof {
            assert(sent_between(old(sender).sent(), sender.sent()) =~= sent@);
            taking_in_and_sending_goes_on(before.history@, batch, sent@);
            let taken = items_taken(before.history@);
            assert(taken.push(batch).drop_last() =~= taken);
        }
        Ok(())
    }

    fn run(&mut self, sender: &mut dyn Sender<ReturnChunk>, io: &mut OperatorIO) -> UnaryResult<
        WorkStatus,
    > {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(WorkStatus::Pending)
    }

    /// Sends the entries that still wait.
    fn finish(&mut self, sender: &mut dyn Sender<ReturnChunk>) -> (result: UnaryResult<bool>)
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
        if self.table.is_err() {
            return Err(create_error("the states of the addresses could not be read"));
        }
        if !self.has_batches {
            proof {
                let sent_rows = rows_of_items(items_sent(self.history@), rows_in_chunk());
                let waiting = rows_of_items(self.buffers@, rows_in_buffer());
                assert(items_taken(self.history@) =~= Seq::empty());
                assert(self.rows_taken() == Multiset::<Row>::empty());
                assert(sent_rows =~= Multiset::<Row>::empty()) by {
                    assert forall|row: Row| sent_rows.count(row) == 0 by {
                        assert(sent_rows.add(waiting).count(row) == 0);
                    }
                }
            }
            return Ok(true);
        }
        let sent = send_all_chunks(
            &mut self.buffers,
            sender,
            Ghost(self.worker_count as int),
            Ghost(items_sent(before.history@)),
            Ghost(before.rows_taken()),
        )?;
        self.history = Ghost(continue_history(before.history@, sent@));
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= sent@);
            sending_goes_on(before.history@, sent@);
            let all_sent = rows_of_items(items_sent(self.history@), rows_in_chunk());
            assert(all_sent.add(Multiset::<Row>::empty()) =~= all_sent);
        }
        Ok(true)
    }
}

pub proof fn split_returns_is_proved()
    ensures
        is_proved::<RecordBatch, ReturnChunk, SplitReturns>(),
{
    assert forall|operator: SplitReturns| #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(
        operator.history(),
        false,
    ) by {
        operator.sends_what_is_defined();
    }
}

} // verus!
