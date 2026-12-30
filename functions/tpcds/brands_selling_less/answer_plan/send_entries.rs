//! The operator that reads the sales or the returns of one kind that a worker gets, once the
//! items and the dates are there. It keeps the rows that are needed, and sends what is read of
//! each to the worker that has the ids of its item. Entries for one worker wait together until
//! there are enough for a chunk.

use super::date_bounds::DateBounds;
use super::entries::{
    Entry, EntryChunk, PackedEntry, amount_or_null, are_entries_for, is_entry_of, is_packed,
    number_or_null, pack_entry, rows_in_chunk, unpack,
};
use super::item_owners::ItemOwners;
use super::read_rows::{
    Lookups, digits_are_the_amount, is_read_row, is_return_row, is_sale_row, return_types,
    sale_types, types_of,
};
use super::row_sets::one_more_row_is_kept_or_not;
use super::tables::{are_tables_of, category_value};
use super::wanted::{
    Wanted, can_be_wanted, has_item_of, has_wanted_item, is_date_in, is_row_for, is_wanted,
    is_wanted_row, row_has_one_owner,
};
use super::year_flags::{are_years_of, dates_in_years};
use arrow_array::RecordBatch;
use dispatch::{OperatorIO, Sender, Unary, UnaryError, UnaryResult, WorkStatus};
use planner::types::Type;
use sql_semantics::facts::arrivals::{rows_in, sending_goes_on, taking_in_and_sending_goes_on};
use sql_semantics::facts::row_bags::{one_item_gets_more, rows_of_both, rows_of_items};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain_after::AllSent;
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

/// How many entries for one worker wait before they are sent.
pub const CHUNK_SIZE: usize = 4096;

/// The rows of a batch that are needed.
pub open spec fn wanted_rows_in(wanted: Wanted, kind: int) -> spec_fn(RecordBatch) -> Rows {
    |batch: RecordBatch| rows_in()(batch).filter(is_wanted(wanted, kind))
}

/// Whether each chunk is right, and has rows of `kind`.
pub open spec fn are_chunks(chunks: Seq<EntryChunk>, kind: int, wanted: Wanted) -> bool {
    forall|i: int|
        0 <= i < chunks.len() ==> (#[trigger] chunks[i]).is_right(wanted) && chunks[i].kind == kind
}

/// Sends every row it took in that is needed once, in a chunk for the worker that needs it.
/// When it is not finished, some of them can still wait. When it is finished, each key says
/// which ids and which year a row has.
pub open spec fn sends_entries(wanted: Wanted, kind: int) -> OperatorDefinition<
    RecordBatch,
    EntryChunk,
> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, item: RecordBatch|
            {
                &&& item.column_types() == types_of(kind)
                &&& forall|i: int|
                    0 <= i < item.rows().len() ==> is_read_row(kind, #[trigger] item.rows()[i])
            },
        allows: |history: Seq<Taken<RecordBatch, EntryChunk>>, is_finished: bool|
            {
                let sent = items_sent(history);
                &&& are_chunks(sent, kind, wanted)
                &&& is_finished ==> wanted.has_one_per_key() && rows_of_items(sent, rows_in_chunk())
                    == rows_of_items(items_taken(history), wanted_rows_in(wanted, kind))
            },
    }
}

/// The entries that wait to be sent to one worker.
pub struct EntryBuffer {
    pub packed: Vec<PackedEntry>,
    pub entries: Ghost<Seq<Entry>>,
    /// The row of each entry.
    pub rows: Ghost<Seq<Row>>,
}

/// The rows of a buffer.
pub open spec fn rows_in_buffer() -> spec_fn(EntryBuffer) -> Rows {
    |buffer: EntryBuffer| buffer.rows@.to_multiset()
}

/// Whether a buffer has entries, packed, of rows that `owner` needs.
pub open spec fn is_buffer_of(buffer: EntryBuffer, kind: int, owner: int, wanted: Wanted) -> bool {
    &&& are_entries_for(buffer.entries@, buffer.rows@, kind, owner, wanted)
    &&& is_packed(buffer.packed@, buffer.entries@)
}

/// Whether there is a buffer for each worker, with entries for rows that the worker needs.
pub open spec fn are_buffers(buffers: Seq<EntryBuffer>, kind: int, wanted: Wanted) -> bool {
    &&& buffers.len() == wanted.worker_count
    &&& forall|w: int|
        0 <= w < buffers.len() ==> is_buffer_of(#[trigger] buffers[w], kind, w, wanted)
}

/// Buffers without entries have no rows.
proof fn empty_buffers_have_no_rows(buffers: Seq<EntryBuffer>)
    requires
        forall|w: int| 0 <= w < buffers.len() ==> (#[trigger] buffers[w]).rows@.len() == 0,
    ensures
        rows_of_items(buffers, rows_in_buffer()) == Multiset::<Row>::empty(),
    decreases buffers.len(),
{
    if buffers.len() > 0 {
        let earlier = buffers.drop_last();
        assert forall|w: int| 0 <= w < earlier.len() implies (#[trigger] earlier[w]).rows@.len()
            == 0 by {
            assert(earlier[w] == buffers[w]);
        }
        empty_buffers_have_no_rows(earlier);
        assert(buffers.last() == buffers[buffers.len() - 1]);
        assert(rows_in_buffer()(buffers.last()) =~= Multiset::<Row>::empty());
    }
}

/// A buffer for each worker, without entries.
fn create_buffers(worker_count: usize, Ghost(kind): Ghost<int>, Ghost(wanted): Ghost<Wanted>) -> (buffers:
    Vec<EntryBuffer>)
    requires
        worker_count == wanted.worker_count,
    ensures
        are_buffers(buffers@, kind, wanted),
        rows_of_items(buffers@, rows_in_buffer()) == Multiset::<Row>::empty(),
{
    let mut buffers = Vec::with_capacity(worker_count);
    for worker in 0..worker_count
        invariant
            buffers@.len() == worker,
            forall|w: int|
                0 <= w < buffers@.len() ==> (#[trigger] buffers@[w]).packed@.len() == 0
                    && buffers@[w].entries@.len() == 0
                    && buffers@[w].rows@.len() == 0,
    {
        buffers.push(EntryBuffer {
            packed: Vec::new(),
            entries: Ghost(Seq::empty()),
            rows: Ghost(Seq::empty()),
        });
    }
    proof {
        empty_buffers_have_no_rows(buffers@);
    }
    buffers
}

/// One more chunk that was sent.
proof fn rows_of_one_more_chunk(sent: Seq<EntryChunk>, chunk: EntryChunk)
    ensures
        rows_of_items(sent.push(chunk), rows_in_chunk()) == rows_of_items(sent, rows_in_chunk()).add(
            rows_in_chunk()(chunk),
        ),
{
    assert(sent.push(chunk).drop_last() =~= sent);
}

/// All chunks of two lists are right if those of each are.
proof fn chunks_of_both_are_right(
    first: Seq<EntryChunk>,
    second: Seq<EntryChunk>,
    kind: int,
    wanted: Wanted,
)
    requires
        are_chunks(first, kind, wanted),
        are_chunks(second, kind, wanted),
    ensures
        are_chunks(first + second, kind, wanted),
{
    let both = first + second;
    assert forall|i: int| 0 <= i < both.len() implies (#[trigger] both[i]).is_right(wanted)
        && both[i].kind == kind by {
        if i < first.len() {
            assert(both[i] == first[i]);
        } else {
            assert(both[i] == second[i - first.len()]);
        }
    }
}

/// Adds an entry to the buffer of its worker, and returns how many entries wait there.
#[inline(always)]
fn put_entry(
    buffers: &mut Vec<EntryBuffer>,
    owner: usize,
    packed: PackedEntry,
    Ghost(entry): Ghost<Entry>,
    Ghost(row): Ghost<Row>,
    Ghost(kind): Ghost<int>,
    Ghost(wanted): Ghost<Wanted>,
) -> (count: usize)
    requires
        are_buffers(old(buffers)@, kind, wanted),
        owner < wanted.worker_count,
        unpack(packed) == entry,
        is_entry_of(entry, kind, row, wanted),
        is_row_for(wanted, kind, owner as int, row),
    ensures
        are_buffers(final(buffers)@, kind, wanted),
        count == final(buffers)[owner as int].entries@.len(),
        rows_of_items(final(buffers)@, rows_in_buffer()) == rows_of_items(
            old(buffers)@,
            rows_in_buffer(),
        ).insert(row),
{
    let ghost before = buffers@;
    let ghost given = before[owner as int];
    assert(are_entries_for(given.entries@, given.rows@, kind, owner as int, wanted));
    let buffer = &mut buffers[owner];
    buffer.packed.push(packed);
    buffer.entries = Ghost(buffer.entries@.push(entry));
    buffer.rows = Ghost(buffer.rows@.push(row));
    let count = buffer.packed.len();
    proof {
        let after = buffers@;
        let more = Multiset::<Row>::empty().insert(row);
        assert(after =~= before.update(owner as int, after[owner as int]));
        assert(rows_in_buffer()(after[owner as int]) =~= rows_in_buffer()(given).add(more));
        one_item_gets_more(before, after, owner as int, rows_in_buffer(), more);
        assert(rows_of_items(before, rows_in_buffer()).add(more) =~= rows_of_items(
            before,
            rows_in_buffer(),
        ).insert(row));
        assert forall|w: int| 0 <= w < after.len() implies is_buffer_of(#[trigger] after[w], kind, w, wanted) by {
            if w != owner {
                assert(after[w] == before[w]);
            } else {
                assert forall|i: int| 0 <= i < after[w].entries@.len() implies is_entry_of(
                    #[trigger] after[w].entries@[i],
                    kind,
                    after[w].rows@[i],
                    wanted,
                ) && is_row_for(wanted, kind, w, after[w].rows@[i]) by {
                    if i < given.entries@.len() {
                        assert(is_entry_of(given.entries@[i], kind, given.rows@[i], wanted));
                    }
                }
                assert forall|i: int| 0 <= i < after[w].packed@.len() implies unpack(
                    #[trigger] after[w].packed@[i],
                ) == after[w].entries@[i] by {
                    if i < given.packed@.len() {
                        assert(unpack(given.packed@[i]) == given.entries@[i]);
                    }
                }
            }
        }
    }
    count
}

/// Sends the entries that wait for one worker as a chunk. The buffer then has room for
/// `capacity` entries.
fn send_chunk(
    buffers: &mut Vec<EntryBuffer>,
    owner: usize,
    kind: usize,
    capacity: usize,
    sender: &mut dyn Sender<EntryChunk>,
    Ghost(wanted): Ghost<Wanted>,
) -> (result: UnaryResult<Ghost<EntryChunk>>)
    requires
        are_buffers(old(buffers)@, kind as int, wanted),
        owner < old(buffers).len(),
        kind < 6,
        wanted.has_one_per_key(),
    ensures
        result matches Ok(chunk) ==> {
            &&& final(sender).sent() == old(sender).sent().push(chunk@)
            &&& chunk@.is_right(wanted)
            &&& chunk@.kind == kind
            &&& are_buffers(final(buffers)@, kind as int, wanted)
            &&& final(buffers)@ == old(buffers)@.update(
                owner as int,
                final(buffers)@[owner as int],
            )
            &&& final(buffers)@[owner as int].rows@.len() == 0
            &&& rows_of_items(final(buffers)@, rows_in_buffer()).add(rows_in_chunk()(chunk@))
                == rows_of_items(old(buffers)@, rows_in_buffer())
        },
{
    let ghost before = buffers@;
    let mut buffer = EntryBuffer {
        packed: Vec::with_capacity(capacity),
        entries: Ghost(Seq::empty()),
        rows: Ghost(Seq::empty()),
    };
    core::mem::swap(&mut buffers[owner], &mut buffer);
    let chunk = EntryChunk {
        owner,
        kind,
        packed: buffer.packed,
        entries: buffer.entries,
        rows: buffer.rows,
    };
    let ghost sent_chunk = chunk;
    proof {
        let after = buffers@;
        let more = rows_in_chunk()(chunk);
        assert(after =~= before.update(owner as int, after[owner as int]));
        assert(before =~= after.update(owner as int, before[owner as int]));
        assert(rows_in_buffer()(after[owner as int]) =~= Multiset::<Row>::empty());
        assert(rows_in_buffer()(before[owner as int]) =~= rows_in_buffer()(after[owner as int]).add(
            more,
        ));
        one_item_gets_more(after, before, owner as int, rows_in_buffer(), more);
        assert(is_buffer_of(before[owner as int], kind as int, owner as int, wanted));
        assert forall|w: int| 0 <= w < after.len() implies is_buffer_of(#[trigger] after[w], kind as int, w, wanted) by {
            if w != owner {
                assert(after[w] == before[w]);
            }
        }
    }
    sender.send(chunk)?;
    Ok(Ghost(sent_chunk))
}

/// Puts an entry in the buffer of the worker that needs its row, and sends the entries of that
/// buffer if they are enough for a chunk.
#[inline(always)]
fn add_entry(
    buffers: &mut Vec<EntryBuffer>,
    owner: usize,
    entry: Entry,
    kind: usize,
    sender: &mut dyn Sender<EntryChunk>,
    Ghost(row): Ghost<Row>,
    Ghost(wanted): Ghost<Wanted>,
) -> (result: UnaryResult<Ghost<Seq<EntryChunk>>>)
    requires
        are_buffers(old(buffers)@, kind as int, wanted),
        kind < 6,
        wanted.has_one_per_key(),
        owner < wanted.worker_count,
        is_entry_of(entry, kind as int, row, wanted),
        is_row_for(wanted, kind as int, owner as int, row),
    ensures
        result matches Ok(sent) ==> {
            &&& final(sender).sent() == old(sender).sent() + sent@
            &&& are_chunks(sent@, kind as int, wanted)
            &&& are_buffers(final(buffers)@, kind as int, wanted)
            &&& rows_of_items(sent@, rows_in_chunk()).add(
                rows_of_items(final(buffers)@, rows_in_buffer()),
            ) == rows_of_items(old(buffers)@, rows_in_buffer()).insert(row)
        },
{
    let ghost nothing = Multiset::<Row>::empty();
    let ghost sent_before = sender.sent();
    let Some(packed) = pack_entry(&entry) else {
        return Err(create_error("a sale or a return has a number that an entry has no room for"));
    };
    let count = put_entry(
        buffers,
        owner,
        packed,
        Ghost(entry),
        Ghost(row),
        Ghost(kind as int),
        Ghost(wanted),
    );
    let ghost waiting = rows_of_items(buffers@, rows_in_buffer());
    if count < CHUNK_SIZE {
        proof {
            assert(sent_before + Seq::<EntryChunk>::empty() =~= sent_before);
            assert(nothing.add(waiting) =~= waiting);
        }
        return Ok(Ghost(Seq::empty()));
    }
    let chunk = send_chunk(buffers, owner, kind, CHUNK_SIZE, sender, Ghost(wanted))?;
    let ghost sent = seq![chunk@];
    proof {
        let chunk_rows = rows_in_chunk()(chunk@);
        let waiting_after = rows_of_items(buffers@, rows_in_buffer());
        assert(sent_before + sent =~= sent_before.push(chunk@));
        rows_of_one_more_chunk(Seq::empty(), chunk@);
        assert(Seq::<EntryChunk>::empty().push(chunk@) =~= sent);
        assert(nothing.add(chunk_rows).add(waiting_after) =~= waiting_after.add(chunk_rows));
    }
    Ok(Ghost(sent))
}

/// What is true while the rows of a batch are split, after the first `done` rows.
spec fn is_split(
    rows: Seq<Row>,
    done: int,
    pending: Rows,
    sent: Seq<EntryChunk>,
    buffers: Seq<EntryBuffer>,
    kind: int,
    wanted: Wanted,
) -> bool {
    &&& are_buffers(buffers, kind, wanted)
    &&& are_chunks(sent, kind, wanted)
    &&& rows_of_items(sent, rows_in_chunk()).add(rows_of_items(buffers, rows_in_buffer()))
        == pending.add(rows.take(done).to_multiset().filter(is_wanted(wanted, kind)))
}

/// Nothing is split before the first row.
proof fn nothing_is_split_at_first(
    rows: Seq<Row>,
    buffers: Seq<EntryBuffer>,
    kind: int,
    wanted: Wanted,
)
    requires
        are_buffers(buffers, kind, wanted),
    ensures
        is_split(
            rows,
            0,
            rows_of_items(buffers, rows_in_buffer()),
            Seq::empty(),
            buffers,
            kind,
            wanted,
        ),
{
    let nothing = Multiset::<Row>::empty();
    let pending = rows_of_items(buffers, rows_in_buffer());
    assert(rows.take(0) =~= Seq::empty());
    assert(rows.take(0).to_multiset() =~= nothing);
    assert(nothing.filter(is_wanted(wanted, kind)) =~= nothing);
    assert(nothing.add(pending) =~= pending.add(nothing));
}

/// A row that is not needed is left out.
proof fn other_row_is_left_out(
    rows: Seq<Row>,
    done: int,
    pending: Rows,
    sent: Seq<EntryChunk>,
    buffers: Seq<EntryBuffer>,
    kind: int,
    wanted: Wanted,
)
    requires
        0 <= done < rows.len(),
        is_split(rows, done, pending, sent, buffers, kind, wanted),
        !is_wanted_row(wanted, kind, rows[done]),
    ensures
        is_split(rows, done + 1, pending, sent, buffers, kind, wanted),
{
    one_more_row_is_kept_or_not(rows, done, is_wanted(wanted, kind));
}

/// A row that is needed is in a chunk or in a buffer after it was added.
proof fn needed_row_is_added(
    rows: Seq<Row>,
    done: int,
    pending: Rows,
    sent: Seq<EntryChunk>,
    buffers: Seq<EntryBuffer>,
    more: Seq<EntryChunk>,
    buffers_after: Seq<EntryBuffer>,
    kind: int,
    wanted: Wanted,
)
    requires
        0 <= done < rows.len(),
        is_split(rows, done, pending, sent, buffers, kind, wanted),
        is_wanted_row(wanted, kind, rows[done]),
        are_chunks(more, kind, wanted),
        are_buffers(buffers_after, kind, wanted),
        rows_of_items(more, rows_in_chunk()).add(rows_of_items(buffers_after, rows_in_buffer()))
            == rows_of_items(buffers, rows_in_buffer()).insert(rows[done]),
    ensures
        is_split(rows, done + 1, pending, sent + more, buffers_after, kind, wanted),
{
    let row = rows[done];
    let kept = rows.take(done).to_multiset().filter(is_wanted(wanted, kind));
    one_more_row_is_kept_or_not(rows, done, is_wanted(wanted, kind));
    rows_of_both(sent, more, rows_in_chunk());
    chunks_of_both_are_right(sent, more, kind, wanted);
    let sent_rows = rows_of_items(sent, rows_in_chunk());
    let more_rows = rows_of_items(more, rows_in_chunk());
    let waiting = rows_of_items(buffers, rows_in_buffer());
    let waiting_after = rows_of_items(buffers_after, rows_in_buffer());
    assert(sent_rows.add(more_rows).add(waiting_after) =~= sent_rows.add(
        more_rows.add(waiting_after),
    ));
    assert(sent_rows.add(waiting.insert(row)) =~= sent_rows.add(waiting).insert(row));
    assert(pending.add(kept).insert(row) =~= pending.add(kept.insert(row)));
}

/// Whether a number is one more than the worker that has the ids of the item that a row has, or
/// 0 if there is none.
spec fn is_owner_number(number: u16, item: Value, owners: ItemOwners) -> bool {
    match item {
        Value::Integer(key) => owners.owner_of_key(key) == if number > 0 {
            Some(number - 1)
        } else {
            None
        },
        _ => number == 0,
    }
}

/// Finds the owner of each row of a batch, which has the item in `column`. They are found before
/// anything else is done with the rows, because the processor then waits for the lookups of many
/// rows at the same time.
#[inline(never)]
fn list_owner_numbers(batch: &RecordBatch, column: usize, owners: &ItemOwners) -> (numbers: Vec<u16>)
    requires
        column < batch.column_types().len(),
        batch.column_types()[column as int] == Type::Int32,
    ensures
        numbers.len() == batch.rows().len(),
        forall|row: int|
            0 <= row < batch.rows().len() ==> is_owner_number(
                #[trigger] numbers[row],
                batch.rows()[row][column as int],
                *owners,
            ),
{
    let ghost rows = batch.rows();
    let items = batch.read_column::<i32>(column);
    let row_count = batch.count_rows();
    let mut numbers: Vec<u16> = Vec::with_capacity(row_count as usize);
    for i in 0..row_count
        invariant
            rows == batch.rows(),
            row_count == rows.len(),
            items@.len() == rows.len(),
            forall|row: int|
                0 <= row < rows.len() ==> #[trigger] rows[row][column as int] == value_or_null(
                    items@[row],
                ),
            numbers.len() == i,
            forall|row: int|
                0 <= row < i ==> is_owner_number(
                    #[trigger] numbers[row],
                    rows[row][column as int],
                    *owners,
                ),
    {
        let number = match items.read(i) {
            Some(item) => owners.find_number(item),
            None => 0,
        };
        assert(rows[i as int][column as int] == value_or_null(items@[i as int]));
        numbers.push(number);
    }
    numbers
}

/// Adds the sales of a batch that are needed to the buffers, and sends the entries of each
/// buffer that has enough for a chunk.
fn split_sales(
    batch: &RecordBatch,
    lookups: &Lookups,
    buffers: &mut Vec<EntryBuffer>,
    kind: usize,
    sender: &mut dyn Sender<EntryChunk>,
    Ghost(wanted): Ghost<Wanted>,
) -> (result: UnaryResult<Ghost<Seq<EntryChunk>>>)
    requires
        kind < 3,
        batch.column_types() == sale_types(),
        forall|i: int| 0 <= i < batch.rows().len() ==> is_sale_row(#[trigger] batch.rows()[i]),
        lookups.is_right(wanted),
        are_buffers(old(buffers)@, kind as int, wanted),
    ensures
        result matches Ok(sent) ==> {
            &&& final(sender).sent() == old(sender).sent() + sent@
            &&& are_chunks(sent@, kind as int, wanted)
            &&& are_buffers(final(buffers)@, kind as int, wanted)
            &&& rows_of_items(sent@, rows_in_chunk()).add(
                rows_of_items(final(buffers)@, rows_in_buffer()),
            ) == rows_of_items(old(buffers)@, rows_in_buffer()).add(
                wanted_rows_in(wanted, kind as int)(*batch),
            )
        },
{
    let ghost rows = batch.rows();
    let ghost pending = rows_of_items(buffers@, rows_in_buffer());
    let ghost sent_before = sender.sent();
    let with_digits = batch.reinterpret_column(4, Type::Int64)?;
    let items = batch.read_column::<i32>(0);
    let numbers = list_owner_numbers(batch, 0, &lookups.owners);
    let date_keys = batch.read_column::<i32>(1);
    let orders = batch.read_column::<i32>(2);
    let quantities = batch.read_column::<i32>(3);
    let prices = with_digits.read_column::<i64>(4);
    let row_count = batch.count_rows();
    let ghost mut sent = Seq::<EntryChunk>::empty();
    proof {
        nothing_is_split_at_first(rows, buffers@, kind as int, wanted);
        assert(sent_before + sent =~= sent_before);
        assert forall|i: int| 0 <= i < rows.len() implies (#[trigger] rows[i])[4] == amount_or_null(
            prices@[i] is Some,
            prices@[i].unwrap_or(0) as int,
        ) by {
            assert(is_sale_row(rows[i]));
            let digits = reinterpret(rows[i][4], sale_types()[4], Type::Int64);
            assert(batch.column_types()[4] == sale_types()[4]);
            assert(with_digits.rows()[i] == rows[i].update(4, digits));
            assert(with_digits.rows()[i][4] == digits);
            assert(value_or_null(prices@[i]) == with_digits.rows()[i][4]);
            digits_are_the_amount(rows[i], 4, prices@[i]);
        }
    }
    for i in 0..row_count
        invariant
            kind < 3,
            rows == batch.rows(),
            row_count == rows.len(),
            items@.len() == rows.len(),
            date_keys@.len() == rows.len(),
            orders@.len() == rows.len(),
            quantities@.len() == rows.len(),
            prices@.len() == rows.len(),
            forall|row: int|
                0 <= row < rows.len() ==> {
                    &&& is_sale_row(#[trigger] rows[row])
                    &&& rows[row][0] == value_or_null(items@[row])
                    &&& rows[row][1] == value_or_null(date_keys@[row])
                    &&& rows[row][2] == value_or_null(orders@[row])
                    &&& rows[row][3] == value_or_null(quantities@[row])
                    &&& rows[row][4] == amount_or_null(
                        prices@[row] is Some,
                        prices@[row].unwrap_or(0) as int,
                    )
                },
            lookups.is_right(wanted),
            numbers.len() == rows.len(),
            forall|row: int|
                0 <= row < rows.len() ==> is_owner_number(
                    #[trigger] numbers[row],
                    rows[row][0],
                    lookups.owners,
                ),
            sender.sent() == sent_before + sent,
            is_split(rows, i as int, pending, sent, buffers@, kind as int, wanted),
    {
        let ghost row = rows[i as int];
        let ghost waiting = buffers@;
        let number = numbers[i as usize];
        assert(is_owner_number(number, row[0], lookups.owners));
        let owner = match items.read(i) {
            Some(item) => {
                assert(lookups.owners.knows(item as int, wanted));
                if number > 0 {
                    Some((item as u32, (number - 1) as usize))
                } else {
                    None
                }
            },
            None => None,
        };
        let flag = match owner {
            Some(_) => match date_keys.read(i) {
                Some(date) => {
                    assert(lookups.flags.knows(date as int, wanted.dates, wanted.years));
                    lookups.flags.find(date)
                },
                None => None,
            },
            None => None,
        };
        match (owner, flag) {
            (Some((item, owner)), Some(flag)) => {
                let order = orders.read(i);
                let quantity = quantities.read(i);
                let price = prices.read(i);
                let entry = Entry {
                    amount: match price {
                        Some(digits) => digits,
                        None => 0,
                    },
                    item,
                    order: match order {
                        Some(order) => order,
                        None => 0,
                    },
                    quantity: match quantity {
                        Some(quantity) => quantity,
                        None => 0,
                    },
                    year: flag as u8,
                    has_order: order.is_some(),
                    has_quantity: quantity.is_some(),
                    has_amount: price.is_some(),
                };
                proof {
                    assert(is_row_for(wanted, kind as int, owner as int, row));
                    row_has_one_owner(wanted, kind as int, owner as int, row);
                    assert(is_entry_of(entry, kind as int, row, wanted));
                }
                let more = add_entry(buffers, owner, entry, kind, sender, Ghost(row), Ghost(wanted))?;
                proof {
                    needed_row_is_added(
                        rows,
                        i as int,
                        pending,
                        sent,
                        waiting,
                        more@,
                        buffers@,
                        kind as int,
                        wanted,
                    );
                    assert(sent_before + (sent + more@) =~= sent_before + sent + more@);
                    sent = sent + more@;
                }
            },
            _ => {
                proof {
                    assert(!is_wanted_row(wanted, kind as int, row));
                    other_row_is_left_out(
                        rows,
                        i as int,
                        pending,
                        sent,
                        waiting,
                        kind as int,
                        wanted,
                    );
                }
            },
        }
    }
    proof {
        assert(rows.take(rows.len() as int) =~= rows);
    }
    Ok(Ghost(sent))
}

/// Adds the returns of a batch that are needed to the buffers, and sends the entries of each
/// buffer that has enough for a chunk.
fn split_returns(
    batch: &RecordBatch,
    lookups: &Lookups,
    buffers: &mut Vec<EntryBuffer>,
    kind: usize,
    sender: &mut dyn Sender<EntryChunk>,
    Ghost(wanted): Ghost<Wanted>,
) -> (result: UnaryResult<Ghost<Seq<EntryChunk>>>)
    requires
        3 <= kind < 6,
        batch.column_types() == return_types(),
        forall|i: int| 0 <= i < batch.rows().len() ==> is_return_row(#[trigger] batch.rows()[i]),
        lookups.is_right(wanted),
        are_buffers(old(buffers)@, kind as int, wanted),
    ensures
        result matches Ok(sent) ==> {
            &&& final(sender).sent() == old(sender).sent() + sent@
            &&& are_chunks(sent@, kind as int, wanted)
            &&& are_buffers(final(buffers)@, kind as int, wanted)
            &&& rows_of_items(sent@, rows_in_chunk()).add(
                rows_of_items(final(buffers)@, rows_in_buffer()),
            ) == rows_of_items(old(buffers)@, rows_in_buffer()).add(
                wanted_rows_in(wanted, kind as int)(*batch),
            )
        },
{
    let ghost rows = batch.rows();
    let ghost pending = rows_of_items(buffers@, rows_in_buffer());
    let ghost sent_before = sender.sent();
    let with_digits = batch.reinterpret_column(3, Type::Int64)?;
    let orders = batch.read_column::<i32>(0);
    let items = batch.read_column::<i32>(1);
    let numbers = list_owner_numbers(batch, 1, &lookups.owners);
    let quantities = batch.read_column::<i32>(2);
    let amounts = with_digits.read_column::<i64>(3);
    let row_count = batch.count_rows();
    let ghost mut sent = Seq::<EntryChunk>::empty();
    proof {
        nothing_is_split_at_first(rows, buffers@, kind as int, wanted);
        assert(sent_before + sent =~= sent_before);
        assert forall|i: int| 0 <= i < rows.len() implies (#[trigger] rows[i])[3] == amount_or_null(
            amounts@[i] is Some,
            amounts@[i].unwrap_or(0) as int,
        ) by {
            assert(is_return_row(rows[i]));
            let digits = reinterpret(rows[i][3], return_types()[3], Type::Int64);
            assert(batch.column_types()[3] == return_types()[3]);
            assert(with_digits.rows()[i] == rows[i].update(3, digits));
            assert(with_digits.rows()[i][3] == digits);
            assert(value_or_null(amounts@[i]) == with_digits.rows()[i][3]);
            digits_are_the_amount(rows[i], 3, amounts@[i]);
        }
    }
    for i in 0..row_count
        invariant
            3 <= kind < 6,
            rows == batch.rows(),
            row_count == rows.len(),
            orders@.len() == rows.len(),
            items@.len() == rows.len(),
            quantities@.len() == rows.len(),
            amounts@.len() == rows.len(),
            forall|row: int|
                0 <= row < rows.len() ==> {
                    &&& is_return_row(#[trigger] rows[row])
                    &&& rows[row][0] == value_or_null(orders@[row])
                    &&& rows[row][1] == value_or_null(items@[row])
                    &&& rows[row][2] == value_or_null(quantities@[row])
                    &&& rows[row][3] == amount_or_null(
                        amounts@[row] is Some,
                        amounts@[row].unwrap_or(0) as int,
                    )
                },
            lookups.is_right(wanted),
            numbers.len() == rows.len(),
            forall|row: int|
                0 <= row < rows.len() ==> is_owner_number(
                    #[trigger] numbers[row],
                    rows[row][1],
                    lookups.owners,
                ),
            sender.sent() == sent_before + sent,
            is_split(rows, i as int, pending, sent, buffers@, kind as int, wanted),
    {
        let ghost row = rows[i as int];
        let ghost waiting = buffers@;
        let number = numbers[i as usize];
        assert(is_owner_number(number, row[1], lookups.owners));
        let owner = match items.read(i) {
            Some(item) => {
                assert(lookups.owners.knows(item as int, wanted));
                if number > 0 {
                    Some((item as u32, (number - 1) as usize))
                } else {
                    None
                }
            },
            None => None,
        };
        match (owner, orders.read(i)) {
            (Some((item, owner)), Some(order)) => {
                let quantity = quantities.read(i);
                let amount = amounts.read(i);
                let entry = Entry {
                    amount: match amount {
                        Some(digits) => digits,
                        None => 0,
                    },
                    item,
                    order,
                    quantity: match quantity {
                        Some(quantity) => quantity,
                        None => 0,
                    },
                    year: 0,
                    has_order: true,
                    has_quantity: quantity.is_some(),
                    has_amount: amount.is_some(),
                };
                proof {
                    assert(is_row_for(wanted, kind as int, owner as int, row));
                    row_has_one_owner(wanted, kind as int, owner as int, row);
                    assert(is_entry_of(entry, kind as int, row, wanted));
                }
                let more = add_entry(buffers, owner, entry, kind, sender, Ghost(row), Ghost(wanted))?;
                proof {
                    needed_row_is_added(
                        rows,
                        i as int,
                        pending,
                        sent,
                        waiting,
                        more@,
                        buffers@,
                        kind as int,
                        wanted,
                    );
                    assert(sent_before + (sent + more@) =~= sent_before + sent + more@);
                    sent = sent + more@;
                }
            },
            _ => {
                proof {
                    assert(!is_wanted_row(wanted, kind as int, row));
                    other_row_is_left_out(
                        rows,
                        i as int,
                        pending,
                        sent,
                        waiting,
                        kind as int,
                        wanted,
                    );
                }
            },
        }
    }
    proof {
        assert(rows.take(rows.len() as int) =~= rows);
    }
    Ok(Ghost(sent))
}

/// Sends all entries that wait.
fn send_all_chunks(
    buffers: &mut Vec<EntryBuffer>,
    kind: usize,
    sender: &mut dyn Sender<EntryChunk>,
    Ghost(wanted): Ghost<Wanted>,
) -> (result: UnaryResult<Ghost<Seq<EntryChunk>>>)
    requires
        are_buffers(old(buffers)@, kind as int, wanted),
        kind < 6,
        wanted.has_one_per_key(),
    ensures
        result matches Ok(sent) ==> {
            &&& final(sender).sent() == old(sender).sent() + sent@
            &&& are_chunks(sent@, kind as int, wanted)
            &&& are_buffers(final(buffers)@, kind as int, wanted)
            &&& rows_of_items(sent@, rows_in_chunk()) == rows_of_items(
                old(buffers)@,
                rows_in_buffer(),
            )
            &&& rows_of_items(final(buffers)@, rows_in_buffer()) == Multiset::<Row>::empty()
        },
{
    let ghost pending = rows_of_items(buffers@, rows_in_buffer());
    let ghost sent_before = sender.sent();
    let ghost mut sent = Seq::<EntryChunk>::empty();
    let buffer_count = buffers.len();
    proof {
        assert(sent_before + sent =~= sent_before);
        assert(Multiset::<Row>::empty().add(pending) =~= pending);
    }
    for owner in 0..buffer_count
        invariant
            kind < 6,
            wanted.has_one_per_key(),
            buffer_count == buffers.len(),
            are_buffers(buffers@, kind as int, wanted),
            sender.sent() == sent_before + sent,
            are_chunks(sent, kind as int, wanted),
            rows_of_items(sent, rows_in_chunk()).add(rows_of_items(buffers@, rows_in_buffer()))
                == pending,
            forall|w: int| 0 <= w < owner ==> (#[trigger] buffers[w]).rows@.len() == 0,
    {
        let ghost before = buffers@;
        assert(is_buffer_of(before[owner as int], kind as int, owner as int, wanted));
        if buffers[owner].packed.len() > 0 {
            let chunk = send_chunk(buffers, owner, kind, 0, sender, Ghost(wanted))?;
            proof {
                let sent_rows = rows_of_items(sent, rows_in_chunk());
                let chunk_rows = rows_in_chunk()(chunk@);
                let waiting_after = rows_of_items(buffers@, rows_in_buffer());
                rows_of_one_more_chunk(sent, chunk@);
                assert(sent_rows.add(chunk_rows).add(waiting_after) =~= sent_rows.add(
                    waiting_after.add(chunk_rows),
                ));
                assert(sent_before + sent.push(chunk@) =~= (sent_before + sent).push(chunk@));
                sent = sent.push(chunk@);
            }
        }
        assert forall|w: int| 0 <= w < owner + 1 implies (#[trigger] buffers[w]).rows@.len()
            == 0 by {
            if w < owner {
                assert(buffers[w] == before[w]);
            }
        }
    }
    proof {
        empty_buffers_have_no_rows(buffers@);
        let sent_rows = rows_of_items(sent, rows_in_chunk());
        assert(sent_rows.add(Multiset::<Row>::empty()) =~= sent_rows);
    }
    Ok(Ghost(sent))
}

pub struct SendEntries {
    kind: usize,
    /// `None` if the items or the dates could not be read.
    lookups: Option<Lookups>,
    /// Why they could not be read, until a call fails with it.
    failure: Option<UnaryError>,
    buffers: Vec<EntryBuffer>,
    has_unsent_rows: bool,
    wanted: Ghost<Wanted>,
    history: Ghost<Seq<Taken<RecordBatch, EntryChunk>>>,
}

impl SendEntries {
    /// Reads the items and the dates, publishes the first and the last key of the dates of
    /// the two years if there is a place for them, and starts without rows.
    pub fn create(
        batches: AllSent<RecordBatch>,
        category: Option<Vec<u8>>,
        years: Option<(i32, i32)>,
        kind: usize,
        worker_count: usize,
        bounds: Option<DateBounds>,
        wanted: Ghost<Wanted>,
    ) -> (operator: Self)
        requires
            worker_count > 0,
            worker_count == wanted@.worker_count,
            kind < 6,
            are_tables_of(batches@, wanted@.items, wanted@.dates),
            wanted@.category == category_value(category),
            are_years_of(years, wanted@.years),
            bounds matches Some(bounds) ==> bounds.are_of(
                dates_in_years(wanted@.dates, wanted@.years),
            ),
        ensures
            operator.invariant(),
            operator.definition() == sends_entries(wanted@, kind as int),
            operator.history() == Seq::<Taken<RecordBatch, EntryChunk>>::empty(),
    {
        let ghost year_dates = dates_in_years(wanted@.dates, wanted@.years);
        let built = match Lookups::create(batches.as_slice(), &category, years, worker_count, wanted) {
            Ok(lookups) => match bounds {
                Some(bounds) => {
                    let (first_key, last_key) = lookups.flags.find_key_range(
                        Ghost(wanted@.dates),
                        Ghost(wanted@.years),
                    );
                    match bounds.publish(first_key, last_key, Ghost(year_dates)) {
                        Ok(()) => Ok(lookups),
                        Err(error) => Err(error),
                    }
                },
                None => Ok(lookups),
            },
            Err(error) => Err(error),
        };
        let (lookups, failure) = match built {
            Ok(lookups) => (Some(lookups), None),
            Err(error) => (None, Some(error)),
        };
        let operator = SendEntries {
            kind,
            lookups,
            failure,
            buffers: create_buffers(worker_count, Ghost(kind as int), wanted),
            has_unsent_rows: false,
            wanted,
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

    spec fn own_definition(&self) -> OperatorDefinition<RecordBatch, EntryChunk> {
        sends_entries(self.wanted@, self.kind as int)
    }

    proof fn sends_what_is_defined(&self)
        requires
            self.invariant(),
        ensures
            (self.definition().allows)(self.history(), false),
            !self.has_unsent_rows && self.lookups is Some ==> (self.definition().allows)(
                self.history(),
                true,
            ),
    {
        if !self.has_unsent_rows {
            let sent = rows_of_items(items_sent(self.history@), rows_in_chunk());
            assert(sent.add(Multiset::empty()) =~= sent);
        }
    }
}

impl operator::UnarySpecImpl<RecordBatch, EntryChunk> for SendEntries {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, EntryChunk> {
        self.own_definition()
    }

    closed spec fn invariant(&self) -> bool {
        let sent = items_sent(self.history@);
        let waiting = rows_of_items(self.buffers@, rows_in_buffer());
        &&& self.kind < 6
        &&& are_buffers(self.buffers@, self.kind as int, self.wanted@)
        &&& self.lookups matches Some(lookups) ==> lookups.is_right(self.wanted@)
        &&& are_chunks(sent, self.kind as int, self.wanted@)
        &&& rows_of_items(sent, rows_in_chunk()).add(waiting) == rows_of_items(
            items_taken(self.history@),
            wanted_rows_in(self.wanted@, self.kind as int),
        )
        &&& self.has_unsent_rows ==> self.history@.len() > 0 && self.lookups is Some
        &&& !self.has_unsent_rows ==> waiting == Multiset::<Row>::empty()
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, EntryChunk>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

impl Unary<RecordBatch, EntryChunk> for SendEntries {
    fn ready_for_more_work(&mut self) -> bool {
        true
    }

    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<EntryChunk>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        let ghost wanted = self.wanted@;
        if let Some(error) = self.failure.take() {
            return Err(error);
        }
        let Some(lookups) = &self.lookups else {
            return Err(create_error("the items or the dates could not be read"));
        };
        let sent = if self.kind < 3 {
            split_sales(&batch, lookups, &mut self.buffers, self.kind, sender, Ghost(wanted))?
        } else {
            split_returns(&batch, lookups, &mut self.buffers, self.kind, sender, Ghost(wanted))?
        };
        self.has_unsent_rows = true;
        self.history = Ghost(before.history@.push(Taken { item: batch, sent: sent@ }));
        proof {
            let (taken, sent_earlier) = (items_taken(before.history@), items_sent(before.history@));
            let (chunk_rows, buffer_rows) = (rows_in_chunk(), rows_in_buffer());
            assert(sent_between(old(sender).sent(), sender.sent()) =~= sent@);
            taking_in_and_sending_goes_on(before.history@, batch, sent@);
            rows_of_both(sent_earlier, sent@, chunk_rows);
            chunks_of_both_are_right(sent_earlier, sent@, self.kind as int, wanted);
            assert(taken.push(batch).drop_last() =~= taken);
            let earlier_rows = rows_of_items(sent_earlier, chunk_rows);
            let new_rows = rows_of_items(sent@, chunk_rows);
            let waiting_before = rows_of_items(before.buffers@, buffer_rows);
            let waiting = rows_of_items(self.buffers@, buffer_rows);
            let of_batch = wanted_rows_in(wanted, self.kind as int)(batch);
            assert(earlier_rows.add(new_rows).add(waiting) =~= earlier_rows.add(
                new_rows.add(waiting),
            ));
            assert(earlier_rows.add(waiting_before).add(of_batch) =~= earlier_rows.add(
                waiting_before.add(of_batch),
            ));
        }
        Ok(())
    }

    fn run(
        &mut self,
        sender: &mut dyn Sender<EntryChunk>,
        io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(WorkStatus::Pending)
    }

    /// Sends the entries that still wait.
    fn finish(&mut self, sender: &mut dyn Sender<EntryChunk>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==> (final(self).definition().allows)(
                final(self).history(),
                true,
            ),
    {
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        let ghost wanted = self.wanted@;
        proof {
            nothing_was_sent(self.history@, sender.sent());
            self.sends_what_is_defined();
        }
        if let Some(error) = self.failure.take() {
            return Err(error);
        }
        if self.lookups.is_none() {
            return Err(create_error("the items or the dates could not be read"));
        }
        if !self.has_unsent_rows {
            return Ok(true);
        }
        let sent = send_all_chunks(&mut self.buffers, self.kind, sender, Ghost(wanted))?;
        self.has_unsent_rows = false;
        self.history = Ghost(continue_history(before.history@, sent@));
        proof {
            let sent_earlier = items_sent(before.history@);
            assert(sent_between(sent_before, sender.sent()) =~= sent@);
            sending_goes_on(before.history@, sent@);
            rows_of_both(sent_earlier, sent@, rows_in_chunk());
            chunks_of_both_are_right(sent_earlier, sent@, self.kind as int, wanted);
            let all_sent = rows_of_items(sent_earlier + sent@, rows_in_chunk());
            assert(all_sent.add(Multiset::<Row>::empty()) =~= all_sent);
        }
        Ok(true)
    }
}

pub proof fn send_entries_is_proved()
    ensures
        is_proved::<RecordBatch, EntryChunk, SendEntries>(),
{
    assert forall|operator: SendEntries|
        #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(operator.history(), false) by {
        operator.sends_what_is_defined();
    }
}

} // verus!
