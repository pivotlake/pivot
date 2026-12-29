//! The operator that reads the sales a worker gets, once all dates are there. When it starts, it
//! publishes the first and the last key of the dates of the two years. It looks up the year of
//! each sale, adds up the half amounts of sales to one customer in one year that come one after
//! the other, and sends what they come to to the worker that has the customer. Entries for one
//! worker wait together until there are enough for a chunk.

use super::conditions::year_after;
use super::date_bounds::DateBounds;
use super::row_facts::has_key_below;
use super::half_amounts::{
    amount_digits, find_hundred, half_amount_of, halve_digits, powers_of_ten_are_known,
};
use super::sale_rows::{
    are_date_rows, dates_in_years, has_amount, is_date_row, is_sale_row, sale_in_year,
    sale_types,
};
use super::sale_values::{
    no_sales_have_no_values, one_more_value_is_read, sale_on_its_date_has_a_value,
    sale_without_date_has_no_value, value_of_sale, values_in_years,
};
use super::sales_chunks::{
    HalfEntry, SalesChunk, are_entries_for, entry_rows, half_value, is_entry_for, is_entry_of,
    one_more_entry_adds_its_rows, one_more_sale_adds_its_row, rows_in_chunk, rows_of_entries,
    sale_row, sale_rows,
};
use super::year_lookup::{YearLookup, are_dates_of, are_years_of};
use super::year_totals::key_count;
use sql_semantics::facts::arrivals::{rows_in, sending_goes_on, taking_in_and_sending_goes_on};
use sql_semantics::facts::row_bags::{one_item_gets_more, rows_of_both, rows_of_items};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain_after::AllSent;
use sql_semantics::pipeline::column::Column;
use sql_semantics::pipeline::column_value::{ColumnValue, Decimal, value_or_null};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, continue_history, create_error, is_proved,
    items_sent, items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::pipeline::stored_integer::reinterpret;
use sql_semantics::sql::float::nearest_float;
use sql_semantics::sql::value::{Row, Rows, Value};
use arrow_array::RecordBatch;
use dispatch::{OperatorIO, Sender, Unary, UnaryError, UnaryResult, WorkStatus};
use planner::types::Type;
use vstd::arithmetic::power::pow;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// How many entries for one worker wait before they are sent.
pub const CHUNK_SIZE: usize = 4096;

/// Whether a sale has the key of a customer. No customer has another key.
pub open spec fn is_for_a_customer() -> spec_fn(Row) -> bool {
    |row: Row| has_key_below(row, 0, key_count())
}

/// What the plan adds up of the sales of a batch in the two years, of those that have the key of
/// a customer.
pub open spec fn customer_values_in(dates: Rows, divisor: Value) -> spec_fn(RecordBatch) -> Rows {
    |batch: RecordBatch|
        values_in_years(rows_in()(batch), dates, divisor).filter(is_for_a_customer())
}

/// Whether each chunk is for one of the workers, and has sales of `kind`.
pub open spec fn are_chunks(chunks: Seq<SalesChunk>, kind: int, worker_count: int) -> bool {
    forall|i: int|
        0 <= i < chunks.len() ==> (#[trigger] chunks[i]).is_right(worker_count) && chunks[i].kind
            == kind
}

/// Sends every sale it took in that is on one of `dates` and has the key of a customer once, in
/// a chunk for the worker of the customer. When it is not finished, some of them can still
/// wait. `years` are the two years that the dates are in, and `divisor` is what the plan divides
/// the amounts by.
pub open spec fn sends_sales(
    dates: Rows,
    years: Seq<Value>,
    divisor: Value,
    kind: int,
    worker_count: int,
) -> OperatorDefinition<RecordBatch, SalesChunk> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, item: RecordBatch|
            item.column_types() == sale_types(),
        allows: |history: Seq<Taken<RecordBatch, SalesChunk>>, is_finished: bool|
            {
                let sent = items_sent(history);
                &&& are_chunks(sent, kind, worker_count)
                &&& is_finished ==> rows_of_items(sent, rows_in_chunk(years)) == rows_of_items(
                    items_taken(history),
                    customer_values_in(dates, divisor),
                )
            },
    }
}

/// The entries that wait to be sent to one worker.
pub struct EntryBuffer {
    pub entries: Vec<HalfEntry>,
    /// The half amounts of the sales of each entry, where `None` is NULL.
    pub halves: Ghost<Seq<Seq<Option<f64>>>>,
}

impl EntryBuffer {
    /// Adds an entry, and returns how many there are.
    #[inline(always)]
    fn add(&mut self, entry: HalfEntry, Ghost(halves): Ghost<Seq<Option<f64>>>) -> (count: usize)
        ensures
            final(self).entries@ == old(self).entries@.push(entry),
            final(self).halves@ == old(self).halves@.push(halves),
            count == final(self).entries@.len(),
    {
        self.entries.push(entry);
        self.halves = Ghost(self.halves@.push(halves));
        self.entries.len()
    }
}

/// The sales of a buffer, as the plan has them.
pub open spec fn rows_in_buffer(years: Seq<Value>) -> spec_fn(EntryBuffer) -> Rows {
    |buffer: EntryBuffer| rows_of_entries(buffer.entries@, buffer.halves@, years)
}

/// Whether there is a buffer for each worker, with entries for customers of that worker.
pub open spec fn are_buffers(buffers: Seq<EntryBuffer>, worker_count: int) -> bool {
    &&& buffers.len() == worker_count
    &&& forall|w: int|
        0 <= w < buffers.len() ==> are_entries_for(
            (#[trigger] buffers[w]).entries@,
            buffers[w].halves@,
            w,
            worker_count,
        )
}

/// Buffers without entries have no sales.
proof fn empty_buffers_have_no_rows(buffers: Seq<EntryBuffer>, years: Seq<Value>)
    requires
        forall|w: int| 0 <= w < buffers.len() ==> (#[trigger] buffers[w]).entries@.len() == 0,
    ensures
        rows_of_items(buffers, rows_in_buffer(years)) == Multiset::<Row>::empty(),
    decreases buffers.len(),
{
    if buffers.len() > 0 {
        let earlier = buffers.drop_last();
        assert forall|w: int| 0 <= w < earlier.len() implies (#[trigger] earlier[w]).entries@.len()
            == 0 by {
            assert(earlier[w] == buffers[w]);
        }
        empty_buffers_have_no_rows(earlier, years);
        assert(buffers.last() == buffers[buffers.len() - 1]);
        assert(rows_in_buffer(years)(buffers.last()) =~= Multiset::<Row>::empty());
    }
}

/// A buffer for each worker, without entries.
fn create_buffers(worker_count: usize, Ghost(years): Ghost<Seq<Value>>) -> (buffers: Vec<EntryBuffer>)
    ensures
        are_buffers(buffers@, worker_count as int),
        rows_of_items(buffers@, rows_in_buffer(years)) == Multiset::<Row>::empty(),
{
    let mut buffers = Vec::with_capacity(worker_count);
    for worker in 0..worker_count
        invariant
            buffers@.len() == worker,
            forall|w: int|
                0 <= w < buffers@.len() ==> (#[trigger] buffers@[w]).entries@.len() == 0
                    && buffers@[w].halves@.len() == 0,
    {
        buffers.push(EntryBuffer { entries: Vec::new(), halves: Ghost(Seq::empty()) });
    }
    proof {
        empty_buffers_have_no_rows(buffers@, years);
    }
    buffers
}

/// One more chunk that was sent.
proof fn rows_of_one_more_chunk(sent: Seq<SalesChunk>, chunk: SalesChunk, years: Seq<Value>)
    ensures
        rows_of_items(sent.push(chunk), rows_in_chunk(years)) == rows_of_items(
            sent,
            rows_in_chunk(years),
        ).add(rows_in_chunk(years)(chunk)),
{
    assert(sent.push(chunk).drop_last() =~= sent);
}

/// All chunks of two lists are right if those of each are.
proof fn chunks_of_both_are_right(
    first: Seq<SalesChunk>,
    second: Seq<SalesChunk>,
    kind: int,
    worker_count: int,
)
    requires
        are_chunks(first, kind, worker_count),
        are_chunks(second, kind, worker_count),
    ensures
        are_chunks(first + second, kind, worker_count),
{
    let both = first + second;
    assert forall|i: int| 0 <= i < both.len() implies (#[trigger] both[i]).is_right(worker_count)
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
fn add_entry(
    buffers: &mut Vec<EntryBuffer>,
    owner: usize,
    entry: HalfEntry,
    Ghost(halves): Ghost<Seq<Option<f64>>>,
    Ghost(worker_count): Ghost<int>,
    Ghost(years): Ghost<Seq<Value>>,
) -> (count: usize)
    requires
        are_buffers(old(buffers)@, worker_count),
        owner < worker_count,
        is_entry_for(entry, owner as int, worker_count),
        is_entry_of(entry, halves),
    ensures
        are_buffers(final(buffers)@, worker_count),
        count == final(buffers)[owner as int].entries@.len(),
        rows_of_items(final(buffers)@, rows_in_buffer(years)) == rows_of_items(
            old(buffers)@,
            rows_in_buffer(years),
        ).add(entry_rows(entry, halves, years)),
{
    let ghost before = buffers@;
    let count = buffers[owner].add(entry, Ghost(halves));
    proof {
        let after = buffers@;
        let more = entry_rows(entry, halves, years);
        let given = before[owner as int];
        assert(after =~= before.update(owner as int, after[owner as int]));
        assert(are_entries_for(given.entries@, given.halves@, owner as int, worker_count));
        one_more_entry_adds_its_rows(given.entries@, given.halves@, years, entry, halves);
        one_item_gets_more(before, after, owner as int, rows_in_buffer(years), more);
        assert forall|w: int| 0 <= w < after.len() implies are_entries_for(
            (#[trigger] after[w]).entries@,
            after[w].halves@,
            w,
            worker_count,
        ) by {
            if w != owner {
                assert(after[w] == before[w]);
            } else {
                assert forall|i: int| 0 <= i < after[w].entries@.len() implies is_entry_for(
                    #[trigger] after[w].entries@[i],
                    w,
                    worker_count,
                ) && is_entry_of(after[w].entries@[i], after[w].halves@[i]) by {
                    if i < given.entries@.len() {
                        assert(is_entry_for(given.entries@[i], w, worker_count));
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
    sender: &mut dyn Sender<SalesChunk>,
    Ghost(years): Ghost<Seq<Value>>,
) -> (result: UnaryResult<Ghost<SalesChunk>>)
    requires
        are_buffers(old(buffers)@, old(buffers)@.len() as int),
        owner < old(buffers).len(),
    ensures
        result matches Ok(chunk) ==> {
            &&& final(sender).sent() == old(sender).sent().push(chunk@)
            &&& chunk@.is_right(old(buffers)@.len() as int)
            &&& chunk@.kind == kind
            &&& are_buffers(final(buffers)@, old(buffers)@.len() as int)
            &&& final(buffers)@ == old(buffers)@.update(
                owner as int,
                final(buffers)@[owner as int],
            )
            &&& final(buffers)@[owner as int].entries@.len() == 0
            &&& rows_of_items(final(buffers)@, rows_in_buffer(years)).add(
                rows_in_chunk(years)(chunk@),
            ) == rows_of_items(old(buffers)@, rows_in_buffer(years))
        },
{
    let ghost before = buffers@;
    let ghost worker_count = before.len() as int;
    let mut buffer = EntryBuffer { entries: Vec::with_capacity(capacity), halves: Ghost(Seq::empty()) };
    core::mem::swap(&mut buffers[owner], &mut buffer);
    let chunk = SalesChunk { owner, kind, entries: buffer.entries, halves: buffer.halves };
    let ghost sent_chunk = chunk;
    proof {
        let after = buffers@;
        let more = rows_in_chunk(years)(chunk);
        assert(after =~= before.update(owner as int, after[owner as int]));
        assert(before =~= after.update(owner as int, before[owner as int]));
        assert(rows_in_buffer(years)(after[owner as int]) =~= Multiset::<Row>::empty());
        assert(rows_in_buffer(years)(before[owner as int]) =~= rows_in_buffer(years)(
            after[owner as int],
        ).add(more));
        one_item_gets_more(after, before, owner as int, rows_in_buffer(years), more);
        assert(are_entries_for(
            before[owner as int].entries@,
            before[owner as int].halves@,
            owner as int,
            worker_count,
        ));
        assert forall|w: int| 0 <= w < after.len() implies are_entries_for(
            (#[trigger] after[w]).entries@,
            after[w].halves@,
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

/// Puts what some sales to one customer in one year come to in the buffer of the worker that
/// has the customer, and sends the entries of that buffer if they are enough for a chunk.
#[inline(always)]
fn add_sum(
    buffers: &mut Vec<EntryBuffer>,
    entry: HalfEntry,
    Ghost(halves): Ghost<Seq<Option<f64>>>,
    kind: usize,
    worker_count: usize,
    sender: &mut dyn Sender<SalesChunk>,
    Ghost(years): Ghost<Seq<Value>>,
) -> (result: UnaryResult<Ghost<Seq<SalesChunk>>>)
    requires
        worker_count > 0,
        are_buffers(old(buffers)@, worker_count as int),
        entry.year < 2,
        entry.customer < key_count(),
        is_entry_of(entry, halves),
    ensures
        result matches Ok(sent) ==> {
            &&& final(sender).sent() == old(sender).sent() + sent@
            &&& are_chunks(sent@, kind as int, worker_count as int)
            &&& are_buffers(final(buffers)@, worker_count as int)
            &&& rows_of_items(sent@, rows_in_chunk(years)).add(
                rows_of_items(final(buffers)@, rows_in_buffer(years)),
            ) == rows_of_items(old(buffers)@, rows_in_buffer(years)).add(
                entry_rows(entry, halves, years),
            )
        },
{
    let ghost nothing = Multiset::<Row>::empty();
    let ghost sent_before = sender.sent();
    let owner = (entry.customer as u64 % worker_count as u64) as usize;
    let count = add_entry(
        buffers,
        owner,
        entry,
        Ghost(halves),
        Ghost(worker_count as int),
        Ghost(years),
    );
    let ghost waiting = rows_of_items(buffers@, rows_in_buffer(years));
    if count < CHUNK_SIZE {
        proof {
            assert(sent_before + Seq::<SalesChunk>::empty() =~= sent_before);
            assert(nothing.add(waiting) =~= waiting);
        }
        return Ok(Ghost(Seq::empty()));
    }
    let chunk = send_chunk(buffers, owner, kind, CHUNK_SIZE, sender, Ghost(years))?;
    let ghost sent = seq![chunk@];
    proof {
        let chunk_rows = rows_in_chunk(years)(chunk@);
        let waiting_after = rows_of_items(buffers@, rows_in_buffer(years));
        assert(sent_before + sent =~= sent_before.push(chunk@));
        rows_of_one_more_chunk(Seq::empty(), chunk@, years);
        assert(Seq::<SalesChunk>::empty().push(chunk@) =~= sent);
        assert(nothing.add(chunk_rows).add(waiting_after) =~= waiting_after.add(chunk_rows));
    }
    Ok(Ghost(sent))
}

/// Adds one more sale to the sales that are being added up, if it is to the same customer in the
/// same year. Otherwise it puts what they come to in the buffer of the customer's worker, as
/// [`add_sum`] does, and the sale is the first of the next ones that are added up.
#[inline(always)]
fn add_sale_to_sums(
    buffers: &mut Vec<EntryBuffer>,
    run: HalfEntry,
    is_adding_up: bool,
    Ghost(run_halves): Ghost<Seq<Option<f64>>>,
    customer: u32,
    year: u8,
    half: Option<f64>,
    kind: usize,
    worker_count: usize,
    sender: &mut dyn Sender<SalesChunk>,
    Ghost(years): Ghost<Seq<Value>>,
) -> (result: UnaryResult<(HalfEntry, Ghost<Seq<SalesChunk>>, Ghost<Seq<Option<f64>>>)>)
    requires
        worker_count > 0,
        are_buffers(old(buffers)@, worker_count as int),
        is_adding_up ==> is_entry_of(run, run_halves) && run.year < 2 && run.customer < key_count(),
        !is_adding_up ==> run_halves.len() == 0,
        year < 2,
        customer < key_count(),
    ensures
        result matches Ok((next_run, sent, next_halves)) ==> {
            &&& final(sender).sent() == old(sender).sent() + sent@
            &&& are_chunks(sent@, kind as int, worker_count as int)
            &&& are_buffers(final(buffers)@, worker_count as int)
            &&& is_entry_of(next_run, next_halves@)
            &&& next_run.year < 2
            &&& next_run.customer < key_count()
            &&& rows_of_items(sent@, rows_in_chunk(years)).add(
                rows_of_items(final(buffers)@, rows_in_buffer(years)),
            ).add(entry_rows(next_run, next_halves@, years)) == rows_of_items(
                old(buffers)@,
                rows_in_buffer(years),
            ).add(entry_rows(run, run_halves, years)).insert(
                sale_row(customer as int, half, years[year as int]),
            )
        },
{
    let ghost nothing = Multiset::<Row>::empty();
    let ghost sent_before = sender.sent();
    let ghost waiting = rows_of_items(buffers@, rows_in_buffer(years));
    let ghost run_rows = entry_rows(run, run_halves, years);
    let ghost found = sale_row(customer as int, half, years[year as int]);
    if is_adding_up && run.customer == customer && run.year == year {
        let next_run = run.add_sale(half, Ghost(run_halves));
        proof {
            one_more_sale_adds_its_row(customer as int, years[year as int], run_halves, half);
            assert(entry_rows(next_run, run_halves.push(half), years) =~= run_rows.insert(found));
            assert(sent_before + Seq::<SalesChunk>::empty() =~= sent_before);
            assert(nothing.add(waiting).add(run_rows.insert(found)) =~= waiting.add(
                run_rows,
            ).insert(found));
        }
        return Ok((next_run, Ghost(Seq::empty()), Ghost(run_halves.push(half))));
    }
    let ghost mut sent = Seq::<SalesChunk>::empty();
    if is_adding_up {
        let more = add_sum(
            buffers,
            run,
            Ghost(run_halves),
            kind,
            worker_count,
            sender,
            Ghost(years),
        )?;
        proof {
            sent = more@;
        }
    } else {
        proof {
            assert(run_rows =~= nothing);
            assert(sent_before + sent =~= sent_before);
            assert(nothing.add(waiting) =~= waiting.add(nothing));
        }
    }
    let ghost sent_rows = rows_of_items(sent, rows_in_chunk(years));
    let ghost waiting_after = rows_of_items(buffers@, rows_in_buffer(years));
    assert(sent_rows.add(waiting_after) == waiting.add(run_rows));
    let next_run = HalfEntry::create(customer, year, half);
    let ghost no_halves = Seq::<Option<f64>>::empty();
    proof {
        one_more_sale_adds_its_row(customer as int, years[year as int], no_halves, half);
        assert(sale_rows(customer as int, years[year as int], no_halves).to_multiset() =~= nothing);
        assert(no_halves.push(half) =~= seq![half]);
        assert(entry_rows(next_run, no_halves.push(half), years) =~= nothing.insert(found));
        assert(sent_rows.add(waiting_after).add(nothing.insert(found)) =~= waiting.add(
            run_rows,
        ).insert(found));
    }
    Ok((next_run, Ghost(sent), Ghost(no_halves.push(half))))
}

/// An amount of a sale as the plan has it, given in hundredths, where `None` is NULL.
pub open spec fn amount_value(digits: Option<i64>) -> Value {
    match digits {
        Some(digits) => Value::Decimal { digits: digits as int, scale: 2 },
        None => Value::Null,
    }
}

/// Reads one of the four amounts of the sales of a batch, in hundredths.
fn read_amounts<'a>(batch: &RecordBatch, column: usize) -> (result: UnaryResult<Column<'a, i64>>)
    requires
        batch.column_types() == sale_types(),
        2 <= column < 6,
    ensures
        result matches Ok(amounts) ==> {
            &&& amounts@.len() == batch.rows().len()
            &&& forall|i: int|
                0 <= i < batch.rows().len() ==> {
                    &&& (#[trigger] batch.rows()[i])[column as int] == amount_value(amounts@[i])
                    &&& amounts@[i] matches Some(digits) ==> -10_000_000 < digits < 10_000_000
                }
        },
{
    let ghost rows = batch.rows();
    let ghost own_type = Type::Decimal { precision: 7, scale: 2 };
    assert(batch.column_types()[column as int] == own_type);
    let with_digits = batch.reinterpret_column(column, Type::Int64)?;
    let amounts = with_digits.read_column::<i64>(column);
    proof {
        batch.values_have_their_types();
        powers_of_ten_are_known();
        assert forall|i: int| 0 <= i < rows.len() implies {
            &&& (#[trigger] rows[i])[column as int] == amount_value(amounts@[i])
            &&& amounts@[i] matches Some(digits) ==> -10_000_000 < digits < 10_000_000
        } by {
            let amount = rows[i][column as int];
            let digits = reinterpret(amount, own_type, Type::Int64);
            assert(with_digits.rows()[i] == rows[i].update(column as int, digits));
            assert(with_digits.rows()[i][column as int] == digits);
            assert(value_or_null(amounts@[i]) == digits);
            assert(has_amount(rows[i], column as int));
            if amount != Value::Null {
                let decimal = choose|decimal: Decimal| #[trigger] decimal.sql_value() == amount;
                assert(amount == Value::Decimal { digits: decimal.digits as int, scale: 2 });
            }
        }
    }
    Ok(amounts)
}

/// The half amount of a sale with these four amounts in hundredths, or `None` if one of them
/// is NULL.
#[inline(always)]
fn halve_amounts(
    list_price: Option<i64>,
    wholesale_cost: Option<i64>,
    discount: Option<i64>,
    sales_price: Option<i64>,
    hundred: f64,
    divisor: f64,
    Ghost(sale): Ghost<Row>,
) -> (half: Option<f64>)
    requires
        hundred == nearest_float(pow(10, 2)),
        sale.len() == 6,
        sale[1] == amount_value(list_price),
        sale[2] == amount_value(wholesale_cost),
        sale[3] == amount_value(discount),
        sale[4] == amount_value(sales_price),
        list_price matches Some(digits) ==> -10_000_000 < digits < 10_000_000,
        wholesale_cost matches Some(digits) ==> -10_000_000 < digits < 10_000_000,
        discount matches Some(digits) ==> -10_000_000 < digits < 10_000_000,
        sales_price matches Some(digits) ==> -10_000_000 < digits < 10_000_000,
    ensures
        half_value(half) == half_amount_of(sale, 1, divisor),
{
    match (list_price, wholesale_cost, discount, sales_price) {
        (Some(list_price), Some(wholesale_cost), Some(discount), Some(sales_price)) => {
            assert(amount_digits(sale, 1) == Some(
                list_price - wholesale_cost - discount + sales_price,
            ));
            Some(
                halve_digits(list_price - wholesale_cost - discount + sales_price, hundred, divisor),
            )
        },
        _ => {
            assert(amount_digits(sale, 1) is None);
            None
        },
    }
}

/// Adds what the plan adds up of the sales of a batch that are in the two years and have the key
/// of a customer to the buffers, and sends the entries of each buffer that has enough for a
/// chunk.
fn split_sales(
    batch: &RecordBatch,
    lookup: &YearLookup,
    buffers: &mut Vec<EntryBuffer>,
    kind: usize,
    worker_count: usize,
    hundred: f64,
    divisor: f64,
    sender: &mut dyn Sender<SalesChunk>,
    dates: Ghost<Rows>,
    years: Ghost<Seq<Value>>,
) -> (result: UnaryResult<Ghost<Seq<SalesChunk>>>)
    requires
        worker_count > 0,
        batch.column_types() == sale_types(),
        hundred == nearest_float(pow(10, 2)),
        are_date_rows(dates@),
        lookup.is_right(dates@, years@),
        are_buffers(old(buffers)@, worker_count as int),
    ensures
        result matches Ok(sent) ==> {
            &&& final(sender).sent() == old(sender).sent() + sent@
            &&& are_chunks(sent@, kind as int, worker_count as int)
            &&& are_buffers(final(buffers)@, worker_count as int)
            &&& rows_of_items(sent@, rows_in_chunk(years@)).add(
                rows_of_items(final(buffers)@, rows_in_buffer(years@)),
            ) == rows_of_items(old(buffers)@, rows_in_buffer(years@)).add(
                customer_values_in(dates@, Value::Float(divisor))(*batch),
            )
        },
{
    let ghost rows = batch.rows();
    let ghost nothing = Multiset::<Row>::empty();
    let ghost pending = rows_of_items(buffers@, rows_in_buffer(years@));
    let ghost sent_before = sender.sent();
    let ghost chunk_rows = rows_in_chunk(years@);
    let ghost buffer_rows = rows_in_buffer(years@);
    let ghost divisor_value = Value::Float(divisor);
    let customers = batch.read_column::<i32>(0);
    let date_keys = batch.read_column::<i32>(1);
    let list_prices = read_amounts(batch, 2)?;
    let wholesale_costs = read_amounts(batch, 3)?;
    let discounts = read_amounts(batch, 4)?;
    let sales_prices = read_amounts(batch, 5)?;
    let row_count = batch.count_rows();
    let ghost mut sent = Seq::<SalesChunk>::empty();
    // The sales that are being added up, if `is_adding_up`.
    let mut run = HalfEntry { customer: 0, year: 0, has_value: false, total: 0.0 };
    let mut is_adding_up = false;
    let ghost mut run_halves = Seq::<Option<f64>>::empty();
    proof {
        batch.values_have_their_types();
        assert forall|i: int| 0 <= i < rows.len() implies is_sale_row(#[trigger] rows[i]) by {
            let types = batch.column_types();
            assert(types[0] == Type::Int32 && types[1] == Type::Int32);
            assert(types[2] == Type::Decimal { precision: 7, scale: 2 });
            assert(types[3] == Type::Decimal { precision: 7, scale: 2 });
            assert(types[4] == Type::Decimal { precision: 7, scale: 2 });
            assert(types[5] == Type::Decimal { precision: 7, scale: 2 });
        }
        assert(rows.take(0) =~= Seq::empty());
        assert(rows.take(0).to_multiset() =~= nothing);
        no_sales_have_no_values(dates@, divisor_value);
        assert(nothing.filter(is_for_a_customer()) =~= nothing);
        assert(sent_before + sent =~= sent_before);
        assert(entry_rows(run, run_halves, years@) =~= nothing);
        assert(nothing.add(pending).add(nothing) =~= pending.add(nothing));
    }
    for i in 0..row_count
        invariant
            worker_count > 0,
            hundred == nearest_float(pow(10, 2)),
            rows == batch.rows(),
            row_count == rows.len(),
            customers@.len() == rows.len(),
            date_keys@.len() == rows.len(),
            list_prices@.len() == rows.len(),
            wholesale_costs@.len() == rows.len(),
            discounts@.len() == rows.len(),
            sales_prices@.len() == rows.len(),
            forall|row: int|
                0 <= row < rows.len() ==> {
                    &&& is_sale_row(#[trigger] rows[row])
                    &&& rows[row][0] == value_or_null(customers@[row])
                    &&& rows[row][1] == value_or_null(date_keys@[row])
                    &&& rows[row][2] == amount_value(list_prices@[row])
                    &&& rows[row][3] == amount_value(wholesale_costs@[row])
                    &&& rows[row][4] == amount_value(discounts@[row])
                    &&& rows[row][5] == amount_value(sales_prices@[row])
                    &&& list_prices@[row] matches Some(digits) ==> -10_000_000 < digits < 10_000_000
                    &&& wholesale_costs@[row] matches Some(digits) ==> -10_000_000 < digits
                        < 10_000_000
                    &&& discounts@[row] matches Some(digits) ==> -10_000_000 < digits < 10_000_000
                    &&& sales_prices@[row] matches Some(digits) ==> -10_000_000 < digits
                        < 10_000_000
                },
            are_date_rows(dates@),
            lookup.is_right(dates@, years@),
            nothing == Multiset::<Row>::empty(),
            chunk_rows == rows_in_chunk(years@),
            buffer_rows == rows_in_buffer(years@),
            divisor_value == Value::Float(divisor),
            are_buffers(buffers@, worker_count as int),
            sender.sent() == sent_before + sent,
            are_chunks(sent, kind as int, worker_count as int),
            is_adding_up ==> is_entry_of(run, run_halves) && run.year < 2 && run.customer
                < key_count(),
            !is_adding_up ==> run_halves.len() == 0,
            rows_of_items(sent, chunk_rows).add(rows_of_items(buffers@, buffer_rows)).add(
                entry_rows(run, run_halves, years@),
            ) == pending.add(
                values_in_years(rows.take(i as int).to_multiset(), dates@, divisor_value).filter(
                    is_for_a_customer(),
                ),
            ),
    {
        let ghost sale = rows[i as int];
        let ghost earlier = values_in_years(rows.take(i as int).to_multiset(), dates@, divisor_value);
        let ghost one = values_in_years(Multiset::singleton(sale), dates@, divisor_value);
        let ghost sent_rows = rows_of_items(sent, chunk_rows);
        let ghost waiting = rows_of_items(buffers@, buffer_rows);
        let ghost run_rows = entry_rows(run, run_halves, years@);
        proof {
            one_more_value_is_read(dates@, divisor_value, rows, i as int);
            assert(earlier.add(one).filter(is_for_a_customer()) =~= earlier.filter(
                is_for_a_customer(),
            ).add(one.filter(is_for_a_customer())));
        }
        let year = match date_keys.read(i) {
            Some(date) => {
                proof {
                    assert(lookup.knows(date as int, dates@, years@));
                }
                lookup.find(date)
            },
            None => None,
        };
        let Some(year) = year else {
            proof {
                sale_without_date_has_no_value(sale, dates@, divisor_value);
                assert(one.filter(is_for_a_customer()) =~= nothing);
                assert(earlier.filter(is_for_a_customer()).add(nothing) =~= earlier.filter(
                    is_for_a_customer(),
                ));
            }
            continue ;
        };
        let ghost date = date_keys@[i as int]->Some_0;
        let ghost date_row = lookup.row_of(date as int);
        let ghost found = value_of_sale(sale, date_row, divisor);
        proof {
            assert(lookup.knows(date as int, dates@, years@));
            sale_on_its_date_has_a_value(sale, dates@, date_row, divisor);
            assert(one == Multiset::singleton(found));
        }
        let customer = match customers.read(i) {
            Some(customer) if customer >= 0 => customer as u32,
            _ => {
                proof {
                    assert(!is_for_a_customer()(found));
                    assert(one.filter(is_for_a_customer()) =~= nothing);
                    assert(earlier.filter(is_for_a_customer()).add(nothing) =~= earlier.filter(
                        is_for_a_customer(),
                    ));
                }
                continue ;
            },
        };
        let half = halve_amounts(
            list_prices.read(i),
            wholesale_costs.read(i),
            discounts.read(i),
            sales_prices.read(i),
            hundred,
            divisor,
            Ghost(sale_in_year(sale, date_row)),
        );
        proof {
            assert(found =~= sale_row(customer as int, half, years@[year as int]));
            assert(is_for_a_customer()(found));
            assert(one.filter(is_for_a_customer()) =~= one);
        }
        let (next_run, more, next_halves) = add_sale_to_sums(
            buffers,
            run,
            is_adding_up,
            Ghost(run_halves),
            customer,
            year,
            half,
            kind,
            worker_count,
            sender,
            years,
        )?;
        proof {
            let more_rows = rows_of_items(more@, chunk_rows);
            let waiting_after = rows_of_items(buffers@, buffer_rows);
            let next_rows = entry_rows(next_run, next_halves@, years@);
            rows_of_both(sent, more@, chunk_rows);
            chunks_of_both_are_right(sent, more@, kind as int, worker_count as int);
            assert(sent_before + (sent + more@) =~= sent_before + sent + more@);
            assert(sent_rows.add(more_rows).add(waiting_after).add(next_rows) =~= sent_rows.add(
                more_rows.add(waiting_after).add(next_rows),
            ));
            assert(sent_rows.add(waiting.add(run_rows).insert(found)) =~= sent_rows.add(waiting).add(
                run_rows,
            ).add(one));
            assert(pending.add(earlier.filter(is_for_a_customer()).add(one)) =~= pending.add(
                earlier.filter(is_for_a_customer()),
            ).add(one));
            sent = sent + more@;
            run_halves = next_halves@;
        }
        run = next_run;
        is_adding_up = true;
    }
    proof {
        assert(rows.take(rows.len() as int) =~= rows);
    }
    if is_adding_up {
        let ghost sent_rows = rows_of_items(sent, chunk_rows);
        let ghost waiting = rows_of_items(buffers@, buffer_rows);
        let ghost run_rows = entry_rows(run, run_halves, years@);
        let more = add_sum(buffers, run, Ghost(run_halves), kind, worker_count, sender, years)?;
        proof {
            let more_rows = rows_of_items(more@, chunk_rows);
            let waiting_after = rows_of_items(buffers@, buffer_rows);
            rows_of_both(sent, more@, chunk_rows);
            chunks_of_both_are_right(sent, more@, kind as int, worker_count as int);
            assert(sent_before + (sent + more@) =~= sent_before + sent + more@);
            assert(sent_rows.add(more_rows).add(waiting_after) =~= sent_rows.add(
                more_rows.add(waiting_after),
            ));
            assert(sent_rows.add(waiting.add(run_rows)) =~= sent_rows.add(waiting).add(run_rows));
            sent = sent + more@;
        }
    } else {
        proof {
            let sent_rows = rows_of_items(sent, chunk_rows);
            let waiting = rows_of_items(buffers@, buffer_rows);
            assert(entry_rows(run, run_halves, years@) =~= nothing);
            assert(sent_rows.add(waiting).add(nothing) =~= sent_rows.add(waiting));
        }
    }
    Ok(Ghost(sent))
}

/// Sends all entries that wait.
fn send_all_chunks(
    buffers: &mut Vec<EntryBuffer>,
    kind: usize,
    worker_count: usize,
    sender: &mut dyn Sender<SalesChunk>,
    Ghost(years): Ghost<Seq<Value>>,
) -> (result: UnaryResult<Ghost<Seq<SalesChunk>>>)
    requires
        are_buffers(old(buffers)@, worker_count as int),
    ensures
        result matches Ok(sent) ==> {
            &&& final(sender).sent() == old(sender).sent() + sent@
            &&& are_chunks(sent@, kind as int, worker_count as int)
            &&& are_buffers(final(buffers)@, worker_count as int)
            &&& rows_of_items(sent@, rows_in_chunk(years)) == rows_of_items(
                old(buffers)@,
                rows_in_buffer(years),
            )
            &&& rows_of_items(final(buffers)@, rows_in_buffer(years)) == Multiset::<Row>::empty()
        },
{
    let ghost pending = rows_of_items(buffers@, rows_in_buffer(years));
    let ghost sent_before = sender.sent();
    let ghost mut sent = Seq::<SalesChunk>::empty();
    let buffer_count = buffers.len();
    proof {
        assert(sent_before + sent =~= sent_before);
        assert(Multiset::<Row>::empty().add(pending) =~= pending);
    }
    for owner in 0..buffer_count
        invariant
            buffer_count == buffers.len(),
            buffer_count == worker_count,
            are_buffers(buffers@, worker_count as int),
            sender.sent() == sent_before + sent,
            are_chunks(sent, kind as int, worker_count as int),
            rows_of_items(sent, rows_in_chunk(years)).add(
                rows_of_items(buffers@, rows_in_buffer(years)),
            ) == pending,
            forall|w: int| 0 <= w < owner ==> (#[trigger] buffers[w]).entries@.len() == 0,
    {
        let ghost before = buffers@;
        if buffers[owner].entries.len() > 0 {
            let chunk = send_chunk(buffers, owner, kind, 0, sender, Ghost(years))?;
            proof {
                let sent_rows = rows_of_items(sent, rows_in_chunk(years));
                let chunk_rows = rows_in_chunk(years)(chunk@);
                let waiting_after = rows_of_items(buffers@, rows_in_buffer(years));
                rows_of_one_more_chunk(sent, chunk@, years);
                assert(sent_rows.add(chunk_rows).add(waiting_after) =~= sent_rows.add(
                    waiting_after.add(chunk_rows),
                ));
                assert(sent_before + sent.push(chunk@) =~= (sent_before + sent).push(chunk@));
                sent = sent.push(chunk@);
            }
        }
        assert forall|w: int| 0 <= w < owner + 1 implies (#[trigger] buffers[w]).entries@.len()
            == 0 by {
            if w < owner {
                assert(buffers[w] == before[w]);
            }
        }
    }
    proof {
        empty_buffers_have_no_rows(buffers@, years);
        let sent_rows = rows_of_items(sent, rows_in_chunk(years));
        assert(sent_rows.add(Multiset::<Row>::empty()) =~= sent_rows);
    }
    Ok(Ghost(sent))
}

pub struct SendSales {
    kind: usize,
    worker_count: usize,
    /// `None` if the dates could not be read.
    lookup: Option<YearLookup>,
    /// Why the dates could not be read, until the first batch fails with it.
    failure: Option<UnaryError>,
    buffers: Vec<EntryBuffer>,
    has_unsent_sales: bool,
    /// One hundred, which the amounts are divided by to become floats.
    hundred: f64,
    /// What the plan divides the amounts by.
    divisor: f64,
    all_dates: Ghost<Rows>,
    first_year: Ghost<Value>,
    step: Ghost<Value>,
    history: Ghost<Seq<Taken<RecordBatch, SalesChunk>>>,
}

/// The two years as the plan has them.
pub open spec fn year_values(first_year: Value, step: Value) -> Seq<Value> {
    seq![first_year, year_after(first_year, step)]
}

impl SendSales {
    /// Reads the dates, publishes the first and the last key of those in `years`, and starts
    /// without sales. `years` are the two years, or `None` if the first one is NULL.
    pub fn create(
        date_batches: AllSent<RecordBatch>,
        years: Option<(i32, i32)>,
        kind: usize,
        worker_count: usize,
        divisor: f64,
        bounds: DateBounds,
        all_dates: Ghost<Rows>,
        first_year: Ghost<Value>,
        step: Ghost<Value>,
    ) -> (operator: Self)
        requires
            worker_count > 0,
            are_dates_of(date_batches@, all_dates@),
            are_years_of(years, first_year@, step@),
            bounds.are_of(dates_in_years(all_dates@, first_year@, step@)),
        ensures
            operator.invariant(),
            operator.definition() == sends_sales(
                dates_in_years(all_dates@, first_year@, step@),
                year_values(first_year@, step@),
                Value::Float(divisor),
                kind as int,
                worker_count as int,
            ),
            operator.history() == Seq::<Taken<RecordBatch, SalesChunk>>::empty(),
    {
        let ghost dates = dates_in_years(all_dates@, first_year@, step@);
        let ghost year_values = year_values(first_year@, step@);
        let built = match YearLookup::create(
            date_batches.as_slice(),
            years,
            all_dates,
            first_year,
            step,
        ) {
            Ok(lookup) => {
                let (first_key, last_key) = lookup.find_key_range(Ghost(dates), Ghost(year_values));
                match bounds.publish(first_key, last_key, Ghost(dates)) {
                    Ok(()) => Ok(lookup),
                    Err(error) => Err(error),
                }
            },
            Err(error) => Err(error),
        };
        let (lookup, failure) = match built {
            Ok(lookup) => (Some(lookup), None),
            Err(error) => (None, Some(error)),
        };
        let operator = SendSales {
            kind,
            worker_count,
            lookup,
            failure,
            buffers: create_buffers(worker_count, Ghost(year_values)),
            has_unsent_sales: false,
            hundred: find_hundred(),
            divisor,
            all_dates,
            first_year,
            step,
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

    spec fn dates(&self) -> Rows {
        dates_in_years(self.all_dates@, self.first_year@, self.step@)
    }

    spec fn years(&self) -> Seq<Value> {
        year_values(self.first_year@, self.step@)
    }

    spec fn own_definition(&self) -> OperatorDefinition<RecordBatch, SalesChunk> {
        sends_sales(
            self.dates(),
            self.years(),
            Value::Float(self.divisor),
            self.kind as int,
            self.worker_count as int,
        )
    }

    proof fn sends_what_is_defined(&self)
        requires
            self.invariant(),
        ensures
            (self.definition().allows)(self.history(), false),
            !self.has_unsent_sales ==> (self.definition().allows)(self.history(), true),
    {
        if !self.has_unsent_sales {
            let sent = rows_of_items(items_sent(self.history@), rows_in_chunk(self.years()));
            assert(sent.add(Multiset::empty()) =~= sent);
        }
    }
}

impl operator::UnarySpecImpl<RecordBatch, SalesChunk> for SendSales {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, SalesChunk> {
        self.own_definition()
    }

    closed spec fn invariant(&self) -> bool {
        let sent = items_sent(self.history@);
        let waiting = rows_of_items(self.buffers@, rows_in_buffer(self.years()));
        &&& self.worker_count > 0
        &&& self.hundred == nearest_float(pow(10, 2))
        &&& are_date_rows(self.all_dates@)
        &&& are_buffers(self.buffers@, self.worker_count as int)
        &&& self.lookup matches Some(lookup) ==> lookup.is_right(self.dates(), self.years())
        &&& are_chunks(sent, self.kind as int, self.worker_count as int)
        &&& rows_of_items(sent, rows_in_chunk(self.years())).add(waiting) == rows_of_items(
            items_taken(self.history@),
            customer_values_in(self.dates(), Value::Float(self.divisor)),
        )
        &&& self.has_unsent_sales ==> self.history@.len() > 0
        &&& !self.has_unsent_sales ==> waiting == Multiset::<Row>::empty()
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, SalesChunk>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

impl Unary<RecordBatch, SalesChunk> for SendSales {
    fn ready_for_more_work(&mut self) -> bool {
        true
    }

    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<SalesChunk>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        let ghost dates = self.dates();
        let ghost years = self.years();
        if let Some(error) = self.failure.take() {
            return Err(error);
        }
        let Some(lookup) = &self.lookup else {
            return Err(create_error("the dates could not be read"));
        };
        assert(are_date_rows(dates)) by {
            assert forall|date: Row| #[trigger] dates.count(date) > 0 implies is_date_row(date) by {
                assert(self.all_dates@.count(date) > 0);
            }
        }
        let sent = split_sales(
            &batch,
            lookup,
            &mut self.buffers,
            self.kind,
            self.worker_count,
            self.hundred,
            self.divisor,
            sender,
            Ghost(dates),
            Ghost(years),
        )?;
        self.has_unsent_sales = true;
        self.history = Ghost(before.history@.push(Taken { item: batch, sent: sent@ }));
        proof {
            let (taken, sent_earlier) = (items_taken(before.history@), items_sent(before.history@));
            let (chunk_rows, buffer_rows) = (rows_in_chunk(years), rows_in_buffer(years));
            assert(sent_between(old(sender).sent(), sender.sent()) =~= sent@);
            taking_in_and_sending_goes_on(before.history@, batch, sent@);
            rows_of_both(sent_earlier, sent@, chunk_rows);
            chunks_of_both_are_right(
                sent_earlier,
                sent@,
                self.kind as int,
                self.worker_count as int,
            );
            assert(taken.push(batch).drop_last() =~= taken);
            let earlier_rows = rows_of_items(sent_earlier, chunk_rows);
            let new_rows = rows_of_items(sent@, chunk_rows);
            let waiting_before = rows_of_items(before.buffers@, buffer_rows);
            let waiting = rows_of_items(self.buffers@, buffer_rows);
            let of_batch = customer_values_in(dates, Value::Float(self.divisor))(batch);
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
        sender: &mut dyn Sender<SalesChunk>,
        io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(WorkStatus::Pending)
    }

    /// Sends the entries that still wait.
    fn finish(&mut self, sender: &mut dyn Sender<SalesChunk>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==> (final(self).definition().allows)(
                final(self).history(),
                true,
            ),
    {
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        let ghost years = self.years();
        proof {
            nothing_was_sent(self.history@, sender.sent());
            self.sends_what_is_defined();
        }
        if !self.has_unsent_sales {
            return Ok(true);
        }
        let sent = send_all_chunks(
            &mut self.buffers,
            self.kind,
            self.worker_count,
            sender,
            Ghost(years),
        )?;
        self.has_unsent_sales = false;
        self.history = Ghost(continue_history(before.history@, sent@));
        proof {
            let sent_earlier = items_sent(before.history@);
            assert(sent_between(sent_before, sender.sent()) =~= sent@);
            sending_goes_on(before.history@, sent@);
            rows_of_both(sent_earlier, sent@, rows_in_chunk(years));
            chunks_of_both_are_right(
                sent_earlier,
                sent@,
                self.kind as int,
                self.worker_count as int,
            );
            let all_sent = rows_of_items(sent_earlier + sent@, rows_in_chunk(years));
            assert(all_sent.add(Multiset::<Row>::empty()) =~= all_sent);
        }
        Ok(true)
    }
}

pub proof fn send_sales_is_proved()
    ensures
        is_proved::<RecordBatch, SalesChunk, SendSales>(),
{
    assert forall|operator: SendSales|
        #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(operator.history(), false) by {
        operator.sends_what_is_defined();
    }
}

} // verus!
