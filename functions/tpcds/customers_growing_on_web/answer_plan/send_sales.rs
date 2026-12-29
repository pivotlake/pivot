//! The operator that reads the sales a worker gets, once all dates are there. When it starts, it
//! publishes the first and the last key of the dates of the two years. It looks up the year of
//! each sale, takes its discount from its list price, adds up sales to one customer in one year
//! that come one after the other, and sends what they come to to the worker that has the
//! customer. Entries for one worker wait together until there are enough for a chunk.

use super::conditions::year_after;
use super::date_bounds::DateBounds;
use super::row_facts::has_key_below;
use super::sale_rows::{
    are_date_rows, dates_in_years, digits_are_the_amount, is_sale_row, one_more_sale_is_read,
    paid_value, sale_in_year, sale_is_on_its_date, sale_types, sale_without_date_is_left_out,
    sales_in_years,
};
use super::sales_chunks::{
    PaidEntry, SalePrices, SalesChunk, are_entries_for, entry_rows, has_net_price, is_any_paid,
    is_entry_for, is_entry_of, one_more_entry_adds_its_rows, one_more_sale_adds_its_row,
    paid_digits, rows_in_chunk, rows_of_entries, sale_row, sale_rows, sum_paid,
};
use super::year_lookup::{YearLookup, are_dates_of, are_years_of};
use super::year_totals::key_count;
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
use arrow_array::RecordBatch;
use dispatch::{OperatorIO, Sender, Unary, UnaryError, UnaryResult, WorkStatus};
use planner::types::Type;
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

/// The sales of a batch in the two years, of those that have the key of a customer.
pub open spec fn customer_sales_in(dates: Rows) -> spec_fn(RecordBatch) -> Rows {
    |batch: RecordBatch| sales_in_years(rows_in()(batch), dates).filter(is_for_a_customer())
}

/// Whether each chunk is for one of the workers, and has sales of `kind`.
pub open spec fn are_chunks(chunks: Seq<SalesChunk>, kind: int, worker_count: int) -> bool {
    forall|i: int|
        0 <= i < chunks.len() ==> (#[trigger] chunks[i]).is_right(worker_count) && chunks[i].kind
            == kind
}

/// Sends every sale it took in that is on one of `dates` and has the key of a customer once, in
/// a chunk for the worker of the customer. When it is not finished, some of them can still
/// wait. `years` are the two years that the dates are in.
pub open spec fn sends_sales(dates: Rows, years: Seq<Value>, kind: int, worker_count: int) -> OperatorDefinition<
    RecordBatch,
    SalesChunk,
> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, item: RecordBatch|
            {
                &&& item.column_types() == sale_types()
                &&& forall|i: int| 0 <= i < item.rows().len() ==> is_sale_row(#[trigger] item.rows()[i])
            },
        allows: |history: Seq<Taken<RecordBatch, SalesChunk>>, is_finished: bool|
            {
                let sent = items_sent(history);
                &&& are_chunks(sent, kind, worker_count)
                &&& is_finished ==> rows_of_items(sent, rows_in_chunk(years)) == rows_of_items(
                    items_taken(history),
                    customer_sales_in(dates),
                )
            },
    }
}

/// The entries that wait to be sent to one worker.
pub struct EntryBuffer {
    pub entries: Vec<PaidEntry>,
    /// The prices of the sales of each entry.
    pub paid: Ghost<Seq<Seq<SalePrices>>>,
}

impl EntryBuffer {
    /// Adds an entry, and returns how many there are.
    #[inline(always)]
    fn add(&mut self, entry: PaidEntry, Ghost(paid): Ghost<Seq<SalePrices>>) -> (count: usize)
        ensures
            final(self).entries@ == old(self).entries@.push(entry),
            final(self).paid@ == old(self).paid@.push(paid),
            count == final(self).entries@.len(),
    {
        self.entries.push(entry);
        self.paid = Ghost(self.paid@.push(paid));
        self.entries.len()
    }
}

/// The sales of a buffer, as the plan has them.
pub open spec fn rows_in_buffer(years: Seq<Value>) -> spec_fn(EntryBuffer) -> Rows {
    |buffer: EntryBuffer| rows_of_entries(buffer.entries@, buffer.paid@, years)
}

/// Whether there is a buffer for each worker, with entries for customers of that worker.
pub open spec fn are_buffers(buffers: Seq<EntryBuffer>, worker_count: int) -> bool {
    &&& buffers.len() == worker_count
    &&& forall|w: int|
        0 <= w < buffers.len() ==> are_entries_for(
            (#[trigger] buffers[w]).entries@,
            buffers[w].paid@,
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
                    && buffers@[w].paid@.len() == 0,
    {
        buffers.push(EntryBuffer { entries: Vec::new(), paid: Ghost(Seq::empty()) });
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
    entry: PaidEntry,
    Ghost(paid): Ghost<Seq<SalePrices>>,
    Ghost(worker_count): Ghost<int>,
    Ghost(years): Ghost<Seq<Value>>,
) -> (count: usize)
    requires
        are_buffers(old(buffers)@, worker_count),
        owner < worker_count,
        is_entry_for(entry, owner as int, worker_count),
        is_entry_of(entry, paid),
    ensures
        are_buffers(final(buffers)@, worker_count),
        count == final(buffers)[owner as int].entries@.len(),
        rows_of_items(final(buffers)@, rows_in_buffer(years)) == rows_of_items(
            old(buffers)@,
            rows_in_buffer(years),
        ).add(entry_rows(entry, paid, years)),
{
    let ghost before = buffers@;
    let count = buffers[owner].add(entry, Ghost(paid));
    proof {
        let after = buffers@;
        let more = entry_rows(entry, paid, years);
        let given = before[owner as int];
        assert(after =~= before.update(owner as int, after[owner as int]));
        assert(are_entries_for(given.entries@, given.paid@, owner as int, worker_count));
        one_more_entry_adds_its_rows(given.entries@, given.paid@, years, entry, paid);
        one_item_gets_more(before, after, owner as int, rows_in_buffer(years), more);
        assert forall|w: int| 0 <= w < after.len() implies are_entries_for(
            (#[trigger] after[w]).entries@,
            after[w].paid@,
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
                ) && is_entry_of(after[w].entries@[i], after[w].paid@[i]) by {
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
    let mut buffer = EntryBuffer { entries: Vec::with_capacity(capacity), paid: Ghost(Seq::empty()) };
    core::mem::swap(&mut buffers[owner], &mut buffer);
    let chunk = SalesChunk { owner, kind, entries: buffer.entries, paid: buffer.paid };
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
            before[owner as int].paid@,
            owner as int,
            worker_count,
        ));
        assert forall|w: int| 0 <= w < after.len() implies are_entries_for(
            (#[trigger] after[w]).entries@,
            after[w].paid@,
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
    entry: PaidEntry,
    Ghost(paid): Ghost<Seq<SalePrices>>,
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
        is_entry_of(entry, paid),
    ensures
        result matches Ok(sent) ==> {
            &&& final(sender).sent() == old(sender).sent() + sent@
            &&& are_chunks(sent@, kind as int, worker_count as int)
            &&& are_buffers(final(buffers)@, worker_count as int)
            &&& rows_of_items(sent@, rows_in_chunk(years)).add(
                rows_of_items(final(buffers)@, rows_in_buffer(years)),
            ) == rows_of_items(old(buffers)@, rows_in_buffer(years)).add(
                entry_rows(entry, paid, years),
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
        Ghost(paid),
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

/// Adds the sales of a batch that are in the two years and have the key of a customer to the
/// buffers, and sends the entries of each buffer that has enough for a chunk.
fn split_sales(
    batch: &RecordBatch,
    lookup: &YearLookup,
    buffers: &mut Vec<EntryBuffer>,
    kind: usize,
    worker_count: usize,
    sender: &mut dyn Sender<SalesChunk>,
    dates: Ghost<Rows>,
    years: Ghost<Seq<Value>>,
) -> (result: UnaryResult<Ghost<Seq<SalesChunk>>>)
    requires
        worker_count > 0,
        batch.column_types() == sale_types(),
        forall|i: int| 0 <= i < batch.rows().len() ==> is_sale_row(#[trigger] batch.rows()[i]),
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
                customer_sales_in(dates@)(*batch),
            )
        },
{
    let ghost rows = batch.rows();
    let ghost nothing = Multiset::<Row>::empty();
    let ghost pending = rows_of_items(buffers@, rows_in_buffer(years@));
    let ghost sent_before = sender.sent();
    let ghost chunk_rows = rows_in_chunk(years@);
    let ghost buffer_rows = rows_in_buffer(years@);
    let with_list_digits = batch.reinterpret_column(2, Type::Int64)?;
    let with_digits = with_list_digits.reinterpret_column(3, Type::Int64)?;
    let customers = batch.read_column::<i32>(0);
    let date_keys = batch.read_column::<i32>(1);
    let list_prices = with_digits.read_column::<i64>(2);
    let discounts = with_digits.read_column::<i64>(3);
    let row_count = batch.count_rows();
    let ghost mut sent = Seq::<SalesChunk>::empty();
    // The sales that are being added up, if `is_adding_up`.
    let mut run = PaidEntry { customer: 0, year: 0, has_value: false, digits: 0 };
    let mut is_adding_up = false;
    let ghost mut run_paid = Seq::<SalePrices>::empty();
    proof {
        assert(rows.take(0) =~= Seq::empty());
        assert(rows.take(0).to_multiset() =~= nothing);
        super::sale_rows::no_sales_are_in_no_years(dates@);
        assert(nothing.filter(is_for_a_customer()) =~= nothing);
        assert(sent_before + sent =~= sent_before);
        assert(entry_rows(run, run_paid, years@) =~= nothing);
        assert(nothing.add(pending).add(nothing) =~= pending.add(nothing));
        assert forall|i: int| 0 <= i < rows.len() implies (#[trigger] rows[i])[2] == paid_value(
            list_prices@[i],
        ) && rows[i][3] == paid_value(discounts@[i]) by {
            assert(is_sale_row(rows[i]));
            let list = reinterpret(rows[i][2], sale_types()[2], Type::Int64);
            let discount = reinterpret(rows[i][3], sale_types()[3], Type::Int64);
            assert(batch.column_types()[2] == sale_types()[2]);
            assert(with_list_digits.rows()[i] == rows[i].update(2, list));
            assert(with_list_digits.column_types()[3] == sale_types()[3]);
            assert(with_digits.rows()[i] == with_list_digits.rows()[i].update(3, discount));
            assert(with_digits.rows()[i][2] == list);
            assert(with_digits.rows()[i][3] == discount);
            assert(value_or_null(list_prices@[i]) == with_digits.rows()[i][2]);
            assert(value_or_null(discounts@[i]) == with_digits.rows()[i][3]);
            digits_are_the_amount(rows[i], 2, list_prices@[i]);
            digits_are_the_amount(rows[i], 3, discounts@[i]);
        }
    }
    for i in 0..row_count
        invariant
            worker_count > 0,
            rows == batch.rows(),
            row_count == rows.len(),
            customers@.len() == rows.len(),
            date_keys@.len() == rows.len(),
            list_prices@.len() == rows.len(),
            discounts@.len() == rows.len(),
            forall|row: int|
                0 <= row < rows.len() ==> {
                    &&& is_sale_row(#[trigger] rows[row])
                    &&& rows[row][0] == value_or_null(customers@[row])
                    &&& rows[row][1] == value_or_null(date_keys@[row])
                    &&& rows[row][2] == paid_value(list_prices@[row])
                    &&& rows[row][3] == paid_value(discounts@[row])
                },
            are_date_rows(dates@),
            lookup.is_right(dates@, years@),
            nothing == Multiset::<Row>::empty(),
            chunk_rows == rows_in_chunk(years@),
            buffer_rows == rows_in_buffer(years@),
            are_buffers(buffers@, worker_count as int),
            sender.sent() == sent_before + sent,
            are_chunks(sent, kind as int, worker_count as int),
            is_adding_up ==> is_entry_of(run, run_paid) && run.year < 2 && run.customer
                < key_count(),
            !is_adding_up ==> run_paid.len() == 0,
            rows_of_items(sent, chunk_rows).add(rows_of_items(buffers@, buffer_rows)).add(
                entry_rows(run, run_paid, years@),
            ) == pending.add(
                sales_in_years(rows.take(i as int).to_multiset(), dates@).filter(
                    is_for_a_customer(),
                ),
            ),
    {
        let ghost sale = rows[i as int];
        let ghost earlier = sales_in_years(rows.take(i as int).to_multiset(), dates@);
        let ghost one = sales_in_years(Multiset::singleton(sale), dates@);
        let ghost sent_rows = rows_of_items(sent, chunk_rows);
        let ghost waiting = rows_of_items(buffers@, buffer_rows);
        let ghost run_rows = entry_rows(run, run_paid, years@);
        proof {
            one_more_sale_is_read(dates@, rows, i as int);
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
                sale_without_date_is_left_out(sale, dates@);
                assert(one.filter(is_for_a_customer()) =~= nothing);
                assert(earlier.filter(is_for_a_customer()).add(nothing) =~= earlier.filter(
                    is_for_a_customer(),
                ));
            }
            continue ;
        };
        let ghost date = date_keys@[i as int]->Some_0;
        let ghost found = sale_in_year(sale, lookup.row_of(date as int));
        proof {
            assert(lookup.knows(date as int, dates@, years@));
            sale_is_on_its_date(sale, dates@, lookup.row_of(date as int));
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
        let list_price = list_prices.read(i);
        let discount = discounts.read(i);
        let ghost paid_now = SalePrices { list: list_price, discount };
        let net_price = match (list_price, discount) {
            (Some(list_price), Some(discount)) => {
                let Some(net_price) = list_price.checked_sub(discount) else {
                    return Err(
                        create_error("the list price less the discount of a sale is too large"),
                    );
                };
                Some(net_price)
            },
            _ => None,
        };
        proof {
            assert(net_price.is_some() == has_net_price(paid_now));
            assert(net_price matches Some(digits) ==> digits == paid_digits(paid_now));
            assert(found =~= sale_row(customer as int, paid_now, years@[year as int]));
            assert(is_for_a_customer()(found));
            assert(one.filter(is_for_a_customer()) =~= one);
        }
        let all_paid = if is_adding_up && run.customer == customer && run.year == year {
            match net_price {
                Some(digits) => run.digits.checked_add(digits),
                None => Some(run.digits),
            }
        } else {
            None
        };
        match all_paid {
            Some(digits) => {
                let ghost before = run;
                run.digits = digits;
                run.has_value = run.has_value || net_price.is_some();
                proof {
                    one_more_sale_adds_its_row(
                        customer as int,
                        years@[year as int],
                        run_paid,
                        paid_now,
                    );
                    run_paid = run_paid.push(paid_now);
                    assert(entry_rows(run, run_paid, years@) =~= run_rows.insert(found));
                    assert(sent_rows.add(waiting).add(run_rows.insert(found)) =~= sent_rows.add(
                        waiting,
                    ).add(run_rows).add(one));
                    assert(pending.add(
                        earlier.filter(is_for_a_customer()).add(one),
                    ) =~= pending.add(earlier.filter(is_for_a_customer())).add(one));
                }
            },
            None => {
                if is_adding_up {
                    let more = add_sum(
                        buffers,
                        run,
                        Ghost(run_paid),
                        kind,
                        worker_count,
                        sender,
                        years,
                    )?;
                    proof {
                        let more_rows = rows_of_items(more@, chunk_rows);
                        let waiting_after = rows_of_items(buffers@, buffer_rows);
                        rows_of_both(sent, more@, chunk_rows);
                        chunks_of_both_are_right(sent, more@, kind as int, worker_count as int);
                        assert(sent_before + (sent + more@) =~= sent_before + sent + more@);
                        assert(sent_rows.add(more_rows).add(waiting_after) =~= sent_rows.add(
                            more_rows.add(waiting_after),
                        ));
                        assert(sent_rows.add(waiting.add(run_rows)) =~= sent_rows.add(waiting).add(
                            run_rows,
                        ));
                        sent = sent + more@;
                    }
                }
                let ghost sent_rows_now = rows_of_items(sent, chunk_rows);
                let ghost waiting_now = rows_of_items(buffers@, buffer_rows);
                proof {
                    if !is_adding_up {
                        assert(run_rows =~= nothing);
                        assert(sent_rows.add(waiting).add(nothing) =~= sent_rows.add(waiting));
                    }
                }
                assert(sent_rows_now.add(waiting_now) == sent_rows.add(waiting).add(run_rows));
                run = PaidEntry {
                    customer,
                    year,
                    has_value: net_price.is_some(),
                    digits: match net_price {
                        Some(digits) => digits,
                        None => 0,
                    },
                };
                is_adding_up = true;
                proof {
                    let no_paid = Seq::<SalePrices>::empty();
                    one_more_sale_adds_its_row(
                        customer as int,
                        years@[year as int],
                        no_paid,
                        paid_now,
                    );
                    assert(!is_any_paid(no_paid));
                    assert(sale_rows(customer as int, years@[year as int], no_paid).to_multiset()
                        =~= nothing);
                    run_paid = no_paid.push(paid_now);
                    assert(entry_rows(run, run_paid, years@) =~= nothing.insert(found));
                    assert(sent_rows_now.add(waiting_now).add(nothing.insert(found))
                        =~= sent_rows.add(waiting).add(run_rows).add(one));
                    assert(pending.add(
                        earlier.filter(is_for_a_customer()).add(one),
                    ) =~= pending.add(earlier.filter(is_for_a_customer())).add(one));
                }
            },
        }
    }
    proof {
        assert(rows.take(rows.len() as int) =~= rows);
    }
    if is_adding_up {
        let ghost sent_rows = rows_of_items(sent, chunk_rows);
        let ghost waiting = rows_of_items(buffers@, buffer_rows);
        let ghost run_rows = entry_rows(run, run_paid, years@);
        let more = add_sum(buffers, run, Ghost(run_paid), kind, worker_count, sender, years)?;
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
            assert(entry_rows(run, run_paid, years@) =~= nothing);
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
        sends_sales(self.dates(), self.years(), self.kind as int, self.worker_count as int)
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
        &&& are_date_rows(self.all_dates@)
        &&& are_buffers(self.buffers@, self.worker_count as int)
        &&& self.lookup matches Some(lookup) ==> lookup.is_right(self.dates(), self.years())
        &&& are_chunks(sent, self.kind as int, self.worker_count as int)
        &&& rows_of_items(sent, rows_in_chunk(self.years())).add(waiting) == rows_of_items(
            items_taken(self.history@),
            customer_sales_in(self.dates()),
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
            assert forall|date: Row| #[trigger] dates.count(date) > 0 implies super::sale_rows::is_date_row(
                date,
            ) by {
                assert(self.all_dates@.count(date) > 0);
            }
        }
        let sent = split_sales(
            &batch,
            lookup,
            &mut self.buffers,
            self.kind,
            self.worker_count,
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
            let of_batch = customer_sales_in(dates)(batch);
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
