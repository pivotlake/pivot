//! The operator that reads the sales a worker gets, once all dates are there. When it starts, it
//! publishes the first and the last key of the dates in the three quarters whose sums are read.
//! It looks up the quarter of each sale, adds up sales to one address in one quarter that come
//! one after the other, and sends what they come to to the worker that has the address. Entries
//! for one worker wait together until there are enough for a chunk.

use super::date_bounds::DateBounds;
use super::quarter_lookup::{QuarterLookup, are_dates_of};
use super::row_facts::has_key_below;
use super::sale_rows::{
    QuarterChoice, Quarters, are_date_rows, are_dates_in, digits_are_the_price, is_sale_row,
    one_more_sale_is_read, price_value, sale_in_quarter, sale_is_on_its_date, sale_types,
    sale_without_date_is_left_out, sales_in_quarters,
};
use super::sales_chunks::{
    PriceEntry, SalesChunk, are_entries_for, entry_rows, has_any_price, is_entry_for, is_entry_of,
    key_count, one_more_entry_adds_its_rows, one_more_sale_adds_its_row, rows_in_chunk,
    rows_of_entries, sale_row, sale_rows,
};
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
use sql_semantics::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// How many entries for one worker wait before they are sent.
pub const CHUNK_SIZE: usize = 4096;

/// Whether a sale has the key of an address. No address has another key.
pub open spec fn is_for_an_address() -> spec_fn(Row) -> bool {
    |row: Row| has_key_below(row, 0, key_count())
}

/// The sales of a batch on one of `dates`, of those that have the key of an address.
pub open spec fn address_sales_in(dates: Rows) -> spec_fn(RecordBatch) -> Rows {
    |batch: RecordBatch| sales_in_quarters(rows_in()(batch), dates).filter(is_for_an_address())
}

/// Whether each chunk is for one of the workers, and has sales of `kind`.
pub open spec fn are_chunks(chunks: Seq<SalesChunk>, kind: int, worker_count: int) -> bool {
    forall|i: int|
        0 <= i < chunks.len() ==> (#[trigger] chunks[i]).is_right(worker_count) && chunks[i].kind
            == kind
}

/// Sends every sale it took in that is on one of `dates` and has the key of an address once, in
/// a chunk for the worker of the address. When it is not finished, some of them can still
/// wait. `quarters` are the year and the quarters that the dates are in.
pub open spec fn sends_sales(dates: Rows, quarters: Quarters, kind: int, worker_count: int) -> OperatorDefinition<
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
                &&& is_finished ==> rows_of_items(sent, rows_in_chunk(quarters)) == rows_of_items(
                    items_taken(history),
                    address_sales_in(dates),
                )
            },
    }
}

/// The entries that wait to be sent to one worker.
pub struct EntryBuffer {
    pub entries: Vec<PriceEntry>,
    /// The prices of the sales of each entry, in hundredths, where `None` is NULL.
    pub prices: Ghost<Seq<Seq<Option<i64>>>>,
}

impl EntryBuffer {
    /// Adds an entry, and returns how many there are.
    #[inline(always)]
    fn add(&mut self, entry: PriceEntry, Ghost(prices): Ghost<Seq<Option<i64>>>) -> (count: usize)
        ensures
            final(self).entries@ == old(self).entries@.push(entry),
            final(self).prices@ == old(self).prices@.push(prices),
            count == final(self).entries@.len(),
    {
        self.entries.push(entry);
        self.prices = Ghost(self.prices@.push(prices));
        self.entries.len()
    }
}

/// The sales of a buffer, as the plan has them.
pub open spec fn rows_in_buffer(quarters: Quarters) -> spec_fn(EntryBuffer) -> Rows {
    |buffer: EntryBuffer| rows_of_entries(buffer.entries@, buffer.prices@, quarters)
}

/// Whether there is a buffer for each worker, with entries for addresses of that worker.
pub open spec fn are_buffers(buffers: Seq<EntryBuffer>, worker_count: int) -> bool {
    &&& buffers.len() == worker_count
    &&& forall|w: int|
        0 <= w < buffers.len() ==> are_entries_for(
            (#[trigger] buffers[w]).entries@,
            buffers[w].prices@,
            w,
            worker_count,
        )
}

/// Buffers without entries have no sales.
proof fn empty_buffers_have_no_rows(buffers: Seq<EntryBuffer>, quarters: Quarters)
    requires
        forall|w: int| 0 <= w < buffers.len() ==> (#[trigger] buffers[w]).entries@.len() == 0,
    ensures
        rows_of_items(buffers, rows_in_buffer(quarters)) == Multiset::<Row>::empty(),
    decreases buffers.len(),
{
    if buffers.len() > 0 {
        let earlier = buffers.drop_last();
        assert forall|w: int| 0 <= w < earlier.len() implies (#[trigger] earlier[w]).entries@.len()
            == 0 by {
            assert(earlier[w] == buffers[w]);
        }
        empty_buffers_have_no_rows(earlier, quarters);
        assert(buffers.last() == buffers[buffers.len() - 1]);
        assert(rows_in_buffer(quarters)(buffers.last()) =~= Multiset::<Row>::empty());
    }
}

/// A buffer for each worker, without entries.
fn create_buffers(worker_count: usize, Ghost(quarters): Ghost<Quarters>) -> (buffers: Vec<EntryBuffer>)
    ensures
        are_buffers(buffers@, worker_count as int),
        rows_of_items(buffers@, rows_in_buffer(quarters)) == Multiset::<Row>::empty(),
{
    let mut buffers = Vec::with_capacity(worker_count);
    for worker in 0..worker_count
        invariant
            buffers@.len() == worker,
            forall|w: int|
                0 <= w < buffers@.len() ==> (#[trigger] buffers@[w]).entries@.len() == 0
                    && buffers@[w].prices@.len() == 0,
    {
        buffers.push(EntryBuffer { entries: Vec::new(), prices: Ghost(Seq::empty()) });
    }
    proof {
        empty_buffers_have_no_rows(buffers@, quarters);
    }
    buffers
}

/// One more chunk that was sent.
proof fn rows_of_one_more_chunk(sent: Seq<SalesChunk>, chunk: SalesChunk, quarters: Quarters)
    ensures
        rows_of_items(sent.push(chunk), rows_in_chunk(quarters)) == rows_of_items(
            sent,
            rows_in_chunk(quarters),
        ).add(rows_in_chunk(quarters)(chunk)),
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
    entry: PriceEntry,
    Ghost(prices): Ghost<Seq<Option<i64>>>,
    Ghost(worker_count): Ghost<int>,
    Ghost(quarters): Ghost<Quarters>,
) -> (count: usize)
    requires
        are_buffers(old(buffers)@, worker_count),
        owner < worker_count,
        is_entry_for(entry, owner as int, worker_count),
        is_entry_of(entry, prices),
    ensures
        are_buffers(final(buffers)@, worker_count),
        count == final(buffers)[owner as int].entries@.len(),
        rows_of_items(final(buffers)@, rows_in_buffer(quarters)) == rows_of_items(
            old(buffers)@,
            rows_in_buffer(quarters),
        ).add(entry_rows(entry, prices, quarters)),
{
    let ghost before = buffers@;
    let count = buffers[owner].add(entry, Ghost(prices));
    proof {
        let after = buffers@;
        let more = entry_rows(entry, prices, quarters);
        let given = before[owner as int];
        assert(after =~= before.update(owner as int, after[owner as int]));
        assert(are_entries_for(given.entries@, given.prices@, owner as int, worker_count));
        one_more_entry_adds_its_rows(given.entries@, given.prices@, quarters, entry, prices);
        one_item_gets_more(before, after, owner as int, rows_in_buffer(quarters), more);
        assert forall|w: int| 0 <= w < after.len() implies are_entries_for(
            (#[trigger] after[w]).entries@,
            after[w].prices@,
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
                ) && is_entry_of(after[w].entries@[i], after[w].prices@[i]) by {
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
    Ghost(quarters): Ghost<Quarters>,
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
            &&& rows_of_items(final(buffers)@, rows_in_buffer(quarters)).add(
                rows_in_chunk(quarters)(chunk@),
            ) == rows_of_items(old(buffers)@, rows_in_buffer(quarters))
        },
{
    let ghost before = buffers@;
    let ghost worker_count = before.len() as int;
    let mut buffer = EntryBuffer { entries: Vec::with_capacity(capacity), prices: Ghost(Seq::empty()) };
    core::mem::swap(&mut buffers[owner], &mut buffer);
    let chunk = SalesChunk { owner, kind, entries: buffer.entries, prices: buffer.prices };
    let ghost sent_chunk = chunk;
    proof {
        let after = buffers@;
        let more = rows_in_chunk(quarters)(chunk);
        assert(after =~= before.update(owner as int, after[owner as int]));
        assert(before =~= after.update(owner as int, before[owner as int]));
        assert(rows_in_buffer(quarters)(after[owner as int]) =~= Multiset::<Row>::empty());
        assert(rows_in_buffer(quarters)(before[owner as int]) =~= rows_in_buffer(quarters)(
            after[owner as int],
        ).add(more));
        one_item_gets_more(after, before, owner as int, rows_in_buffer(quarters), more);
        assert(are_entries_for(
            before[owner as int].entries@,
            before[owner as int].prices@,
            owner as int,
            worker_count,
        ));
        assert forall|w: int| 0 <= w < after.len() implies are_entries_for(
            (#[trigger] after[w]).entries@,
            after[w].prices@,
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

/// Puts what some sales to one address in one quarter come to in the buffer of the worker that
/// has the address, and sends the entries of that buffer if they are enough for a chunk.
#[inline(always)]
fn add_sum(
    buffers: &mut Vec<EntryBuffer>,
    entry: PriceEntry,
    Ghost(prices): Ghost<Seq<Option<i64>>>,
    kind: usize,
    worker_count: usize,
    sender: &mut dyn Sender<SalesChunk>,
    Ghost(quarters): Ghost<Quarters>,
) -> (result: UnaryResult<Ghost<Seq<SalesChunk>>>)
    requires
        worker_count > 0,
        are_buffers(old(buffers)@, worker_count as int),
        entry.quarter < 3,
        entry.address < key_count(),
        is_entry_of(entry, prices),
    ensures
        result matches Ok(sent) ==> {
            &&& final(sender).sent() == old(sender).sent() + sent@
            &&& are_chunks(sent@, kind as int, worker_count as int)
            &&& are_buffers(final(buffers)@, worker_count as int)
            &&& rows_of_items(sent@, rows_in_chunk(quarters)).add(
                rows_of_items(final(buffers)@, rows_in_buffer(quarters)),
            ) == rows_of_items(old(buffers)@, rows_in_buffer(quarters)).add(
                entry_rows(entry, prices, quarters),
            )
        },
{
    let ghost nothing = Multiset::<Row>::empty();
    let ghost sent_before = sender.sent();
    let owner = (entry.address as u64 % worker_count as u64) as usize;
    let count = add_entry(
        buffers,
        owner,
        entry,
        Ghost(prices),
        Ghost(worker_count as int),
        Ghost(quarters),
    );
    let ghost waiting = rows_of_items(buffers@, rows_in_buffer(quarters));
    if count < CHUNK_SIZE {
        proof {
            assert(sent_before + Seq::<SalesChunk>::empty() =~= sent_before);
            assert(nothing.add(waiting) =~= waiting);
        }
        return Ok(Ghost(Seq::empty()));
    }
    let chunk = send_chunk(buffers, owner, kind, CHUNK_SIZE, sender, Ghost(quarters))?;
    let ghost sent = seq![chunk@];
    proof {
        let chunk_rows = rows_in_chunk(quarters)(chunk@);
        let waiting_after = rows_of_items(buffers@, rows_in_buffer(quarters));
        assert(sent_before + sent =~= sent_before.push(chunk@));
        rows_of_one_more_chunk(Seq::empty(), chunk@, quarters);
        assert(Seq::<SalesChunk>::empty().push(chunk@) =~= sent);
        assert(nothing.add(chunk_rows).add(waiting_after) =~= waiting_after.add(chunk_rows));
    }
    Ok(Ghost(sent))
}

/// Adds the sales of a batch that are on one of the dates and have the key of an address to the
/// buffers, and sends the entries of each buffer that has enough for a chunk.
fn split_sales(
    batch: &RecordBatch,
    lookup: &QuarterLookup,
    buffers: &mut Vec<EntryBuffer>,
    kind: usize,
    worker_count: usize,
    sender: &mut dyn Sender<SalesChunk>,
    dates: Ghost<Rows>,
    quarters: Ghost<Quarters>,
) -> (result: UnaryResult<Ghost<Seq<SalesChunk>>>)
    requires
        worker_count > 0,
        batch.column_types() == sale_types(),
        forall|i: int| 0 <= i < batch.rows().len() ==> is_sale_row(#[trigger] batch.rows()[i]),
        are_date_rows(dates@),
        are_dates_in(dates@, quarters@),
        lookup.is_right(dates@, quarters@.values),
        are_buffers(old(buffers)@, worker_count as int),
    ensures
        result matches Ok(sent) ==> {
            &&& final(sender).sent() == old(sender).sent() + sent@
            &&& are_chunks(sent@, kind as int, worker_count as int)
            &&& are_buffers(final(buffers)@, worker_count as int)
            &&& rows_of_items(sent@, rows_in_chunk(quarters@)).add(
                rows_of_items(final(buffers)@, rows_in_buffer(quarters@)),
            ) == rows_of_items(old(buffers)@, rows_in_buffer(quarters@)).add(
                address_sales_in(dates@)(*batch),
            )
        },
{
    let ghost rows = batch.rows();
    let ghost nothing = Multiset::<Row>::empty();
    let ghost pending = rows_of_items(buffers@, rows_in_buffer(quarters@));
    let ghost sent_before = sender.sent();
    let ghost chunk_rows = rows_in_chunk(quarters@);
    let ghost buffer_rows = rows_in_buffer(quarters@);
    let with_digits = batch.reinterpret_column(2, Type::Int64)?;
    let date_keys = batch.read_column::<i32>(0);
    let addresses = batch.read_column::<i32>(1);
    let prices = with_digits.read_column::<i64>(2);
    let row_count = batch.count_rows();
    let ghost mut sent = Seq::<SalesChunk>::empty();
    // The sales that are being added up, if `is_adding_up`.
    let mut run = PriceEntry { address: 0, quarter: 0, has_value: false, digits: 0 };
    let mut is_adding_up = false;
    let ghost mut run_prices = Seq::<Option<i64>>::empty();
    proof {
        assert(rows.take(0) =~= Seq::empty());
        assert(rows.take(0).to_multiset() =~= nothing);
        super::sale_rows::no_sales_are_in_no_quarters(dates@);
        assert(nothing.filter(is_for_an_address()) =~= nothing);
        assert(sent_before + sent =~= sent_before);
        assert(entry_rows(run, run_prices, quarters@) =~= nothing);
        assert(nothing.add(pending).add(nothing) =~= pending.add(nothing));
        assert forall|i: int| 0 <= i < rows.len() implies (#[trigger] rows[i])[2] == price_value(
            prices@[i],
        ) by {
            assert(is_sale_row(rows[i]));
            let digits = reinterpret(rows[i][2], sale_types()[2], Type::Int64);
            assert(batch.column_types()[2] == sale_types()[2]);
            assert(with_digits.rows()[i] == rows[i].update(2, digits));
            assert(with_digits.rows()[i][2] == digits);
            assert(value_or_null(prices@[i]) == with_digits.rows()[i][2]);
            digits_are_the_price(rows[i], prices@[i]);
        }
    }
    for i in 0..row_count
        invariant
            worker_count > 0,
            rows == batch.rows(),
            row_count == rows.len(),
            addresses@.len() == rows.len(),
            date_keys@.len() == rows.len(),
            prices@.len() == rows.len(),
            forall|row: int|
                0 <= row < rows.len() ==> {
                    &&& is_sale_row(#[trigger] rows[row])
                    &&& rows[row][0] == value_or_null(date_keys@[row])
                    &&& rows[row][1] == value_or_null(addresses@[row])
                    &&& rows[row][2] == price_value(prices@[row])
                },
            are_date_rows(dates@),
            are_dates_in(dates@, quarters@),
            lookup.is_right(dates@, quarters@.values),
            nothing == Multiset::<Row>::empty(),
            chunk_rows == rows_in_chunk(quarters@),
            buffer_rows == rows_in_buffer(quarters@),
            are_buffers(buffers@, worker_count as int),
            sender.sent() == sent_before + sent,
            are_chunks(sent, kind as int, worker_count as int),
            is_adding_up ==> is_entry_of(run, run_prices) && run.quarter < 3 && run.address
                < key_count(),
            !is_adding_up ==> run_prices.len() == 0,
            rows_of_items(sent, chunk_rows).add(rows_of_items(buffers@, buffer_rows)).add(
                entry_rows(run, run_prices, quarters@),
            ) == pending.add(
                sales_in_quarters(rows.take(i as int).to_multiset(), dates@).filter(
                    is_for_an_address(),
                ),
            ),
    {
        let ghost sale = rows[i as int];
        let ghost earlier = sales_in_quarters(rows.take(i as int).to_multiset(), dates@);
        let ghost one = sales_in_quarters(Multiset::singleton(sale), dates@);
        let ghost sent_rows = rows_of_items(sent, chunk_rows);
        let ghost waiting = rows_of_items(buffers@, buffer_rows);
        let ghost run_rows = entry_rows(run, run_prices, quarters@);
        proof {
            one_more_sale_is_read(dates@, rows, i as int);
            assert(earlier.add(one).filter(is_for_an_address()) =~= earlier.filter(
                is_for_an_address(),
            ).add(one.filter(is_for_an_address())));
        }
        let quarter = match date_keys.read(i) {
            Some(date) => {
                proof {
                    assert(lookup.knows(date as int, dates@, quarters@.values));
                }
                lookup.find(date)
            },
            None => None,
        };
        let Some(quarter) = quarter else {
            proof {
                sale_without_date_is_left_out(sale, dates@);
                assert(one.filter(is_for_an_address()) =~= nothing);
                assert(earlier.filter(is_for_an_address()).add(nothing) =~= earlier.filter(
                    is_for_an_address(),
                ));
            }
            continue ;
        };
        let ghost date = date_keys@[i as int]->Some_0;
        let ghost found = sale_in_quarter(sale, lookup.row_of(date as int));
        proof {
            assert(lookup.knows(date as int, dates@, quarters@.values));
            assert(dates@.count(lookup.row_of(date as int)) > 0);
            sale_is_on_its_date(sale, dates@, lookup.row_of(date as int));
            assert(one == Multiset::singleton(found));
        }
        let address = match addresses.read(i) {
            Some(address) if address >= 0 => address as u32,
            _ => {
                proof {
                    assert(!is_for_an_address()(found));
                    assert(one.filter(is_for_an_address()) =~= nothing);
                    assert(earlier.filter(is_for_an_address()).add(nothing) =~= earlier.filter(
                        is_for_an_address(),
                    ));
                }
                continue ;
            },
        };
        let price_now = prices.read(i);
        proof {
            assert(found =~= sale_row(address as int, price_now, quarters@.values[quarter as int], quarters@.year));
            assert(is_for_an_address()(found));
            assert(one.filter(is_for_an_address()) =~= one);
        }
        let all_digits = if is_adding_up && run.address == address && run.quarter == quarter {
            match price_now {
                Some(digits) => run.digits.checked_add(digits),
                None => Some(run.digits),
            }
        } else {
            None
        };
        match all_digits {
            Some(digits) => {
                let ghost before = run;
                run.digits = digits;
                run.has_value = run.has_value || price_now.is_some();
                proof {
                    one_more_sale_adds_its_row(
                        address as int,
                        quarters@.values[quarter as int], quarters@.year,
                        run_prices,
                        price_now,
                    );
                    run_prices = run_prices.push(price_now);
                    assert(entry_rows(run, run_prices, quarters@) =~= run_rows.insert(found));
                    assert(sent_rows.add(waiting).add(run_rows.insert(found)) =~= sent_rows.add(
                        waiting,
                    ).add(run_rows).add(one));
                    assert(pending.add(
                        earlier.filter(is_for_an_address()).add(one),
                    ) =~= pending.add(earlier.filter(is_for_an_address())).add(one));
                }
            },
            None => {
                if is_adding_up {
                    let more = add_sum(
                        buffers,
                        run,
                        Ghost(run_prices),
                        kind,
                        worker_count,
                        sender,
                        quarters,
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
                run = PriceEntry {
                    address,
                    quarter,
                    has_value: price_now.is_some(),
                    digits: match price_now {
                        Some(digits) => digits,
                        None => 0,
                    },
                };
                is_adding_up = true;
                proof {
                    let no_prices = Seq::<Option<i64>>::empty();
                    one_more_sale_adds_its_row(
                        address as int,
                        quarters@.values[quarter as int], quarters@.year,
                        no_prices,
                        price_now,
                    );
                    assert(!has_any_price(no_prices));
                    assert(sale_rows(address as int, quarters@.values[quarter as int], quarters@.year, no_prices).to_multiset()
                        =~= nothing);
                    run_prices = no_prices.push(price_now);
                    assert(entry_rows(run, run_prices, quarters@) =~= nothing.insert(found));
                    assert(sent_rows_now.add(waiting_now).add(nothing.insert(found))
                        =~= sent_rows.add(waiting).add(run_rows).add(one));
                    assert(pending.add(
                        earlier.filter(is_for_an_address()).add(one),
                    ) =~= pending.add(earlier.filter(is_for_an_address())).add(one));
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
        let ghost run_rows = entry_rows(run, run_prices, quarters@);
        let more = add_sum(buffers, run, Ghost(run_prices), kind, worker_count, sender, quarters)?;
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
            assert(entry_rows(run, run_prices, quarters@) =~= nothing);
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
    Ghost(quarters): Ghost<Quarters>,
) -> (result: UnaryResult<Ghost<Seq<SalesChunk>>>)
    requires
        are_buffers(old(buffers)@, worker_count as int),
    ensures
        result matches Ok(sent) ==> {
            &&& final(sender).sent() == old(sender).sent() + sent@
            &&& are_chunks(sent@, kind as int, worker_count as int)
            &&& are_buffers(final(buffers)@, worker_count as int)
            &&& rows_of_items(sent@, rows_in_chunk(quarters)) == rows_of_items(
                old(buffers)@,
                rows_in_buffer(quarters),
            )
            &&& rows_of_items(final(buffers)@, rows_in_buffer(quarters)) == Multiset::<Row>::empty()
        },
{
    let ghost pending = rows_of_items(buffers@, rows_in_buffer(quarters));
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
            rows_of_items(sent, rows_in_chunk(quarters)).add(
                rows_of_items(buffers@, rows_in_buffer(quarters)),
            ) == pending,
            forall|w: int| 0 <= w < owner ==> (#[trigger] buffers[w]).entries@.len() == 0,
    {
        let ghost before = buffers@;
        if buffers[owner].entries.len() > 0 {
            let chunk = send_chunk(buffers, owner, kind, 0, sender, Ghost(quarters))?;
            proof {
                let sent_rows = rows_of_items(sent, rows_in_chunk(quarters));
                let chunk_rows = rows_in_chunk(quarters)(chunk@);
                let waiting_after = rows_of_items(buffers@, rows_in_buffer(quarters));
                rows_of_one_more_chunk(sent, chunk@, quarters);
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
        empty_buffers_have_no_rows(buffers@, quarters);
        let sent_rows = rows_of_items(sent, rows_in_chunk(quarters));
        assert(sent_rows.add(Multiset::<Row>::empty()) =~= sent_rows);
    }
    Ok(Ghost(sent))
}

pub struct SendSales {
    kind: usize,
    worker_count: usize,
    /// `None` if the dates could not be read.
    lookup: Option<QuarterLookup>,
    /// Why the dates could not be read, until the first batch fails with it.
    failure: Option<UnaryError>,
    buffers: Vec<EntryBuffer>,
    has_unsent_sales: bool,
    choice: QuarterChoice,
    all_dates: Ghost<Rows>,
    history: Ghost<Seq<Taken<RecordBatch, SalesChunk>>>,
}

impl SendSales {
    /// Reads the dates, publishes the first and the last key of those that `choice` chooses for
    /// the quarters whose sums are read, and starts without sales.
    pub fn create(
        date_batches: AllSent<RecordBatch>,
        choice: QuarterChoice,
        kind: usize,
        worker_count: usize,
        bounds: DateBounds,
        all_dates: Ghost<Rows>,
    ) -> (operator: Self)
        requires
            worker_count > 0,
            are_dates_of(date_batches@, all_dates@),
            bounds.are_of(choice.read_dates(all_dates@)),
        ensures
            operator.invariant(),
            operator.definition() == sends_sales(
                choice.read_dates(all_dates@),
                choice.quarters(),
                kind as int,
                worker_count as int,
            ),
            operator.history() == Seq::<Taken<RecordBatch, SalesChunk>>::empty(),
    {
        let ghost dates = choice.read_dates(all_dates@);
        let ghost quarters = choice.quarters();
        let built = match QuarterLookup::create(date_batches.as_slice(), choice, all_dates) {
            Ok(lookup) => {
                let (first_key, last_key) = lookup.find_key_range(
                    Ghost(dates),
                    Ghost(quarters.values),
                );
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
            buffers: create_buffers(worker_count, Ghost(quarters)),
            has_unsent_sales: false,
            choice,
            all_dates,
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
        self.choice.read_dates(self.all_dates@)
    }

    spec fn quarters(&self) -> Quarters {
        self.choice.quarters()
    }

    spec fn own_definition(&self) -> OperatorDefinition<RecordBatch, SalesChunk> {
        sends_sales(self.dates(), self.quarters(), self.kind as int, self.worker_count as int)
    }

    proof fn sends_what_is_defined(&self)
        requires
            self.invariant(),
        ensures
            (self.definition().allows)(self.history(), false),
            !self.has_unsent_sales ==> (self.definition().allows)(self.history(), true),
    {
        if !self.has_unsent_sales {
            let sent = rows_of_items(items_sent(self.history@), rows_in_chunk(self.quarters()));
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
        let waiting = rows_of_items(self.buffers@, rows_in_buffer(self.quarters()));
        &&& self.worker_count > 0
        &&& are_date_rows(self.all_dates@)
        &&& are_buffers(self.buffers@, self.worker_count as int)
        &&& self.lookup matches Some(lookup) ==> lookup.is_right(self.dates(), self.quarters().values)
        &&& are_chunks(sent, self.kind as int, self.worker_count as int)
        &&& rows_of_items(sent, rows_in_chunk(self.quarters())).add(waiting) == rows_of_items(
            items_taken(self.history@),
            address_sales_in(self.dates()),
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
        let ghost quarters = self.quarters();
        if let Some(error) = self.failure.take() {
            return Err(error);
        }
        let Some(lookup) = &self.lookup else {
            return Err(create_error("the dates could not be read"));
        };
        proof {
            self.choice.read_dates_are_known(self.all_dates@);
        }
        let sent = split_sales(
            &batch,
            lookup,
            &mut self.buffers,
            self.kind,
            self.worker_count,
            sender,
            Ghost(dates),
            Ghost(quarters),
        )?;
        self.has_unsent_sales = true;
        self.history = Ghost(before.history@.push(Taken { item: batch, sent: sent@ }));
        proof {
            let (taken, sent_earlier) = (items_taken(before.history@), items_sent(before.history@));
            let (chunk_rows, buffer_rows) = (rows_in_chunk(quarters), rows_in_buffer(quarters));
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
            let of_batch = address_sales_in(dates)(batch);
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
        let ghost quarters = self.quarters();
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
            Ghost(quarters),
        )?;
        self.has_unsent_sales = false;
        self.history = Ghost(continue_history(before.history@, sent@));
        proof {
            let sent_earlier = items_sent(before.history@);
            assert(sent_between(sent_before, sender.sent()) =~= sent@);
            sending_goes_on(before.history@, sent@);
            rows_of_both(sent_earlier, sent@, rows_in_chunk(quarters));
            chunks_of_both_are_right(
                sent_earlier,
                sent@,
                self.kind as int,
                self.worker_count as int,
            );
            let all_sent = rows_of_items(sent_earlier + sent@, rows_in_chunk(quarters));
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
