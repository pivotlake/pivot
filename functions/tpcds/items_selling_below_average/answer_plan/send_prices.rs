//! The operator that reads the sales a worker gets, once all dates are there: it keeps those on
//! a date in the months, and sends the item and the price of each to the worker that sums up
//! the sales of its store. Sales of one store wait together until there are enough for a chunk.

use super::month_lookup::{DateBounds, MonthLookup, are_dates_of, are_months_of};
use super::plan_parts::dates_in_months;
use super::price_chunks::{PriceChunk, are_entries_of, rows_in_chunk};
use super::price_sums::{NO_PRICE, PriceEntry, is_entry_of};
use super::sold_rows::{is_sale_row, no_sales_are_sold, sale_types, sold_row};
use super::stored_sales::{is_stored, one_more_sale_is_stored, stored_sales, stored_sales_in};
use arrow_array::RecordBatch;
use dispatch::{OperatorIO, Sender, Unary, UnaryError, UnaryResult, WorkStatus};
use planner::types::Type;
use sql_semantics::facts::arrivals::{rows_in, sending_goes_on, taking_in_and_sending_goes_on};
use sql_semantics::facts::row_bags::{one_item_gets_more, rows_of_both, rows_of_items};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain_after::AllSent;
use sql_semantics::pipeline::column_type::is_null_or_value;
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

/// How many sales of a store wait before they are sent.
pub const CHUNK_SIZE: usize = 4096;

/// How many stores there can be buffers for. A sale of a store with a larger key fails the
/// query.
pub const MAX_STORES: usize = 0x10_0000;

/// The sales of one store that wait to be sent.
pub struct StoreBuffer {
    pub entries: Vec<PriceEntry>,
    /// The sales as the plan has them.
    pub rows: Ghost<Seq<Row>>,
}

impl StoreBuffer {
    /// Adds a sale, and returns how many there are.
    #[inline(always)]
    fn add(&mut self, entry: PriceEntry, Ghost(row): Ghost<Row>) -> (count: usize)
        ensures
            final(self).entries@ == old(self).entries@.push(entry),
            final(self).rows@ == old(self).rows@.push(row),
            count == final(self).entries@.len(),
    {
        self.entries.push(entry);
        self.rows = Ghost(self.rows@.push(row));
        self.entries.len()
    }
}

/// The sales of a buffer.
pub open spec fn rows_in_buffer() -> spec_fn(StoreBuffer) -> Rows {
    |buffer: StoreBuffer| buffer.rows@.to_multiset()
}

/// Whether the buffer at each place has sales of the store with that key.
pub open spec fn are_buffers(buffers: Seq<StoreBuffer>) -> bool {
    &&& buffers.len() <= MAX_STORES
    &&& forall|s: int|
        0 <= s < buffers.len() ==> are_entries_of(
            (#[trigger] buffers[s]).entries@,
            buffers[s].rows@,
            s,
        )
}

/// Whether each chunk is right, and from this scan.
pub open spec fn are_chunks(chunks: Seq<PriceChunk>, is_for_averages: bool, worker_count: int) -> bool {
    forall|i: int|
        0 <= i < chunks.len() ==> (#[trigger] chunks[i]).is_right(worker_count)
            && chunks[i].is_for_averages == is_for_averages
}

/// Sends every sale it took in that is on one of `dates` and has a store once, in a chunk for
/// the worker of its store. When it is not finished, some of them can still wait.
pub open spec fn sends_prices(dates: Rows, is_for_averages: bool, worker_count: int) -> OperatorDefinition<
    RecordBatch,
    PriceChunk,
> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, batch: RecordBatch|
            batch.column_types() == sale_types(),
        allows: |history: Seq<Taken<RecordBatch, PriceChunk>>, is_finished: bool|
            {
                let sent = items_sent(history);
                &&& are_chunks(sent, is_for_averages, worker_count)
                &&& is_finished ==> rows_of_items(sent, rows_in_chunk()) == rows_of_items(
                    items_taken(history),
                    stored_sales_in(dates),
                )
            },
    }
}

/// The price with these digits, where `None` is NULL.
pub open spec fn price_value(digits: Option<i64>) -> Value {
    match digits {
        Some(digits) => Value::Decimal { digits: digits as int, scale: 2 },
        None => Value::Null,
    }
}

/// One more item without rows adds nothing.
proof fn an_empty_buffer_adds_nothing(buffers: Seq<StoreBuffer>, buffer: StoreBuffer)
    requires
        buffer.rows@.len() == 0,
    ensures
        rows_of_items(buffers.push(buffer), rows_in_buffer()) == rows_of_items(
            buffers,
            rows_in_buffer(),
        ),
{
    assert(buffers.push(buffer).drop_last() =~= buffers);
    assert(buffer.rows@.to_multiset() =~= Multiset::<Row>::empty());
    let earlier = rows_of_items(buffers, rows_in_buffer());
    assert(earlier.add(Multiset::<Row>::empty()) =~= earlier);
}

/// Buffers without sales have no rows.
proof fn empty_buffers_have_no_rows(buffers: Seq<StoreBuffer>)
    requires
        forall|s: int| 0 <= s < buffers.len() ==> (#[trigger] buffers[s]).rows@.len() == 0,
    ensures
        rows_of_items(buffers, rows_in_buffer()) == Multiset::<Row>::empty(),
    decreases buffers.len(),
{
    if buffers.len() > 0 {
        let earlier = buffers.drop_last();
        assert forall|s: int| 0 <= s < earlier.len() implies (#[trigger] earlier[s]).rows@.len()
            == 0 by {
            assert(earlier[s] == buffers[s]);
        }
        empty_buffers_have_no_rows(earlier);
        assert(buffers.last() == buffers[buffers.len() - 1]);
        assert(buffers.last().rows@.to_multiset() =~= Multiset::<Row>::empty());
    }
}

/// One more chunk that was sent.
proof fn rows_of_one_more_chunk(sent: Seq<PriceChunk>, chunk: PriceChunk)
    ensures
        rows_of_items(sent.push(chunk), rows_in_chunk()) == rows_of_items(
            sent,
            rows_in_chunk(),
        ).add(rows_in_chunk()(chunk)),
{
    assert(sent.push(chunk).drop_last() =~= sent);
}

/// Adds a sale of a store to the buffer of the store, and returns how many sales wait there.
#[inline(always)]
fn add_entry(
    buffers: &mut Vec<StoreBuffer>,
    store: usize,
    entry: PriceEntry,
    Ghost(row): Ghost<Row>,
) -> (count: usize)
    requires
        are_buffers(old(buffers)@),
        store < MAX_STORES,
        is_entry_of(entry, row, store as int),
    ensures
        are_buffers(final(buffers)@),
        store < final(buffers).len(),
        count == final(buffers)[store as int].entries@.len(),
        rows_of_items(final(buffers)@, rows_in_buffer()) == rows_of_items(
            old(buffers)@,
            rows_in_buffer(),
        ).insert(row),
{
    let ghost given = buffers@;
    while buffers.len() <= store
        invariant
            store < MAX_STORES,
            are_buffers(buffers@),
            rows_of_items(buffers@, rows_in_buffer()) == rows_of_items(given, rows_in_buffer()),
        decreases store + 1 - buffers.len(),
    {
        let ghost earlier = buffers@;
        let buffer = StoreBuffer { entries: Vec::new(), rows: Ghost(Seq::empty()) };
        proof {
            an_empty_buffer_adds_nothing(earlier, buffer);
        }
        buffers.push(buffer);
        assert forall|s: int| 0 <= s < buffers.len() implies are_entries_of(
            (#[trigger] buffers[s]).entries@,
            buffers[s].rows@,
            s,
        ) by {
            if s < earlier.len() {
                assert(buffers[s] == earlier[s]);
            }
        }
    }
    let ghost before = buffers@;
    let count = buffers[store].add(entry, Ghost(row));
    proof {
        let after = buffers@;
        let more = Multiset::singleton(row);
        assert(after =~= before.update(store as int, after[store as int]));
        assert(before[store as int].rows@.push(row).to_multiset()
            =~= before[store as int].rows@.to_multiset().add(more));
        one_item_gets_more(before, after, store as int, rows_in_buffer(), more);
        let earlier = rows_of_items(before, rows_in_buffer());
        assert(earlier.add(more) =~= earlier.insert(row));
        assert forall|s: int| 0 <= s < after.len() implies are_entries_of(
            (#[trigger] after[s]).entries@,
            after[s].rows@,
            s,
        ) by {
            if s != store {
                assert(after[s] == before[s]);
            } else {
                assert(are_entries_of(before[s].entries@, before[s].rows@, s));
            }
        }
    }
    count
}

/// Sends the sales that wait for one store as a chunk.
fn send_chunk(
    buffers: &mut Vec<StoreBuffer>,
    store: usize,
    is_for_averages: bool,
    worker_count: usize,
    sender: &mut dyn Sender<PriceChunk>,
) -> (result: UnaryResult<Ghost<PriceChunk>>)
    requires
        worker_count > 0,
        are_buffers(old(buffers)@),
        store < old(buffers).len(),
    ensures
        result matches Ok(chunk) ==> {
            &&& final(sender).sent() == old(sender).sent().push(chunk@)
            &&& chunk@.is_right(worker_count as int)
            &&& chunk@.is_for_averages == is_for_averages
            &&& are_buffers(final(buffers)@)
            &&& final(buffers)@ == old(buffers)@.update(
                store as int,
                final(buffers)@[store as int],
            )
            &&& final(buffers)@[store as int].rows@.len() == 0
            &&& final(buffers)@[store as int].entries@.len() == 0
            &&& rows_of_items(final(buffers)@, rows_in_buffer()).add(rows_in_chunk()(chunk@))
                == rows_of_items(old(buffers)@, rows_in_buffer())
        },
{
    let ghost before = buffers@;
    let mut buffer = StoreBuffer {
        entries: Vec::with_capacity(CHUNK_SIZE),
        rows: Ghost(Seq::empty()),
    };
    core::mem::swap(&mut buffers[store], &mut buffer);
    let chunk = PriceChunk {
        owner: store % worker_count,
        is_for_averages,
        store: store as i32,
        entries: buffer.entries,
        rows: buffer.rows,
    };
    let ghost sent_chunk = chunk;
    proof {
        let after = buffers@;
        let more = rows_in_chunk()(chunk);
        assert(after =~= before.update(store as int, after[store as int]));
        assert(before =~= after.update(store as int, before[store as int]));
        assert(rows_in_buffer()(after[store as int]) =~= Multiset::<Row>::empty());
        assert(rows_in_buffer()(before[store as int]) =~= rows_in_buffer()(
            after[store as int],
        ).add(more));
        one_item_gets_more(after, before, store as int, rows_in_buffer(), more);
        assert(are_entries_of(
            before[store as int].entries@,
            before[store as int].rows@,
            store as int,
        ));
        assert forall|s: int| 0 <= s < after.len() implies are_entries_of(
            (#[trigger] after[s]).entries@,
            after[s].rows@,
            s,
        ) by {
            if s != store {
                assert(after[s] == before[s]);
            }
        }
    }
    sender.send(chunk)?;
    Ok(Ghost(sent_chunk))
}

/// Adds the sales of a batch that are on one of the dates and have a store to the buffers, and
/// sends the sales of each buffer that has enough for a chunk.
fn split_sales(
    batch: &RecordBatch,
    lookup: &MonthLookup,
    buffers: &mut Vec<StoreBuffer>,
    is_for_averages: bool,
    worker_count: usize,
    sender: &mut dyn Sender<PriceChunk>,
    dates: Ghost<Rows>,
) -> (result: UnaryResult<Ghost<Seq<PriceChunk>>>)
    requires
        worker_count > 0,
        batch.column_types() == sale_types(),
        lookup.is_right(dates@),
        are_buffers(old(buffers)@),
    ensures
        result matches Ok(sent) ==> {
            &&& final(sender).sent() == old(sender).sent() + sent@
            &&& are_chunks(sent@, is_for_averages, worker_count as int)
            &&& are_buffers(final(buffers)@)
            &&& rows_of_items(sent@, rows_in_chunk()).add(
                rows_of_items(final(buffers)@, rows_in_buffer()),
            ) == rows_of_items(old(buffers)@, rows_in_buffer()).add(
                stored_sales_in(dates@)(*batch),
            )
        },
{
    let ghost rows = batch.rows();
    let ghost pending = rows_of_items(buffers@, rows_in_buffer());
    let ghost nothing = Multiset::<Row>::empty();
    let ghost sent_before = sender.sent();
    let ghost price_type = sale_types()[3];
    let with_digits = batch.reinterpret_column(3, Type::Int64)?;
    let date_keys = batch.read_column::<i32>(0);
    let stores = batch.read_column::<i32>(1);
    let items = batch.read_column::<i32>(2);
    let prices = with_digits.read_column::<i64>(3);
    let row_count = batch.count_rows();
    let ghost mut sent = Seq::<PriceChunk>::empty();
    proof {
        batch.values_have_their_types();
        assert(rows.take(0) =~= Seq::<Row>::empty());
        assert(rows.take(0).to_multiset() =~= nothing);
        no_sales_are_sold(dates@);
        assert(nothing.filter(super::revenue_parts::has_store()) =~= nothing);
        assert(nothing.add(pending) =~= pending.add(nothing));
        assert(sent_before + sent =~= sent_before);
        assert forall|j: int| 0 <= j < rows.len() implies (#[trigger] rows[j])[3] == price_value(
            prices@[j],
        ) && is_sale_row(rows[j]) by {
            let changed = with_digits.rows()[j];
            assert(changed == rows[j].update(3, reinterpret(rows[j][3], price_type, Type::Int64)));
            assert(changed[3] == value_or_null(prices@[j]));
            assert(is_null_or_value(rows[j], 0, sale_types()[0]));
            assert(is_null_or_value(rows[j], 1, sale_types()[1]));
            assert(is_null_or_value(rows[j], 2, sale_types()[2]));
            assert(is_null_or_value(rows[j], 3, sale_types()[3]));
        }
    }
    for i in 0..row_count
        invariant
            worker_count > 0,
            rows == batch.rows(),
            row_count == rows.len(),
            date_keys@.len() == rows.len(),
            stores@.len() == rows.len(),
            items@.len() == rows.len(),
            prices@.len() == rows.len(),
            forall|j: int|
                0 <= j < rows.len() ==> {
                    &&& is_sale_row(#[trigger] rows[j])
                    &&& rows[j][0] == value_or_null(date_keys@[j])
                    &&& rows[j][1] == value_or_null(stores@[j])
                    &&& rows[j][2] == value_or_null(items@[j])
                    &&& rows[j][3] == price_value(prices@[j])
                },
            lookup.is_right(dates@),
            are_buffers(buffers@),
            sender.sent() == sent_before + sent,
            are_chunks(sent, is_for_averages, worker_count as int),
            rows_of_items(sent, rows_in_chunk()).add(rows_of_items(buffers@, rows_in_buffer()))
                == pending.add(stored_sales(rows.take(i as int).to_multiset(), dates@)),
    {
        let ghost sale = rows[i as int];
        let ghost row = sold_row(sale);
        let ghost stored = stored_sales(rows.take(i as int).to_multiset(), dates@);
        let ghost waiting = rows_of_items(buffers@, rows_in_buffer());
        let is_on_date = match date_keys.read(i) {
            Some(date) => {
                proof {
                    assert(lookup.knows(date as int, dates@));
                }
                lookup.has_date(date)
            },
            None => false,
        };
        proof {
            one_more_sale_is_stored(dates@, rows, i as int);
        }
        if !is_on_date {
            assert(!is_stored(sale, dates@));
            continue ;
        }
        let store = match stores.read(i) {
            Some(store) => store,
            None => {
                assert(!is_stored(sale, dates@));
                continue ;
            },
        };
        assert(is_stored(sale, dates@));
        if store < 0 {
            return Err(create_error("the key of a store is negative"));
        }
        let store = store as usize;
        if store >= MAX_STORES {
            return Err(create_error("the key of a store is too large for a buffer"));
        }
        let slot: u32 = match items.read(i) {
            Some(item) => {
                if item < 0 {
                    return Err(create_error("the key of an item is negative"));
                }
                item as u32 + 1
            },
            None => 0,
        };
        let digits: i32 = match prices.read(i) {
            Some(price) => {
                if price <= i32::MIN as i64 || price > i32::MAX as i64 {
                    return Err(create_error("a price has more digits than there is room for"));
                }
                price as i32
            },
            None => NO_PRICE,
        };
        let entry = PriceEntry { slot, digits };
        assert(is_entry_of(entry, row, store as int));
        let count = add_entry(buffers, store, entry, Ghost(row));
        proof {
            let sent_rows = rows_of_items(sent, rows_in_chunk());
            assert(sent_rows.add(waiting.insert(row)) =~= sent_rows.add(waiting).insert(row));
            assert(pending.add(stored.insert(row)) =~= pending.add(stored).insert(row));
        }
        if count >= CHUNK_SIZE {
            let ghost waiting_before = rows_of_items(buffers@, rows_in_buffer());
            let chunk = send_chunk(buffers, store, is_for_averages, worker_count, sender)?;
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
    }
    proof {
        assert(rows.take(rows.len() as int) =~= rows);
    }
    Ok(Ghost(sent))
}

/// Sends all sales that wait.
fn send_all_chunks(
    buffers: &mut Vec<StoreBuffer>,
    is_for_averages: bool,
    worker_count: usize,
    sender: &mut dyn Sender<PriceChunk>,
) -> (result: UnaryResult<Ghost<Seq<PriceChunk>>>)
    requires
        worker_count > 0,
        are_buffers(old(buffers)@),
    ensures
        result matches Ok(sent) ==> {
            &&& final(sender).sent() == old(sender).sent() + sent@
            &&& are_chunks(sent@, is_for_averages, worker_count as int)
            &&& are_buffers(final(buffers)@)
            &&& rows_of_items(sent@, rows_in_chunk()) == rows_of_items(
                old(buffers)@,
                rows_in_buffer(),
            )
            &&& rows_of_items(final(buffers)@, rows_in_buffer()) == Multiset::<Row>::empty()
        },
{
    let ghost pending = rows_of_items(buffers@, rows_in_buffer());
    let ghost sent_before = sender.sent();
    let ghost mut sent = Seq::<PriceChunk>::empty();
    let buffer_count = buffers.len();
    proof {
        assert(sent_before + sent =~= sent_before);
        assert(Multiset::<Row>::empty().add(pending) =~= pending);
    }
    for store in 0..buffer_count
        invariant
            worker_count > 0,
            buffer_count == buffers.len(),
            are_buffers(buffers@),
            sender.sent() == sent_before + sent,
            are_chunks(sent, is_for_averages, worker_count as int),
            rows_of_items(sent, rows_in_chunk()).add(rows_of_items(buffers@, rows_in_buffer()))
                == pending,
            forall|s: int| 0 <= s < store ==> (#[trigger] buffers[s]).rows@.len() == 0,
    {
        let ghost before = buffers@;
        assert(are_entries_of(
            before[store as int].entries@,
            before[store as int].rows@,
            store as int,
        ));
        if buffers[store].entries.len() > 0 {
            let chunk = send_chunk(buffers, store, is_for_averages, worker_count, sender)?;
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
                assert forall|s: int| 0 <= s < store + 1 implies (#[trigger] buffers[s]).rows@.len()
                    == 0 by {
                    if s < store {
                        assert(buffers[s] == before[s]);
                    }
                }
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

/// All chunks of two lists are right if those of each are.
proof fn chunks_of_both_are_right(
    first: Seq<PriceChunk>,
    second: Seq<PriceChunk>,
    is_for_averages: bool,
    worker_count: int,
)
    requires
        are_chunks(first, is_for_averages, worker_count),
        are_chunks(second, is_for_averages, worker_count),
    ensures
        are_chunks(first + second, is_for_averages, worker_count),
{
    let both = first + second;
    assert forall|i: int| 0 <= i < both.len() implies (#[trigger] both[i]).is_right(worker_count)
        && both[i].is_for_averages == is_for_averages by {
        if i < first.len() {
            assert(both[i] == first[i]);
        } else {
            assert(both[i] == second[i - first.len()]);
        }
    }
}

pub struct SendPrices {
    is_for_averages: bool,
    worker_count: usize,
    /// `None` if the dates could not be read.
    lookup: Option<MonthLookup>,
    /// Why the dates could not be read, until the first batch fails with it.
    failure: Option<UnaryError>,
    buffers: Vec<StoreBuffer>,
    has_unsent_sales: bool,
    /// The keys of the dates in the months.
    dates: Ghost<Rows>,
    history: Ghost<Seq<Taken<RecordBatch, PriceChunk>>>,
}

impl SendPrices {
    /// Reads the dates, publishes the first and the last key of those in the months, and
    /// starts without sales.
    pub fn create(
        date_batches: AllSent<RecordBatch>,
        months: Option<(i32, i32)>,
        is_for_averages: bool,
        worker_count: usize,
        bounds: DateBounds,
        all_dates: Ghost<Rows>,
        first_month: Ghost<Value>,
        months_after: Ghost<Value>,
    ) -> (operator: Self)
        requires
            worker_count > 0,
            are_dates_of(date_batches@, all_dates@),
            are_months_of(months, first_month@, months_after@),
            bounds.are_of(dates_in_months(all_dates@, first_month@, months_after@)),
        ensures
            operator.invariant(),
            operator.definition() == sends_prices(
                dates_in_months(all_dates@, first_month@, months_after@),
                is_for_averages,
                worker_count as int,
            ),
            operator.history() == Seq::<Taken<RecordBatch, PriceChunk>>::empty(),
    {
        let ghost dates = dates_in_months(all_dates@, first_month@, months_after@);
        let built = match MonthLookup::create(
            date_batches.as_slice(),
            months,
            all_dates,
            first_month,
            months_after,
        ) {
            Ok(lookup) => match lookup.publish(&bounds, Ghost(dates)) {
                Ok(()) => Ok(lookup),
                Err(error) => Err(error),
            },
            Err(error) => Err(error),
        };
        let (lookup, failure) = match built {
            Ok(lookup) => (Some(lookup), None),
            Err(error) => (None, Some(error)),
        };
        let operator = SendPrices {
            is_for_averages,
            worker_count,
            lookup,
            failure,
            buffers: Vec::new(),
            has_unsent_sales: false,
            dates: Ghost(dates),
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

    spec fn own_definition(&self) -> OperatorDefinition<RecordBatch, PriceChunk> {
        sends_prices(self.dates@, self.is_for_averages, self.worker_count as int)
    }

    proof fn sends_what_is_defined(&self)
        requires
            self.invariant(),
        ensures
            (self.definition().allows)(self.history(), false),
            !self.has_unsent_sales ==> (self.definition().allows)(self.history(), true),
    {
        if !self.has_unsent_sales {
            let sent = rows_of_items(items_sent(self.history@), rows_in_chunk());
            assert(sent.add(Multiset::empty()) =~= sent);
        }
    }
}

impl operator::UnarySpecImpl<RecordBatch, PriceChunk> for SendPrices {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, PriceChunk> {
        self.own_definition()
    }

    closed spec fn invariant(&self) -> bool {
        let sent = items_sent(self.history@);
        let waiting = rows_of_items(self.buffers@, rows_in_buffer());
        &&& self.worker_count > 0
        &&& are_buffers(self.buffers@)
        &&& self.lookup matches Some(lookup) ==> lookup.is_right(self.dates@)
        &&& are_chunks(sent, self.is_for_averages, self.worker_count as int)
        &&& rows_of_items(sent, rows_in_chunk()).add(waiting) == rows_of_items(
            items_taken(self.history@),
            stored_sales_in(self.dates@),
        )
        &&& self.has_unsent_sales ==> self.history@.len() > 0
        &&& !self.has_unsent_sales ==> waiting == Multiset::<Row>::empty()
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, PriceChunk>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

impl Unary<RecordBatch, PriceChunk> for SendPrices {
    fn ready_for_more_work(&mut self) -> bool {
        true
    }

    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<PriceChunk>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        let ghost dates = self.dates@;
        if let Some(error) = self.failure.take() {
            return Err(error);
        }
        let Some(lookup) = &self.lookup else {
            return Err(create_error("the dates could not be read"));
        };
        let sent = split_sales(
            &batch,
            lookup,
            &mut self.buffers,
            self.is_for_averages,
            self.worker_count,
            sender,
            Ghost(dates),
        )?;
        self.has_unsent_sales = true;
        self.history = Ghost(before.history@.push(Taken { item: batch, sent: sent@ }));
        proof {
            let (taken, sent_earlier) = (items_taken(before.history@), items_sent(before.history@));
            assert(sent_between(old(sender).sent(), sender.sent()) =~= sent@);
            taking_in_and_sending_goes_on(before.history@, batch, sent@);
            rows_of_both(sent_earlier, sent@, rows_in_chunk());
            chunks_of_both_are_right(
                sent_earlier,
                sent@,
                self.is_for_averages,
                self.worker_count as int,
            );
            assert(taken.push(batch).drop_last() =~= taken);
            let earlier_rows = rows_of_items(sent_earlier, rows_in_chunk());
            let new_rows = rows_of_items(sent@, rows_in_chunk());
            let waiting_before = rows_of_items(before.buffers@, rows_in_buffer());
            let waiting = rows_of_items(self.buffers@, rows_in_buffer());
            let of_batch = stored_sales_in(dates)(batch);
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
        sender: &mut dyn Sender<PriceChunk>,
        io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(WorkStatus::Pending)
    }

    /// Sends the sales that still wait.
    fn finish(&mut self, sender: &mut dyn Sender<PriceChunk>) -> (result: UnaryResult<bool>)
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
            self.sends_what_is_defined();
        }
        if !self.has_unsent_sales {
            return Ok(true);
        }
        let sent = send_all_chunks(
            &mut self.buffers,
            self.is_for_averages,
            self.worker_count,
            sender,
        )?;
        self.has_unsent_sales = false;
        self.history = Ghost(continue_history(before.history@, sent@));
        proof {
            let sent_earlier = items_sent(before.history@);
            assert(sent_between(sent_before, sender.sent()) =~= sent@);
            sending_goes_on(before.history@, sent@);
            rows_of_both(sent_earlier, sent@, rows_in_chunk());
            chunks_of_both_are_right(
                sent_earlier,
                sent@,
                self.is_for_averages,
                self.worker_count as int,
            );
            let all_sent = rows_of_items(sent_earlier + sent@, rows_in_chunk());
            assert(all_sent.add(Multiset::<Row>::empty()) =~= all_sent);
        }
        Ok(true)
    }
}

pub proof fn send_prices_is_proved()
    ensures
        is_proved::<RecordBatch, PriceChunk, SendPrices>(),
{
    assert forall|operator: SendPrices|
        #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(operator.history(), false) by {
        operator.sends_what_is_defined();
    }
}

} // verus!
