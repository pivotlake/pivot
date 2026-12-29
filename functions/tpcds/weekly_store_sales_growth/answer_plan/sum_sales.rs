//! The operator that sums up the sales a worker gets, once all dates are there: it looks up the
//! date of each sale, and adds the price to the sums of its week and store.

use super::date_bounds::DateBounds;
use super::date_lookup::{DateEntry, DateLookup, DayNames, are_dates_of};
use super::day_sales::DaySales;
use super::group_sums::{PartialSums, price_value};
use super::key_bounds::publish_bounds_of_dates;
use super::sale_rows::{
    are_date_rows, are_day_names, is_sale_row, more_sales_add_their_days, no_sales_are_on_no_days,
    sale_types, sales_on_days,
};
use super::slots::all_are_marked;
use sql_semantics::facts::arrivals::{rows_in, sending_goes_on, taking_in_goes_on};
use sql_semantics::facts::row_bags::{rows_of_items, rows_of_one_item};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain_after::AllSent;
use sql_semantics::pipeline::column::{Column, is_marked};
use sql_semantics::pipeline::channels;
use sql_semantics::pipeline::column_value::{ColumnValue, Decimal, value_or_null};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, continue_history, is_proved, items_sent,
    items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::pipeline::stored_integer::reinterpret;
use sql_semantics::sql::value::{Row, Rows, Value};
use arrow_array::RecordBatch;
use dispatch::{OperatorIO, Sender, Unary, UnaryError, UnaryResult, WorkerIdOutput};
use planner::types::Type;
use vstd::multiset::Multiset;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

impl channels::WorkerIdOutputSpecImpl for PartialSums {
    open spec fn worker(&self) -> int {
        0
    }
}

impl WorkerIdOutput for PartialSums {
    fn worker_id(&self) -> usize {
        0
    }
}

/// The rows that partial sums are of.
pub open spec fn rows_summed() -> spec_fn(PartialSums) -> Rows {
    |partial: PartialSums| partial.rows@
}

/// The sales of a batch, each with the week and the day name of its date.
pub open spec fn sales_in(dates: Rows) -> spec_fn(RecordBatch) -> Rows {
    |batch: RecordBatch| sales_on_days(dates, rows_in()(batch))
}

/// Sends sums of the sales it took in, with each sale that has a date in one of them.
pub open spec fn sums_sales(dates: Rows, days: Seq<Value>) -> OperatorDefinition<
    RecordBatch,
    PartialSums,
> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, item: RecordBatch|
            {
                &&& item.column_types() == sale_types()
                &&& forall|i: int| 0 <= i < item.rows().len() ==> is_sale_row(#[trigger] item.rows()[i])
            },
        allows: |history: Seq<Taken<RecordBatch, PartialSums>>, is_finished: bool|
            {
                let sent = items_sent(history);
                &&& forall|i: int| 0 <= i < sent.len() ==> (#[trigger] sent[i]).is_right(days)
                &&& is_finished ==> rows_of_items(sent, rows_summed()) == rows_of_items(
                    items_taken(history),
                    sales_in(dates),
                )
            },
    }
}

/// The digits of a price are what is read of it as an integer.
proof fn digits_are_the_price(row: Row, digits: Option<i64>)
    requires
        is_sale_row(row),
        value_or_null(digits) == reinterpret(row[2], sale_types()[2], Type::Int64),
    ensures
        row[2] == price_value(digits),
{
    if row[2] != Value::Null {
        let price = choose|price: Decimal| #[trigger] price.sql_value() == row[2];
        assert(row[2] == Value::Decimal { digits: price.digits as int, scale: 2 });
    }
}

/// Whether the eight values from `start` on are all `value`.
#[inline(always)]
fn are_all_same(values: &[i32], start: usize, value: i32) -> (are_same: bool)
    requires
        start + 8 <= values.len(),
    ensures
        are_same == forall|row: int| start <= row < start + 8 ==> #[trigger] values[row] == value,
{
    let mut are_same = true;
    for place in 0..8usize
        invariant
            start + 8 <= values.len(),
            are_same == forall|row: int|
                start <= row < start + place ==> #[trigger] values[row] == value,
    {
        are_same = are_same && values[start + place] == value;
    }
    are_same
}

/// What the three columns of the sales of a batch have: the values, and which rows have one.
struct SaleColumns<'a> {
    dates: &'a Column<'a, i32>,
    stores: &'a Column<'a, i32>,
    prices: &'a Column<'a, i64>,
    date_values: &'a [i32],
    store_values: &'a [i32],
    price_values: &'a [i64],
}

impl SaleColumns<'_> {
    /// Whether these are the columns of `rows`.
    spec fn are_of(&self, rows: Seq<Row>) -> bool {
        &&& rows.len() <= u32::MAX
        &&& self.dates@.len() == rows.len()
        &&& self.stores@.len() == rows.len()
        &&& self.prices@.len() == rows.len()
        &&& self.date_values.len() == rows.len()
        &&& self.store_values.len() == rows.len()
        &&& self.price_values.len() == rows.len()
        &&& forall|row: int|
            0 <= row < rows.len() && self.dates@[row] is Some ==> #[trigger] self.date_values[row]
                == self.dates@[row]->Some_0
        &&& forall|row: int|
            0 <= row < rows.len() && self.stores@[row] is Some ==> #[trigger] self.store_values[row]
                == self.stores@[row]->Some_0
        &&& forall|row: int|
            0 <= row < rows.len() && self.prices@[row] is Some ==> #[trigger] self.price_values[row]
                == self.prices@[row]->Some_0
        &&& forall|row: int|
            0 <= row < rows.len() ==> {
                &&& is_sale_row(#[trigger] rows[row])
                &&& rows[row][0] == value_or_null(self.dates@[row])
                &&& rows[row][1] == value_or_null(self.stores@[row])
                &&& rows[row][2] == price_value(self.prices@[row])
            }
    }

    /// Whether the marks say which of the eight rows from `start` on have a value.
    spec fn has_marks(&self, start: int, date_marks: u8, store_marks: u8, price_marks: u8) -> bool {
        &&& forall|place: int|
            0 <= place < 8 ==> #[trigger] is_marked(date_marks, place) == (self.dates@[start
                + place] is Some)
        &&& forall|place: int|
            0 <= place < 8 ==> #[trigger] is_marked(store_marks, place) == (self.stores@[start
                + place] is Some)
        &&& forall|place: int|
            0 <= place < 8 ==> #[trigger] is_marked(price_marks, place) == (self.prices@[start
                + place] is Some)
    }

    /// Whether the eight rows from `start` on are all on the date `date`.
    #[inline(always)]
    fn are_on_date(&self, start: usize, date_marks: u8, date: i32) -> (are_on_date: bool)
        requires
            start + 8 <= self.dates@.len(),
            self.date_values.len() == self.dates@.len(),
            forall|row: int|
                0 <= row < self.dates@.len() && self.dates@[row] is Some
                    ==> #[trigger] self.date_values[row] == self.dates@[row]->Some_0,
            forall|place: int|
                0 <= place < 8 ==> #[trigger] is_marked(date_marks, place) == (self.dates@[start
                    + place] is Some),
        ensures
            are_on_date ==> {
                &&& date_marks == u8::MAX
                &&& forall|row: int|
                    start <= row < start + 8 ==> #[trigger] self.dates@[row] == Some(date)
            },
    {
        if date_marks != u8::MAX || !are_all_same(self.date_values, start, date) {
            return false;
        }
        proof {
            all_are_marked();
            assert forall|row: int| start <= row < start + 8 implies #[trigger] self.dates@[row]
                == Some(date) by {
                let place = row - start;
                assert(is_marked(date_marks, place));
                assert(self.dates@[start + place] is Some);
                assert(self.date_values[row] == date);
            }
        }
        true
    }

    /// Takes the eight sales from `start` on, which are all on the date of `day` and whose stores
    /// have places.
    #[inline(always)]
    fn add_eight_sales_on_date(
        &self,
        start: usize,
        stores: &[i32],
        store_marks: u8,
        price_marks: u8,
        date: i32,
        entry: DateEntry,
        day: &mut DaySales,
        lookup: &DateLookup,
        rows: Ghost<Seq<Row>>,
        dates: Ghost<Rows>,
        days: Ghost<Seq<Value>>,
    ) -> (result: Result<(), UnaryError>)
        requires
            self.are_of(rows@),
            start + 8 <= rows@.len(),
            stores@ == self.store_values@.subrange(start as int, start + 8),
            self.has_marks(start as int, u8::MAX, store_marks, price_marks),
            forall|row: int| start <= row < start + 8 ==> #[trigger] self.dates@[row] == Some(date),
            forall|i: int|
                0 <= i < 8 ==> 0 <= #[trigger] stores[i] && stores[i] + 1
                    < old(day).sums.stores.len(),
            old(day).is_right(*lookup, days@),
            old(day).date == Some(date),
            old(day).entry == Some(entry),
            lookup.is_right(dates@, days@),
            are_day_names(days@),
            are_date_rows(dates@),
        ensures
            result is Ok ==> {
                &&& final(day).is_right(*lookup, days@)
                &&& final(day).sales().add(
                    sales_on_days(dates@, rows@.take(start as int).to_multiset()),
                ) == old(day).sales().add(
                    sales_on_days(dates@, rows@.take(start + 8).to_multiset()),
                )
            },
    {
        let prices = slice_subrange(self.price_values, start, start + 8);
        let ghost earlier = sales_on_days(dates@, rows@.take(start as int).to_multiset());
        for i in 0..8usize
            invariant
                self.are_of(rows@),
                start + 8 <= rows@.len(),
                stores@ == self.store_values@.subrange(start as int, start + 8),
                prices@ == self.price_values@.subrange(start as int, start + 8),
                self.has_marks(start as int, u8::MAX, store_marks, price_marks),
                forall|row: int|
                    start <= row < start + 8 ==> #[trigger] self.dates@[row] == Some(date),
                forall|j: int|
                    0 <= j < 8 ==> 0 <= #[trigger] stores[j] && stores[j] + 1
                        < day.sums.stores.len(),
                day.is_right(*lookup, days@),
                day.date == Some(date),
                day.entry == Some(entry),
                lookup.is_right(dates@, days@),
                are_day_names(days@),
                are_date_rows(dates@),
                earlier == sales_on_days(dates@, rows@.take(start as int).to_multiset()),
                day.sales().add(earlier) == old(day).sales().add(
                    sales_on_days(dates@, rows@.take(start + i).to_multiset()),
                ),
        {
            let store = stores[i];
            let price = prices[i];
            let store_mark = (store_marks >> (i as u8)) & 1;
            let price_mark = (price_marks >> (i as u8)) & 1;
            let ghost row = start + i;
            let ghost before = day.sales();
            proof {
                let shift = i as u8;
                assert((store_marks >> shift) & 1 <= 1) by (bit_vector);
                assert((price_marks >> shift) & 1 <= 1) by (bit_vector);
                assert(is_marked(store_marks, i as int) == (self.stores@[start + i] is Some));
                assert(is_marked(price_marks, i as int) == (self.prices@[start + i] is Some));
                assert(self.dates@[row] == Some(date));
                assert(is_sale_row(rows@[row]));
                assert(store == self.store_values[row]);
                assert(price == self.price_values[row]);
                one_more_sale_is_read(dates@, rows@, row);
            }
            day.add_sale_on_date(
                i % 4,
                store,
                store_mark,
                price,
                price_mark,
                lookup,
                date,
                entry,
                Ghost(rows@[row]),
                dates,
                days,
            )?;
            assert(day.sales().add(earlier) =~= before.add(earlier).add(
                sales_on_days(dates@, Multiset::singleton(rows@[row])),
            ));
            assert(day.sales().add(earlier) =~= old(day).sales().add(
                sales_on_days(dates@, rows@.take(row + 1).to_multiset()),
            ));
        }
        Ok(())
    }

    /// Takes the eight sales from `start` on.
    #[inline(always)]
    fn add_eight_sales(
        &self,
        start: usize,
        day: &mut DaySales,
        partial: &mut PartialSums,
        lookup: &DateLookup,
        rows: Ghost<Seq<Row>>,
        before: Ghost<Rows>,
        dates: Ghost<Rows>,
        days: Ghost<Seq<Value>>,
    ) -> (result: Result<(), UnaryError>)
        requires
            self.are_of(rows@),
            start + 8 <= rows@.len(),
            old(day).is_right(*lookup, days@),
            old(partial).is_right(days@),
            lookup.is_right(dates@, days@),
            are_day_names(days@),
            are_date_rows(dates@),
            old(partial).rows@.add(old(day).sales()) == before@.add(
                sales_on_days(dates@, rows@.take(start as int).to_multiset()),
            ),
        ensures
            result is Ok ==> {
                &&& final(day).is_right(*lookup, days@)
                &&& final(partial).is_right(days@)
                &&& final(partial).rows@.add(final(day).sales()) == before@.add(
                    sales_on_days(dates@, rows@.take(start + 8).to_multiset()),
                )
            },
    {
        let date_marks = self.dates.mark_values(start);
        // Most sales are on the date of the sale before them.
        if let (Some(date), Some(entry)) = (day.date, day.entry) {
            let stores = slice_subrange(self.store_values, start, start + 8);
            if self.are_on_date(start, date_marks, date) && day.have_places(stores) {
                let ghost sales_before = day.sales();
                let store_marks = self.stores.mark_values(start);
                let price_marks = self.prices.mark_values(start);
                self.add_eight_sales_on_date(
                    start,
                    stores,
                    store_marks,
                    price_marks,
                    date,
                    entry,
                    day,
                    lookup,
                    rows,
                    dates,
                    days,
                )?;
                proof {
                    both_have_more(
                        partial.rows@,
                        sales_before,
                        day.sales(),
                        before@,
                        sales_on_days(dates@, rows@.take(start as int).to_multiset()),
                        sales_on_days(dates@, rows@.take(start + 8).to_multiset()),
                    );
                }
                return Ok(());
            }
        }
        self.add_eight_sales_one_by_one(start, day, partial, lookup, rows, before, dates, days)
    }

    /// Takes the eight sales from `start` on, which can be on several dates.
    fn add_eight_sales_one_by_one(
        &self,
        start: usize,
        day: &mut DaySales,
        partial: &mut PartialSums,
        lookup: &DateLookup,
        rows: Ghost<Seq<Row>>,
        before: Ghost<Rows>,
        dates: Ghost<Rows>,
        days: Ghost<Seq<Value>>,
    ) -> (result: Result<(), UnaryError>)
        requires
            self.are_of(rows@),
            start + 8 <= rows@.len(),
            old(day).is_right(*lookup, days@),
            old(partial).is_right(days@),
            lookup.is_right(dates@, days@),
            are_day_names(days@),
            are_date_rows(dates@),
            old(partial).rows@.add(old(day).sales()) == before@.add(
                sales_on_days(dates@, rows@.take(start as int).to_multiset()),
            ),
        ensures
            result is Ok ==> {
                &&& final(day).is_right(*lookup, days@)
                &&& final(partial).is_right(days@)
                &&& final(partial).rows@.add(final(day).sales()) == before@.add(
                    sales_on_days(dates@, rows@.take(start + 8).to_multiset()),
                )
            },
    {
        for row in start..start + 8
            invariant
                self.are_of(rows@),
                start + 8 <= rows@.len(),
                day.is_right(*lookup, days@),
                partial.is_right(days@),
                lookup.is_right(dates@, days@),
                are_day_names(days@),
                are_date_rows(dates@),
                partial.rows@.add(day.sales()) == before@.add(
                    sales_on_days(dates@, rows@.take(row as int).to_multiset()),
                ),
        {
            self.add_one_sale(row, day, partial, lookup, rows, before, dates, days)?;
        }
        Ok(())
    }

    /// Takes the sale at `row`.
    fn add_one_sale(
        &self,
        row: usize,
        day: &mut DaySales,
        partial: &mut PartialSums,
        lookup: &DateLookup,
        rows: Ghost<Seq<Row>>,
        before: Ghost<Rows>,
        dates: Ghost<Rows>,
        days: Ghost<Seq<Value>>,
    ) -> (result: Result<(), UnaryError>)
        requires
            self.are_of(rows@),
            row < rows@.len(),
            old(day).is_right(*lookup, days@),
            old(partial).is_right(days@),
            lookup.is_right(dates@, days@),
            are_day_names(days@),
            are_date_rows(dates@),
            old(partial).rows@.add(old(day).sales()) == before@.add(
                sales_on_days(dates@, rows@.take(row as int).to_multiset()),
            ),
        ensures
            result is Ok ==> {
                &&& final(day).is_right(*lookup, days@)
                &&& final(partial).is_right(days@)
                &&& final(partial).rows@.add(final(day).sales()) == before@.add(
                    sales_on_days(dates@, rows@.take(row + 1).to_multiset()),
                )
            },
    {
        let date = self.dates.read(row as u32);
        let store = self.stores.read(row as u32);
        let price = self.prices.read(row as u32);
        let ghost sale = rows@[row as int];
        proof {
            assert(is_sale_row(sale));
            one_more_sale_is_read(dates@, rows@, row as int);
        }
        day.add_sale(partial, lookup, date, store, price, Ghost(sale), dates, days)?;
        assert(partial.rows@.add(day.sales()) =~= before@.add(
            sales_on_days(dates@, rows@.take(row + 1).to_multiset()),
        ));
        Ok(())
    }
}

/// What is added to the sales of the open date is added to all sales.
proof fn both_have_more(
    summed: Rows,
    old_sales: Rows,
    sales: Rows,
    before: Rows,
    old_read: Rows,
    read: Rows,
)
    requires
        summed.add(old_sales) == before.add(old_read),
        sales.add(old_read) == old_sales.add(read),
    ensures
        summed.add(sales) == before.add(read),
{
    assert forall|row: Row| summed.count(row) + sales.count(row) == before.count(row) + #[trigger]
        read.count(row) by {
        assert(summed.add(old_sales).count(row) == summed.count(row) + old_sales.count(row));
        assert(before.add(old_read).count(row) == before.count(row) + old_read.count(row));
        assert(sales.add(old_read).count(row) == sales.count(row) + old_read.count(row));
        assert(old_sales.add(read).count(row) == old_sales.count(row) + read.count(row));
    }
    assert(summed.add(sales) =~= before.add(read));
}

/// Adds the sales of a batch that have a date.
fn add_sales(
    day: &mut DaySales,
    partial: &mut PartialSums,
    lookup: &DateLookup,
    batch: &RecordBatch,
    dates: Ghost<Rows>,
    days: Ghost<Seq<Value>>,
) -> (result: Result<(), UnaryError>)
    requires
        old(day).is_right(*lookup, days@),
        old(partial).is_right(days@),
        are_day_names(days@),
        are_date_rows(dates@),
        lookup.is_right(dates@, days@),
        batch.column_types() == sale_types(),
        forall|i: int| 0 <= i < batch.rows().len() ==> is_sale_row(#[trigger] batch.rows()[i]),
    ensures
        result is Ok ==> {
            &&& final(partial).is_right(days@)
            &&& final(day).is_right(*lookup, days@)
            &&& final(partial).rows@.add(final(day).sales()) == old(partial).rows@.add(
                old(day).sales(),
            ).add(
                sales_on_days(dates@, batch.rows().to_multiset()),
            )
        },
{
    let ghost rows = batch.rows();
    let ghost before = partial.rows@.add(day.sales());
    let with_digits = batch.reinterpret_column(2, Type::Int64)?;
    let date_keys = batch.read_column::<i32>(0);
    let stores = batch.read_column::<i32>(1);
    let prices = with_digits.read_column::<i64>(2);
    let columns = SaleColumns {
        dates: &date_keys,
        stores: &stores,
        prices: &prices,
        date_values: date_keys.as_slice(),
        store_values: stores.as_slice(),
        price_values: prices.as_slice(),
    };
    let row_count = batch.count_rows() as usize;
    proof {
        assert(rows.take(0) =~= Seq::empty());
        assert(rows.take(0).to_multiset() =~= Multiset::empty());
        no_sales_are_on_no_days(dates@);
        assert(before.add(Multiset::empty()) =~= before);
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
    let mut i: usize = 0;
    while row_count - i >= 8
        invariant
            rows == batch.rows(),
            row_count == rows.len(),
            i <= row_count,
            columns.are_of(rows),
            are_day_names(days@),
            are_date_rows(dates@),
            lookup.is_right(dates@, days@),
            partial.is_right(days@),
            day.is_right(*lookup, days@),
            partial.rows@.add(day.sales()) == before.add(
                sales_on_days(dates@, rows.take(i as int).to_multiset()),
            ),
        decreases row_count - i,
    {
        columns.add_eight_sales(
            i,
            day,
            partial,
            lookup,
            Ghost(rows),
            Ghost(before),
            dates,
            days,
        )?;
        i += 8;
    }
    while i < row_count
        invariant
            rows == batch.rows(),
            row_count == rows.len(),
            i <= row_count,
            columns.are_of(rows),
            are_day_names(days@),
            are_date_rows(dates@),
            lookup.is_right(dates@, days@),
            partial.is_right(days@),
            day.is_right(*lookup, days@),
            partial.rows@.add(day.sales()) == before.add(
                sales_on_days(dates@, rows.take(i as int).to_multiset()),
            ),
        decreases row_count - i,
    {
        columns.add_one_sale(
            i,
            day,
            partial,
            lookup,
            Ghost(rows),
            Ghost(before),
            dates,
            days,
        )?;
        i += 1;
    }
    proof {
        assert(rows.take(rows.len() as int) =~= rows);
    }
    Ok(())
}

/// What comes of the first rows with one more is what comes of them and of that one.
proof fn one_more_sale_is_read(dates: Rows, rows: Seq<Row>, i: int)
    requires
        0 <= i < rows.len(),
    ensures
        sales_on_days(dates, rows.take(i + 1).to_multiset()) == sales_on_days(
            dates,
            rows.take(i).to_multiset(),
        ).add(sales_on_days(dates, Multiset::singleton(rows[i]))),
{
    let earlier = rows.take(i).to_multiset();
    let only_sale = Multiset::singleton(rows[i]);
    assert(rows.take(i + 1) =~= rows.take(i).push(rows[i]));
    assert(rows.take(i + 1).to_multiset() =~= earlier.add(only_sale));
    more_sales_add_their_days(dates, earlier, only_sale);
}

pub struct SumSales {
    /// The batches with all dates.
    date_batches: AllSent<RecordBatch>,
    day_names: DayNames,
    /// `None` until the first batch, and after the sums were sent.
    sums: Option<(DateLookup, PartialSums, DaySales)>,
    is_sent: bool,
    /// Why the first and the last date could not be published, until a call fails with it.
    failure: Option<UnaryError>,
    dates: Ghost<Rows>,
    history: Ghost<Seq<Taken<RecordBatch, PartialSums>>>,
}

impl SumSales {
    /// Publishes the first and the last of the dates for the scan of the sales, and starts
    /// without sums.
    pub fn create(
        date_batches: AllSent<RecordBatch>,
        day_names: DayNames,
        bounds: DateBounds,
        dates: Ghost<Rows>,
    ) -> (operator: Self)
        requires
            are_dates_of(date_batches@, dates@),
            day_names.is_right(),
            bounds.are_of(dates@),
        ensures
            operator.invariant(),
            operator.definition() == sums_sales(dates@, day_names.values()),
            operator.history() == Seq::<Taken<RecordBatch, PartialSums>>::empty(),
    {
        let failure = match publish_bounds_of_dates(date_batches.as_slice(), &bounds, dates) {
            Ok(()) => None,
            Err(error) => Some(error),
        };
        SumSales {
            date_batches,
            day_names,
            sums: None,
            is_sent: false,
            failure,
            dates,
            history: Ghost(Seq::empty()),
        }
    }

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

impl operator::UnarySpecImpl<RecordBatch, PartialSums> for SumSales {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, PartialSums> {
        sums_sales(self.dates@, self.day_names.values())
    }

    closed spec fn invariant(&self) -> bool {
        let days = self.day_names.values();
        &&& are_dates_of(self.date_batches@, self.dates@)
        &&& self.day_names.is_right()
        &&& match self.sums {
            Some((lookup, partial, day)) => {
                &&& self.history@.len() > 0
                &&& !self.is_sent
                &&& lookup.is_right(self.dates@, days)
                &&& partial.is_right(days)
                &&& day.is_right(lookup, days)
                &&& partial.rows@.add(day.sales()) == rows_of_items(
                    items_taken(self.history@),
                    sales_in(self.dates@),
                )
                &&& items_sent(self.history@) == Seq::<PartialSums>::empty()
            },
            None => {
                &&& self.is_sent == (self.history@.len() > 0)
                &&& self.is_sent ==> (sums_sales(self.dates@, days).allows)(self.history@, true)
            },
        }
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, PartialSums>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        !self.is_sent
    }
}

impl Unary<RecordBatch, PartialSums> for SumSales {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready ==> final(self).is_ready(),
    {
        !self.is_sent
    }

    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<PartialSums>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        if let Some(error) = self.failure.take() {
            return Err(error);
        }
        let ghost before = *self;
        let ghost taken = items_taken(before.history@);
        let ghost days = self.day_names.values();
        proof {
            taking_in_goes_on(before.history@, batch);
            assert(taken.push(batch).drop_last() =~= taken);
            self.day_names.values_are_day_names();
            if self.history@.len() == 0 {
                assert(taken =~= Seq::empty());
                assert(items_sent(self.history@) =~= Seq::empty());
                no_sales_are_on_no_days(self.dates@);
            }
        }
        let (lookup, mut partial, mut day) = match self.sums.take() {
            Some(sums) => sums,
            None => {
                let lookup = DateLookup::create(
                    self.date_batches.as_slice(),
                    &self.day_names,
                    self.dates,
                )?;
                (lookup, PartialSums::create(Ghost(days)), DaySales::create())
            },
        };
        assert(partial.rows@.add(day.sales()) =~= rows_of_items(taken, sales_in(self.dates@)));
        add_sales(&mut day, &mut partial, &lookup, &batch, self.dates, Ghost(days))?;
        self.sums = Some((lookup, partial, day));
        self.history = Ghost(before.history@.push(Taken { item: batch, sent: Seq::empty() }));
        proof {
            assert(partial.rows@.add(day.sales()) == rows_of_items(
                taken.push(batch),
                sales_in(self.dates@),
            ));
            assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
        }
        Ok(())
    }

    fn finish(&mut self, sender: &mut dyn Sender<PartialSums>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==> (final(self).definition().allows)(
                final(self).history(),
                true,
            ),
    {
        if let Some(error) = self.failure.take() {
            return Err(error);
        }
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        proof {
            nothing_was_sent(self.history@, sender.sent());
            self.sends_what_is_defined();
        }
        let Some((lookup, mut partial, mut day)) = self.sums.take() else {
            return Ok(true);
        };
        let ghost days = self.day_names.values();
        day.move_to(&mut partial, &lookup, self.dates, Ghost(days))?;
        sender.send(partial)?;
        self.is_sent = true;
        self.history = Ghost(continue_history(before.history@, seq![partial]));
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= seq![partial]);
            sending_goes_on(before.history@, seq![partial]);
            assert(Seq::<PartialSums>::empty() + seq![partial] =~= seq![partial]);
            rows_of_one_item(partial, rows_summed());
        }
        Ok(true)
    }
}

pub proof fn sum_sales_is_proved()
    ensures
        is_proved::<RecordBatch, PartialSums, SumSales>(),
{
    assert forall|operator: SumSales| #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(
        operator.history(),
        false,
    ) by {
        operator.sends_what_is_defined();
    }
}

} // verus!
