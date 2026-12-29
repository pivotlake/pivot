//! The operator that sums up the sales a worker gets, once all dates are there: it looks up the
//! date of each sale, and adds the price to the sums of its week and store.

use super::date_bounds::DateBounds;
use super::date_lookup::{DateEntry, DateLookup, DayNames, are_dates_of};
use super::group_sums::{
    PartialSums, is_run_summed, no_run_is_summed, price_value, run_is_summed_with_sale,
};
use super::sale_rows::{
    are_date_rows, are_day_names, is_sale_on_day, is_sale_row, more_sales_add_their_days,
    no_sales_are_on_no_days, sale_is_on_its_date, sale_on_day, sale_on_day_has_its_values,
    sale_types, sale_without_date_is_left_out, sales_on_days,
};
use super::slots::{MAX_SLOT_COUNT, SALE_MARK, all_are_marked, find_slot, slot_value};
use super::wanted_dates::publish_bounds_of_dates;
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

/// Sales of one store on one date that follow each other. They are added to the sums together.
struct SaleRun {
    /// False before the first sale.
    is_open: bool,
    date: Option<i32>,
    store: Option<i32>,
    /// What the lookup has for the date. Without it, the sales are left out.
    entry: Option<DateEntry>,
    store_slot: usize,
    /// The marks and the total of the sales so far.
    marks: u8,
    total: i64,
    /// The sales so far, each with the week and the day name of the date.
    sales: Ghost<Rows>,
}

impl SaleRun {
    spec fn is_right(&self, lookup: DateLookup, dates: Rows, days: Seq<Value>) -> bool {
        &&& self.entry == if self.is_open && self.date is Some {
            lookup.entry_of(self.date->Some_0 as int)
        } else {
            None
        }
        &&& match self.entry {
            Some(entry) => {
                &&& self.store_slot < MAX_SLOT_COUNT
                &&& slot_value(self.store_slot as int) == value_or_null(self.store)
                &&& is_run_summed(self.marks, entry.day_marks, self.total as int, self.sales@, days)
                &&& forall|row: Row| #[trigger]
                    self.sales@.count(row) > 0 ==> {
                        &&& is_sale_on_day(row)
                        &&& row[0] == slot_value(entry.week_slot as int)
                        &&& row[2] == slot_value(self.store_slot as int)
                    }
            },
            None => self.sales@ == Multiset::<Row>::empty(),
        }
    }

    /// Adds the sales to the sums.
    #[inline(always)]
    fn add_to(
        &self,
        partial: &mut PartialSums,
        lookup: &DateLookup,
        dates: Ghost<Rows>,
        days: Ghost<Seq<Value>>,
    ) -> (result: Result<(), UnaryError>)
        requires
            self.is_right(*lookup, dates@, days@),
            lookup.is_right(dates@, days@),
            old(partial).is_right(days@),
        ensures
            result is Ok ==> {
                &&& final(partial).is_right(days@)
                &&& final(partial).rows@ == old(partial).rows@.add(self.sales@)
            },
    {
        match self.entry {
            Some(entry) => {
                assert(lookup.knows(self.date->Some_0 as int, dates@, days@));
                partial.add_run(
                    entry.week_slot as usize,
                    self.store_slot,
                    self.marks,
                    entry.day_marks,
                    entry.only_day,
                    self.total,
                    self.sales,
                    days,
                )
            },
            None => {
                assert(partial.rows@.add(self.sales@) =~= partial.rows@);
                Ok(())
            },
        }
    }
}

#[inline(always)]
fn are_same(first: Option<i32>, second: Option<i32>) -> (are_same: bool)
    ensures
        are_same == (first == second),
{
    match (first, second) {
        (Some(first), Some(second)) => first == second,
        (None, None) => true,
        _ => false,
    }
}

impl SaleRun {
    /// Counts a sale of the store on the date of this run.
    #[inline(always)]
    fn count_sale(
        &mut self,
        lookup: &DateLookup,
        entry: DateEntry,
        price: Option<i64>,
        sale: Ghost<Row>,
        dates: Ghost<Rows>,
        days: Ghost<Seq<Value>>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_right(*lookup, dates@, days@),
            old(self).entry == Some(entry),
            lookup.is_right(dates@, days@),
            are_day_names(days@),
            are_date_rows(dates@),
            is_sale_row(sale@),
            sale@[0] == value_or_null(old(self).date),
            sale@[1] == value_or_null(old(self).store),
            sale@[2] == price_value(price),
        ensures
            result is Ok ==> {
                &&& final(self).is_right(*lookup, dates@, days@)
                &&& final(self).is_open
                &&& final(self).date == old(self).date
                &&& final(self).store == old(self).store
                &&& final(self).entry == old(self).entry
                &&& final(self).sales@ == old(self).sales@.add(
                    sales_on_days(dates@, Multiset::singleton(sale@)),
                )
            },
    {
        let ghost key = self.date->Some_0 as int;
        let ghost date_row = lookup.row_of(key);
        let ghost row = sale_on_day(date_row, sale@);
        let ghost run_before = *self;
        proof {
            assert(lookup.knows(key, dates@, days@));
            assert(dates@.count(date_row) > 0);
            sale_is_on_its_date(dates@, date_row, sale@);
            sale_on_day_has_its_values(date_row, sale@);
        }
        match price {
            Some(price) => {
                let Some(total) = self.total.checked_add(price) else {
                    return Err(create_error("a sum of prices does not fit into 64 bits"));
                };
                self.total = total;
                self.marks = self.marks | entry.day_marks | SALE_MARK;
            },
            None => {
                self.marks = self.marks | SALE_MARK;
            },
        }
        self.sales = Ghost(run_before.sales@.insert(row));
        proof {
            run_is_summed_with_sale(
                run_before.marks,
                entry.day_marks,
                run_before.total as int,
                run_before.sales@,
                days@,
                row,
                price,
            );
            assert(self.sales@ =~= run_before.sales@.add(
                sales_on_days(dates@, Multiset::singleton(sale@)),
            ));
        }
        Ok(())
    }

    /// Takes the next sale, which is on the date of this run: into this run, or into a new one
    /// after this one is added to the sums.
    #[inline(always)]
    fn add_sale_on_same_date(
        &mut self,
        partial: &mut PartialSums,
        lookup: &DateLookup,
        entry: DateEntry,
        store: Option<i32>,
        price: Option<i64>,
        sale: Ghost<Row>,
        dates: Ghost<Rows>,
        days: Ghost<Seq<Value>>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_right(*lookup, dates@, days@),
            old(self).entry == Some(entry),
            old(partial).is_right(days@),
            lookup.is_right(dates@, days@),
            are_day_names(days@),
            are_date_rows(dates@),
            is_sale_row(sale@),
            sale@[0] == value_or_null(old(self).date),
            sale@[1] == value_or_null(store),
            sale@[2] == price_value(price),
        ensures
            result is Ok ==> {
                &&& final(self).is_right(*lookup, dates@, days@)
                &&& final(self).date == old(self).date
                &&& final(self).entry == old(self).entry
                &&& final(partial).is_right(days@)
                &&& final(partial).rows@.add(final(self).sales@) == old(partial).rows@.add(
                    old(self).sales@,
                ).add(sales_on_days(dates@, Multiset::singleton(sale@)))
            },
    {
        let ghost summed = partial.rows@.add(self.sales@);
        if !are_same(store, self.store) {
            self.add_to(partial, lookup, dates, days)?;
            let store_slot = find_slot(store)?;
            proof {
                no_run_is_summed(entry.day_marks, days@);
                assert(partial.rows@.add(Multiset::empty()) =~= partial.rows@);
            }
            self.store = store;
            self.store_slot = store_slot;
            self.marks = 0;
            self.total = 0;
            self.sales = Ghost(Multiset::empty());
        }
        assert(partial.rows@.add(self.sales@) == summed);
        self.count_sale(lookup, entry, price, sale, dates, days)?;
        proof {
            assert(partial.rows@.add(self.sales@) =~= summed.add(
                sales_on_days(dates@, Multiset::singleton(sale@)),
            ));
        }
        Ok(())
    }

    /// Takes the next sale: into this run, or into a new one after this one is added to the
    /// sums. `sale` is its row.
    #[inline(always)]
    fn add_sale(
        &mut self,
        partial: &mut PartialSums,
        lookup: &DateLookup,
        date: Option<i32>,
        store: Option<i32>,
        price: Option<i64>,
        sale: Ghost<Row>,
        dates: Ghost<Rows>,
        days: Ghost<Seq<Value>>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_right(*lookup, dates@, days@),
            old(partial).is_right(days@),
            lookup.is_right(dates@, days@),
            are_day_names(days@),
            are_date_rows(dates@),
            is_sale_row(sale@),
            sale@[0] == value_or_null(date),
            sale@[1] == value_or_null(store),
            sale@[2] == price_value(price),
        ensures
            result is Ok ==> {
                &&& final(self).is_right(*lookup, dates@, days@)
                &&& final(partial).is_right(days@)
                &&& final(partial).rows@.add(final(self).sales@) == old(partial).rows@.add(
                    old(self).sales@,
                ).add(sales_on_days(dates@, Multiset::singleton(sale@)))
            },
    {
        let ghost summed = partial.rows@.add(self.sales@);
        if !(self.is_open && are_same(date, self.date) && are_same(store, self.store)) {
            self.add_to(partial, lookup, dates, days)?;
            let entry = match date {
                Some(key) => lookup.find(key),
                None => None,
            };
            let store_slot = if entry.is_some() {
                find_slot(store)?
            } else {
                0
            };
            proof {
                if let Some(entry) = entry {
                    no_run_is_summed(entry.day_marks, days@);
                }
                assert(partial.rows@.add(Multiset::empty()) =~= partial.rows@);
            }
            *self = SaleRun {
                is_open: true,
                date,
                store,
                entry,
                store_slot,
                marks: 0,
                total: 0,
                sales: Ghost(Multiset::empty()),
            };
        }
        assert(partial.rows@.add(self.sales@) == summed);
        match self.entry {
            Some(entry) => {
                self.count_sale(lookup, entry, price, sale, dates, days)?;
                proof {
                    assert(partial.rows@.add(self.sales@) =~= summed.add(
                        sales_on_days(dates@, Multiset::singleton(sale@)),
                    ));
                }
            },
            None => {
                proof {
                    assert forall|date_row: Row| #[trigger]
                        dates@.count(date_row) > 0 implies date_row[0] == Value::Null || date_row[0]
                        != sale@[0] by {
                        if let Some(key) = date {
                            assert(lookup.knows(key as int, dates@, days@));
                        }
                    }
                    sale_without_date_is_left_out(dates@, sale@);
                    assert(partial.rows@.add(self.sales@) =~= summed.add(
                        sales_on_days(dates@, Multiset::singleton(sale@)),
                    ));
                }
            },
        }
        Ok(())
    }

    /// The date and what the lookup has for it, if the run has both.
    #[inline(always)]
    fn find_date(&self) -> (found: Option<(i32, DateEntry)>)
        ensures
            found matches Some((date, entry)) ==> self.is_open && self.date == Some(date)
                && self.entry == Some(entry),
            found is None ==> !(self.is_open && self.date is Some && self.entry is Some),
    {
        if !self.is_open {
            return None;
        }
        match (self.date, self.entry) {
            (Some(date), Some(entry)) => Some((date, entry)),
            _ => None,
        }
    }
}

/// The value of a row, which has one if it is marked.
#[inline(always)]
fn pick_value<T: Copy>(values: &[T], marks: u8, start: usize, place: usize) -> (value: Option<T>)
    requires
        place < 8,
        start + place < values.len(),
    ensures
        value == if is_marked(marks, place as int) {
            Some(values[start + place])
        } else {
            None
        },
{
    if (marks >> (place as u8)) & 1 == 1 {
        Some(values[start + place])
    } else {
        None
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

    /// Takes the eight sales from `start` on, which are all on the date of the run.
    #[inline(always)]
    fn add_eight_sales_on_same_date(
        &self,
        start: usize,
        store_marks: u8,
        price_marks: u8,
        entry: DateEntry,
        run: &mut SaleRun,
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
            self.has_marks(start as int, u8::MAX, store_marks, price_marks),
            forall|row: int|
                start <= row < start + 8 ==> #[trigger] self.dates@[row] == old(run).date,
            old(run).is_right(*lookup, dates@, days@),
            old(run).entry == Some(entry),
            old(partial).is_right(days@),
            lookup.is_right(dates@, days@),
            are_day_names(days@),
            are_date_rows(dates@),
            old(partial).rows@.add(old(run).sales@) == before@.add(
                sales_on_days(dates@, rows@.take(start as int).to_multiset()),
            ),
        ensures
            result is Ok ==> {
                &&& final(run).is_right(*lookup, dates@, days@)
                &&& final(partial).is_right(days@)
                &&& final(partial).rows@.add(final(run).sales@) == before@.add(
                    sales_on_days(dates@, rows@.take(start + 8).to_multiset()),
                )
            },
    {
        for place in 0..8usize
            invariant
                self.are_of(rows@),
                start + 8 <= rows@.len(),
                self.has_marks(start as int, u8::MAX, store_marks, price_marks),
                forall|row: int| start <= row < start + 8 ==> #[trigger] self.dates@[row] == run.date,
                run.is_right(*lookup, dates@, days@),
                run.entry == Some(entry),
                partial.is_right(days@),
                lookup.is_right(dates@, days@),
                are_day_names(days@),
                are_date_rows(dates@),
                partial.rows@.add(run.sales@) == before@.add(
                    sales_on_days(dates@, rows@.take(start + place).to_multiset()),
                ),
        {
            let ghost row = start + place;
            let ghost summed = partial.rows@.add(run.sales@);
            let store = pick_value(self.store_values, store_marks, start, place);
            let price = pick_value(self.price_values, price_marks, start, place);
            proof {
                assert(is_marked(store_marks, place as int) == (self.stores@[start + place] is Some));
                assert(is_marked(price_marks, place as int) == (self.prices@[start + place] is Some));
                assert(self.dates@[row] == run.date);
                assert(store == self.stores@[row]);
                assert(price == self.prices@[row]);
                assert(is_sale_row(rows@[row]));
                one_more_sale_is_read(dates@, rows@, row);
            }
            run.add_sale_on_same_date(
                partial,
                lookup,
                entry,
                store,
                price,
                Ghost(rows@[row]),
                dates,
                days,
            )?;
            proof {
                assert(partial.rows@.add(run.sales@) =~= before@.add(
                    sales_on_days(dates@, rows@.take(start + place + 1).to_multiset()),
                ));
            }
        }
        Ok(())
    }

    /// Takes the eight sales from `start` on, whatever their dates are.
    #[inline(always)]
    fn add_eight_sales_one_by_one(
        &self,
        start: usize,
        date_marks: u8,
        store_marks: u8,
        price_marks: u8,
        run: &mut SaleRun,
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
            self.has_marks(start as int, date_marks, store_marks, price_marks),
            old(run).is_right(*lookup, dates@, days@),
            old(partial).is_right(days@),
            lookup.is_right(dates@, days@),
            are_day_names(days@),
            are_date_rows(dates@),
            old(partial).rows@.add(old(run).sales@) == before@.add(
                sales_on_days(dates@, rows@.take(start as int).to_multiset()),
            ),
        ensures
            result is Ok ==> {
                &&& final(run).is_right(*lookup, dates@, days@)
                &&& final(partial).is_right(days@)
                &&& final(partial).rows@.add(final(run).sales@) == before@.add(
                    sales_on_days(dates@, rows@.take(start + 8).to_multiset()),
                )
            },
    {
        for place in 0..8usize
            invariant
                self.are_of(rows@),
                start + 8 <= rows@.len(),
                self.has_marks(start as int, date_marks, store_marks, price_marks),
                run.is_right(*lookup, dates@, days@),
                partial.is_right(days@),
                lookup.is_right(dates@, days@),
                are_day_names(days@),
                are_date_rows(dates@),
                partial.rows@.add(run.sales@) == before@.add(
                    sales_on_days(dates@, rows@.take(start + place).to_multiset()),
                ),
        {
            let ghost row = start + place;
            let date = pick_value(self.date_values, date_marks, start, place);
            let store = pick_value(self.store_values, store_marks, start, place);
            let price = pick_value(self.price_values, price_marks, start, place);
            proof {
                assert(is_marked(date_marks, place as int) == (self.dates@[start + place] is Some));
                assert(is_marked(store_marks, place as int) == (self.stores@[start + place] is Some));
                assert(is_marked(price_marks, place as int) == (self.prices@[start + place] is Some));
                assert(date == self.dates@[row]);
                assert(store == self.stores@[row]);
                assert(price == self.prices@[row]);
                assert(is_sale_row(rows@[row]));
                one_more_sale_is_read(dates@, rows@, row);
            }
            run.add_sale(partial, lookup, date, store, price, Ghost(rows@[row]), dates, days)?;
            proof {
                assert(partial.rows@.add(run.sales@) =~= before@.add(
                    sales_on_days(dates@, rows@.take(start + place + 1).to_multiset()),
                ));
            }
        }
        Ok(())
    }

    /// The entry of the date of the run, if the eight sales from `start` on are all on that date.
    #[inline(always)]
    fn find_same_date(&self, start: usize, date_marks: u8, run: &SaleRun) -> (found: Option<
        DateEntry,
    >)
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
            found matches Some(entry) ==> {
                &&& date_marks == u8::MAX
                &&& run.entry == Some(entry)
                &&& forall|row: int| start <= row < start + 8 ==> #[trigger] self.dates@[row] == run.date
            },
    {
        if date_marks != u8::MAX {
            return None;
        }
        let Some((date, entry)) = run.find_date() else {
            return None;
        };
        if !are_all_same(self.date_values, start, date) {
            return None;
        }
        proof {
            all_are_marked();
            assert forall|row: int| start <= row < start + 8 implies #[trigger] self.dates@[row]
                == run.date by {
                let place = row - start;
                assert(is_marked(date_marks, place));
                assert(self.dates@[start + place] is Some);
                assert(self.date_values[row] == date);
            }
        }
        Some(entry)
    }

    /// Takes the eight sales from `start` on.
    #[inline(always)]
    fn add_eight_sales(
        &self,
        start: usize,
        run: &mut SaleRun,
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
            old(run).is_right(*lookup, dates@, days@),
            old(partial).is_right(days@),
            lookup.is_right(dates@, days@),
            are_day_names(days@),
            are_date_rows(dates@),
            old(partial).rows@.add(old(run).sales@) == before@.add(
                sales_on_days(dates@, rows@.take(start as int).to_multiset()),
            ),
        ensures
            result is Ok ==> {
                &&& final(run).is_right(*lookup, dates@, days@)
                &&& final(partial).is_right(days@)
                &&& final(partial).rows@.add(final(run).sales@) == before@.add(
                    sales_on_days(dates@, rows@.take(start + 8).to_multiset()),
                )
            },
    {
        let date_marks = self.dates.mark_values(start);
        let store_marks = self.stores.mark_values(start);
        let price_marks = self.prices.mark_values(start);
        // Most sales have the date of the sale before them, so that is found out first.
        match self.find_same_date(start, date_marks, run) {
            Some(entry) => {
                // Without a NULL, the marks are known where the values are read.
                if store_marks == u8::MAX && price_marks == u8::MAX {
                    self.add_eight_sales_on_same_date(
                        start,
                        u8::MAX,
                        u8::MAX,
                        entry,
                        run,
                        partial,
                        lookup,
                        rows,
                        before,
                        dates,
                        days,
                    )
                } else {
                    self.add_eight_sales_on_same_date(
                        start,
                        store_marks,
                        price_marks,
                        entry,
                        run,
                        partial,
                        lookup,
                        rows,
                        before,
                        dates,
                        days,
                    )
                }
            },
            None => self.add_eight_sales_one_by_one(
                start,
                date_marks,
                store_marks,
                price_marks,
                run,
                partial,
                lookup,
                rows,
                before,
                dates,
                days,
            ),
        }
    }
}

/// Adds the sales of a batch that have a date.
fn add_sales(
    partial: &mut PartialSums,
    lookup: &DateLookup,
    batch: &RecordBatch,
    dates: Ghost<Rows>,
    days: Ghost<Seq<Value>>,
) -> (result: Result<(), UnaryError>)
    requires
        old(partial).is_right(days@),
        are_day_names(days@),
        are_date_rows(dates@),
        lookup.is_right(dates@, days@),
        batch.column_types() == sale_types(),
        forall|i: int| 0 <= i < batch.rows().len() ==> is_sale_row(#[trigger] batch.rows()[i]),
    ensures
        result is Ok ==> {
            &&& final(partial).is_right(days@)
            &&& final(partial).rows@ == old(partial).rows@.add(
                sales_on_days(dates@, batch.rows().to_multiset()),
            )
        },
{
    let ghost rows = batch.rows();
    let ghost before = partial.rows@;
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
    let mut run = SaleRun {
        is_open: false,
        date: None,
        store: None,
        entry: None,
        store_slot: 0,
        marks: 0,
        total: 0,
        sales: Ghost(Multiset::empty()),
    };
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
            run.is_right(*lookup, dates@, days@),
            partial.rows@.add(run.sales@) == before.add(
                sales_on_days(dates@, rows.take(i as int).to_multiset()),
            ),
        decreases row_count - i,
    {
        columns.add_eight_sales(
            i,
            &mut run,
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
            run.is_right(*lookup, dates@, days@),
            partial.rows@.add(run.sales@) == before.add(
                sales_on_days(dates@, rows.take(i as int).to_multiset()),
            ),
        decreases row_count - i,
    {
        let ghost sale = rows[i as int];
        let date = columns.dates.read(i as u32);
        let store = columns.stores.read(i as u32);
        let price = columns.prices.read(i as u32);
        proof {
            assert(is_sale_row(sale));
            one_more_sale_is_read(dates@, rows, i as int);
        }
        run.add_sale(partial, lookup, date, store, price, Ghost(sale), dates, days)?;
        i += 1;
    }
    run.add_to(partial, lookup, dates, days)?;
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
    sums: Option<(DateLookup, PartialSums)>,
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
            Some((lookup, partial)) => {
                &&& self.history@.len() > 0
                &&& !self.is_sent
                &&& lookup.is_right(self.dates@, days)
                &&& partial.is_right(days)
                &&& partial.rows@ == rows_of_items(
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
        let (lookup, mut partial) = match self.sums.take() {
            Some(sums) => sums,
            None => {
                let lookup = DateLookup::create(
                    self.date_batches.as_slice(),
                    &self.day_names,
                    self.dates,
                )?;
                (lookup, PartialSums::create(Ghost(days)))
            },
        };
        assert(partial.rows@ == rows_of_items(taken, sales_in(self.dates@)));
        add_sales(&mut partial, &lookup, &batch, self.dates, Ghost(days))?;
        self.sums = Some((lookup, partial));
        self.history = Ghost(before.history@.push(Taken { item: batch, sent: Seq::empty() }));
        proof {
            assert(partial.rows@ == rows_of_items(taken.push(batch), sales_in(self.dates@)));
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
        let Some((_, partial)) = self.sums.take() else {
            return Ok(true);
        };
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
