//! The operator that sums up the sales a worker gets, once all dates are there: it looks up the
//! date of each sale, and adds the price to the sums of its week and store.

use super::date_lookup::{DateEntry, DateLookup, DayNames, are_dates_of};
use super::group_sums::{
    PartialSums, is_run_summed, no_run_is_summed, price_value, run_is_summed_with_sale,
};
use super::sale_rows::{
    are_date_rows, are_day_names, is_sale_on_day, is_sale_row, more_sales_add_their_days,
    no_sales_are_on_no_days, sale_is_on_its_date, sale_on_day, sale_on_day_has_its_values,
    sale_types, sale_without_date_is_left_out, sales_on_days,
};
use super::slots::{MAX_SLOT_COUNT, SALE_MARK, find_slot, slot_value};
use super::page_columns::{
    ColumnCursor, ColumnPage, ColumnPlace, Entries, KeptPage,
    a_row_has_the_values_of_its_position, find_positions, has_positions_from, keep_page,
};
use super::page_cursor::place_at_bit;
use super::page_level_counts::has_bit;
use super::page_ranges::is_range_of;
use super::sale_rows::sale_columns;
use sql_semantics::examples::read_pages::row_groups::request_row_group;
use sql_semantics::examples::read_pages::has_rows_of_types;
use sql_semantics::examples::read_pages::ranges::types_of;
use sql_semantics::scan::stored_pages::type_in_range;
use sql_semantics::facts::arrivals::{sending_goes_on, taking_in_goes_on};
use sql_semantics::facts::row_bags::{rows_of_items, rows_of_one_item};
use sql_semantics::pipeline::chain_after::AllSent;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::scan::scan_operators::RowsToDecode;
use sql_semantics::pipeline::channels;
use sql_semantics::pipeline::column_value::value_or_null;
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, continue_history, is_proved, items_sent,
    items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::sql::value::{Row, Rows, Value};
use arrow_array::RecordBatch;
use dispatch::{OperatorIO, Sender, Unary, UnaryError, UnaryResult, WorkerIdOutput};
use parquet_engine::{DecodeRange, ParquetTable, PhysicalType};
use vstd::arithmetic::power::pow;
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

/// The sales of a range, each with the week and the day name of its date.
pub open spec fn sales_in(dates: Rows) -> spec_fn(DecodeRange) -> Rows {
    |range: DecodeRange| sales_on_days(dates, range.requested_rows().to_multiset())
}

/// Sends sums of the sales it took in, with each sale that has a date in one of them.
pub open spec fn sums_sales(dates: Rows, days: Seq<Value>, table: ParquetTable) -> OperatorDefinition<
    DecodeRange,
    PartialSums,
> {
    OperatorDefinition {
        accepts: |earlier: Seq<DecodeRange>, range: DecodeRange|
            {
                &&& has_rows_of_types(range, sale_types())
                &&& is_range_of(range, table, sale_columns())
                &&& forall|i: int|
                    0 <= i < range.requested_rows().len() ==> is_sale_row(
                        #[trigger] range.requested_rows()[i],
                    )
            },
        allows: |history: Seq<Taken<DecodeRange, PartialSums>>, is_finished: bool|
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
    /// `None` until the first range, and after the sums were sent.
    sums: Option<(DateLookup, PartialSums)>,
    is_sent: bool,
    /// The pages that the last range was read from.
    kept: Option<KeptSales>,
    allocator: SlabAllocator,
    dates: Ghost<Rows>,
    table: Ghost<ParquetTable>,
    history: Ghost<Seq<Taken<DecodeRange, PartialSums>>>,
}

impl SumSales {
    /// Only a worker can create one.
    pub fn create(
        date_batches: AllSent<RecordBatch>,
        day_names: DayNames,
        dates: Ghost<Rows>,
        table: Ghost<ParquetTable>,
    ) -> (operator: Self)
        requires
            are_dates_of(date_batches@, dates@),
            day_names.is_right(),
        ensures
            operator.invariant(),
            operator.definition() == sums_sales(dates@, day_names.values(), table@),
            operator.history() == Seq::<Taken<DecodeRange, PartialSums>>::empty(),
    {
        SumSales {
            date_batches,
            day_names,
            sums: None,
            is_sent: false,
            kept: None,
            allocator: SlabAllocator::new(false),
            dates,
            table,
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

/// The first number with more digits than a price has.
const PRICE_LIMIT: i32 = 10_000_000;

proof fn price_limit_has_eight_digits()
    ensures
        pow(10, 7) == PRICE_LIMIT,
{
    reveal(pow);
    assert(pow(10, 0) == 1);
    assert(pow(10, 1) == 10);
    assert(pow(10, 2) == 100);
    assert(pow(10, 3) == 1000);
    assert(pow(10, 4) == 10000);
    assert(pow(10, 5) == 100000);
    assert(pow(10, 6) == 1000000);
}

/// One column of the sales of a range, read from the page that has the next row.
struct SaleColumn<'p> {
    cursor: ColumnCursor<'p>,
    /// The values of the page by their places.
    entries: Entries<'p>,
}

/// Goes on with `column` of the sales in `page` from `place`, and passes the rows before the
/// one at `position` of the row group.
fn go_on_with_sale_column<'p>(
    page: &'p ColumnPage<'_>,
    place: ColumnPlace,
    position: usize,
    range: Ghost<DecodeRange>,
    column: Ghost<int>,
) -> (result: Result<SaleColumn<'p>, UnaryError>)
    requires
        page.is_page_of(range@, column@),
        place.is_of(
            page.bytes@,
            page.max_level as nat,
            page.values is Dictionary,
            page.first_row as int,
        ),
        place.position() <= position <= page.end,
    ensures
        result matches Ok(sales) ==> {
            &&& sales.reads(range@, column@, position as int)
            &&& sales.end() == page.end
            &&& sales.cursor.read() == page.read_of(range@, column@)
        },
{
    match page.physical_type {
        PhysicalType::Int32 => {},
        _ => {
            return Err(create_error("a column of the sales is not stored with 32 bits a value"));
        },
    }
    let mut cursor = page.go_on_from(place, range, column)?;
    cursor.skip_rows(position - place.find_position())?;
    Ok(SaleColumn { cursor, entries: page.entries() })
}

impl SaleColumn<'_> {
    /// Whether the next row that it reads is the one at `position` of the row group, in
    /// `column` of the request of `range`.
    spec fn reads(&self, range: DecodeRange, column: int, position: int) -> bool {
        let read = self.cursor.read();
        &&& self.cursor.is_right()
        &&& self.cursor.position() == position
        &&& read.range == range
        &&& read.column == column
        &&& self.entries.are_of(read.stored)
        &&& read.stored.physical_type == PhysicalType::Int32
    }

    /// Where its page ends in the row group.
    spec fn end(&self) -> int {
        self.cursor.read().end
    }

    /// The date or the store of the next rows, which is the same in as many rows as are
    /// returned, at most `most`. `row` is the first of them in the range.
    #[inline(always)]
    fn take_same_integers(
        &mut self,
        most: usize,
        range: Ghost<DecodeRange>,
        column: Ghost<int>,
        first: Ghost<int>,
        row: Ghost<int>,
    ) -> (result: Result<(usize, Option<i32>), UnaryError>)
        requires
            old(self).reads(range@, column@, first@ + row@),
            0 < most <= old(self).end() - (first@ + row@),
            has_positions_from(range@, first@, range@.requested_rows().len() as int),
            0 <= row@,
            row@ + most <= range@.requested_rows().len(),
            types_of(range@) == sale_types(),
            0 <= column@ < 2,
        ensures
            result matches Ok((count, value)) ==> {
                &&& 0 < count <= most
                &&& final(self).reads(range@, column@, first@ + row@ + count)
                &&& final(self).end() == old(self).end()
                &&& final(self).cursor.read() == old(self).cursor.read()
                &&& forall|i: int|
                    row@ <= i < row@ + count ==> (#[trigger] range@.requested_rows()[i])[column@]
                        == value_or_null(value)
            },
    {
        let ghost read = self.cursor.read();
        let (count, place) = self.cursor.take_same(most)?;
        let value = match place {
            Some(place) => Some(self.entries.read_integer(place, Ghost(read.stored))?),
            None => None,
        };
        proof {
            assert forall|i: int| row@ <= i < row@ + count implies (
            #[trigger] range@.requested_rows()[i])[column@] == value_or_null(value) by {
                assert(read.has(first@ + row@ + (i - row@), place));
                assert(types_of(range@).len() == 3);
                a_row_has_the_values_of_its_position(range@, i, column@);
                assert(range@.request().positions[range@.first_row() + i] == first@ + i);
                assert(type_in_range(range@, column@) == sale_types()[column@]);
            }
        }
        Ok((count, value))
    }
}

/// As many places as rows are read ahead at most.
fn create_places() -> (places: Vec<u32>)
    ensures
        places.len() == 32,
{
    let mut places = Vec::new();
    while places.len() < 32
        invariant
            places.len() <= 32,
        decreases 32 - places.len(),
    {
        places.push(0);
    }
    places
}

/// One column of the sales that is read some rows ahead, which is faster than row by row.
struct RowsAhead<'p> {
    column: SaleColumn<'p>,
    /// The rows that were read ahead last: a bit for each that says whether it has a value, and
    /// the place of the value at the place of the bit.
    bits: u32,
    places: Vec<u32>,
    /// How many rows were read ahead last, and how many of them were taken.
    count: usize,
    taken: usize,
}

impl<'p> RowsAhead<'p> {
    fn create(column: SaleColumn<'p>, range: Ghost<DecodeRange>, at: Ghost<int>, position: Ghost<int>) -> (ahead:
        Self)
        requires
            column.reads(range@, at@, position@),
        ensures
            ahead.reads(range@, at@, position@),
            ahead.ahead() == 0,
            ahead.end() == column.end(),
            ahead.column.cursor.read() == column.cursor.read(),
    {
        RowsAhead { column, bits: 0, places: create_places(), count: 0, taken: 0 }
    }

    /// Whether the next row that is taken is the one at `position` of the row group, in
    /// `column` of the request of `range`.
    spec fn reads(&self, range: DecodeRange, column: int, position: int) -> bool {
        &&& self.column.reads(range, column, position + self.ahead())
        &&& self.taken <= self.count <= 32
        &&& self.places.len() >= 32
        &&& forall|j: nat|
            self.taken <= j < self.count ==> self.column.cursor.read().has(
                position + (j - self.taken),
                #[trigger] place_at_bit(self.bits, self.places@, j),
            )
    }

    /// How many rows were read and not taken.
    spec fn ahead(&self) -> int {
        self.count - self.taken
    }

    spec fn end(&self) -> int {
        self.column.end()
    }

    /// Takes the next row, and returns the place of its value, or `None` if it is NULL. The
    /// rows that are read ahead are among the next `left` rows.
    #[inline(always)]
    fn take_place(
        &mut self,
        left: usize,
        range: Ghost<DecodeRange>,
        column: Ghost<int>,
        position: Ghost<int>,
    ) -> (result: Result<Option<u32>, UnaryError>)
        requires
            old(self).reads(range@, column@, position@),
            0 < left,
            position@ + left <= old(self).end(),
            old(self).ahead() <= left,
        ensures
            result matches Ok(place) ==> {
                &&& final(self).reads(range@, column@, position@ + 1)
                &&& final(self).end() == old(self).end()
                &&& final(self).column.cursor.read() == old(self).column.cursor.read()
                &&& final(self).column.entries == old(self).column.entries
                &&& final(self).ahead() <= left - 1
                &&& old(self).column.cursor.read().has(position@, place)
            },
    {
        if self.taken == self.count {
            let (count, bits) = self.column.cursor.read_places(left, &mut self.places)?;
            self.count = count;
            self.bits = bits;
            self.taken = 0;
        }
        let j = self.taken;
        assert(self.column.cursor.read().has(
            position@ + (j - self.taken),
            place_at_bit(self.bits, self.places@, j as nat),
        ));
        let place = if has_bit(self.bits, j) {
            Some(self.places[j])
        } else {
            None
        };
        self.taken = j + 1;
        Ok(place)
    }

    /// The store of the next row, which is the row at `row` of the range.
    #[inline(always)]
    fn take_integer(
        &mut self,
        left: usize,
        range: Ghost<DecodeRange>,
        column: Ghost<int>,
        first: Ghost<int>,
        row: Ghost<int>,
    ) -> (result: Result<Option<i32>, UnaryError>)
        requires
            old(self).reads(range@, column@, first@ + row@),
            0 < left,
            first@ + row@ + left <= old(self).end(),
            old(self).ahead() <= left,
            has_positions_from(range@, first@, range@.requested_rows().len() as int),
            0 <= row@ < range@.requested_rows().len(),
            types_of(range@) == sale_types(),
            0 <= column@ < 2,
        ensures
            result matches Ok(value) ==> {
                &&& final(self).reads(range@, column@, first@ + row@ + 1)
                &&& final(self).end() == old(self).end()
                &&& final(self).column.cursor.read() == old(self).column.cursor.read()
                &&& final(self).ahead() <= left - 1
                &&& range@.requested_rows()[row@][column@] == value_or_null(value)
            },
    {
        let ghost read = self.column.cursor.read();
        let place = self.take_place(left, range, column, Ghost(first@ + row@))?;
        let value = match place {
            Some(place) => Some(self.column.entries.read_integer(place, Ghost(read.stored))?),
            None => None,
        };
        proof {
            assert(read.has(first@ + row@, place));
            assert(types_of(range@).len() == 3);
            a_row_has_the_values_of_its_position(range@, row@, column@);
            assert(range@.request().positions[range@.first_row() + row@] == first@ + row@);
            assert(type_in_range(range@, column@) == sale_types()[column@]);
        }
        Ok(value)
    }

    /// The digits of the price of the next row, which is the row at `row` of the range.
    #[inline(always)]
    fn take_price(
        &mut self,
        left: usize,
        range: Ghost<DecodeRange>,
        first: Ghost<int>,
        row: Ghost<int>,
    ) -> (result: Result<Option<i64>, UnaryError>)
        requires
            old(self).reads(range@, 2, first@ + row@),
            0 < left,
            first@ + row@ + left <= old(self).end(),
            old(self).ahead() <= left,
            has_positions_from(range@, first@, range@.requested_rows().len() as int),
            0 <= row@ < range@.requested_rows().len(),
            types_of(range@) == sale_types(),
        ensures
            result matches Ok(price) ==> {
                &&& final(self).reads(range@, 2, first@ + row@ + 1)
                &&& final(self).end() == old(self).end()
                &&& final(self).column.cursor.read() == old(self).column.cursor.read()
                &&& final(self).ahead() <= left - 1
                &&& range@.requested_rows()[row@][2] == price_value(price)
            },
    {
        let ghost read = self.column.cursor.read();
        let place = self.take_place(left, range, Ghost(2), Ghost(first@ + row@))?;
        let price = match place {
            Some(place) => {
                proof {
                    price_limit_has_eight_digits();
                }
                let digits = self.column.entries.read_digits(
                    place,
                    PRICE_LIMIT,
                    Ghost(read.stored),
                    Ghost(7),
                    Ghost(2),
                )?;
                Some(digits as i64)
            },
            None => None,
        };
        proof {
            assert(read.has(first@ + row@, place));
            assert(types_of(range@).len() == 3);
            a_row_has_the_values_of_its_position(range@, row@, 2);
            assert(range@.request().positions[range@.first_row() + row@] == first@ + row@);
            assert(type_in_range(range@, 2) == sale_types()[2]);
        }
        Ok(price)
    }
}

/// Whether `rows` are the sales of `range`, which follow each other in their row group from
/// `first` on.
spec fn are_sales_of(rows: Seq<Row>, range: DecodeRange, first: int) -> bool {
    &&& rows == range.requested_rows()
    &&& has_positions_from(range, first, rows.len() as int)
    &&& types_of(range) == sale_types()
    &&& forall|i: int| 0 <= i < rows.len() ==> is_sale_row(#[trigger] rows[i])
}

/// Adds the sales in the rows from `from` up to `to`, which are all on `date`.
fn add_sales_on_date(
    stores: &mut RowsAhead<'_>,
    prices: &mut RowsAhead<'_>,
    range: &DecodeRange,
    first: usize,
    from: usize,
    to: usize,
    end: usize,
    date: Option<i32>,
    run: &mut SaleRun,
    partial: &mut PartialSums,
    lookup: &DateLookup,
    before: Ghost<Rows>,
    dates: Ghost<Rows>,
    days: Ghost<Seq<Value>>,
) -> (result: Result<(), UnaryError>)
    requires
        are_sales_of(range.requested_rows(), *range, first as int),
        from <= to <= range.requested_rows().len(),
        old(stores).reads(*range, 1, first + from),
        old(prices).reads(*range, 2, first + from),
        to <= end,
        first + end <= old(stores).end(),
        first + end <= old(prices).end(),
        old(stores).ahead() <= end - from,
        old(prices).ahead() <= end - from,
        forall|i: int|
            from <= i < to ==> (#[trigger] range.requested_rows()[i])[0] == value_or_null(date),
        are_day_names(days@),
        are_date_rows(dates@),
        lookup.is_right(dates@, days@),
        old(partial).is_right(days@),
        old(run).is_right(*lookup, dates@, days@),
        old(partial).rows@.add(old(run).sales@) == before@.add(
            sales_on_days(dates@, range.requested_rows().take(from as int).to_multiset()),
        ),
    ensures
        result is Ok ==> {
            &&& final(stores).reads(*range, 1, first + to)
            &&& final(stores).end() == old(stores).end()
            &&& final(stores).column.cursor.read() == old(stores).column.cursor.read()
            &&& final(stores).ahead() <= end - to
            &&& final(prices).reads(*range, 2, first + to)
            &&& final(prices).end() == old(prices).end()
            &&& final(prices).column.cursor.read() == old(prices).column.cursor.read()
            &&& final(prices).ahead() <= end - to
            &&& final(partial).is_right(days@)
            &&& final(run).is_right(*lookup, dates@, days@)
            &&& final(partial).rows@.add(final(run).sales@) == before@.add(
                sales_on_days(dates@, range.requested_rows().take(to as int).to_multiset()),
            )
        },
{
    let ghost rows = range.requested_rows();
    let mut row = from;
    while row < to
        invariant
            are_sales_of(rows, *range, first as int),
            from <= row <= to <= rows.len(),
            stores.reads(*range, 1, first + row),
            stores.end() == old(stores).end(),
            stores.column.cursor.read() == old(stores).column.cursor.read(),
            prices.reads(*range, 2, first + row),
            prices.end() == old(prices).end(),
            prices.column.cursor.read() == old(prices).column.cursor.read(),
            to <= end,
            first + end <= stores.end(),
            first + end <= prices.end(),
            stores.ahead() <= end - row,
            prices.ahead() <= end - row,
            forall|i: int| from <= i < to ==> (#[trigger] rows[i])[0] == value_or_null(date),
            are_day_names(days@),
            are_date_rows(dates@),
            lookup.is_right(dates@, days@),
            partial.is_right(days@),
            run.is_right(*lookup, dates@, days@),
            partial.rows@.add(run.sales@) == before@.add(
                sales_on_days(dates@, rows.take(row as int).to_multiset()),
            ),
        decreases to - row,
    {
        let ghost sale = rows[row as int];
        let store = stores.take_integer(
            end - row,
            Ghost(*range),
            Ghost(1),
            Ghost(first as int),
            Ghost(row as int),
        )?;
        let price = prices.take_price(
            end - row,
            Ghost(*range),
            Ghost(first as int),
            Ghost(row as int),
        )?;
        proof {
            assert(is_sale_row(sale));
            one_more_sale_is_read(dates@, rows, row as int);
        }
        run.add_sale(partial, lookup, date, store, price, Ghost(sale), dates, days)?;
        row += 1;
    }
    Ok(())
}

/// A column of the sales: the page that its next rows are in, and where the reading of the
/// page stopped.
struct KeptColumn {
    page: KeptPage,
    place: ColumnPlace,
}

impl KeptColumn {
    /// Whether the page has `column` of the request of `range`, and can be read on.
    spec fn is_of(&self, range: DecodeRange, column: int) -> bool {
        &&& self.page.is_page_of(range, column)
        &&& self.place.is_of(
            self.page.bytes(),
            self.page.max_level as nat,
            self.page.is_dictionary(),
            self.page.first_row as int,
        )
        &&& self.place.position() <= self.page.end
    }

    /// Whether the row at `position` of the row group is in the page, and was not passed.
    spec fn is_before(&self, position: int) -> bool {
        &&& self.page.first_row <= position < self.page.end
        &&& self.place.position() <= position
    }
}

/// The pages of the row group that sales were last read from. The next range of the same row
/// group is read on from where the reading stopped, whatever pages that range comes with:
/// they are the same ones.
struct KeptSales {
    row_group: usize,
    dates: KeptColumn,
    stores: KeptColumn,
    prices: KeptColumn,
    /// The last range that was read.
    range: Ghost<DecodeRange>,
}

impl KeptSales {
    /// Whether the pages are of the request of `range`.
    spec fn is_of(&self, range: DecodeRange) -> bool {
        &&& self.range@ == range
        &&& self.row_group == range.request().row_group
        &&& self.dates.is_of(range, 0)
        &&& self.stores.is_of(range, 1)
        &&& self.prices.is_of(range, 2)
    }

    spec fn is_right(&self, table: ParquetTable) -> bool {
        &&& self.is_of(self.range@)
        &&& self.range@.requested_rows().len() > 0
        &&& is_range_of(self.range@, table, sale_columns())
    }

    spec fn is_before(&self, position: int) -> bool {
        &&& self.dates.is_before(position)
        &&& self.stores.is_before(position)
        &&& self.prices.is_before(position)
    }
}

/// Two ranges that have rows of the same row group of the table are of one request.
proof fn ranges_of_a_row_group_have_one_request(
    first: DecodeRange,
    second: DecodeRange,
    table: ParquetTable,
)
    requires
        is_range_of(first, table, sale_columns()),
        is_range_of(second, table, sale_columns()),
        first.requested_rows().len() > 0,
        second.requested_rows().len() > 0,
        first.request().row_group == second.request().row_group,
    ensures
        first.request() == second.request(),
{
    let first_group = choose|row_group: int|
        first.request() == #[trigger] request_row_group(table, row_group, sale_columns());
    let second_group = choose|row_group: int|
        second.request() == #[trigger] request_row_group(table, row_group, sale_columns());
    assert(first_group == second_group);
}

/// The page of `column` that has the row at `position` of the row group: the kept one if it
/// has the row and was not read beyond it, and otherwise the one that `range` comes with.
fn keep_column(
    allocator: &mut SlabAllocator,
    kept: Option<KeptColumn>,
    range: &DecodeRange,
    column: usize,
    position: usize,
) -> (result: Result<KeptColumn, UnaryError>)
    requires
        kept matches Some(kept) ==> kept.is_of(*range, column as int),
        types_of(*range) == sale_types(),
        column < 3,
    ensures
        result matches Ok(kept) ==> kept.is_of(*range, column as int) && kept.is_before(
            position as int,
        ),
{
    if let Some(kept) = kept {
        if kept.page.first_row <= position && position < kept.page.end
            && kept.place.find_position() <= position {
            return Ok(kept);
        }
    }
    assert(sale_types().len() == 3);
    let Some(stored) = range.stored_column(column) else {
        return Err(create_error("the file does not have a column of the sales"));
    };
    let page = keep_page(allocator, stored, position, Ghost(*range), Ghost(column as int))?;
    let place = {
        let opened = page.open(allocator, Ghost(*range), Ghost(column as int))?;
        let cursor = opened.read_from(page.first_row, Ghost(*range), Ghost(column as int))?;
        cursor.place()
    };
    Ok(KeptColumn { page, place })
}

/// The pages that have the row at `position` of the row group of `range`: the kept ones where
/// they can be read on.
fn keep_sales(
    allocator: &mut SlabAllocator,
    kept: Option<KeptSales>,
    range: &DecodeRange,
    row_group: usize,
    position: usize,
    table: Ghost<ParquetTable>,
) -> (result: Result<KeptSales, UnaryError>)
    requires
        kept matches Some(kept) ==> kept.is_right(table@),
        is_range_of(*range, table@, sale_columns()),
        range.requested_rows().len() > 0,
        row_group == range.request().row_group,
        types_of(*range) == sale_types(),
    ensures
        result matches Ok(kept) ==> kept.is_of(*range) && kept.is_before(position as int),
{
    let (dates, stores, prices) = match kept {
        Some(kept) if kept.row_group == row_group => {
            proof {
                let last = kept.range@;
                ranges_of_a_row_group_have_one_request(last, *range, table@);
                kept.dates.page.is_page_of_the_request(last, *range, 0);
                kept.stores.page.is_page_of_the_request(last, *range, 1);
                kept.prices.page.is_page_of_the_request(last, *range, 2);
            }
            (Some(kept.dates), Some(kept.stores), Some(kept.prices))
        },
        _ => (None, None, None),
    };
    let dates = keep_column(allocator, dates, range, 0, position)?;
    let stores = keep_column(allocator, stores, range, 1, position)?;
    let prices = keep_column(allocator, prices, range, 2, position)?;
    Ok(KeptSales { row_group, dates, stores, prices, range: Ghost(*range) })
}

/// Adds the sales in the rows from `row` on that are in the kept pages, and returns the row
/// after them, with where the reading of the pages stopped. The date of many rows is found at
/// once where they follow each other with the same date.
fn add_sales_of_pages(
    range: &DecodeRange,
    allocator: &mut SlabAllocator,
    kept: KeptSales,
    first: usize,
    row: usize,
    count: usize,
    run: &mut SaleRun,
    partial: &mut PartialSums,
    lookup: &DateLookup,
    before: Ghost<Rows>,
    dates: Ghost<Rows>,
    days: Ghost<Seq<Value>>,
) -> (result: Result<(usize, KeptSales), UnaryError>)
    requires
        are_sales_of(range.requested_rows(), *range, first as int),
        count == range.requested_rows().len(),
        kept.is_of(*range),
        kept.is_before(first + row),
        row < count,
        are_day_names(days@),
        are_date_rows(dates@),
        lookup.is_right(dates@, days@),
        old(partial).is_right(days@),
        old(run).is_right(*lookup, dates@, days@),
        old(partial).rows@.add(old(run).sales@) == before@.add(
            sales_on_days(dates@, range.requested_rows().take(row as int).to_multiset()),
        ),
    ensures
        result matches Ok((end, kept_after)) ==> {
            &&& row < end <= count
            &&& kept_after.is_of(*range)
            &&& final(partial).is_right(days@)
            &&& final(run).is_right(*lookup, dates@, days@)
            &&& final(partial).rows@.add(final(run).sales@) == before@.add(
                sales_on_days(dates@, range.requested_rows().take(end as int).to_multiset()),
            )
        },
{
    let ghost rows = range.requested_rows();
    let position = first + row;
    let (end, date_place, store_place, price_place) = {
        let date_page = kept.dates.page.open(allocator, Ghost(*range), Ghost(0))?;
        let store_page = kept.stores.page.open(allocator, Ghost(*range), Ghost(1))?;
        let price_page = kept.prices.page.open(allocator, Ghost(*range), Ghost(2))?;
        let mut sale_dates = go_on_with_sale_column(
            &date_page,
            kept.dates.place,
            position,
            Ghost(*range),
            Ghost(0),
        )?;
        let stores = go_on_with_sale_column(
            &store_page,
            kept.stores.place,
            position,
            Ghost(*range),
            Ghost(1),
        )?;
        let prices = go_on_with_sale_column(
            &price_page,
            kept.prices.place,
            position,
            Ghost(*range),
            Ghost(2),
        )?;
        let mut stores = RowsAhead::create(stores, Ghost(*range), Ghost(1), Ghost(position as int));
        let mut prices = RowsAhead::create(prices, Ghost(*range), Ghost(2), Ghost(position as int));
        let mut in_pages = date_page.end - position;
        if store_page.end - position < in_pages {
            in_pages = store_page.end - position;
        }
        if price_page.end - position < in_pages {
            in_pages = price_page.end - position;
        }
        let left = count - row;
        let end = if left < in_pages {
            count
        } else {
            row + in_pages
        };
        let mut next = row;
        while next < end
            invariant
                are_sales_of(rows, *range, first as int),
                count == rows.len(),
                row <= next <= end <= count,
                sale_dates.reads(*range, 0, first + next),
                stores.reads(*range, 1, first + next),
                prices.reads(*range, 2, first + next),
                sale_dates.cursor.read() == date_page.read_of(*range, 0),
                stores.column.cursor.read() == store_page.read_of(*range, 1),
                prices.column.cursor.read() == price_page.read_of(*range, 2),
                stores.ahead() <= end - next,
                prices.ahead() <= end - next,
                first + end <= sale_dates.end(),
                first + end <= stores.end(),
                first + end <= prices.end(),
                are_day_names(days@),
                are_date_rows(dates@),
                lookup.is_right(dates@, days@),
                partial.is_right(days@),
                run.is_right(*lookup, dates@, days@),
                partial.rows@.add(run.sales@) == before@.add(
                    sales_on_days(dates@, rows.take(next as int).to_multiset()),
                ),
            decreases end - next,
        {
            let (same, date) = sale_dates.take_same_integers(
                end - next,
                Ghost(*range),
                Ghost(0),
                Ghost(first as int),
                Ghost(next as int),
            )?;
            add_sales_on_date(
                &mut stores,
                &mut prices,
                range,
                first,
                next,
                next + same,
                end,
                date,
                run,
                partial,
                lookup,
                before,
                dates,
                days,
            )?;
            next += same;
        }
        (
            end,
            sale_dates.cursor.place(),
            stores.column.cursor.place(),
            prices.column.cursor.place(),
        )
    };
    let KeptSales { row_group, dates: kept_dates, stores: kept_stores, prices: kept_prices, range: _ } =
        kept;
    let kept_after = KeptSales {
        row_group,
        dates: KeptColumn { page: kept_dates.page, place: date_place },
        stores: KeptColumn { page: kept_stores.page, place: store_place },
        prices: KeptColumn { page: kept_prices.page, place: price_place },
        range: Ghost(*range),
    };
    Ok((end, kept_after))
}

/// Adds the sales of a range that have a date. `kept` has the pages that the range before was
/// read from, and then those that this one was.
fn add_sales_of_range(
    partial: &mut PartialSums,
    lookup: &DateLookup,
    allocator: &mut SlabAllocator,
    kept: Option<KeptSales>,
    range: &DecodeRange,
    dates: Ghost<Rows>,
    days: Ghost<Seq<Value>>,
    table: Ghost<ParquetTable>,
) -> (result: Result<Option<KeptSales>, UnaryError>)
    requires
        old(partial).is_right(days@),
        are_day_names(days@),
        are_date_rows(dates@),
        lookup.is_right(dates@, days@),
        has_rows_of_types(*range, sale_types()),
        is_range_of(*range, table@, sale_columns()),
        kept matches Some(kept) ==> kept.is_right(table@),
        forall|i: int|
            0 <= i < range.requested_rows().len() ==> is_sale_row(#[trigger] range.requested_rows()[i]),
    ensures
        result matches Ok(kept_after) ==> {
            &&& final(partial).is_right(days@)
            &&& final(partial).rows@ == old(partial).rows@.add(sales_in(dates@)(*range))
            &&& kept_after matches Some(kept_after) ==> kept_after.is_right(table@)
        },
{
    let ghost rows = range.requested_rows();
    let ghost before = partial.rows@;
    let (first, count) = find_positions(range)?;
    proof {
        assert(rows.take(0).to_multiset() =~= Multiset::empty());
        no_sales_are_on_no_days(dates@);
        assert(before.add(Multiset::empty()) =~= before);
    }
    if count == 0 {
        proof {
            assert(rows.take(0) =~= rows);
        }
        return Ok(kept);
    }
    assert(types_of(*range) == sale_types());
    let row_group = range.metadata().index();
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
    let mut kept = kept;
    let mut row = 0;
    while row < count
        invariant
            are_sales_of(rows, *range, first as int),
            count == rows.len(),
            count > 0,
            is_range_of(*range, table@, sale_columns()),
            row_group == range.request().row_group,
            kept matches Some(kept) ==> kept.is_right(table@),
            row <= count,
            are_day_names(days@),
            are_date_rows(dates@),
            lookup.is_right(dates@, days@),
            partial.is_right(days@),
            run.is_right(*lookup, dates@, days@),
            partial.rows@.add(run.sales@) == before.add(
                sales_on_days(dates@, rows.take(row as int).to_multiset()),
            ),
        decreases count - row,
    {
        let ready = keep_sales(allocator, kept, range, row_group, first + row, table)?;
        let (end, kept_after) = add_sales_of_pages(
            range,
            allocator,
            ready,
            first,
            row,
            count,
            &mut run,
            partial,
            lookup,
            Ghost(before),
            dates,
            days,
        )?;
        kept = Some(kept_after);
        row = end;
    }
    run.add_to(partial, lookup, dates, days)?;
    proof {
        assert(rows.take(count as int) =~= rows);
    }
    Ok(kept)
}

impl operator::UnarySpecImpl<DecodeRange, PartialSums> for SumSales {
    closed spec fn definition(&self) -> OperatorDefinition<DecodeRange, PartialSums> {
        sums_sales(self.dates@, self.day_names.values(), self.table@)
    }

    closed spec fn invariant(&self) -> bool {
        let days = self.day_names.values();
        &&& are_dates_of(self.date_batches@, self.dates@)
        &&& self.day_names.is_right()
        &&& (self.kept matches Some(kept) ==> kept.is_right(self.table@))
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
                &&& self.is_sent ==> (sums_sales(self.dates@, days, self.table@).allows)(self.history@, true)
            },
        }
    }

    closed spec fn history(&self) -> Seq<Taken<DecodeRange, PartialSums>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        !self.is_sent
    }
}

impl Unary<DecodeRange, PartialSums> for SumSales {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready ==> final(self).is_ready(),
    {
        !self.is_sent
    }

    fn consume(
        &mut self,
        range: DecodeRange,
        sender: &mut dyn Sender<PartialSums>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        let ghost taken = items_taken(before.history@);
        let ghost days = self.day_names.values();
        proof {
            taking_in_goes_on(before.history@, range);
            assert(taken.push(range).drop_last() =~= taken);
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
        let kept = add_sales_of_range(
            &mut partial,
            &lookup,
            &mut self.allocator,
            self.kept.take(),
            &range,
            self.dates,
            Ghost(days),
            self.table,
        )?;
        self.kept = kept;
        self.sums = Some((lookup, partial));
        self.history = Ghost(before.history@.push(Taken { item: range, sent: Seq::empty() }));
        proof {
            assert(partial.rows@ == rows_of_items(taken.push(range), sales_in(self.dates@)));
            assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
        }
        range.decoded();
        Ok(())
    }

    fn finish(&mut self, sender: &mut dyn Sender<PartialSums>) -> (result: UnaryResult<bool>)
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
        is_proved::<DecodeRange, PartialSums, SumSales>(),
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
