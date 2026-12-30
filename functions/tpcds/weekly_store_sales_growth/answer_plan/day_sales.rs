//! The sales of the date that a worker is at, summed up by store.
//!
//! Sales are stored by date, so many follow each other that count for the same week and the same
//! days. Only their stores differ, and a store is a place in an array.

use super::date_lookup::{DateEntry, DateLookup};
use super::group_sums::{
    PartialSums, is_run_summed, marks_with_sale, no_run_is_summed, price_value,
    run_is_summed_with_sale,
};
use super::sale_rows::{
    are_date_rows, are_day_names, is_sale_on_day, is_sale_row, marks_days, sale_is_on_its_date,
    sale_on_day, sale_on_day_has_its_values, sale_without_date_is_left_out, sales_on_days,
};
use super::slots::{
    MAX_SLOT_COUNT, SALE_MARK, find_slot, is_only_day, is_slot_value, nothing_is_marked, slot_of,
    slot_value,
};
use dispatch::UnaryError;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The total and the marks of some sales of one store.
#[derive(Clone, Copy)]
pub struct StoreSum {
    pub total: i64,
    pub marks: u8,
}

pub open spec fn sales_of_store(sales: Rows, store: int) -> Rows {
    sales.filter(|row: Row| row[2] == slot_value(store))
}

/// The sales whose store has a slot before `end`.
pub open spec fn sales_before_store(sales: Rows, end: int) -> Rows {
    sales.filter(|row: Row| slot_of(row[2]) < end)
}

/// Whether `row` is what comes of a sale on a date with this entry.
pub open spec fn is_on_date(row: Row, entry: DateEntry) -> bool {
    &&& is_sale_on_day(row)
    &&& row[0] == slot_value(entry.week_slot as int)
}

/// Whether `sums` has the sum of each store by its slot, for `sales` on one date.
pub open spec fn are_summed(
    sums: Seq<StoreSum>,
    sales: Rows,
    entry: DateEntry,
    days: Seq<Value>,
) -> bool {
    &&& forall|row: Row| #[trigger]
        sales.count(row) > 0 ==> {
            &&& is_on_date(row, entry)
            &&& is_slot_value(row[2])
            &&& slot_of(row[2]) < sums.len()
        }
    &&& forall|store: int|
        0 <= store < sums.len() ==> is_run_summed(
            (#[trigger] sums[store]).marks,
            entry.day_marks,
            sums[store].total as int,
            sales_of_store(sales, store),
            days,
        )
}

pub open spec fn are_clear(sums: Seq<StoreSum>, sales: Rows) -> bool {
    &&& sales == Multiset::<Row>::empty()
    &&& forall|store: int|
        0 <= store < sums.len() ==> (#[trigger] sums[store]).marks == 0 && sums[store].total == 0
}

/// Without sales, the sums are right for every date.
proof fn clear_sums_are_right(sums: Seq<StoreSum>, sales: Rows, entry: DateEntry, days: Seq<Value>)
    requires
        are_clear(sums, sales),
    ensures
        are_summed(sums, sales, entry, days),
{
    no_run_is_summed(entry.day_marks, days);
    assert forall|store: int| 0 <= store < sums.len() implies is_run_summed(
        (#[trigger] sums[store]).marks,
        entry.day_marks,
        sums[store].total as int,
        sales_of_store(sales, store),
        days,
    ) by {
        assert(sales_of_store(sales, store) =~= Multiset::<Row>::empty());
    }
}

/// A store after the last one has no sales yet.
proof fn one_more_store_has_no_sales(
    sums: Seq<StoreSum>,
    more: Seq<StoreSum>,
    sales: Rows,
    entry: DateEntry,
    days: Seq<Value>,
)
    requires
        are_summed(sums, sales, entry, days),
        more == sums.push(StoreSum { total: 0, marks: 0 }),
    ensures
        are_summed(more, sales, entry, days),
{
    no_run_is_summed(entry.day_marks, days);
    let last = sums.len() as int;
    assert(sales_of_store(sales, last) =~= Multiset::<Row>::empty()) by {
        assert forall|row: Row| #[trigger] sales.count(row) > 0 implies row[2] != slot_value(
            last,
        ) by {
            assert(slot_of(row[2]) < last);
        }
    }
    assert forall|store: int| 0 <= store < more.len() implies is_run_summed(
        (#[trigger] more[store]).marks,
        entry.day_marks,
        more[store].total as int,
        sales_of_store(sales, store),
        days,
    ) by {
        if store < last {
            assert(more[store] == sums[store]);
        }
    }
}

/// The marks that a sale adds to those of its store.
pub open spec fn added_marks(day_marks: u8, has_price: bool) -> u8 {
    if has_price {
        day_marks | SALE_MARK
    } else {
        SALE_MARK
    }
}

/// What a sale adds to the total of its store.
pub open spec fn added_amount(price: Option<i64>) -> int {
    match price {
        Some(price) => price as int,
        None => 0,
    }
}

/// One more sale counts for its store.
proof fn one_more_sale_is_summed(
    sums: Seq<StoreSum>,
    more: Seq<StoreSum>,
    sales: Rows,
    entry: DateEntry,
    days: Seq<Value>,
    slot: int,
    row: Row,
    price: Option<i64>,
)
    requires
        are_summed(sums, sales, entry, days),
        are_day_names(days),
        0 <= slot < sums.len(),
        is_on_date(row, entry),
        marks_days(entry.day_marks, row[1], days),
        row[2] == slot_value(slot),
        row[3] == price_value(price),
        more == sums.update(slot, more[slot]),
        more[slot].total == sums[slot].total + added_amount(price),
        more[slot].marks == sums[slot].marks | added_marks(entry.day_marks, price is Some),
    ensures
        are_summed(more, sales.insert(row), entry, days),
{
    let old_marks = sums[slot].marks;
    let day_marks = entry.day_marks;
    assert(old_marks | (day_marks | 0x80u8) == (old_marks | day_marks) | 0x80u8) by (bit_vector);
    assert(more[slot].marks == marks_with_sale(old_marks, day_marks, price is Some));
    assert forall|other: int| 0 <= other < more.len() implies is_run_summed(
        (#[trigger] more[other]).marks,
        day_marks,
        more[other].total as int,
        sales_of_store(sales.insert(row), other),
        days,
    ) by {
        let group = sales_of_store(sales, other);
        assert(is_run_summed(
            sums[other].marks,
            day_marks,
            sums[other].total as int,
            group,
            days,
        ));
        if other == slot {
            assert(sales_of_store(sales.insert(row), other) =~= group.insert(row));
            run_is_summed_with_sale(
                old_marks,
                day_marks,
                sums[slot].total as int,
                group,
                days,
                row,
                price,
            );
        } else {
            assert(slot_value(other) != slot_value(slot));
            assert(sales_of_store(sales.insert(row), other) =~= group);
        }
    }
}

/// How many sums a store has.
pub const LANE_COUNT: usize = 4;

/// The sums of one store. Sales of one ticket follow each other and have the same store. They take
/// turns, so that the next one does not have to wait for the sum with the one before it.
#[derive(Clone, Copy)]
pub struct LaneSums {
    pub lanes: [StoreSum; LANE_COUNT],
}

impl LaneSums {
    /// Adds to a sum. Returns false if the total does not fit.
    #[inline(always)]
    fn add(&mut self, lane: usize, amount: i64, marks: u8) -> (fits: bool)
        requires
            lane < LANE_COUNT,
        ensures
            fits ==> {
                let new = final(self).lanes@[lane as int];
                &&& final(self).lanes@ == old(self).lanes@.update(lane as int, new)
                &&& new.total == old(self).lanes@[lane as int].total + amount
                &&& new.marks == old(self).lanes@[lane as int].marks | marks
            },
    {
        let sum = self.lanes[lane];
        let Some(total) = sum.total.checked_add(amount) else {
            return false;
        };
        self.lanes[lane] = StoreSum { total, marks: sum.marks | marks };
        true
    }
}

/// Sales of one date, summed up by store.
pub struct StoreSums {
    /// By store slot.
    pub stores: Vec<LaneSums>,
    /// The sales of each lane, each with the week and the day name of the date.
    pub sales: Ghost<Seq<Rows>>,
}

impl StoreSums {
    pub open spec fn lane(&self, lane: int) -> Seq<StoreSum> {
        Seq::new(self.stores@.len(), |store: int| self.stores@[store].lanes@[lane])
    }

    pub open spec fn all_sales(&self) -> Rows {
        self.sales@[0].add(self.sales@[1]).add(self.sales@[2]).add(self.sales@[3])
    }

    pub open spec fn is_right(&self, entry: DateEntry, days: Seq<Value>) -> bool {
        &&& self.stores.len() <= MAX_SLOT_COUNT
        &&& self.sales@.len() == LANE_COUNT
        &&& forall|lane: int|
            0 <= lane < LANE_COUNT ==> are_summed(
                #[trigger] self.lane(lane),
                self.sales@[lane],
                entry,
                days,
            )
    }

    pub open spec fn is_clear(&self) -> bool {
        &&& self.stores.len() <= MAX_SLOT_COUNT
        &&& self.sales@.len() == LANE_COUNT
        &&& forall|lane: int|
            0 <= lane < LANE_COUNT ==> are_clear(#[trigger] self.lane(lane), self.sales@[lane])
    }

    pub fn create() -> (sums: Self)
        ensures
            sums.is_clear(),
    {
        let none = Ghost(Seq::new(LANE_COUNT as nat, |lane: int| Multiset::<Row>::empty()));
        StoreSums { stores: Vec::new(), sales: none }
    }

    /// Makes a place for the store.
    #[inline(never)]
    fn make_place(
        &mut self,
        store: Option<i32>,
        entry: Ghost<DateEntry>,
        days: Ghost<Seq<Value>>,
    ) -> (result: Result<usize, UnaryError>)
        requires
            old(self).is_right(entry@, days@),
        ensures
            result matches Ok(slot) ==> {
                &&& final(self).is_right(entry@, days@)
                &&& final(self).sales@ == old(self).sales@
                &&& slot < final(self).stores.len()
                &&& slot_value(slot as int) == value_or_null(store)
            },
    {
        let slot = find_slot(store)?;
        while self.stores.len() <= slot
            invariant
                slot < MAX_SLOT_COUNT,
                self.is_right(entry@, days@),
                self.sales@ == old(self).sales@,
            decreases slot + 1 - self.stores.len(),
        {
            let ghost before = *self;
            let nothing = StoreSum { total: 0, marks: 0 };
            self.stores.push(LaneSums { lanes: [nothing, nothing, nothing, nothing] });
            proof {
                assert forall|lane: int| 0 <= lane < LANE_COUNT implies are_summed(
                    #[trigger] self.lane(lane),
                    self.sales@[lane],
                    entry@,
                    days@,
                ) by {
                    assert(are_summed(before.lane(lane), before.sales@[lane], entry@, days@));
                    assert(self.lane(lane) =~= before.lane(lane).push(nothing));
                    one_more_store_has_no_sales(
                        before.lane(lane),
                        self.lane(lane),
                        self.sales@[lane],
                        entry@,
                        days@,
                    );
                }
            }
        }
        Ok(slot)
    }

    /// Adds a sale on the date to the sums of the store at `slot`. `row` is what comes of the
    /// sale.
    #[inline(always)]
    fn add_row(
        &mut self,
        lane: usize,
        slot: usize,
        amount: i64,
        marks: u8,
        price: Ghost<Option<i64>>,
        row: Ghost<Row>,
        entry: Ghost<DateEntry>,
        days: Ghost<Seq<Value>>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_right(entry@, days@),
            lane < LANE_COUNT,
            slot < old(self).stores.len(),
            are_day_names(days@),
            is_on_date(row@, entry@),
            marks_days(entry@.day_marks, row@[1], days@),
            row@[2] == slot_value(slot as int),
            row@[3] == price_value(price@),
            amount == added_amount(price@),
            marks == added_marks(entry@.day_marks, price@ is Some),
        ensures
            result is Ok ==> {
                &&& final(self).is_right(entry@, days@)
                &&& final(self).stores.len() == old(self).stores.len()
                &&& final(self).all_sales() == old(self).all_sales().insert(row@)
            },
    {
        let ghost before = *self;
        if !self.stores[slot].add(lane, amount, marks) {
            return Err(create_error("a sum of prices does not fit into 64 bits"));
        }
        self.sales = Ghost(
            before.sales@.update(lane as int, before.sales@[lane as int].insert(row@)),
        );
        proof {
            assert forall|other: int| 0 <= other < LANE_COUNT implies are_summed(
                #[trigger] self.lane(other),
                self.sales@[other],
                entry@,
                days@,
            ) by {
                let sums = before.lane(other);
                assert(are_summed(sums, before.sales@[other], entry@, days@));
                if other == lane {
                    let more = self.lane(other);
                    assert(more =~= sums.update(slot as int, more[slot as int]));
                    one_more_sale_is_summed(
                        sums,
                        more,
                        before.sales@[other],
                        entry@,
                        days@,
                        slot as int,
                        row@,
                        price@,
                    );
                } else {
                    assert(self.lane(other) =~= sums);
                }
            }
            assert(self.all_sales() =~= before.all_sales().insert(row@));
        }
        Ok(())
    }

    /// Moves the sales of a lane to the sums of all dates.
    fn move_lane(
        &mut self,
        lane: usize,
        partial: &mut PartialSums,
        entry: DateEntry,
        days: Ghost<Seq<Value>>,
    ) -> (result: Result<(), UnaryError>)
        requires
            lane < LANE_COUNT,
            old(self).stores.len() <= MAX_SLOT_COUNT,
            old(self).sales@.len() == LANE_COUNT,
            are_summed(old(self).lane(lane as int), old(self).sales@[lane as int], entry, days@),
            entry.week_slot < MAX_SLOT_COUNT,
            is_only_day(entry.day_marks, entry.only_day),
            old(partial).is_right(days@),
        ensures
            result is Ok ==> {
                &&& final(self).stores.len() == old(self).stores.len()
                &&& final(self).sales@ == old(self).sales@.update(lane as int, Multiset::empty())
                &&& are_clear(final(self).lane(lane as int), final(self).sales@[lane as int])
                &&& forall|other: int|
                    0 <= other < LANE_COUNT && other != lane ==> #[trigger] final(self).lane(other)
                        == old(self).lane(other)
                &&& final(partial).is_right(days@)
                &&& final(partial).rows@ == old(partial).rows@.add(old(self).sales@[lane as int])
            },
    {
        let ghost before = *self;
        let ghost sums = before.lane(lane as int);
        let ghost rows = partial.rows@;
        let ghost sales = self.sales@[lane as int];
        let store_count = self.stores.len();
        proof {
            assert(sales_before_store(sales, 0) =~= Multiset::<Row>::empty()) by {
                assert forall|row: Row| #[trigger] sales.count(row) > 0 implies slot_of(row[2])
                    >= 0 by {
                    assert(is_slot_value(row[2]));
                }
            }
            assert(rows.add(Multiset::empty()) =~= rows);
        }
        for store in 0..store_count
            invariant
                lane < LANE_COUNT,
                sums == before.lane(lane as int),
                are_summed(sums, sales, entry, days@),
                store_count == before.stores.len() <= MAX_SLOT_COUNT,
                self.stores.len() == store_count,
                self.sales@ == before.sales@,
                entry.week_slot < MAX_SLOT_COUNT,
                is_only_day(entry.day_marks, entry.only_day),
                partial.is_right(days@),
                partial.rows@ == rows.add(sales_before_store(sales, store as int)),
                forall|other: int|
                    0 <= other < store ==> #[trigger] self.stores@[other].lanes@
                        == before.stores@[other].lanes@.update(
                        lane as int,
                        StoreSum { total: 0, marks: 0 },
                    ),
                forall|other: int|
                    store <= other < store_count ==> #[trigger] self.stores@[other]
                        == before.stores@[other],
        {
            let mut lanes = self.stores[store];
            let sum = lanes.lanes[lane];
            let ghost group = sales_of_store(sales, store as int);
            let ghost summed = partial.rows@;
            assert(sum == sums[store as int]);
            if sum.marks != 0 {
                partial.add_run(
                    entry.week_slot as usize,
                    store,
                    sum.marks,
                    entry.day_marks,
                    entry.only_day,
                    sum.total,
                    Ghost(group),
                    days,
                )?;
            } else {
                proof {
                    nothing_is_marked();
                    assert(group.len() == 0);
                    assert(group =~= Multiset::<Row>::empty());
                    assert(summed.add(group) =~= summed);
                }
            }
            lanes.lanes[lane] = StoreSum { total: 0, marks: 0 };
            self.stores[store] = lanes;
            proof {
                assert(sales_before_store(sales, store + 1) =~= sales_before_store(
                    sales,
                    store as int,
                ).add(group)) by {
                    assert forall|row: Row| #[trigger] sales.count(row) > 0 implies (slot_of(row[2])
                        == store) == (row[2] == slot_value(store as int)) by {
                        assert(is_slot_value(row[2]));
                    }
                }
                assert(partial.rows@ =~= rows.add(sales_before_store(sales, store + 1)));
            }
        }
        assert(sales_before_store(sales, store_count as int) =~= sales);
        self.sales = Ghost(before.sales@.update(lane as int, Multiset::empty()));
        proof {
            assert forall|other: int| 0 <= other < LANE_COUNT && other != lane implies
                #[trigger] self.lane(other) == before.lane(other) by {
                assert(self.lane(other) =~= before.lane(other));
            }
        }
        Ok(())
    }

    /// Moves the sales to the sums of all dates.
    fn move_to(
        &mut self,
        partial: &mut PartialSums,
        entry: DateEntry,
        days: Ghost<Seq<Value>>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_right(entry, days@),
            entry.week_slot < MAX_SLOT_COUNT,
            is_only_day(entry.day_marks, entry.only_day),
            old(partial).is_right(days@),
        ensures
            result is Ok ==> {
                &&& final(self).is_clear()
                &&& final(partial).is_right(days@)
                &&& final(partial).rows@ == old(partial).rows@.add(old(self).all_sales())
            },
    {
        let ghost rows = partial.rows@;
        let ghost sales = self.sales@;
        proof {
            assert(are_summed(self.lane(0), self.sales@[0], entry, days@));
            assert(are_summed(self.lane(1), self.sales@[1], entry, days@));
            assert(are_summed(self.lane(2), self.sales@[2], entry, days@));
            assert(are_summed(self.lane(3), self.sales@[3], entry, days@));
        }
        self.move_lane(0, partial, entry, days)?;
        self.move_lane(1, partial, entry, days)?;
        self.move_lane(2, partial, entry, days)?;
        self.move_lane(3, partial, entry, days)?;
        assert(partial.rows@ =~= rows.add(
            sales[0].add(sales[1]).add(sales[2]).add(sales[3]),
        ));
        Ok(())
    }
}

/// The number if it is marked, and else 0. Which rows have a value is not predictable, so nothing
/// branches on it.
#[inline(always)]
fn keep_if_marked(value: i64, mark: u8) -> (kept: i64)
    requires
        mark <= 1,
    ensures
        kept == if mark == 1 {
            value
        } else {
            0
        },
{
    let factor = mark as i64;
    assert(value * 1 == value && value * 0 == 0);
    value * factor
}

/// The sales of the date that a worker is at.
pub struct DaySales {
    pub date: Option<i32>,
    /// What the lookup has for the date. Without it, the sales are left out.
    pub entry: Option<DateEntry>,
    pub sums: StoreSums,
}

impl DaySales {
    pub open spec fn sales(&self) -> Rows {
        self.sums.all_sales()
    }

    pub open spec fn is_right(&self, lookup: DateLookup, days: Seq<Value>) -> bool {
        &&& self.entry == match self.date {
            Some(date) => lookup.entry_of(date as int),
            None => None,
        }
        &&& match self.entry {
            Some(entry) => self.sums.is_right(entry, days),
            None => self.sums.is_clear(),
        }
    }

    pub fn create() -> (day: Self)
        ensures
            day.sales() == Multiset::<Row>::empty(),
            forall|lookup: DateLookup, days: Seq<Value>| #[trigger] day.is_right(lookup, days),
    {
        let day = DaySales { date: None, entry: None, sums: StoreSums::create() };
        proof {
            day.sums.clear_sums_have_no_sales();
        }
        day
    }

    /// Moves the sales to the sums of all dates.
    pub fn move_to(
        &mut self,
        partial: &mut PartialSums,
        lookup: &DateLookup,
        dates: Ghost<Rows>,
        days: Ghost<Seq<Value>>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_right(*lookup, days@),
            lookup.is_right(dates@, days@),
            old(partial).is_right(days@),
        ensures
            result is Ok ==> {
                &&& final(self).sums.is_clear()
                &&& final(partial).is_right(days@)
                &&& final(partial).rows@ == old(partial).rows@.add(old(self).sales())
            },
    {
        match self.entry {
            Some(entry) => {
                assert(lookup.knows(self.date->Some_0 as int, dates@, days@));
                self.sums.move_to(partial, entry, days)
            },
            None => {
                proof {
                    self.sums.clear_sums_have_no_sales();
                    assert(partial.rows@.add(self.sales()) =~= partial.rows@);
                }
                Ok(())
            },
        }
    }

    /// Goes on with the sales of another date.
    #[inline(never)]
    fn go_to_date(
        &mut self,
        date: Option<i32>,
        partial: &mut PartialSums,
        lookup: &DateLookup,
        dates: Ghost<Rows>,
        days: Ghost<Seq<Value>>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_right(*lookup, days@),
            lookup.is_right(dates@, days@),
            old(partial).is_right(days@),
        ensures
            result is Ok ==> {
                &&& final(self).is_right(*lookup, days@)
                &&& final(self).date == date
                &&& final(partial).is_right(days@)
                &&& final(partial).rows@.add(final(self).sales()) == old(partial).rows@.add(
                    old(self).sales(),
                )
            },
    {
        self.move_to(partial, lookup, dates, days)?;
        self.date = date;
        self.entry = match date {
            Some(date) => lookup.find(date),
            None => None,
        };
        proof {
            if let Some(entry) = self.entry {
                assert forall|lane: int| 0 <= lane < LANE_COUNT implies are_summed(
                    #[trigger] self.sums.lane(lane),
                    self.sums.sales@[lane],
                    entry,
                    days@,
                ) by {
                    assert(are_clear(self.sums.lane(lane), self.sums.sales@[lane]));
                    clear_sums_are_right(
                        self.sums.lane(lane),
                        self.sums.sales@[lane],
                        entry,
                        days@,
                    );
                }
            }
            self.sums.clear_sums_have_no_sales();
            assert(partial.rows@.add(self.sales()) =~= partial.rows@);
        }
        Ok(())
    }

    /// Takes the next sale, which can be on another date.
    #[inline(never)]
    pub fn add_sale(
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
            old(self).is_right(*lookup, days@),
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
                &&& final(self).is_right(*lookup, days@)
                &&& final(partial).is_right(days@)
                &&& final(partial).rows@.add(final(self).sales()) == old(partial).rows@.add(
                    old(self).sales(),
                ).add(sales_on_days(dates@, Multiset::singleton(sale@)))
            },
    {
        let ghost summed = partial.rows@.add(self.sales());
        let is_same_date = match (date, self.date) {
            (Some(date), Some(other)) => date == other,
            (None, None) => true,
            _ => false,
        };
        if !is_same_date {
            self.go_to_date(date, partial, lookup, dates, days)?;
        }
        let ghost added = sales_on_days(dates@, Multiset::singleton(sale@));
        match (date, self.entry) {
            (Some(key), Some(entry)) => {
                let ghost row = sale_on_day(lookup.row_of(key as int), sale@);
                proof {
                    a_known_sale_has_a_row(*lookup, key, entry, sale@, dates@, days@);
                }
                let slot = self.sums.make_place(store, Ghost(entry), days)?;
                let (amount, marks) = match price {
                    Some(price) => (price, entry.day_marks | SALE_MARK),
                    None => (0i64, SALE_MARK),
                };
                self.sums.add_row(
                    0,
                    slot,
                    amount,
                    marks,
                    Ghost(price),
                    Ghost(row),
                    Ghost(entry),
                    days,
                )?;
                assert(partial.rows@.add(self.sales()) =~= summed.add(added));
            },
            _ => {
                proof {
                    assert forall|date_row: Row| #[trigger]
                        dates@.count(date_row) > 0 implies date_row[0] == Value::Null || date_row[0]
                        != sale@[0] by {
                        if let Some(key) = date {
                            assert(lookup.knows(key as int, dates@, days@));
                        }
                    }
                    sale_without_date_is_left_out(dates@, sale@);
                    assert(partial.rows@.add(self.sales()) =~= summed.add(added));
                }
            },
        }
        Ok(())
    }

    /// Whether each of the eight stores has a place, taken as if none was NULL.
    #[inline(always)]
    pub fn have_places(&self, stores: &[i32]) -> (have_places: bool)
        requires
            stores.len() == 8,
        ensures
            have_places ==> forall|i: int|
                0 <= i < 8 ==> 0 <= #[trigger] stores[i] && stores[i] + 1 < self.sums.stores.len(),
    {
        let count = self.sums.stores.len();
        if count == 0 || count > i32::MAX as usize {
            return false;
        }
        let last = count as i32 - 1;
        let mut have_places = true;
        for i in 0..8usize
            invariant
                stores.len() == 8,
                last + 1 == self.sums.stores.len(),
                have_places ==> forall|j: int|
                    0 <= j < i ==> 0 <= #[trigger] stores[j] && stores[j] < last,
        {
            let store = stores[i];
            have_places = have_places & (store >= 0) & (store < last);
        }
        have_places
    }

    /// Takes a sale on the date, whose store has a place. The marks say whether it has a store and
    /// a price.
    #[inline(always)]
    pub fn add_sale_on_date(
        &mut self,
        lane: usize,
        store: i32,
        store_mark: u8,
        price: i64,
        price_mark: u8,
        lookup: &DateLookup,
        date: i32,
        entry: DateEntry,
        sale: Ghost<Row>,
        dates: Ghost<Rows>,
        days: Ghost<Seq<Value>>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_right(*lookup, days@),
            old(self).date == Some(date),
            old(self).entry == Some(entry),
            lookup.is_right(dates@, days@),
            are_day_names(days@),
            are_date_rows(dates@),
            lane < LANE_COUNT,
            store_mark <= 1,
            price_mark <= 1,
            0 <= store,
            store + 1 < old(self).sums.stores.len(),
            is_sale_row(sale@),
            sale@[0] == Value::Integer(date as int),
            sale@[1] == if store_mark == 1 {
                Value::Integer(store as int)
            } else {
                Value::Null
            },
            sale@[2] == price_value(
                if price_mark == 1 {
                    Some(price)
                } else {
                    None
                },
            ),
        ensures
            result is Ok ==> {
                &&& final(self).is_right(*lookup, days@)
                &&& final(self).date == old(self).date
                &&& final(self).entry == old(self).entry
                &&& final(self).sums.stores.len() == old(self).sums.stores.len()
                &&& final(self).sales() == old(self).sales().add(
                    sales_on_days(dates@, Multiset::singleton(sale@)),
                )
            },
    {
        let slot = keep_if_marked(store as i64 + 1, store_mark) as usize;
        let amount = keep_if_marked(price, price_mark);
        let marks = keep_if_marked(entry.day_marks as i64, price_mark) as u8 | SALE_MARK;
        let ghost price = if price_mark == 1 {
            Some(price)
        } else {
            None
        };
        let ghost row = sale_on_day(lookup.row_of(date as int), sale@);
        proof {
            assert(0u8 | 0x80u8 == 0x80u8) by (bit_vector);
            a_known_sale_has_a_row(*lookup, date, entry, sale@, dates@, days@);
        }
        self.sums.add_row(
            lane,
            slot,
            amount,
            marks,
            Ghost(price),
            Ghost(row),
            Ghost(entry),
            days,
        )?;
        assert(self.sales() =~= old(self).sales().add(
            sales_on_days(dates@, Multiset::singleton(sale@)),
        ));
        Ok(())
    }
}

impl StoreSums {
    proof fn clear_sums_have_no_sales(&self)
        requires
            self.is_clear(),
        ensures
            self.all_sales() == Multiset::<Row>::empty(),
    {
        assert(are_clear(self.lane(0), self.sales@[0]));
        assert(are_clear(self.lane(1), self.sales@[1]));
        assert(are_clear(self.lane(2), self.sales@[2]));
        assert(are_clear(self.lane(3), self.sales@[3]));
        assert(self.all_sales() =~= Multiset::<Row>::empty());
    }
}

/// One row comes of a sale on a date that the lookup has.
proof fn a_known_sale_has_a_row(
    lookup: DateLookup,
    date: i32,
    entry: DateEntry,
    sale: Row,
    dates: Rows,
    days: Seq<Value>,
)
    requires
        lookup.is_right(dates, days),
        lookup.entry_of(date as int) == Some(entry),
        are_date_rows(dates),
        is_sale_row(sale),
        sale[0] == Value::Integer(date as int),
    ensures
        ({
            let row = sale_on_day(lookup.row_of(date as int), sale);
            &&& sales_on_days(dates, Multiset::singleton(sale)) == Multiset::singleton(row)
            &&& is_on_date(row, entry)
            &&& marks_days(entry.day_marks, row[1], days)
            &&& row[2] == sale[1]
            &&& row[3] == sale[2]
        }),
{
    let date_row = lookup.row_of(date as int);
    assert(lookup.knows(date as int, dates, days));
    assert(dates.count(date_row) > 0);
    sale_is_on_its_date(dates, date_row, sale);
    sale_on_day_has_its_values(date_row, sale);
}

} // verus!
