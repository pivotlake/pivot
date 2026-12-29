//! The sums of the groups that one worker has seen, in arrays by week and store.

use super::sale_rows::{
    DAY_COUNT, are_day_names, by_week_and_store, is_sale_on_day, key_is_week_and_store,
    marks_days, price_on_day, price_on_day_is_the_price,
};
use super::slots::{
    MAX_SLOT_COUNT, SALE_MARK, both_are_marked, is_only_day, is_slot_value, key_of,
    nothing_is_marked, only_one_is_marked, sale_is_marked_last, slot_value,
    slots_have_their_own_keys,
};
use sql_semantics::facts::aggregated_values::{sum_adds_a_row, sums_add_up};
use sql_semantics::pipeline::column::is_marked;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::aggregate::{evaluate_group_key, has_values, select_group, sum};
use sql_semantics::sql::expression::evaluate;
use sql_semantics::sql::value::{Row, Rows, Value};
use dispatch::UnaryError;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The price of a sale as the plan has it.
pub open spec fn price_value(price: Option<i64>) -> Value {
    match price {
        Some(price) => Value::Decimal { digits: price as int, scale: 2 },
        None => Value::Null,
    }
}

/// The marks of a group after a sale on the days that `day_marks` has.
pub open spec fn marks_with_sale(marks: u8, day_marks: u8, has_price: bool) -> u8 {
    if has_price {
        marks | day_marks | SALE_MARK
    } else {
        marks | SALE_MARK
    }
}

/// What a sale adds to the sum of `day`.
pub open spec fn counted_price(day_marks: u8, day: int, price: Option<i64>) -> int {
    match price {
        Some(price) => if is_marked(day_marks, day) {
            price as int
        } else {
            0
        },
        None => 0,
    }
}

/// What sales with a total of `total` add to the sum of `day`, if they are on the days that
/// `day_marks` has.
pub open spec fn total_on_day(day_marks: u8, day: int, total: int) -> int {
    if is_marked(day_marks, day) {
        total
    } else {
        0
    }
}

/// Whether `total` is the sum of the prices of a group on a day, and `marks` says whether
/// there is such a price.
pub open spec fn is_day_summed(marks: u8, total: int, day: int, group: Rows, days: Seq<Value>) -> bool {
    &&& is_marked(marks, day) == has_values(price_on_day(days[day]), group)
    &&& total == sum(price_on_day(days[day]), group)
}

/// One more sale counts for the days that it is on.
pub proof fn day_is_summed_with_sale(
    marks: u8,
    total: int,
    day: int,
    group: Rows,
    days: Seq<Value>,
    row: Row,
    day_marks: u8,
    price: Option<i64>,
)
    requires
        0 <= day < DAY_COUNT,
        are_day_names(days),
        is_day_summed(marks, total, day, group, days),
        is_sale_on_day(row),
        marks_days(day_marks, row[1], days),
        row[3] == price_value(price),
    ensures
        is_day_summed(
            marks_with_sale(marks, day_marks, price is Some),
            total + counted_price(day_marks, day, price),
            day,
            group.insert(row),
            days,
        ),
{
    let argument = price_on_day(days[day]);
    let more = group.insert(row);
    price_on_day_is_the_price(days[day], row);
    sum_adds_a_row(argument, group, row);
    both_are_marked(marks, day_marks);
    both_are_marked(marks | day_marks, SALE_MARK);
    both_are_marked(marks, SALE_MARK);
    sale_is_marked_last();
    let value = evaluate(argument, row);
    assert(has_values(argument, more) == (has_values(argument, group) || value != Value::Null)) by {
        if has_values(argument, group) {
            let other = choose|other: Row| #[trigger]
                group.count(other) > 0 && evaluate(argument, other) != Value::Null;
            assert(more.count(other) > 0);
        }
        if value != Value::Null {
            assert(more.count(row) > 0);
        }
        if has_values(argument, more) {
            let other = choose|other: Row| #[trigger]
                more.count(other) > 0 && evaluate(argument, other) != Value::Null;
            if other != row {
                assert(group.count(other) > 0);
            }
        }
    }
}

/// The sums of two groups of rows add up.
pub proof fn day_is_summed_for_both(
    marks: (u8, u8),
    totals: (int, int),
    day: int,
    groups: (Rows, Rows),
    days: Seq<Value>,
)
    requires
        0 <= day < DAY_COUNT,
        is_day_summed(marks.0, totals.0, day, groups.0, days),
        is_day_summed(marks.1, totals.1, day, groups.1, days),
    ensures
        is_day_summed(marks.0 | marks.1, totals.0 + totals.1, day, groups.0.add(groups.1), days),
{
    let argument = price_on_day(days[day]);
    let both = groups.0.add(groups.1);
    sums_add_up(argument, groups.0, groups.1);
    both_are_marked(marks.0, marks.1);
    assert(has_values(argument, both) == (has_values(argument, groups.0) || has_values(
        argument,
        groups.1,
    ))) by {
        if has_values(argument, groups.0) {
            let row = choose|row: Row| #[trigger]
                groups.0.count(row) > 0 && evaluate(argument, row) != Value::Null;
            assert(both.count(row) > 0);
        }
        if has_values(argument, groups.1) {
            let row = choose|row: Row| #[trigger]
                groups.1.count(row) > 0 && evaluate(argument, row) != Value::Null;
            assert(both.count(row) > 0);
        }
        if has_values(argument, both) {
            let row = choose|row: Row| #[trigger]
                both.count(row) > 0 && evaluate(argument, row) != Value::Null;
            assert(groups.0.count(row) > 0 || groups.1.count(row) > 0);
        }
    }
}

/// Whether `marks` and `total` are those of `sales`, which are all on the days that `day_marks`
/// has.
pub open spec fn is_run_summed(
    marks: u8,
    day_marks: u8,
    total: int,
    sales: Rows,
    days: Seq<Value>,
) -> bool {
    &&& is_marked(marks, 7) == (sales.len() > 0)
    &&& forall|day: int|
        0 <= day < 7 ==> #[trigger] is_day_summed(
            marks,
            total_on_day(day_marks, day, total),
            day,
            sales,
            days,
        )
}

/// No sales have no marks and no total.
pub proof fn no_run_is_summed(day_marks: u8, days: Seq<Value>)
    ensures
        is_run_summed(0, day_marks, 0, Multiset::empty(), days),
{
    nothing_is_marked();
}

/// One more sale on the same days counts for the run.
pub proof fn run_is_summed_with_sale(
    marks: u8,
    day_marks: u8,
    total: int,
    sales: Rows,
    days: Seq<Value>,
    row: Row,
    price: Option<i64>,
)
    requires
        are_day_names(days),
        is_run_summed(marks, day_marks, total, sales, days),
        is_sale_on_day(row),
        marks_days(day_marks, row[1], days),
        row[3] == price_value(price),
    ensures
        is_run_summed(
            marks_with_sale(marks, day_marks, price is Some),
            day_marks,
            match price {
                Some(price) => total + price,
                None => total,
            },
            sales.insert(row),
            days,
        ),
{
    let new_marks = marks_with_sale(marks, day_marks, price is Some);
    let new_total = match price {
        Some(price) => total + price,
        None => total,
    };
    both_are_marked(marks, day_marks);
    both_are_marked(marks | day_marks, SALE_MARK);
    both_are_marked(marks, SALE_MARK);
    sale_is_marked_last();
    assert forall|day: int| 0 <= day < 7 implies #[trigger] is_day_summed(
        new_marks,
        total_on_day(day_marks, day, new_total),
        day,
        sales.insert(row),
        days,
    ) by {
        assert(is_day_summed(marks, total_on_day(day_marks, day, total), day, sales, days));
        day_is_summed_with_sale(
            marks,
            total_on_day(day_marks, day, total),
            day,
            sales,
            days,
            row,
            day_marks,
            price,
        );
    }
}

/// The sums of the stores of one week.
pub struct WeekSums {
    /// For every store slot, the sum of each day.
    pub sums: Vec<i64>,
    /// For every store slot, a mark for each day that has a price, and the mark of a sale if the
    /// store has one in the week.
    pub marks: Vec<u8>,
}

impl WeekSums {
    pub open spec fn has_shape(&self) -> bool {
        &&& self.marks.len() <= MAX_SLOT_COUNT
        &&& self.sums.len() == 7 * self.marks.len()
    }

    /// The marks of a store, which has none if it has no place yet.
    pub open spec fn marks_of(&self, store: int) -> u8 {
        if 0 <= store < self.marks.len() {
            self.marks[store]
        } else {
            0
        }
    }

    /// The sum of a store on a day, which is zero if it has no place yet.
    pub open spec fn sum_of(&self, store: int, day: int) -> int {
        if 0 <= store < self.marks.len() {
            self.sums[store * 7 + day] as int
        } else {
            0
        }
    }

    pub fn create() -> (week: Self)
        ensures
            week.has_shape(),
            week.marks.len() == 0,
    {
        WeekSums { sums: Vec::new(), marks: Vec::new() }
    }

    /// Makes places for the first `store_count` stores.
    fn grow(&mut self, store_count: usize)
        requires
            old(self).has_shape(),
            store_count <= MAX_SLOT_COUNT,
        ensures
            final(self).has_shape(),
            final(self).marks.len() >= store_count,
            final(self).marks.len() >= old(self).marks.len(),
            forall|store: int| #[trigger] final(self).marks_of(store) == old(self).marks_of(store),
            forall|store: int, day: int|
                0 <= day < 7 ==> #[trigger] final(self).sum_of(store, day) == old(self).sum_of(
                    store,
                    day,
                ),
    {
        let ghost before = *self;
        while self.marks.len() < store_count
            invariant
                store_count <= MAX_SLOT_COUNT,
                before.has_shape(),
                self.has_shape(),
                self.marks.len() >= before.marks.len(),
                forall|i: int| 0 <= i < before.marks.len() ==> self.marks[i] == before.marks[i],
                forall|i: int| before.marks.len() <= i < self.marks.len() ==> self.marks[i] == 0,
                forall|i: int| 0 <= i < before.sums.len() ==> self.sums[i] == before.sums[i],
                forall|i: int| before.sums.len() <= i < self.sums.len() ==> self.sums[i] == 0,
            decreases store_count - self.marks.len(),
        {
            self.marks.push(0);
            let ghost store = self.marks.len() - 1;
            for day in 0..DAY_COUNT
                invariant
                    store == self.marks.len() - 1,
                    self.marks.len() <= store_count,
                    self.sums.len() == 7 * store + day,
                    forall|i: int| 0 <= i < before.sums.len() ==> self.sums[i] == before.sums[i],
                    forall|i: int| before.sums.len() <= i < self.sums.len() ==> self.sums[i] == 0,
                    before.sums.len() <= 7 * store,
            {
                self.sums.push(0);
            }
        }
        assert forall|store: int, day: int| 0 <= day < 7 implies #[trigger] self.sum_of(store, day)
            == before.sum_of(store, day) by {
            if 0 <= store < before.marks.len() {
                assert(store * 7 + day < before.sums.len());
            } else if 0 <= store < self.marks.len() {
                assert(before.sums.len() <= store * 7 + day < self.sums.len());
            }
        }
    }

    /// Adds `total` to the sums of a store on each day that `day_marks` has, and `marks` to its
    /// marks.
    #[inline(always)]
    fn add_sums(&mut self, store: usize, marks: u8, day_marks: u8, only_day: u8, total: i64) -> (result:
        Result<(), UnaryError>)
        requires
            old(self).has_shape(),
            store < MAX_SLOT_COUNT,
            is_only_day(day_marks, only_day),
        ensures
            result is Ok ==> {
                &&& final(self).has_shape()
                &&& forall|other: int| #[trigger]
                    final(self).marks_of(other) == if other == store {
                        old(self).marks_of(other) | marks
                    } else {
                        old(self).marks_of(other)
                    }
                &&& forall|other: int, day: int|
                    0 <= day < 7 ==> #[trigger] final(self).sum_of(other, day) == old(self).sum_of(
                        other,
                        day,
                    ) + if other == store {
                        total_on_day(day_marks, day, total as int)
                    } else {
                        0
                    }
            },
    {
        let ghost before = *self;
        if store >= self.marks.len() {
            self.grow(store + 1);
        }
        let ghost grown = *self;
        self.marks[store] = self.marks[store] | marks;
        let start = store * 7;
        if only_day < 7 {
            let place = start + only_day as usize;
            let Some(sum) = self.sums[place].checked_add(total) else {
                return Err(create_error("a sum of prices does not fit into 64 bits"));
            };
            self.sums[place] = sum;
            proof {
                only_one_is_marked(only_day);
            }
        } else {
            for day in 0..DAY_COUNT
                invariant
                    start == store * 7,
                    grown.has_shape(),
                    store < grown.marks.len(),
                    self.marks@ == grown.marks@.update(
                        store as int,
                        grown.marks[store as int] | marks,
                    ),
                    self.sums.len() == grown.sums.len(),
                    forall|i: int|
                        0 <= i < self.sums.len() ==> #[trigger] self.sums[i] == grown.sums[i]
                            + if start <= i < start + day {
                            total_on_day(day_marks, i - start, total as int)
                        } else {
                            0
                        },
            {
                if (day_marks >> (day as u8)) & 1 == 1 {
                    let Some(sum) = self.sums[start + day].checked_add(total) else {
                        return Err(create_error("a sum of prices does not fit into 64 bits"));
                    };
                    self.sums[start + day] = sum;
                }
            }
        }
        assert forall|i: int| 0 <= i < self.sums.len() implies #[trigger] self.sums[i]
            == grown.sums[i] + if start <= i < start + 7 {
            total_on_day(day_marks, i - start, total as int)
        } else {
            0
        } by {}
        proof {
            assert forall|other: int| #[trigger]
                self.marks_of(other) == if other == store {
                    before.marks_of(other) | marks
                } else {
                    before.marks_of(other)
                } by {
                assert(grown.marks_of(other) == before.marks_of(other));
            }
            assert forall|other: int, day: int| 0 <= day < 7 implies #[trigger] self.sum_of(
                other,
                day,
            ) == before.sum_of(other, day) + if other == store {
                total_on_day(day_marks, day, total as int)
            } else {
                0
            } by {
                assert(grown.sum_of(other, day) == before.sum_of(other, day));
                if 0 <= other < self.marks.len() {
                    let i = other * 7 + day;
                    assert(0 <= i < self.sums.len());
                    assert(self.sums[i] == grown.sums[i] + if start <= i < start + 7 {
                        total_on_day(day_marks, i - start, total as int)
                    } else {
                        0
                    });
                }
            }
        }
        Ok(())
    }

    /// Adds the sums of another worker for the same week.
    fn merge(&mut self, other: &Self) -> (result: Result<(), UnaryError>)
        requires
            old(self).has_shape(),
            other.has_shape(),
        ensures
            result is Ok ==> {
                &&& final(self).has_shape()
                &&& forall|store: int| #[trigger]
                    final(self).marks_of(store) == old(self).marks_of(store) | other.marks_of(store)
                &&& forall|store: int, day: int|
                    0 <= day < 7 ==> #[trigger] final(self).sum_of(store, day) == old(self).sum_of(
                        store,
                        day,
                    ) + other.sum_of(store, day)
            },
    {
        let ghost before = *self;
        self.grow(other.marks.len());
        let ghost grown = *self;
        for store in 0..other.marks.len()
            invariant
                other.marks.len() <= grown.marks.len(),
                self.marks.len() == grown.marks.len(),
                self.sums == grown.sums,
                forall|i: int|
                    0 <= i < self.marks.len() ==> #[trigger] self.marks[i] == if i < store {
                        grown.marks[i] | other.marks[i]
                    } else {
                        grown.marks[i]
                    },
        {
            self.marks[store] = self.marks[store] | other.marks[store];
        }
        let ghost marked = *self;
        for i in 0..other.sums.len()
            invariant
                grown.has_shape(),
                other.has_shape(),
                other.marks.len() <= grown.marks.len(),
                self.marks == marked.marks,
                self.sums.len() == grown.sums.len(),
                forall|j: int|
                    0 <= j < self.sums.len() ==> #[trigger] self.sums[j] == if j < i {
                        grown.sums[j] + other.sums[j]
                    } else {
                        grown.sums[j] as int
                    },
        {
            let Some(sum) = self.sums[i].checked_add(other.sums[i]) else {
                return Err(create_error("a sum of prices does not fit into 64 bits"));
            };
            self.sums[i] = sum;
        }
        proof {
            assert forall|store: int| #[trigger]
                self.marks_of(store) == before.marks_of(store) | other.marks_of(store) by {
                assert(grown.marks_of(store) == before.marks_of(store));
                both_are_marked(before.marks_of(store), 0);
            }
            assert forall|store: int, day: int| 0 <= day < 7 implies #[trigger] self.sum_of(
                store,
                day,
            ) == before.sum_of(store, day) + other.sum_of(store, day) by {
                assert(grown.sum_of(store, day) == before.sum_of(store, day));
                if 0 <= store < self.marks.len() {
                    let j = store * 7 + day;
                    assert(0 <= j < self.sums.len());
                    if store < other.marks.len() {
                        assert(j < other.sums.len());
                    } else {
                        assert(j >= other.sums.len());
                    }
                }
            }
        }
        Ok(())
    }
}

/// The marks of a group, which has none if it has no place yet.
pub open spec fn marks_at(weeks: Seq<WeekSums>, week: int, store: int) -> u8 {
    if 0 <= week < weeks.len() {
        weeks[week].marks_of(store)
    } else {
        0
    }
}

/// The sum of a group on a day, which is zero if it has no place yet.
pub open spec fn sum_at(weeks: Seq<WeekSums>, week: int, store: int, day: int) -> int {
    if 0 <= week < weeks.len() {
        weeks[week].sum_of(store, day)
    } else {
        0
    }
}

/// The rows of the group of a week and a store.
pub open spec fn group_of(rows: Rows, week: int, store: int) -> Rows {
    select_group(rows, by_week_and_store(), key_of(week, store))
}

/// Whether the marks and the sums of a group are those of its rows.
pub open spec fn is_group_summed(
    weeks: Seq<WeekSums>,
    week: int,
    store: int,
    rows: Rows,
    days: Seq<Value>,
) -> bool {
    let group = group_of(rows, week, store);
    let marks = marks_at(weeks, week, store);
    &&& is_marked(marks, 7) == (group.len() > 0)
    &&& forall|day: int|
        0 <= day < 7 ==> is_day_summed(marks, #[trigger] sum_at(weeks, week, store, day), day, group, days)
}

/// Whether a sale on a day has a week and a store with a slot.
pub open spec fn has_slots(row: Row) -> bool {
    &&& is_sale_on_day(row)
    &&& is_slot_value(row[0])
    &&& is_slot_value(row[2])
}

/// A group without rows has no marks and no sums.
proof fn nothing_is_summed(days: Seq<Value>, week: int, store: int)
    ensures
        group_of(Multiset::empty(), week, store) == Multiset::<Row>::empty(),
        forall|day: int|
            0 <= day < 7 ==> #[trigger] is_day_summed(0, 0, day, Multiset::empty(), days),
{
    nothing_is_marked();
    assert(group_of(Multiset::empty(), week, store) =~= Multiset::<Row>::empty());
}

/// The sums of the sales that one worker took in, for the first worker to merge.
pub struct PartialSums {
    /// By week slot.
    pub weeks: Vec<WeekSums>,
    /// The sales that are summed up, each with the week and the day name of its date.
    pub rows: Ghost<Rows>,
}

impl PartialSums {
    pub open spec fn is_right(&self, days: Seq<Value>) -> bool {
        &&& self.weeks.len() <= MAX_SLOT_COUNT
        &&& forall|week: int| 0 <= week < self.weeks.len() ==> (#[trigger] self.weeks[week]).has_shape()
        &&& forall|week: int, store: int|
            0 <= week && 0 <= store ==> #[trigger] is_group_summed(
                self.weeks@,
                week,
                store,
                self.rows@,
                days,
            )
        &&& forall|row: Row| #[trigger] self.rows@.count(row) > 0 ==> has_slots(row)
    }

    pub fn create(days: Ghost<Seq<Value>>) -> (created: Self)
        ensures
            created.is_right(days@),
            created.rows@ == Multiset::<Row>::empty(),
    {
        let created = PartialSums { weeks: Vec::new(), rows: Ghost(Multiset::empty()) };
        proof {
            assert forall|week: int, store: int| 0 <= week && 0 <= store implies #[trigger] is_group_summed(
                created.weeks@,
                week,
                store,
                created.rows@,
                days@,
            ) by {
                nothing_is_summed(days@, week, store);
                nothing_is_marked();
            }
        }
        created
    }

    /// Makes places for the first `week_count` weeks.
    fn grow(&mut self, week_count: usize)
        requires
            old(self).weeks.len() <= MAX_SLOT_COUNT,
            week_count <= MAX_SLOT_COUNT,
            forall|week: int|
                0 <= week < old(self).weeks.len() ==> (#[trigger] old(self).weeks[week]).has_shape(),
        ensures
            final(self).rows == old(self).rows,
            final(self).weeks.len() <= MAX_SLOT_COUNT,
            final(self).weeks.len() >= week_count,
            forall|week: int|
                0 <= week < final(self).weeks.len() ==> (#[trigger] final(self).weeks[week]).has_shape(),
            forall|week: int, store: int| #[trigger]
                marks_at(final(self).weeks@, week, store) == marks_at(old(self).weeks@, week, store),
            forall|week: int, store: int, day: int| #[trigger]
                sum_at(final(self).weeks@, week, store, day) == sum_at(
                    old(self).weeks@,
                    week,
                    store,
                    day,
                ),
    {
        let ghost before = *self;
        while self.weeks.len() < week_count
            invariant
                week_count <= MAX_SLOT_COUNT,
                self.rows == before.rows,
                before.weeks.len() <= self.weeks.len() <= MAX_SLOT_COUNT,
                forall|week: int|
                    0 <= week < before.weeks.len() ==> self.weeks[week] == before.weeks[week],
                forall|week: int|
                    before.weeks.len() <= week < self.weeks.len() ==> (#[trigger] self.weeks[week]).marks.len() == 0,
                forall|week: int|
                    0 <= week < self.weeks.len() ==> (#[trigger] self.weeks[week]).has_shape(),
            decreases week_count - self.weeks.len(),
        {
            self.weeks.push(WeekSums::create());
        }
    }

    /// Adds sales of one store in one week, which are all on the days that `day_marks` has.
    /// `marks` and `total` are what they have together.
    #[inline(always)]
    pub fn add_run(
        &mut self,
        week: usize,
        store: usize,
        marks: u8,
        day_marks: u8,
        only_day: u8,
        total: i64,
        sales: Ghost<Rows>,
        days: Ghost<Seq<Value>>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_right(days@),
            is_only_day(day_marks, only_day),
            week < MAX_SLOT_COUNT,
            store < MAX_SLOT_COUNT,
            is_run_summed(marks, day_marks, total as int, sales@, days@),
            forall|row: Row| #[trigger]
                sales@.count(row) > 0 ==> {
                    &&& is_sale_on_day(row)
                    &&& row[0] == slot_value(week as int)
                    &&& row[2] == slot_value(store as int)
                },
        ensures
            result is Ok ==> {
                &&& final(self).is_right(days@)
                &&& final(self).rows@ == old(self).rows@.add(sales@)
            },
    {
        let ghost before = *self;
        let ghost rows = self.rows@;
        let ghost more = rows.add(sales@);
        if week >= self.weeks.len() {
            self.grow(week + 1);
        }
        let ghost grown = *self;
        self.weeks[week].add_sums(store, marks, day_marks, only_day, total)?;
        self.rows = Ghost(more);
        proof {
            assert forall|row: Row| #[trigger] sales@.count(row) > 0 implies evaluate_group_key(
                by_week_and_store(),
                row,
            ) == key_of(week as int, store as int) by {
                key_is_week_and_store(row);
                assert(seq![row[0], row[2]] =~= key_of(week as int, store as int));
            }
            assert forall|other_week: int, other_store: int|
                0 <= other_week && 0 <= other_store implies #[trigger] is_group_summed(
                self.weeks@,
                other_week,
                other_store,
                more,
                days@,
            ) by {
                assert(is_group_summed(before.weeks@, other_week, other_store, rows, days@));
                let group = group_of(rows, other_week, other_store);
                let old_marks = marks_at(before.weeks@, other_week, other_store);
                assert(marks_at(grown.weeks@, other_week, other_store) == old_marks);
                if other_week == week && other_store == store {
                    assert(group_of(more, other_week, other_store) =~= group.add(sales@));
                    let new_marks = old_marks | marks;
                    assert(marks_at(self.weeks@, other_week, other_store) == new_marks);
                    both_are_marked(old_marks, marks);
                    assert forall|day: int| 0 <= day < 7 implies is_day_summed(
                        new_marks,
                        #[trigger] sum_at(self.weeks@, other_week, other_store, day),
                        day,
                        group.add(sales@),
                        days@,
                    ) by {
                        let old_total = sum_at(before.weeks@, other_week, other_store, day);
                        let added = total_on_day(day_marks, day, total as int);
                        assert(sum_at(grown.weeks@, other_week, other_store, day) == old_total);
                        assert(is_day_summed(old_marks, old_total, day, group, days@));
                        assert(is_day_summed(marks, added, day, sales@, days@));
                        day_is_summed_for_both(
                            (old_marks, marks),
                            (old_total, added),
                            day,
                            (group, sales@),
                            days@,
                        );
                    }
                } else {
                    if key_of(other_week, other_store) == key_of(week as int, store as int) {
                        slots_have_their_own_keys(
                            other_week,
                            other_store,
                            week as int,
                            store as int,
                        );
                    }
                    assert(group_of(more, other_week, other_store) =~= group);
                    assert(marks_at(self.weeks@, other_week, other_store) == old_marks);
                    assert forall|day: int| 0 <= day < 7 implies is_day_summed(
                        old_marks,
                        #[trigger] sum_at(self.weeks@, other_week, other_store, day),
                        day,
                        group,
                        days@,
                    ) by {
                        let old_total = sum_at(before.weeks@, other_week, other_store, day);
                        assert(sum_at(grown.weeks@, other_week, other_store, day) == old_total);
                        assert(is_day_summed(old_marks, old_total, day, group, days@));
                    }
                }
            }
            assert forall|row: Row| #[trigger] more.count(row) > 0 implies has_slots(row) by {
                if rows.count(row) == 0 {
                    assert(sales@.count(row) > 0);
                }
            }
        }
        Ok(())
    }

    /// Adds the sums of another worker.
    pub fn merge(&mut self, other: &Self, days: Ghost<Seq<Value>>) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            old(self).is_right(days@),
            other.is_right(days@),
        ensures
            result is Ok ==> {
                &&& final(self).is_right(days@)
                &&& final(self).rows@ == old(self).rows@.add(other.rows@)
            },
    {
        let ghost before = *self;
        let ghost all = self.rows@.add(other.rows@);
        self.grow(other.weeks.len());
        let ghost grown = *self;
        for week in 0..other.weeks.len()
            invariant
                other.is_right(days@),
                other.weeks.len() <= grown.weeks.len(),
                self.weeks.len() == grown.weeks.len(),
                forall|i: int| 0 <= i < self.weeks.len() ==> (#[trigger] self.weeks[i]).has_shape(),
                forall|i: int| week <= i < self.weeks.len() ==> self.weeks[i] == grown.weeks[i],
                forall|i: int, store: int|
                    0 <= i < week ==> #[trigger] marks_at(self.weeks@, i, store) == marks_at(
                        grown.weeks@,
                        i,
                        store,
                    ) | marks_at(other.weeks@, i, store),
                forall|i: int, store: int, day: int|
                    0 <= i < week && 0 <= day < 7 ==> #[trigger] sum_at(self.weeks@, i, store, day)
                        == sum_at(grown.weeks@, i, store, day) + sum_at(
                        other.weeks@,
                        i,
                        store,
                        day,
                    ),
        {
            let ghost earlier = self.weeks@;
            self.weeks[week].merge(&other.weeks[week])?;
            proof {
                assert forall|i: int, store: int| 0 <= i < week + 1 implies #[trigger] marks_at(
                    self.weeks@,
                    i,
                    store,
                ) == marks_at(grown.weeks@, i, store) | marks_at(other.weeks@, i, store) by {
                    if i < week {
                        assert(marks_at(earlier, i, store) == marks_at(self.weeks@, i, store));
                    }
                }
                assert forall|i: int, store: int, day: int|
                    0 <= i < week + 1 && 0 <= day < 7 implies #[trigger] sum_at(
                    self.weeks@,
                    i,
                    store,
                    day,
                ) == sum_at(grown.weeks@, i, store, day) + sum_at(other.weeks@, i, store, day) by {
                    if i < week {
                        assert(sum_at(earlier, i, store, day) == sum_at(self.weeks@, i, store, day));
                    }
                }
            }
        }
        self.rows = Ghost(all);
        proof {
            assert forall|week: int, store: int| 0 <= week && 0 <= store implies #[trigger] is_group_summed(
                self.weeks@,
                week,
                store,
                all,
                days@,
            ) by {
                assert(is_group_summed(before.weeks@, week, store, before.rows@, days@));
                assert(is_group_summed(other.weeks@, week, store, other.rows@, days@));
                let groups = (
                    group_of(before.rows@, week, store),
                    group_of(other.rows@, week, store),
                );
                let marks = (
                    marks_at(before.weeks@, week, store),
                    marks_at(other.weeks@, week, store),
                );
                assert(marks_at(grown.weeks@, week, store) == marks.0);
                assert(group_of(all, week, store) =~= groups.0.add(groups.1));
                both_are_marked(marks.0, marks.1);
                assert(marks_at(self.weeks@, week, store) == marks.0 | marks.1) by {
                    if week >= other.weeks.len() {
                        assert(marks.1 == 0);
                        both_are_marked(marks.0, 0);
                    }
                }
                assert forall|day: int| 0 <= day < 7 implies is_day_summed(
                    marks.0 | marks.1,
                    #[trigger] sum_at(self.weeks@, week, store, day),
                    day,
                    groups.0.add(groups.1),
                    days@,
                ) by {
                    let totals = (
                        sum_at(before.weeks@, week, store, day),
                        sum_at(other.weeks@, week, store, day),
                    );
                    assert(sum_at(grown.weeks@, week, store, day) == totals.0);
                    assert(is_day_summed(marks.0, totals.0, day, groups.0, days@));
                    assert(is_day_summed(marks.1, totals.1, day, groups.1, days@));
                    day_is_summed_for_both(marks, totals, day, groups, days@);
                }
            }
            assert forall|row: Row| #[trigger] all.count(row) > 0 implies has_slots(row) by {
                assert(before.rows@.count(row) > 0 || other.rows@.count(row) > 0);
            }
        }
        Ok(())
    }
}

} // verus!
