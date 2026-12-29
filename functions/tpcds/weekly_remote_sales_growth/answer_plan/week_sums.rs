//! The sums of the sales that one worker took in, for every week and every class of day. A sale
//! adds to one of eight slots of its week: the one of the class of its day, or the last one if
//! it has no price or its day has none of the names.

use super::date_lookup::Weeks;
use super::sales_by_day::{
    are_day_names, by_week, day_class, is_sale_row, price, price_on_day,
    price_on_day_is_the_price_or_null, week_is_the_group_key,
};
use dispatch::{UnaryError, WorkerIdOutput};
use sql_semantics::facts::aggregated_values::sums_add_up;
use sql_semantics::pipeline::channels;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::aggregate::{evaluate_group_key, has_values, select_group, sum};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The slot of a sale in its week: the class of its day, or 7 if it has no price.
pub open spec fn class_of(names: Seq<Value>, sale: Row) -> int {
    if sale[0] == Value::Null {
        7
    } else {
        day_class(names, sale[2])
    }
}

/// The sales of the week with `key` that are in the slot `class`.
pub open spec fn slot_rows(sales: Rows, key: Row, names: Seq<Value>, class: int) -> Rows {
    select_group(sales, by_week(), key).filter(|sale: Row| class_of(names, sale) == class)
}

/// The sales of the slot at an index: every group has eight, one after the other.
pub open spec fn rows_of_slot(weeks: Weeks, sales: Rows, names: Seq<Value>, slot: int) -> Rows {
    slot_rows(sales, weeks.key_of(slot / 8), names, slot % 8)
}

/// How many sales a slot has, and the sum of the digits of their prices.
#[derive(Clone, Copy)]
pub struct Slot {
    pub count: u64,
    pub total: i64,
}

pub open spec fn is_slot_of(slot: Slot, rows: Rows) -> bool {
    &&& slot.count == rows.len()
    &&& slot.total == sum(price(), rows)
}

/// Whether a sale is in one of the groups of `weeks`.
pub open spec fn has_group(weeks: Weeks, sale: Row) -> bool {
    exists|group: int|
        0 <= group < weeks.group_count() && evaluate_group_key(by_week(), sale)
            == #[trigger] weeks.key_of(group)
}

pub open spec fn are_slots_of(slots: Seq<Slot>, weeks: Weeks, sales: Rows, names: Seq<Value>) -> bool {
    &&& slots.len() == weeks.group_count() * 8
    &&& forall|i: int|
        0 <= i < slots.len() ==> is_slot_of(#[trigger] slots[i], rows_of_slot(weeks, sales, names, i))
    &&& forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> is_sale_row(sale) && has_group(weeks, sale)
}

/// The sums of the sales that one worker took in. The first worker merges them.
pub struct PartialSums {
    pub weeks: Weeks,
    /// Eight for each group.
    pub slots: Vec<Slot>,
    pub sales: Ghost<Rows>,
}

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

pub open spec fn rows_summed() -> spec_fn(PartialSums) -> Rows {
    |partial: PartialSums| partial.sales@
}

/// The same expression has the same sum, and rows without a value add nothing.
proof fn same_values_have_the_same_sum(first: Expression, second: Expression, rows: Rows)
    requires
        forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> evaluate(first, row) == evaluate(second, row),
    ensures
        sum(first, rows) == sum(second, rows),
    decreases rows.len(),
{
    if rows.len() > 0 {
        let row = rows.choose();
        let others = rows.remove(row);
        assert(rows.count(row) > 0);
        assert forall|other: Row| #[trigger] others.count(other) > 0 implies evaluate(first, other)
            == evaluate(second, other) by {
            assert(rows.count(other) > 0);
        }
        same_values_have_the_same_sum(first, second, others);
    }
}

pub proof fn rows_without_values_add_nothing(argument: Expression, rows: Rows)
    requires
        forall|row: Row| #[trigger] rows.count(row) > 0 ==> evaluate(argument, row) == Value::Null,
    ensures
        sum(argument, rows) == 0,
    decreases rows.len(),
{
    if rows.len() > 0 {
        let row = rows.choose();
        let others = rows.remove(row);
        assert(rows.count(row) > 0);
        assert forall|other: Row| #[trigger] others.count(other) > 0 implies evaluate(
            argument,
            other,
        ) == Value::Null by {
            assert(rows.count(other) > 0);
        }
        rows_without_values_add_nothing(argument, others);
    }
}

/// The sum of the prices on the day `names[k]` in a week is what the slot of that day's class
/// has, and it has a value if the slot has a sale.
pub proof fn slot_has_the_sum_of_its_day(sales: Rows, key: Row, names: Seq<Value>, k: int)
    requires
        are_day_names(names),
        0 <= k < 7,
        forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> is_sale_row(sale),
    ensures
        ({
            let group = select_group(sales, by_week(), key);
            let slot = slot_rows(sales, key, names, day_class(names, names[k]));
            &&& 0 <= day_class(names, names[k]) < 7
            &&& has_values(price_on_day(names[k]), group) == (slot.len() > 0)
            &&& sum(price_on_day(names[k]), group) == sum(price(), slot)
        }),
{
    let name = names[k];
    let class = day_class(names, name);
    let argument = price_on_day(name);
    let group = select_group(sales, by_week(), key);
    let slot = slot_rows(sales, key, names, class);
    let others = group.filter(|sale: Row| class_of(names, sale) != class);
    assert(names[class] == name);
    assert(group =~= slot.add(others));
    assert forall|sale: Row| #[trigger] slot.count(sale) > 0 implies evaluate(argument, sale)
        == evaluate(price(), sale) && evaluate(argument, sale) != Value::Null by {
        assert(sales.count(sale) > 0);
        price_on_day_is_the_price_or_null(name, sale);
        assert(class_of(names, sale) == class);
    }
    assert forall|sale: Row| #[trigger] others.count(sale) > 0 implies evaluate(argument, sale)
        == Value::Null by {
        assert(sales.count(sale) > 0);
        price_on_day_is_the_price_or_null(name, sale);
        assert(class_of(names, sale) != class);
    }
    sums_add_up(argument, slot, others);
    same_values_have_the_same_sum(argument, price(), slot);
    rows_without_values_add_nothing(argument, others);
    if slot.len() > 0 {
        let sale = slot.choose();
        assert(slot.count(sale) > 0);
        assert(group.count(sale) > 0);
    }
    if has_values(argument, group) {
        let sale = choose|sale: Row| #[trigger]
            group.count(sale) > 0 && evaluate(argument, sale) != Value::Null;
        assert(slot.count(sale) > 0 || others.count(sale) > 0);
        assert(slot.count(sale) > 0);
    }
}

impl PartialSums {
    pub open spec fn is_right(&self, names: Seq<Value>) -> bool {
        &&& self.weeks.is_right()
        &&& are_slots_of(self.slots@, self.weeks, self.sales@, names)
    }

    /// The sums of no sales.
    pub fn create(weeks: Weeks, names: Ghost<Seq<Value>>) -> (created: Self)
        requires
            weeks.is_right(),
        ensures
            created.is_right(names@),
            created.weeks == weeks,
            created.sales@ == Multiset::<Row>::empty(),
    {
        let ghost none = Multiset::<Row>::empty();
        let slot_count = (weeks.count + 1) * 8;
        let no_sales = Slot { count: 0, total: 0 };
        let mut slots: Vec<Slot> = Vec::with_capacity(slot_count);
        for i in 0..slot_count
            invariant
                no_sales.count == 0 && no_sales.total == 0,
                slots.len() == i,
                forall|j: int| 0 <= j < i ==> (#[trigger] slots[j]).count == 0 && slots[j].total == 0,
        {
            slots.push(no_sales);
        }
        assert forall|i: int| 0 <= i < slots.len() implies is_slot_of(
            #[trigger] slots[i],
            rows_of_slot(weeks, none, names@, i),
        ) by {
            assert(rows_of_slot(weeks, none, names@, i) =~= none);
        }
        PartialSums { weeks, slots, sales: Ghost(none) }
    }

    /// Adds sales of one week to the slot of their class in the group of the week. `count` is
    /// how many they are, and `total` the sum of their prices.
    pub fn add_sales(
        &mut self,
        group: usize,
        class: u8,
        count: u64,
        total: i64,
        added: Ghost<Rows>,
        names: Ghost<Seq<Value>>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_right(names@),
            group < old(self).weeks.group_count(),
            class < 8,
            forall|sale: Row| #[trigger]
                added@.count(sale) > 0 ==> {
                    &&& is_sale_row(sale)
                    &&& old(self).weeks.key_of(group as int) == seq![sale[1]]
                    &&& class_of(names@, sale) == class
                },
            count == added@.len(),
            total == sum(price(), added@),
        ensures
            result is Ok ==> {
                &&& final(self).is_right(names@)
                &&& final(self).weeks == old(self).weeks
                &&& final(self).sales@ == old(self).sales@.add(added@)
            },
    {
        let ghost weeks = self.weeks;
        let ghost sales_before = self.sales@;
        let ghost slots_before = self.slots@;
        let ghost all = sales_before.add(added@);
        let index = group * 8 + class as usize;
        let slot = self.slots[index];
        let Some(count) = slot.count.checked_add(count) else {
            return Err(create_error("more sales in a week than a count of 64 bits has"));
        };
        let Some(total) = slot.total.checked_add(total) else {
            return Err(create_error("a sum of prices does not fit into 64 bits"));
        };
        self.slots[index] = Slot { count, total };
        self.sales = Ghost(all);
        proof {
            assert forall|sale: Row| #[trigger] added@.count(sale) > 0 implies evaluate_group_key(
                by_week(),
                sale,
            ) == weeks.key_of(group as int) by {
                week_is_the_group_key(sale);
            }
            assert forall|i: int| 0 <= i < self.slots.len() implies is_slot_of(
                #[trigger] self.slots[i],
                rows_of_slot(weeks, all, names@, i),
            ) by {
                let before = rows_of_slot(weeks, sales_before, names@, i);
                let after = rows_of_slot(weeks, all, names@, i);
                assert(is_slot_of(slots_before[i], before));
                if i == index {
                    assert(i / 8 == group && i % 8 == class);
                    assert(after =~= before.add(added@));
                    sums_add_up(price(), before, added@);
                } else {
                    if weeks.key_of(i / 8) == weeks.key_of(group as int) {
                        weeks.groups_have_their_own_keys(i / 8, group as int);
                    }
                    assert(after =~= before);
                }
            }
            assert forall|sale: Row| #[trigger] all.count(sale) > 0 implies is_sale_row(sale)
                && has_group(weeks, sale) by {
                if added@.count(sale) > 0 {
                    assert(evaluate_group_key(by_week(), sale) == weeks.key_of(group as int));
                } else {
                    assert(sales_before.count(sale) > 0);
                }
            }
        }
        Ok(())
    }

    /// Adds the sums of `other`, which has to be for the same weeks.
    pub fn merge(&mut self, other: &Self, names: Ghost<Seq<Value>>) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            old(self).is_right(names@),
            other.is_right(names@),
        ensures
            result is Ok ==> {
                &&& final(self).is_right(names@)
                &&& final(self).sales@ == old(self).sales@.add(other.sales@)
            },
    {
        if self.weeks.first != other.weeks.first || self.weeks.count != other.weeks.count {
            return Err(create_error("two workers have sums for different weeks"));
        }
        let ghost weeks = self.weeks;
        let ghost sales = self.sales@;
        let ghost before = self.slots@;
        let ghost all = sales.add(other.sales@);
        let slot_count = self.slots.len();
        for i in 0..slot_count
            invariant
                slot_count == before.len(),
                self.slots.len() == before.len(),
                other.slots.len() == before.len(),
                self.weeks == weeks,
                other.weeks == weeks,
                self.sales@ == sales,
                all == sales.add(other.sales@),
                are_slots_of(before, weeks, sales, names@),
                are_slots_of(other.slots@, weeks, other.sales@, names@),
                forall|j: int|
                    0 <= j < i ==> is_slot_of(
                        #[trigger] self.slots[j],
                        rows_of_slot(weeks, all, names@, j),
                    ),
                forall|j: int| i <= j < before.len() ==> #[trigger] self.slots[j] == before[j],
        {
            let (one, two) = (self.slots[i], other.slots[i]);
            let ghost one_rows = rows_of_slot(weeks, sales, names@, i as int);
            let ghost two_rows = rows_of_slot(weeks, other.sales@, names@, i as int);
            proof {
                assert(one == before[i as int]);
                assert(is_slot_of(before[i as int], one_rows));
                assert(is_slot_of(other.slots[i as int], two_rows));
                assert(rows_of_slot(weeks, all, names@, i as int) =~= one_rows.add(two_rows));
                sums_add_up(price(), one_rows, two_rows);
            }
            let Some(count) = one.count.checked_add(two.count) else {
                return Err(create_error("more sales in a week than a count of 64 bits has"));
            };
            let Some(total) = one.total.checked_add(two.total) else {
                return Err(create_error("a sum of prices does not fit into 64 bits"));
            };
            self.slots[i] = Slot { count, total };
        }
        self.sales = Ghost(all);
        proof {
            assert forall|sale: Row| #[trigger] all.count(sale) > 0 implies is_sale_row(sale)
                && has_group(weeks, sale) by {
                assert(sales.count(sale) > 0 || other.sales@.count(sale) > 0);
            }
        }
        Ok(())
    }
}

} // verus!
