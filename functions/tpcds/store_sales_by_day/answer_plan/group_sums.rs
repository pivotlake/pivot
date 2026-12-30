//! The sums of the sales that one worker took in, for every group of stores and every class of
//! day. A sale adds to one of eight slots of its group: the one of the class of its day, or the
//! last one if it has no price or its day has none of the names.

use super::sales_by_day::{
    are_day_names, by_store, day_class, is_sale_row, price, price_on_day,
    price_on_day_is_the_price_or_null, store_is_the_group_key,
};
use super::store_lookup::{GroupKey, MAX_STORE_COUNT, group_keys, have_own_keys, have_same_keys};
use dispatch::UnaryError;
use sql_semantics::facts::aggregated_values::{sum_adds_a_row, sums_add_up};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::aggregate::{evaluate_group_key, has_values, select_group, sum};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The slot of a sale in its group: the class of its day, or 7 if it has no price.
pub open spec fn class_of(names: Seq<Value>, sale: Row) -> int {
    if sale[2] == Value::Null {
        7
    } else {
        day_class(names, sale[3])
    }
}

/// The sales of the group with `key` that are in the slot `class`.
pub open spec fn slot_rows(sales: Rows, key: Row, names: Seq<Value>, class: int) -> Rows {
    select_group(sales, by_store(), key).filter(|sale: Row| class_of(names, sale) == class)
}

/// The sales of the slot at an index: every group has eight, one after the other.
pub open spec fn rows_of_slot(keys: Seq<Row>, sales: Rows, names: Seq<Value>, slot: int) -> Rows {
    slot_rows(sales, keys[slot / 8], names, slot % 8)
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

/// Whether a sale is in one of the groups with `keys`.
pub open spec fn has_group(keys: Seq<Row>, sale: Row) -> bool {
    exists|group: int|
        0 <= group < keys.len() && evaluate_group_key(by_store(), sale) == #[trigger] keys[group]
}

pub open spec fn are_slots_of(slots: Seq<Slot>, keys: Seq<Row>, sales: Rows, names: Seq<Value>) -> bool {
    &&& slots.len() == keys.len() * 8
    &&& forall|i: int|
        0 <= i < slots.len() ==> is_slot_of(#[trigger] slots[i], rows_of_slot(keys, sales, names, i))
    &&& forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> is_sale_row(sale) && has_group(keys, sale)
}

/// The sums of the sales that one worker took in.
pub struct PartialSums {
    /// The name and the id of each group.
    pub groups: Arc<Vec<GroupKey>>,
    /// Eight for each group.
    pub slots: Vec<Slot>,
    pub sales: Ghost<Rows>,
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

/// The sum of the prices of one sale is the digits of its price, or nothing if it has none.
pub proof fn one_sale_has_its_price(sale: Row)
    requires
        is_sale_row(sale),
    ensures
        Multiset::singleton(sale).len() == 1,
        sum(price(), Multiset::singleton(sale)) == match sale[2] {
            Value::Decimal { digits, .. } => digits,
            _ => 0,
        },
{
    let none = Multiset::<Row>::empty();
    sum_adds_a_row(price(), none, sale);
    assert(none.insert(sale) =~= Multiset::singleton(sale));
    assert(evaluate(price(), sale) == sale[2]) by {
        reveal_with_fuel(evaluate, 2);
    }
}

/// The sum of the prices on the day `names[k]` in a group is what the slot of that day's class
/// has, and it has a value if the slot has a sale.
pub proof fn slot_has_the_sum_of_its_day(sales: Rows, key: Row, names: Seq<Value>, k: int)
    requires
        are_day_names(names),
        0 <= k < 7,
        forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> is_sale_row(sale),
    ensures
        ({
            let group = select_group(sales, by_store(), key);
            let slot = slot_rows(sales, key, names, day_class(names, names[k]));
            &&& 0 <= day_class(names, names[k]) < 7
            &&& has_values(price_on_day(names[k]), group) == (slot.len() > 0)
            &&& sum(price_on_day(names[k]), group) == sum(price(), slot)
        }),
{
    let name = names[k];
    let class = day_class(names, name);
    let argument = price_on_day(name);
    let group = select_group(sales, by_store(), key);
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
    /// The keys of the groups.
    pub open spec fn keys(&self) -> Seq<Row> {
        group_keys(self.groups@)
    }

    pub open spec fn is_right(&self, names: Seq<Value>) -> bool {
        &&& self.groups.len() <= MAX_STORE_COUNT
        &&& have_own_keys(self.keys())
        &&& are_slots_of(self.slots@, self.keys(), self.sales@, names)
    }

    /// The sums of no sales.
    pub fn create(groups: Arc<Vec<GroupKey>>, names: Ghost<Seq<Value>>) -> (created: Self)
        requires
            groups.len() <= MAX_STORE_COUNT,
            have_own_keys(group_keys(groups@)),
        ensures
            created.is_right(names@),
            created.groups == groups,
            created.sales@ == Multiset::<Row>::empty(),
    {
        let ghost none = Multiset::<Row>::empty();
        let ghost keys = group_keys(groups@);
        let slot_count = groups.len() * 8;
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
            rows_of_slot(keys, none, names@, i),
        ) by {
            assert(rows_of_slot(keys, none, names@, i) =~= none);
        }
        PartialSums { groups, slots, sales: Ghost(none) }
    }

    /// Adds sales of one group to the slot of their class. `count` is how many they are, and
    /// `total` the sum of their prices.
    #[inline]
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
            group < old(self).groups.len(),
            class < 8,
            forall|sale: Row| #[trigger]
                added@.count(sale) > 0 ==> {
                    &&& is_sale_row(sale)
                    &&& old(self).keys()[group as int] == seq![sale[0], sale[1]]
                    &&& class_of(names@, sale) == class
                },
            count == added@.len(),
            total == sum(price(), added@),
        ensures
            result is Ok ==> {
                &&& final(self).is_right(names@)
                &&& final(self).groups == old(self).groups
                &&& final(self).sales@ == old(self).sales@.add(added@)
            },
    {
        let ghost keys = self.keys();
        let ghost sales_before = self.sales@;
        let ghost slots_before = self.slots@;
        let ghost all = sales_before.add(added@);
        let index = group * 8 + class as usize;
        let slot = self.slots[index];
        let Some(count) = slot.count.checked_add(count) else {
            return Err(create_error("more sales in a group than a count of 64 bits has"));
        };
        let Some(total) = slot.total.checked_add(total) else {
            return Err(create_error("a sum of prices does not fit into 64 bits"));
        };
        self.slots[index] = Slot { count, total };
        self.sales = Ghost(all);
        proof {
            assert forall|sale: Row| #[trigger] added@.count(sale) > 0 implies evaluate_group_key(
                by_store(),
                sale,
            ) == keys[group as int] by {
                store_is_the_group_key(sale);
            }
            assert forall|i: int| 0 <= i < self.slots.len() implies is_slot_of(
                #[trigger] self.slots[i],
                rows_of_slot(keys, all, names@, i),
            ) by {
                let before = rows_of_slot(keys, sales_before, names@, i);
                let after = rows_of_slot(keys, all, names@, i);
                assert(is_slot_of(slots_before[i], before));
                if i == index {
                    assert(i / 8 == group && i % 8 == class);
                    assert(after =~= before.add(added@));
                    sums_add_up(price(), before, added@);
                } else {
                    assert(i / 8 != group || i % 8 != class);
                    assert(after =~= before);
                }
            }
            assert forall|sale: Row| #[trigger] all.count(sale) > 0 implies is_sale_row(sale)
                && has_group(keys, sale) by {
                if added@.count(sale) > 0 {
                    assert(evaluate_group_key(by_store(), sale) == keys[group as int]);
                } else {
                    assert(sales_before.count(sale) > 0);
                }
            }
        }
        Ok(())
    }

    /// Adds the sums of `other`, which has to be for the same groups.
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
        if !have_same_keys(&self.groups, &other.groups) {
            return Err(create_error("two workers have sums for different groups"));
        }
        let ghost keys = self.keys();
        let ghost sales = self.sales@;
        let ghost before = self.slots@;
        let ghost all = sales.add(other.sales@);
        let slot_count = self.slots.len();
        for i in 0..slot_count
            invariant
                slot_count == before.len(),
                self.slots.len() == before.len(),
                other.slots.len() == before.len(),
                self.groups == old(self).groups,
                self.keys() == keys,
                other.keys() == keys,
                self.sales@ == sales,
                all == sales.add(other.sales@),
                are_slots_of(before, keys, sales, names@),
                are_slots_of(other.slots@, keys, other.sales@, names@),
                forall|j: int|
                    0 <= j < i ==> is_slot_of(
                        #[trigger] self.slots[j],
                        rows_of_slot(keys, all, names@, j),
                    ),
                forall|j: int| i <= j < before.len() ==> #[trigger] self.slots[j] == before[j],
        {
            let (one, two) = (self.slots[i], other.slots[i]);
            let ghost one_rows = rows_of_slot(keys, sales, names@, i as int);
            let ghost two_rows = rows_of_slot(keys, other.sales@, names@, i as int);
            proof {
                assert(one == before[i as int]);
                assert(is_slot_of(before[i as int], one_rows));
                assert(is_slot_of(other.slots[i as int], two_rows));
                assert(rows_of_slot(keys, all, names@, i as int) =~= one_rows.add(two_rows));
                sums_add_up(price(), one_rows, two_rows);
            }
            let Some(count) = one.count.checked_add(two.count) else {
                return Err(create_error("more sales in a group than a count of 64 bits has"));
            };
            let Some(total) = one.total.checked_add(two.total) else {
                return Err(create_error("a sum of prices does not fit into 64 bits"));
            };
            self.slots[i] = Slot { count, total };
        }
        self.sales = Ghost(all);
        proof {
            assert forall|sale: Row| #[trigger] all.count(sale) > 0 implies is_sale_row(sale)
                && has_group(keys, sale) by {
                assert(sales.count(sale) > 0 || other.sales@.count(sale) > 0);
            }
        }
        Ok(())
    }
}

} // verus!
