//! The sum of the prices of the sales of one store, for each of its items. The keys of the items
//! are integers from zero on that are not large, so there is a slot for each of them, and one
//! for the sales without an item.
//!
//! A sale is a row with its store, its item and its price in the first three columns.

use super::plan_parts::{by_store_and_item, sum_of_prices};
use super::sold_rows::{is_price, is_sold_row};
use sql_semantics::facts::aggregated_values::sum_adds_a_row;
use sql_semantics::facts::group_bags::are_group_keys;
use sql_semantics::sql::aggregate::{
    evaluate_aggregate, evaluate_aggregates, evaluate_group_key, find_summand, has_values,
    select_group, sum,
};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The digits that stand for a price that is NULL.
pub const NO_PRICE: i32 = i32::MIN;

/// How many slots a store can have. A sale of an item with a larger key fails the query.
pub const MAX_SLOTS: usize = 0x800_0000;

/// A slot whose group has no sale.
pub const NO_SALES: u8 = 0;

/// A slot whose group has sales, but none with a price.
pub const NO_PRICES: u8 = 1;

/// A slot whose group has a sale with a price.
pub const HAS_PRICES: u8 = 2;

/// The item and the price of one sale.
#[derive(Clone, Copy)]
pub struct PriceEntry {
    /// The slot of the item: zero if the sale has none, and otherwise its key and one more.
    pub slot: u32,
    /// The digits of the price, or `NO_PRICE`.
    pub digits: i32,
}

/// The price with these digits.
pub open spec fn price_of(digits: i32) -> Value {
    if digits == NO_PRICE {
        Value::Null
    } else {
        Value::Decimal { digits: digits as int, scale: 2 }
    }
}

/// The item that a slot is for.
pub open spec fn item_of_slot(slot: int) -> Value {
    if slot == 0 {
        Value::Null
    } else {
        Value::Integer(slot - 1)
    }
}

/// The key of the group that a slot of a store is for.
pub open spec fn key_of_slot(store: int, slot: int) -> Row {
    seq![Value::Integer(store), item_of_slot(slot)]
}

/// The sales of the group that a slot of a store is for.
pub open spec fn group_of_slot(rows: Rows, store: int, slot: int) -> Rows {
    select_group(rows, by_store_and_item(), key_of_slot(store, slot))
}

/// Whether a row is a sale of the store, of an item that a slot can be for.
pub open spec fn is_row_of_store(row: Row, store: int) -> bool {
    &&& row.len() == 4
    &&& row[0] == Value::Integer(store)
    &&& match row[1] {
        Value::Null => true,
        Value::Integer(item) => 0 <= item,
        _ => false,
    }
    &&& is_price(row[2])
}

/// The slot for the group that a sale is in.
pub open spec fn slot_of_row(row: Row) -> int {
    match row[1] {
        Value::Integer(item) => item + 1,
        _ => 0,
    }
}

/// Whether a row is the sale of the store that the entry stands for.
pub open spec fn is_entry_of(entry: PriceEntry, row: Row, store: int) -> bool {
    &&& row.len() == 4
    &&& row[0] == Value::Integer(store)
    &&& row[1] == item_of_slot(entry.slot as int)
    &&& row[2] == price_of(entry.digits)
}

/// Whether these are the state and the sum of a slot for a group of sales.
pub open spec fn is_slot_of(state: u8, total: i64, group: Rows) -> bool {
    &&& state <= HAS_PRICES
    &&& (state == NO_SALES) == (group.len() == 0)
    &&& (state == HAS_PRICES) == has_values(Expression::Column(2), group)
    &&& total == sum(Expression::Column(2), group)
}

/// The revenue that SQL has for the group of a slot.
pub open spec fn revenue_of(state: u8, total: i64) -> Value {
    if state == HAS_PRICES {
        Value::Decimal { digits: total as int, scale: 2 }
    } else {
        Value::Null
    }
}

/// A sale is in the group of its slot, and in no other.
pub proof fn a_row_is_in_the_group_of_its_slot(row: Row, store: int)
    requires
        is_row_of_store(row, store),
    ensures
        0 <= slot_of_row(row),
        evaluate_group_key(by_store_and_item(), row) == key_of_slot(store, slot_of_row(row)),
        forall|i: int|
            0 <= i && i != slot_of_row(row) ==> evaluate_group_key(by_store_and_item(), row)
                != #[trigger] key_of_slot(store, i),
{
    let key = evaluate_group_key(by_store_and_item(), row);
    assert(key =~= seq![row[0], row[1]]);
    assert(key =~= key_of_slot(store, slot_of_row(row)));
    assert forall|i: int| 0 <= i && i != slot_of_row(row) implies key != #[trigger] key_of_slot(
        store,
        i,
    ) by {
        assert(key[1] != key_of_slot(store, i)[1]);
    }
}

/// A new sale is one more of its group, and the other groups stay as they are.
proof fn a_row_is_added_to_its_group(rows: Rows, row: Row, store: int)
    requires
        is_row_of_store(row, store),
    ensures
        group_of_slot(rows.insert(row), store, slot_of_row(row)) == group_of_slot(
            rows,
            store,
            slot_of_row(row),
        ).insert(row),
        forall|i: int|
            0 <= i && i != slot_of_row(row) ==> #[trigger] group_of_slot(rows.insert(row), store, i)
                == group_of_slot(rows, store, i),
{
    a_row_is_in_the_group_of_its_slot(row, store);
    let own = slot_of_row(row);
    assert(group_of_slot(rows.insert(row), store, own) =~= group_of_slot(rows, store, own).insert(
        row,
    ));
    assert forall|i: int| 0 <= i && i != own implies #[trigger] group_of_slot(
        rows.insert(row),
        store,
        i,
    ) == group_of_slot(rows, store, i) by {
        assert(evaluate_group_key(by_store_and_item(), row) != key_of_slot(store, i));
        assert(group_of_slot(rows.insert(row), store, i) =~= group_of_slot(rows, store, i));
    }
}

/// No sale is in a group that there is no slot for.
pub proof fn a_group_without_a_slot_is_empty(rows: Rows, store: int, slot_count: int, i: int)
    requires
        forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> is_row_of_store(row, store) && slot_of_row(row) < slot_count,
        slot_count <= i,
    ensures
        group_of_slot(rows, store, i) == Multiset::<Row>::empty(),
        is_slot_of(NO_SALES, 0, group_of_slot(rows, store, i)),
{
    let group = group_of_slot(rows, store, i);
    assert forall|row: Row| group.count(row) == 0 by {
        if rows.count(row) > 0 {
            a_row_is_in_the_group_of_its_slot(row, store);
        }
    }
    assert(group =~= Multiset::<Row>::empty());
}

/// What a slot has once its group has one more sale.
proof fn a_slot_takes_a_row(
    state: u8,
    total: i64,
    group: Rows,
    row: Row,
    state_after: u8,
    total_after: i64,
)
    requires
        is_slot_of(state, total, group),
        row.len() == 4,
        state_after == if row[2] != Value::Null {
            HAS_PRICES
        } else if state == NO_SALES {
            NO_PRICES
        } else {
            state
        },
        total_after == total + find_summand(row[2]),
    ensures
        is_slot_of(state_after, total_after, group.insert(row)),
{
    let price = Expression::Column(2);
    let more = group.insert(row);
    sum_adds_a_row(price, group, row);
    assert(more.count(row) > 0);
    if has_values(price, group) {
        let priced = choose|priced: Row| #[trigger]
            group.count(priced) > 0 && evaluate(price, priced) != Value::Null;
        assert(more.count(priced) > 0);
    }
    if has_values(price, more) {
        let priced = choose|priced: Row| #[trigger]
            more.count(priced) > 0 && evaluate(price, priced) != Value::Null;
        if priced != row {
            assert(group.count(priced) > 0);
        }
    }
}

/// The revenue that SQL has for the group of a slot.
pub proof fn a_slot_has_the_revenue(state: u8, total: i64, group: Rows)
    requires
        is_slot_of(state, total, group),
    ensures
        evaluate_aggregates(sum_of_prices(), group) == seq![revenue_of(state, total)],
{
    let functions = sum_of_prices();
    assert(evaluate_aggregate(functions[0], group) == revenue_of(state, total));
    assert(evaluate_aggregates(functions, group) =~= seq![revenue_of(state, total)]);
}

/// The slot of the group with this key.
pub open spec fn slot_of_key(key: Row) -> int {
    match key[1] {
        Value::Integer(item) => item + 1,
        _ => 0,
    }
}

/// Whether `keys` are those of the slots before `end` whose groups have a sale, each once.
pub open spec fn are_keys_of_slots(keys: Seq<Row>, states: Seq<u8>, store: int, end: int) -> bool {
    &&& keys.no_duplicates()
    &&& forall|i: int|
        0 <= i < end && states[i] != NO_SALES ==> keys.contains(#[trigger] key_of_slot(store, i))
    &&& forall|j: int|
        0 <= j < keys.len() ==> {
            let i = slot_of_key(#[trigger] keys[j]);
            &&& 0 <= i < end
            &&& keys[j] == key_of_slot(store, i)
            &&& states[i] != NO_SALES
        }
}

/// The group of the next slot has a key that no slot before it has, if it has a sale.
pub proof fn the_next_slot_has_a_new_key(keys: Seq<Row>, states: Seq<u8>, store: int, i: int)
    requires
        are_keys_of_slots(keys, states, store, i),
        0 <= i < states.len(),
    ensures
        states[i] == NO_SALES ==> are_keys_of_slots(keys, states, store, i + 1),
        states[i] != NO_SALES ==> are_keys_of_slots(
            keys.push(key_of_slot(store, i)),
            states,
            store,
            i + 1,
        ),
{
    let key = key_of_slot(store, i);
    if states[i] != NO_SALES {
        let more = keys.push(key);
        assert(slot_of_key(key) == i);
        assert(!keys.contains(key)) by {
            if keys.contains(key) {
                let j = keys.index_of(key);
                assert(slot_of_key(keys[j]) < i);
            }
        }
        assert forall|j: int| 0 <= j <= i && states[j] != NO_SALES implies more.contains(
            #[trigger] key_of_slot(store, j),
        ) by {
            if j < i {
                let at = keys.index_of(key_of_slot(store, j));
                assert(more[at] == key_of_slot(store, j));
            } else {
                assert(more[more.len() - 1] == key);
            }
        }
    }
}

/// The sums of the prices of the sales of one store.
pub struct PriceSums {
    /// The sum of the prices of the group of each slot.
    pub totals: Vec<i64>,
    /// Whether the group of each slot has a sale, and one with a price.
    pub states: Vec<u8>,
    /// The sales that the slots are for.
    pub rows: Ghost<Rows>,
}

impl PriceSums {
    /// Whether each slot has what its group has, and every sale is of the store and has a slot.
    pub open spec fn is_right(&self, store: int) -> bool {
        &&& self.states@.len() == self.totals@.len()
        &&& self.states@.len() <= MAX_SLOTS
        &&& forall|i: int|
            0 <= i < self.states@.len() ==> is_slot_of(
                #[trigger] self.states@[i],
                self.totals@[i],
                group_of_slot(self.rows@, store, i),
            )
        &&& forall|row: Row| #[trigger]
            self.rows@.count(row) > 0 ==> is_row_of_store(row, store) && slot_of_row(row)
                < self.states@.len()
    }

    pub fn new() -> (sums: Self)
        ensures
            forall|store: int| sums.is_right(store),
            sums.rows@ == Multiset::<Row>::empty(),
            sums.states@.len() == 0,
    {
        PriceSums { totals: Vec::new(), states: Vec::new(), rows: Ghost(Multiset::empty()) }
    }

    /// Adds slots of groups without sales, until there are `slot_count` of them.
    fn grow(&mut self, slot_count: usize, Ghost(store): Ghost<int>)
        requires
            old(self).is_right(store),
            slot_count <= MAX_SLOTS,
        ensures
            final(self).is_right(store),
            final(self).rows@ == old(self).rows@,
            final(self).states@.len() >= slot_count,
    {
        while self.states.len() < slot_count
            invariant
                self.is_right(store),
                self.rows@ == old(self).rows@,
                slot_count <= MAX_SLOTS,
            decreases slot_count - self.states.len(),
        {
            proof {
                let slot_count = self.states@.len() as int;
                a_group_without_a_slot_is_empty(self.rows@, store, slot_count, slot_count);
            }
            self.states.push(NO_SALES);
            self.totals.push(0);
        }
    }

    /// Adds one sale of the store. Fails with what is wrong if the key of its item is too large
    /// for a slot, or if a sum gets too large.
    #[inline(always)]
    pub fn add(&mut self, entry: PriceEntry, Ghost(row): Ghost<Row>, Ghost(store): Ghost<int>) -> (result:
        Result<(), &'static str>)
        requires
            old(self).is_right(store),
            is_entry_of(entry, row, store),
        ensures
            result is Ok ==> final(self).is_right(store) && final(self).rows@ == old(
                self,
            ).rows@.insert(row),
    {
        let slot = entry.slot as usize;
        if slot >= self.states.len() {
            if slot >= MAX_SLOTS {
                return Err("the key of an item is too large for a slot");
            }
            self.grow(slot + 1, Ghost(store));
        }
        let ghost grown = *self;
        let state = self.states[slot];
        if entry.digits == NO_PRICE {
            if state == NO_SALES {
                self.states.set(slot, NO_PRICES);
            }
        } else {
            match self.totals[slot].checked_add(entry.digits as i64) {
                Some(total) => {
                    self.totals.set(slot, total);
                    self.states.set(slot, HAS_PRICES);
                },
                None => {
                    return Err("a sum of prices has more digits than there is room for");
                },
            }
        }
        self.rows = Ghost(grown.rows@.insert(row));
        proof {
            assert(is_row_of_store(row, store));
            assert(slot_of_row(row) == slot);
            a_row_is_added_to_its_group(grown.rows@, row, store);
            a_slot_takes_a_row(
                state,
                grown.totals@[slot as int],
                group_of_slot(grown.rows@, store, slot as int),
                row,
                self.states@[slot as int],
                self.totals@[slot as int],
            );
            assert forall|i: int| 0 <= i < self.states@.len() implies is_slot_of(
                #[trigger] self.states@[i],
                self.totals@[i],
                group_of_slot(self.rows@, store, i),
            ) by {
                if i != slot {
                    assert(self.states@[i] == grown.states@[i]);
                    assert(self.totals@[i] == grown.totals@[i]);
                    assert(group_of_slot(self.rows@, store, i) == group_of_slot(
                        grown.rows@,
                        store,
                        i,
                    ));
                }
            }
        }
        Ok(())
    }

    /// Adds sales of the store.
    pub fn add_entries(
        &mut self,
        entries: &Vec<PriceEntry>,
        Ghost(rows): Ghost<Seq<Row>>,
        Ghost(store): Ghost<int>,
    ) -> (result: Result<(), &'static str>)
        requires
            old(self).is_right(store),
            rows.len() == entries.len(),
            forall|j: int| 0 <= j < rows.len() ==> is_entry_of(#[trigger] entries[j], rows[j], store),
        ensures
            result is Ok ==> final(self).is_right(store) && final(self).rows@ == old(self).rows@.add(
                rows.to_multiset(),
            ),
    {
        let ghost before = self.rows@;
        proof {
            assert(rows.take(0) =~= Seq::<Row>::empty());
            assert(before.add(rows.take(0).to_multiset()) =~= before);
        }
        let entry_count = entries.len();
        for j in 0..entry_count
            invariant
                entry_count == entries.len(),
                rows.len() == entries.len(),
                forall|j: int|
                    0 <= j < rows.len() ==> is_entry_of(#[trigger] entries[j], rows[j], store),
                self.is_right(store),
                self.rows@ == before.add(rows.take(j as int).to_multiset()),
        {
            let ghost earlier = rows.take(j as int).to_multiset();
            self.add(entries[j], Ghost(rows[j as int]), Ghost(store))?;
            proof {
                assert(rows.take(j + 1) =~= rows.take(j as int).push(rows[j as int]));
                assert(before.add(earlier).insert(rows[j as int]) =~= before.add(
                    earlier.insert(rows[j as int]),
                ));
            }
        }
        proof {
            assert(rows.take(rows.len() as int) =~= rows);
        }
        Ok(())
    }

    /// The keys of the groups that have a sale are those of the slots that have one.
    pub proof fn slots_with_sales_are_the_groups(&self, store: int, keys: Seq<Row>)
        requires
            self.is_right(store),
            are_keys_of_slots(keys, self.states@, store, self.states@.len() as int),
        ensures
            are_group_keys(keys, self.rows@, by_store_and_item()),
    {
        let rows = self.rows@;
        assert forall|row: Row| #[trigger] rows.count(row) > 0 implies keys.contains(
            evaluate_group_key(by_store_and_item(), row),
        ) by {
            a_row_is_in_the_group_of_its_slot(row, store);
            let i = slot_of_row(row);
            let group = group_of_slot(rows, store, i);
            assert(group.count(row) > 0);
            assert(is_slot_of(self.states@[i], self.totals@[i], group));
            assert(group.len() > 0);
            assert(keys.contains(key_of_slot(store, i)));
        }
        assert forall|j: int| 0 <= j < keys.len() implies select_group(
            rows,
            by_store_and_item(),
            #[trigger] keys[j],
        ).len() > 0 by {
            let i = slot_of_key(keys[j]);
            assert(is_slot_of(self.states@[i], self.totals@[i], group_of_slot(rows, store, i)));
        }
    }
}

} // verus!
