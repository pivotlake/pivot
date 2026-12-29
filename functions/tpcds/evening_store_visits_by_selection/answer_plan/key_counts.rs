//! For each key of a small table, how many rows have it: a list with one count for every key up
//! to the largest one, made from the keys that `KeepKeys` sent.

use super::keys::PassingKeys;
use super::page_select_rows::{AllowedKeys, KeyFlags, KeySet};
use super::totals::{count_key, counts_key, total_of_scaled_weights, totals_add_up};
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The rows that passed, if the item is of `table`.
pub open spec fn rows_of_table(table: u8) -> spec_fn(PassingKeys) -> Rows {
    |item: PassingKeys|
        if item.table == table {
            item.rows@
        } else {
            Multiset::empty()
        }
}

/// The count that a list has for a key: none for a key it does not reach.
pub open spec fn count_at(counts: Seq<u8>, key: i32) -> nat {
    if 0 <= key < counts.len() {
        counts[key as int] as nat
    } else {
        0
    }
}

/// The keys that some row has.
pub open spec fn keys_of_rows(rows: Rows) -> KeySet {
    |key: int| count_key(rows, Value::Integer(key)) != 0
}

/// No row is joined with a value that is NULL.
pub proof fn null_is_no_key(keys: Rows)
    ensures
        count_key(keys, Value::Null) == 0,
{
    let counts = counts_key(Value::Null);
    assert forall|key: Row| #[trigger] keys.count(key) > 0 implies counts(key) == 0 * counts(key) by {
        assert(counts(key) == 0);
    }
    total_of_scaled_weights(keys, 0, counts, counts);
    assert(0 * count_key(keys, Value::Null) == 0) by (nonlinear_arith);
}

/// How many rows have each key.
pub struct KeyCounts {
    counts: Vec<u8>,
    rows: Ghost<Rows>,
}

impl KeyCounts {
    /// The rows that are counted.
    pub closed spec fn rows(&self) -> Rows {
        self.rows@
    }

    pub closed spec fn is_right(&self) -> bool {
        forall|key: i32| #[trigger]
            count_at(self.counts@, key) == count_key(self.rows@, Value::Integer(key as int))
    }

    /// Whether any row has the key.
    #[inline]
    pub fn has_key(&self, key: i32) -> (has: bool)
        requires
            self.is_right(),
        ensures
            has == (count_key(self.rows(), Value::Integer(key as int)) != 0),
    {
        assert(count_at(self.counts@, key) == count_key(self.rows@, Value::Integer(key as int)));
        key >= 0 && (key as usize) < self.counts.len() && self.counts[key as usize] != 0
    }

    /// The keys that some row has, as the flags that a scan filters with.
    pub fn list_allowed_keys(&self) -> (allowed: AllowedKeys)
        requires
            self.is_right(),
        ensures
            allowed.are_keys(keys_of_rows(self.rows())),
    {
        let mut flags = KeyFlags::create(self.counts.len());
        for i in 0..self.counts.len()
            invariant
                flags@.len() >= self.counts.len(),
                forall|k: int| 0 <= k < i ==> flags@[k] == (self.counts[k] != 0),
                forall|k: int| i <= k < flags@.len() ==> !flags@[k],
        {
            if self.counts[i] != 0 {
                flags.set(i);
            }
        }
        let allowed = AllowedKeys { first_key: 0, flags };
        proof {
            assert forall|key: i32| #[trigger]
                allowed.has(key as int) == keys_of_rows(self.rows@)(key as int) by {
                assert(count_at(self.counts@, key) == count_key(
                    self.rows@,
                    Value::Integer(key as int),
                ));
            }
        }
        allowed
    }

    /// How many rows have the key, where `None` is NULL.
    #[inline]
    pub fn count(&self, key: Option<i32>) -> (count: u8)
        requires
            self.is_right(),
        ensures
            count == count_key(self.rows(), value_or_null(key)),
    {
        match key {
            Some(key) => {
                assert(count_at(self.counts@, key) == count_key(
                    self.rows@,
                    Value::Integer(key as int),
                ));
                if 0 <= key && (key as usize) < self.counts.len() {
                    self.counts[key as usize]
                } else {
                    0
                }
            },
            None => {
                proof {
                    null_is_no_key(self.rows@);
                }
                0
            },
        }
    }

    /// Counts the keys of `table`. Fails with what is wrong if a key is negative, or if more
    /// rows have a key than a count has room for.
    pub fn create(items: &[PassingKeys], table: u8) -> (result: Result<Self, &'static str>)
        requires
            forall|i: int| 0 <= i < items.len() ==> (#[trigger] items[i]).is_right(),
        ensures
            result matches Ok(counts) ==> counts.is_right() && counts.rows() == rows_of_items(
                items@,
                rows_of_table(table),
            ),
    {
        let mut size: usize = 0;
        for j in 0..items.len()
            invariant
                forall|a: int, b: int|
                    0 <= a < j && items[a].table == table && 0 <= b < items[a].keys.len() ==> 0
                        <= #[trigger] items[a].keys[b] < size,
        {
            if items[j].table == table {
                let keys = &items[j].keys;
                for i in 0..keys.len()
                    invariant
                        keys == &items[j as int].keys,
                        forall|a: int, b: int|
                            0 <= a < j && items[a].table == table && 0 <= b < items[a].keys.len()
                                ==> 0 <= #[trigger] items[a].keys[b] < size,
                        forall|b: int| 0 <= b < i ==> 0 <= #[trigger] keys[b] < size,
                {
                    let key = keys[i];
                    if key < 0 {
                        return Err("a key that rows are joined on is negative");
                    }
                    if key as usize >= size {
                        size = key as usize + 1;
                    }
                }
            }
        }
        let mut counts: Vec<u8> = Vec::with_capacity(size);
        for i in 0..size
            invariant
                counts.len() == i,
                forall|k: int| 0 <= k < i ==> counts[k] == 0,
        {
            counts.push(0);
        }
        let ghost of_table = rows_of_table(table);
        proof {
            assert(items@.take(0) =~= Seq::empty());
            assert forall|key: i32| #[trigger]
                count_at(counts@, key) == count_key(
                    rows_of_items(items@.take(0), of_table),
                    Value::Integer(key as int),
                ) by {}
        }
        for j in 0..items.len()
            invariant
                counts.len() == size,
                of_table == rows_of_table(table),
                forall|i: int| 0 <= i < items.len() ==> (#[trigger] items[i]).is_right(),
                forall|a: int, b: int|
                    0 <= a < items.len() && items[a].table == table && 0 <= b < items[a].keys.len()
                        ==> 0 <= #[trigger] items[a].keys[b] < size,
                forall|key: i32| #[trigger]
                    count_at(counts@, key) == count_key(
                        rows_of_items(items@.take(j as int), of_table),
                        Value::Integer(key as int),
                    ),
        {
            let ghost earlier = rows_of_items(items@.take(j as int), of_table);
            let ghost item = items[j as int];
            proof {
                let next = items@.take(j + 1);
                assert(next.drop_last() =~= items@.take(j as int));
                assert(next.last() == item);
                assert(rows_of_items(next, of_table) == earlier.add(of_table(item)));
            }
            if items[j].table == table {
                let keys = &items[j].keys;
                assert(keys@.take(0) =~= Seq::empty());
                for i in 0..keys.len()
                    invariant
                        counts.len() == size,
                        keys == &item.keys,
                        forall|b: int| 0 <= b < keys.len() ==> 0 <= #[trigger] keys[b] < size,
                        forall|key: i32| #[trigger]
                            count_at(counts@, key) == count_key(earlier, Value::Integer(key as int))
                                + keys@.take(i as int).to_multiset().count(key),
                {
                    let key = keys[i];
                    let position = key as usize;
                    let count = counts[position];
                    if count == u8::MAX {
                        return Err("too many rows have the same key");
                    }
                    let ghost before = counts@;
                    counts.set(position, count + 1);
                    proof {
                        assert(keys@.take(i + 1) =~= keys@.take(i as int).push(key));
                        assert forall|other: i32| #[trigger]
                            count_at(counts@, other) == count_key(
                                earlier,
                                Value::Integer(other as int),
                            ) + keys@.take(i + 1).to_multiset().count(other) by {
                            assert(count_at(before, other) == count_key(
                                earlier,
                                Value::Integer(other as int),
                            ) + keys@.take(i as int).to_multiset().count(other));
                        }
                    }
                }
                proof {
                    assert(keys@.take(keys.len() as int) =~= keys@);
                    assert forall|key: i32| #[trigger]
                        count_at(counts@, key) == count_key(
                            earlier.add(of_table(item)),
                            Value::Integer(key as int),
                        ) by {
                        assert(item.is_right());
                        assert(item.keys@.to_multiset().count(key) == count_key(
                            item.rows@,
                            Value::Integer(key as int),
                        ));
                        totals_add_up(earlier, item.rows@, counts_key(Value::Integer(key as int)));
                    }
                }
            } else {
                assert(earlier.add(of_table(item)) =~= earlier);
            }
        }
        assert(items@.take(items.len() as int) =~= items@);
        Ok(KeyCounts { counts, rows: Ghost(rows_of_items(items@, of_table)) })
    }
}

} // verus!
