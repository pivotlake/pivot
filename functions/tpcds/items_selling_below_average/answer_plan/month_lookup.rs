//! Which dates are in the months of the query, found by the key of the date without searching.
//! It also knows the first and the last key of these dates, which a scan of the sales can use
//! to leave out sales of other dates.

use super::plan_parts::dates_in_months;
use super::sold_rows::{
    are_date_keys, date_types, is_date_row, is_in_months, is_key, key_row, last_month_of,
    no_dates_are_in_months, one_more_date,
};
use arrow_array::RecordBatch;
use dispatch::{BoundarySlot, UnaryError};
use planner::types::Type;
use sql_semantics::facts::arrivals::rows_in;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::{Batch, ColumnValues};
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::new_column::ColumnBuilder;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::pipeline::slots::{ValueSlot, can_be_published};
use sql_semantics::sql::number::{ArithmeticOperator, NumberType, calculate, wrap_around};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::arithmetic::div_mod::lemma_fundamental_div_mod_converse;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// How many keys a lookup can have room for. Each worker has its own.
const MAX_DATE_COUNT: i64 = 16_777_216;

/// Whether these are batches with all `dates`, each with its key and its month.
pub open spec fn are_dates_of(batches: Seq<RecordBatch>, dates: Rows) -> bool {
    &&& forall|b: int|
        0 <= b < batches.len() ==> (#[trigger] batches[b]).column_types() == date_types()
    &&& rows_of_items(batches, rows_in()) == dates
}

/// Whether these are the first and the last of the months, as the plan has them. There are
/// none if the first month is NULL.
pub open spec fn are_months_of(months: Option<(i32, i32)>, first_month: Value, months_after: Value) -> bool {
    &&& months_after is Integer
    &&& match months {
        Some((first, last)) => {
            &&& first_month == Value::Integer(first as int)
            &&& last_month_of(first_month, months_after) == Value::Integer(last as int)
        },
        None => first_month == Value::Null,
    }
}

/// The first and the last of the months, where the last is as many months after the first as the
/// plan adds: a sum that is too large for a month starts over at the smallest integer.
pub fn find_months(first_month: Option<i32>, months_after: i32) -> (months: Option<(i32, i32)>)
    ensures
        are_months_of(
            months,
            value_or_null(first_month),
            Value::Integer(months_after as int),
        ),
{
    match first_month {
        Some(first_month) => {
            let exact = first_month as i64 + months_after as i64;
            let last_month = if exact > i32::MAX as i64 {
                exact - 4294967296
            } else if exact < i32::MIN as i64 {
                exact + 4294967296
            } else {
                exact
            };
            proof {
                let shifted = exact - i32::MIN;
                let turns: int = if exact > i32::MAX {
                    1
                } else if exact < i32::MIN {
                    -1
                } else {
                    0
                };
                lemma_fundamental_div_mod_converse(
                    shifted,
                    4294967296,
                    turns,
                    shifted - turns * 4294967296,
                );
                assert(last_month == wrap_around(exact as int, i32::MIN as int, i32::MAX as int));
            }
            Some((first_month, last_month as i32))
        },
        None => None,
    }
}

/// Whether `value` is a number that no key of `dates` is below.
pub open spec fn is_at_most_all(dates: Rows) -> spec_fn(Value) -> bool {
    |value: Value|
        value is Integer && forall|key: int| #[trigger]
            dates.count(key_row(key)) > 0 ==> value->Integer_0 <= key
}

/// Whether `value` is a number that no key of `dates` is above.
pub open spec fn is_at_least_all(dates: Rows) -> spec_fn(Value) -> bool {
    |value: Value|
        value is Integer && forall|key: int| #[trigger]
            dates.count(key_row(key)) > 0 ==> value->Integer_0 >= key
}

/// Where the first and the last key of some dates are published.
pub struct DateBounds {
    pub first: Arc<BoundarySlot>,
    pub last: Arc<BoundarySlot>,
}

impl DateBounds {
    /// Whether the first slot is for a number that no key of `dates` is below, and the last one
    /// for a number that none is above.
    pub open spec fn are_of(&self, dates: Rows) -> bool {
        &&& self.first.value_type() == Type::Int32
        &&& self.last.value_type() == Type::Int32
        &&& forall|value: Value| #[trigger]
            self.first.allows(value) ==> is_at_most_all(dates)(value)
        &&& forall|value: Value| is_at_most_all(dates)(value) ==> #[trigger] self.first.allows(value)
        &&& forall|value: Value| #[trigger]
            self.last.allows(value) ==> is_at_least_all(dates)(value)
        &&& forall|value: Value| is_at_least_all(dates)(value) ==> #[trigger] self.last.allows(value)
    }
}

/// The smallest and the largest key of a date, or `None` if no date has a key.
fn find_date_range(batches: &[RecordBatch]) -> (range: Option<(i32, i32)>)
    requires
        forall|b: int|
            0 <= b < batches.len() ==> (#[trigger] batches[b]).column_types() == date_types(),
    ensures
        range matches Some((first, last)) ==> first <= last,
{
    let mut range: Option<(i32, i32)> = None;
    for b in 0..batches.len()
        invariant
            forall|b: int|
                0 <= b < batches.len() ==> (#[trigger] batches[b]).column_types() == date_types(),
            range matches Some((first, last)) ==> first <= last,
    {
        let batch = &batches[b];
        let keys = batch.read_column::<i32>(0);
        let row_count = batch.count_rows();
        for i in 0..row_count
            invariant
                row_count == keys@.len(),
                range matches Some((first, last)) ==> first <= last,
        {
            if let Some(key) = keys.read(i) {
                range = match range {
                    Some((first, last)) => Some(
                        (
                            if key < first {
                                key
                            } else {
                                first
                            },
                            if key > last {
                                key
                            } else {
                                last
                            },
                        ),
                    ),
                    None => Some((key, key)),
                };
            }
        }
    }
    range
}

/// For the key of every date, whether the date is in the months.
pub struct MonthLookup {
    /// The key that the first flag is for.
    pub first_key: i32,
    /// 1 for the key of a date in the months, and otherwise 0.
    pub flags: Vec<u8>,
    /// A number that no key of a date in the months is below.
    pub first_kept: i32,
    /// A number that no key of a date in the months is above.
    pub last_kept: i32,
}

impl MonthLookup {
    /// Whether the date with this key is in the months.
    pub open spec fn has(&self, key: int) -> bool {
        let i = key - self.first_key;
        0 <= i < self.flags.len() && self.flags[i] != 0
    }

    /// Whether the lookup has what `kept` have for a key: these are the keys of the dates in
    /// the months, and each of them is the key of one date only.
    pub open spec fn knows(&self, key: int, kept: Rows) -> bool {
        &&& kept.count(key_row(key)) == if self.has(key) {
            1nat
        } else {
            0
        }
        &&& self.has(key) ==> self.first_kept <= key <= self.last_kept
    }

    pub open spec fn is_right(&self, kept: Rows) -> bool {
        &&& are_date_keys(kept)
        &&& forall|key: int| #[trigger] self.knows(key, kept)
    }

    /// A date without a key changes nothing.
    proof fn date_without_key_is_not_found(&self, kept: Rows)
        requires
            self.is_right(kept),
        ensures
            self.is_right(kept.insert(seq![Value::Null])),
    {
        let more = kept.insert(seq![Value::Null]);
        assert forall|key: int| #[trigger] self.knows(key, more) by {
            assert(self.knows(key, kept));
            assert(key_row(key)[0] != seq![Value::Null][0]);
        }
        assert forall|date: Row| #[trigger] more.count(date) > 0 implies date.len() == 1 && is_key(
            date[0],
        ) by {
            if date != seq![Value::Null] {
                assert(kept.count(date) > 0);
            }
        }
    }

    /// Creates the lookup of the dates in the months. Fails if two of them have the same key,
    /// or if the keys are too far apart for a lookup.
    pub fn create(
        batches: &[RecordBatch],
        months: Option<(i32, i32)>,
        all_dates: Ghost<Rows>,
        first_month: Ghost<Value>,
        months_after: Ghost<Value>,
    ) -> (lookup: Result<Self, UnaryError>)
        requires
            are_dates_of(batches@, all_dates@),
            are_months_of(months, first_month@, months_after@),
        ensures
            lookup matches Ok(lookup) ==> lookup.is_right(
                dates_in_months(all_dates@, first_month@, months_after@),
            ),
    {
        let ghost last_month = last_month_of(first_month@, months_after@);
        let ghost nothing = Multiset::<Row>::empty();
        let (first_key, date_count) = match find_date_range(batches) {
            Some((first, last)) => (first, last as i64 - first as i64 + 1),
            None => (0, 0),
        };
        if date_count > MAX_DATE_COUNT {
            return Err(create_error("the keys of the dates are too far apart for a lookup"));
        }
        let date_count = date_count as usize;
        let mut flags: Vec<u8> = Vec::with_capacity(date_count);
        for i in 0..date_count
            invariant
                flags.len() == i,
                forall|j: int| 0 <= j < i ==> #[trigger] flags[j] == 0,
        {
            flags.push(0);
        }
        let mut lookup = MonthLookup { first_key, flags, first_kept: i32::MAX, last_kept: i32::MIN };
        proof {
            no_dates_are_in_months(first_month@, months_after@);
            assert forall|key: int| #[trigger] lookup.knows(key, nothing) by {
                assert(!lookup.has(key));
            }
            assert(batches@.take(0) =~= Seq::empty());
        }
        for b in 0..batches.len()
            invariant
                are_dates_of(batches@, all_dates@),
                are_months_of(months, first_month@, months_after@),
                last_month == last_month_of(first_month@, months_after@),
                lookup.flags.len() == date_count,
                lookup.first_key == first_key,
                lookup.is_right(
                    dates_in_months(
                        rows_of_items(batches@.take(b as int), rows_in()),
                        first_month@,
                        months_after@,
                    ),
                ),
        {
            let batch = &batches[b];
            let ghost rows = batch.rows();
            let ghost earlier = rows_of_items(batches@.take(b as int), rows_in());
            proof {
                assert(batches@.take(b + 1).drop_last() =~= batches@.take(b as int));
                assert(batches@.take(b + 1).last() == batches[b as int]);
                assert(rows.take(0) =~= Seq::empty());
                assert(earlier.add(rows.take(0).to_multiset()) =~= earlier);
                batch.values_have_their_types();
            }
            let keys = batch.read_column::<i32>(0);
            let date_months = batch.read_column::<i32>(1);
            let row_count = batch.count_rows();
            for i in 0..row_count
                invariant
                    are_months_of(months, first_month@, months_after@),
                    last_month == last_month_of(first_month@, months_after@),
                    rows == batch.rows(),
                    row_count == rows.len(),
                    keys@.len() == rows.len(),
                    date_months@.len() == rows.len(),
                    forall|row: int|
                        0 <= row < rows.len() ==> {
                            &&& (#[trigger] rows[row]).len() == 2
                            &&& rows[row][0] == value_or_null(keys@[row])
                            &&& rows[row][1] == value_or_null(date_months@[row])
                        },
                    lookup.flags.len() == date_count,
                    lookup.first_key == first_key,
                    lookup.is_right(
                        dates_in_months(
                            earlier.add(rows.take(i as int).to_multiset()),
                            first_month@,
                            months_after@,
                        ),
                    ),
            {
                let ghost row = rows[i as int];
                let ghost seen_all = earlier.add(rows.take(i as int).to_multiset());
                let ghost seen = dates_in_months(seen_all, first_month@, months_after@);
                let ghost more_all = earlier.add(rows.take(i + 1).to_multiset());
                proof {
                    assert(rows.take(i + 1) =~= rows.take(i as int).push(row));
                    assert(more_all =~= seen_all.insert(row));
                    assert(is_date_row(row));
                    one_more_date(seen_all, row, first_month@, months_after@);
                }
                let is_in = match (months, date_months.read(i)) {
                    (Some((first, last)), Some(month)) => first <= month && month <= last,
                    _ => false,
                };
                assert(is_in == is_in_months(row[1], first_month@, last_month));
                if is_in {
                    match keys.read(i) {
                        None => {
                            proof {
                                assert(seq![row[0]] =~= seq![Value::Null]);
                                lookup.date_without_key_is_not_found(seen);
                            }
                        },
                        Some(key) => {
                            let place = key as i64 - first_key as i64;
                            if place < 0 || place as u64 >= date_count as u64 {
                                return Err(create_error("a date has a key outside of the lookup"));
                            }
                            let place = place as usize;
                            if lookup.flags[place] != 0 {
                                return Err(
                                    create_error("two dates in the months have the same key"),
                                );
                            }
                            let ghost before = lookup;
                            lookup.flags.set(place, 1);
                            if key < lookup.first_kept {
                                lookup.first_kept = key;
                            }
                            if key > lookup.last_kept {
                                lookup.last_kept = key;
                            }
                            proof {
                                let more = seen.insert(key_row(key as int));
                                assert(seq![row[0]] =~= key_row(key as int));
                                assert(!before.has(key as int));
                                assert(before.knows(key as int, seen));
                                assert forall|other: int| #[trigger] lookup.knows(other, more) by {
                                    assert(before.knows(other, seen));
                                    if other != key {
                                        assert(key_row(other)[0] != key_row(key as int)[0]);
                                        assert(lookup.has(other) == before.has(other));
                                    } else {
                                        assert(lookup.has(other));
                                    }
                                }
                                assert forall|date: Row| #[trigger]
                                    more.count(date) > 0 implies date.len() == 1 && is_key(
                                    date[0],
                                ) by {
                                    if date != key_row(key as int) {
                                        assert(seen.count(date) > 0);
                                    }
                                }
                            }
                        },
                    }
                }
            }
            proof {
                assert(rows.take(rows.len() as int) =~= rows);
            }
        }
        proof {
            assert(batches@.take(batches.len() as int) =~= batches@);
        }
        Ok(lookup)
    }

    /// Whether the date with this key is in the months.
    #[inline(always)]
    pub fn has_date(&self, key: i32) -> (found: bool)
        ensures
            found == self.has(key as int),
    {
        let place = key as i64 - self.first_key as i64;
        if place < 0 || place as u64 >= self.flags.len() as u64 {
            return false;
        }
        self.flags[place as usize] != 0
    }

    /// Publishes a number that no key of a date in the months is below, and one that none is
    /// above, so that a scan can leave out the sales before and after them.
    pub fn publish(&self, bounds: &DateBounds, Ghost(kept): Ghost<Rows>) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            self.is_right(kept),
            bounds.are_of(kept),
    {
        let mut allocator = SlabAllocator::new(false);
        let mut first_key = ColumnBuilder::<i32>::new(&mut allocator, 1);
        first_key.push(&mut allocator, Some(self.first_kept))?;
        let first_key = first_key.finish();
        let mut last_key = ColumnBuilder::<i32>::new(&mut allocator, 1);
        last_key.push(&mut allocator, Some(self.last_kept))?;
        let last_key = last_key.finish();
        proof {
            assert(first_key.values() =~= seq![Value::Integer(self.first_kept as int)]);
            assert(last_key.values() =~= seq![Value::Integer(self.last_kept as int)]);
            assert forall|key: int| #[trigger] kept.count(key_row(key)) > 0 implies self.first_kept
                <= key <= self.last_kept by {
                assert(self.knows(key, kept));
            }
            assert(is_at_most_all(kept)(Value::Integer(self.first_kept as int)));
            assert(is_at_least_all(kept)(Value::Integer(self.last_kept as int)));
        }
        bounds.first.publish_value(first_key);
        bounds.last.publish_value(last_key);
        Ok(())
    }
}

} // verus!
