//! Which of the three quarters whose sums are read each date is in, found by the key of the date
//! without searching.

use super::date_bounds::{is_at_least_all, is_at_most_all};
use super::sale_rows::{
    QuarterChoice, are_date_rows, date_is_in_year_and_quarters, date_types, is_date_row,
    is_in_one_of, is_only_date_with,
};
use arrow_array::RecordBatch;
use dispatch::UnaryError;
use sql_semantics::facts::arrivals::rows_in;
use sql_semantics::facts::row_bags::{rows_of_items, rows_of_one_item_are_among_all};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// For every date in one of the three quarters, which of them it is in, by its key.
pub struct QuarterLookup {
    /// The key of the first entry.
    first_date: i32,
    /// 0 for a date that is in none of the quarters, or that there is not, and otherwise 1, 2
    /// or 3.
    entries: Vec<u8>,
    /// The row of each date that has an entry.
    rows: Ghost<Map<int, Row>>,
}

/// How many entries a lookup can have. Each worker has its own.
const MAX_DATE_COUNT: i64 = 16_777_216;

/// Whether these are batches with all `dates`.
pub open spec fn are_dates_of(batches: Seq<RecordBatch>, dates: Rows) -> bool {
    &&& forall|b: int| 0 <= b < batches.len() ==> (#[trigger] batches[b]).column_types() == date_types()
    &&& rows_of_items(batches, rows_in()) == dates
    &&& are_date_rows(dates)
}

/// The smallest and the largest key of a date, or `None` if no date has a key.
fn find_date_range(batches: &[RecordBatch]) -> (range: Option<(i32, i32)>)
    requires
        forall|b: int| 0 <= b < batches.len() ==> (#[trigger] batches[b]).column_types() == date_types(),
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

impl QuarterLookup {
    /// Which quarter the date with the key `date` is in, counted from 0.
    pub closed spec fn entry_of(&self, date: int) -> Option<int> {
        let i = date - self.first_date;
        if 0 <= i < self.entries.len() && 1 <= self.entries[i] <= 3 {
            Some(self.entries[i] - 1)
        } else {
            None
        }
    }

    /// The row of the date with the key `date`, if the lookup has an entry for it.
    pub closed spec fn row_of(&self, date: int) -> Row {
        self.rows@[date]
    }

    /// Whether the lookup has what `dates` have for the key `date`: the quarter of the only
    /// date with that key, or nothing if there is none.
    pub open spec fn knows(&self, date: int, dates: Rows, quarters: Seq<Value>) -> bool {
        match self.entry_of(date) {
            Some(quarter) => {
                let row = self.row_of(date);
                &&& is_only_date_with(dates, row, Value::Integer(date))
                &&& 0 <= quarter < 3
                &&& row[1] == quarters[quarter]
            },
            None => forall|other: Row| #[trigger]
                dates.count(other) > 0 ==> other[0] != Value::Integer(date),
        }
    }

    pub open spec fn is_right(&self, dates: Rows, quarters: Seq<Value>) -> bool {
        forall|date: int| #[trigger] self.knows(date, dates, quarters)
    }

    /// Whether the key of every entry is one that a date can have.
    pub closed spec fn has_keys_of_dates(&self) -> bool {
        self.first_date + self.entries.len() <= i32::MAX + 1
    }

    /// Adding a date without a key changes nothing.
    proof fn date_without_key_is_not_found(&self, dates: Rows, quarters: Seq<Value>, row: Row)
        requires
            self.is_right(dates, quarters),
            row[0] == Value::Null,
        ensures
            self.is_right(dates.insert(row), quarters),
    {
        let more = dates.insert(row);
        assert forall|date: int| #[trigger] self.knows(date, more, quarters) by {
            assert(self.knows(date, dates, quarters));
            if let Some(quarter) = self.entry_of(date) {
                let found = self.row_of(date);
                assert(found != row);
                assert forall|other: Row| #[trigger]
                    more.count(other) > 0 && other[0] == Value::Integer(date) implies other
                    == found by {
                    assert(dates.count(other) > 0);
                }
            } else {
                assert forall|other: Row| #[trigger] more.count(other) > 0 implies other[0]
                    != Value::Integer(date) by {
                    if other != row {
                        assert(dates.count(other) > 0);
                    }
                }
            }
        }
    }

    /// Creates the lookup of the dates that `choice` chooses for the quarters whose sums are
    /// read. Fails if two of them have the same key, or if the keys are too far apart for a
    /// lookup.
    pub fn create(batches: &[RecordBatch], choice: QuarterChoice, all_dates: Ghost<Rows>) -> (lookup:
        Result<Self, UnaryError>)
        requires
            are_dates_of(batches@, all_dates@),
        ensures
            lookup matches Ok(lookup) ==> {
                &&& lookup.is_right(choice.read_dates(all_dates@), choice.read_values())
                &&& lookup.has_keys_of_dates()
            },
    {
        let ghost quarter_values = choice.read_values();
        let ghost nothing = Multiset::<Row>::empty();
        let (first_date, date_count) = match find_date_range(batches) {
            Some((first, last)) => (first, last as i64 - first as i64 + 1),
            None => (0, 0),
        };
        if date_count > MAX_DATE_COUNT {
            return Err(create_error("the keys of the dates are too far apart for a lookup"));
        }
        let date_count = date_count as usize;
        assert(first_date + date_count <= i32::MAX + 1);
        let mut entries: Vec<u8> = Vec::with_capacity(date_count);
        for i in 0..date_count
            invariant
                entries.len() == i,
                forall|j: int| 0 <= j < i ==> #[trigger] entries[j] == 0,
        {
            entries.push(0);
        }
        let mut lookup = QuarterLookup { first_date, entries, rows: Ghost(Map::empty()) };
        let ghost none_kept = choice.read_dates(nothing);
        assert(lookup.is_right(none_kept, quarter_values)) by {
            assert forall|date: int| #[trigger] lookup.knows(date, none_kept, quarter_values) by {
                assert(lookup.entry_of(date) is None);
            }
        }
        assert(batches@.take(0) =~= Seq::empty());
        for b in 0..batches.len()
            invariant
                are_dates_of(batches@, all_dates@),
                quarter_values == choice.read_values(),
                lookup.entries.len() == date_count,
                lookup.first_date == first_date,
                first_date + date_count <= i32::MAX + 1,
                lookup.is_right(
                    choice.read_dates(rows_of_items(batches@.take(b as int), rows_in())),
                    quarter_values,
                ),
        {
            let batch = &batches[b];
            let ghost rows = batch.rows();
            let ghost earlier = rows_of_items(batches@.take(b as int), rows_in());
            proof {
                assert(batches@.take(b + 1).drop_last() =~= batches@.take(b as int));
                assert(batches@.take(b + 1).last() == batches[b as int]);
                rows_of_one_item_are_among_all(batches@, b as int, rows_in());
                assert(rows.take(0) =~= Seq::empty());
                assert(earlier.add(rows.take(0).to_multiset()) =~= earlier);
            }
            let keys = batch.read_column::<i32>(0);
            let date_quarters = batch.read_column::<i32>(1);
            let date_years = batch.read_column::<i32>(2);
            let row_count = batch.count_rows();
            for i in 0..row_count
                invariant
                    are_date_rows(all_dates@),
                    quarter_values == choice.read_values(),
                    rows == batch.rows(),
                    rows.to_multiset().subset_of(all_dates@),
                    row_count == rows.len(),
                    keys@.len() == rows.len(),
                    date_quarters@.len() == rows.len(),
                    date_years@.len() == rows.len(),
                    forall|row: int|
                        0 <= row < rows.len() ==> {
                            &&& (#[trigger] rows[row])[0] == value_or_null(keys@[row])
                            &&& rows[row][1] == value_or_null(date_quarters@[row])
                            &&& rows[row][2] == value_or_null(date_years@[row])
                        },
                    lookup.entries.len() == date_count,
                    lookup.first_date == first_date,
                    first_date + date_count <= i32::MAX + 1,
                    lookup.is_right(
                        choice.read_dates(earlier.add(rows.take(i as int).to_multiset())),
                        quarter_values,
                    ),
            {
                let ghost row = rows[i as int];
                let ghost seen_all = earlier.add(rows.take(i as int).to_multiset());
                let ghost seen = choice.read_dates(seen_all);
                let ghost more_all = earlier.add(rows.take(i + 1).to_multiset());
                let ghost more = choice.read_dates(more_all);
                let ghost is_read = choice.read_dates(Multiset::singleton(row)).count(row) > 0;
                proof {
                    assert(rows.take(i + 1) =~= rows.take(i as int).push(row));
                    assert(more_all =~= seen_all.insert(row));
                    assert(rows.to_multiset().count(row) > 0);
                    assert(is_date_row(row));
                    date_is_in_year_and_quarters(
                        row,
                        choice.year_value(),
                        choice.allowed_values(),
                    );
                    let one = Multiset::singleton(row);
                    assert(choice.allowed_dates(more_all) =~= choice.allowed_dates(seen_all).add(
                        choice.allowed_dates(one),
                    ));
                    assert(more =~= seen.add(choice.read_dates(one)));
                    if is_read {
                        assert(choice.read_dates(one) =~= one);
                        assert(more =~= seen.insert(row));
                    } else {
                        assert(choice.read_dates(one) =~= Multiset::<Row>::empty());
                        assert(more =~= seen);
                    }
                }
                let quarter = match (choice.year, date_years.read(i), date_quarters.read(i)) {
                    (Some(year), Some(date_year), Some(quarter)) => if date_year == year && (quarter
                        == choice.allowed.0 || quarter == choice.allowed.1 || quarter
                        == choice.allowed.2) {
                        if quarter == choice.read.0 {
                            1u8
                        } else if quarter == choice.read.1 {
                            2u8
                        } else if quarter == choice.read.2 {
                            3u8
                        } else {
                            0u8
                        }
                    } else {
                        0u8
                    },
                    _ => 0u8,
                };
                proof {
                    let one = Multiset::singleton(row);
                    let is_in_read = is_in_one_of(quarter_values)(row);
                    if quarter != 0 {
                        assert(row[1] == quarter_values[quarter - 1]);
                        assert(is_in_read);
                        assert(choice.allowed_dates(one).count(row) == 1);
                        assert(choice.read_dates(one).count(row) == 1);
                    } else {
                        if is_in_read {
                            let i = choose|i: int|
                                0 <= i < quarter_values.len() && row[1]
                                    == #[trigger] quarter_values[i];
                            assert(i == 0 || i == 1 || i == 2);
                        }
                        assert(choice.read_dates(one) =~= Multiset::<Row>::empty());
                    }
                }
                if quarter != 0 {
                    assert(is_read);
                    assert(row[1] == quarter_values[quarter - 1]);
                    match keys.read(i) {
                        None => {
                            proof {
                                lookup.date_without_key_is_not_found(seen, quarter_values, row);
                            }
                        },
                        Some(key) => {
                            let place = key as i64 - first_date as i64;
                            if place < 0 || place as u64 >= date_count as u64 {
                                return Err(create_error("a date has a key outside of the lookup"));
                            }
                            let place = place as usize;
                            if lookup.entries[place] != 0 {
                                return Err(create_error("two dates have the same key"));
                            }
                            let ghost before = lookup;
                            lookup.entries[place] = quarter;
                            lookup.rows = Ghost(before.rows@.insert(key as int, row));
                            proof {
                                assert(before.entry_of(key as int) is None);
                                assert(before.knows(key as int, seen, quarter_values));
                                assert(seen.count(row) == 0);
                                assert forall|date: int| #[trigger]
                                    lookup.knows(date, more, quarter_values) by {
                                    assert(before.knows(date, seen, quarter_values));
                                    if date == key {
                                        assert forall|other: Row| #[trigger]
                                            more.count(other) > 0 && other[0] == Value::Integer(
                                                date,
                                            ) implies other == row by {
                                            if other != row {
                                                assert(seen.count(other) > 0);
                                            }
                                        }
                                    } else {
                                        assert(lookup.entry_of(date) == before.entry_of(date));
                                        assert(lookup.row_of(date) == before.row_of(date));
                                        if let Some(entry) = before.entry_of(date) {
                                            let found = before.row_of(date);
                                            assert(found != row);
                                            assert forall|other: Row| #[trigger]
                                                more.count(other) > 0 && other[0]
                                                    == Value::Integer(date) implies other
                                                == found by {
                                                assert(seen.count(other) > 0);
                                            }
                                        } else {
                                            assert forall|other: Row| #[trigger]
                                                more.count(other) > 0 implies other[0]
                                                != Value::Integer(date) by {
                                                if other != row {
                                                    assert(seen.count(other) > 0);
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        },
                    }
                } else {
                    assert(!is_read);
                }
            }
            proof {
                assert(rows.take(rows.len() as int) =~= rows);
            }
        }
        proof {
            assert(batches@.take(batches.len() as int) =~= batches@);
        }
        assert(lookup.has_keys_of_dates());
        Ok(lookup)
    }

    /// A number that no key of a date in the lookup is below, and one that none is above. The
    /// first is above the second if there is no such date.
    pub fn find_key_range(&self, Ghost(dates): Ghost<Rows>, Ghost(quarters): Ghost<Seq<Value>>) -> (range: (
        i32,
        i32,
    ))
        requires
            self.is_right(dates, quarters),
            self.has_keys_of_dates(),
        ensures
            is_at_most_all(dates)(Value::Integer(range.0 as int)),
            is_at_least_all(dates)(Value::Integer(range.1 as int)),
    {
        let entry_count = self.entries.len();
        let mut first_place = 0;
        while first_place < entry_count && self.entries[first_place] == 0
            invariant
                entry_count == self.entries.len(),
                first_place <= entry_count,
                forall|i: int| 0 <= i < first_place ==> #[trigger] self.entries[i] == 0,
            decreases entry_count - first_place,
        {
            first_place += 1;
        }
        if first_place == entry_count {
            proof {
                assert forall|date: Row| #[trigger] dates.count(date) > 0 implies !(date[0] is Integer) by {
                    if date[0] is Integer {
                        let key = date[0]->Integer_0;
                        assert(self.knows(key, dates, quarters));
                        assert(self.entry_of(key) is None);
                        assert(date[0] == Value::Integer(key));
                    }
                }
            }
            return (i32::MAX, i32::MIN);
        }
        let mut last_place = entry_count - 1;
        while self.entries[last_place] == 0
            invariant
                entry_count == self.entries.len(),
                first_place <= last_place < entry_count,
                self.entries[first_place as int] != 0,
                forall|i: int| last_place < i < entry_count ==> #[trigger] self.entries[i] == 0,
            decreases last_place,
        {
            last_place -= 1;
        }
        let first_key = (self.first_date as i64 + first_place as i64) as i32;
        let last_key = (self.first_date as i64 + last_place as i64) as i32;
        proof {
            assert forall|date: Row| #[trigger] dates.count(date) > 0 && date[0] is Integer implies first_key
                <= date[0]->Integer_0 <= last_key by {
                let key = date[0]->Integer_0;
                assert(self.knows(key, dates, quarters));
                assert(date[0] == Value::Integer(key));
                assert(self.entry_of(key) is Some);
                let place = key - self.first_date;
                assert(self.entries[place] != 0);
            }
        }
        (first_key, last_key)
    }

    /// Which quarter the date with this key is in, or `None` if it is in none of the three.
    #[inline(always)]
    pub fn find(&self, date: i32) -> (quarter: Option<u8>)
        ensures
            match quarter {
                Some(quarter) => self.entry_of(date as int) == Some(quarter as int),
                None => self.entry_of(date as int) is None,
            },
    {
        let place = date as i64 - self.first_date as i64;
        if place < 0 || place as u64 >= self.entries.len() as u64 {
            return None;
        }
        let entry = self.entries[place as usize];
        if entry >= 1 && entry <= 3 {
            Some(entry - 1)
        } else {
            None
        }
    }
}

} // verus!
