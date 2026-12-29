//! The week and the days of every date, found by the key of the date without searching.

use super::sale_rows::{
    DAY_COUNT, are_date_rows, are_day_names, date_types, is_date_row, is_only_date_with,
    marks_days,
};
use super::slots::{
    MAX_SLOT_COUNT, find_only_day, find_slot, is_only_day, nothing_is_marked,
    one_more_is_marked, slot_value,
};
use sql_semantics::facts::arrivals::rows_in;
use sql_semantics::facts::row_bags::{rows_of_items, rows_of_one_item_are_among_all};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column::is_marked;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::value::{Row, Rows, Value};
use arrow_array::RecordBatch;
use dispatch::UnaryError;
use planner::types::Type;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The names of the days that have a sum, in the order of the sums.
pub struct DayNames {
    pub names: Vec<Vec<u8>>,
}

fn copy_bytes(bytes: &[u8]) -> (copy: Vec<u8>)
    ensures
        copy@ == bytes@,
{
    let mut copy = Vec::with_capacity(bytes.len());
    for i in 0..bytes.len()
        invariant
            copy@ == bytes@.take(i as int),
    {
        copy.push(bytes[i]);
        assert(bytes@.take(i + 1) =~= bytes@.take(i as int).push(bytes[i as int]));
    }
    assert(bytes@.take(bytes.len() as int) =~= bytes@);
    copy
}

fn are_same_bytes(first: &[u8], second: &[u8]) -> (are_same: bool)
    ensures
        are_same == (first@ == second@),
{
    if first.len() != second.len() {
        return false;
    }
    for i in 0..first.len()
        invariant
            first.len() == second.len(),
            forall|j: int| 0 <= j < i ==> first[j] == second[j],
    {
        if first[i] != second[i] {
            return false;
        }
    }
    assert(first@ =~= second@);
    true
}

impl DayNames {
    /// The names as the plan has them.
    pub open spec fn values(&self) -> Seq<Value> {
        Seq::new(self.names.len() as nat, |k: int| Value::Text(self.names[k]@))
    }

    pub open spec fn is_right(&self) -> bool {
        self.names.len() == DAY_COUNT
    }

    pub proof fn values_are_day_names(&self)
        requires
            self.is_right(),
        ensures
            are_day_names(self.values()),
    {
    }

    /// Reads the names, which are the constants of the query after the first one.
    pub fn read(constants: &RecordBatch) -> (day_names: Self)
        requires
            constants.rows().len() == 1,
            constants.column_types().len() > DAY_COUNT,
            constants.rows()[0].len() > DAY_COUNT,
            forall|k: int|
                1 <= k <= DAY_COUNT ==> (#[trigger] constants.column_types()[k]) == Type::Utf8,
            forall|k: int| 1 <= k <= DAY_COUNT ==> (#[trigger] constants.rows()[0][k]) != Value::Null,
        ensures
            day_names.is_right(),
            day_names.values() == constants.rows()[0].subrange(1, 1 + DAY_COUNT as int),
    {
        let mut names: Vec<Vec<u8>> = Vec::with_capacity(DAY_COUNT);
        for k in 0..DAY_COUNT
            invariant
                constants.rows().len() == 1,
                constants.column_types().len() > DAY_COUNT,
                constants.rows()[0].len() > DAY_COUNT,
                forall|k: int|
                    1 <= k <= DAY_COUNT ==> (#[trigger] constants.column_types()[k]) == Type::Utf8,
                forall|k: int|
                    1 <= k <= DAY_COUNT ==> (#[trigger] constants.rows()[0][k]) != Value::Null,
                names.len() == k,
                forall|j: int|
                    0 <= j < k ==> Value::Text((#[trigger] names[j])@) == constants.rows()[0][j + 1],
        {
            let column = constants.read_column::<&[u8]>(k + 1);
            let name = column.read(0);
            assert(value_or_null(name) == constants.rows()[0][k + 1]);
            match name {
                Some(name) => names.push(copy_bytes(name)),
                None => {
                    assert(false);
                },
            }
        }
        let day_names = DayNames { names };
        assert(day_names.values() =~= constants.rows()[0].subrange(1, 1 + DAY_COUNT as int));
        day_names
    }

    /// Marks each day that has this name.
    pub fn mark_days(&self, name: Option<&[u8]>) -> (marks: u8)
        requires
            self.is_right(),
        ensures
            marks_days(marks, value_or_null(name), self.values()),
    {
        let mut marks = 0u8;
        proof {
            nothing_is_marked();
        }
        if let Some(name) = name {
            for k in 0..DAY_COUNT
                invariant
                    self.is_right(),
                    forall|j: int|
                        0 <= j < k ==> #[trigger] is_marked(marks, j) == (name@ == self.names[j]@),
                    forall|j: int| k <= j < 8 ==> !#[trigger] is_marked(marks, j),
            {
                if are_same_bytes(name, self.names[k].as_slice()) {
                    proof {
                        one_more_is_marked(marks, k as u8);
                    }
                    marks = marks | (1u8 << (k as u8));
                }
            }
        }
        marks
    }
}

/// What the lookup has for a date.
#[derive(Clone, Copy)]
pub struct DateEntry {
    /// False if there is no such date.
    pub is_known: bool,
    pub week_slot: u32,
    /// A mark for each day with the name of this date's day.
    pub day_marks: u8,
    /// The only day that is marked, or 7 if another number of days is.
    pub only_day: u8,
}

/// The entry of every date, by its key.
pub struct DateLookup {
    /// The key of the first entry.
    first_date: i32,
    entries: Vec<DateEntry>,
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

impl DateLookup {
    /// What the lookup has for the date with the key `date`.
    pub closed spec fn entry_of(&self, date: int) -> Option<DateEntry> {
        let i = date - self.first_date;
        if 0 <= i < self.entries.len() && self.entries[i].is_known {
            Some(self.entries[i])
        } else {
            None
        }
    }

    /// The row of the date with the key `date`, if the lookup has an entry for it.
    pub closed spec fn row_of(&self, date: int) -> Row {
        self.rows@[date]
    }

    /// Whether the lookup has what `dates` have for the key `date`: the week and the days of the
    /// only date with that key, or nothing if there is none.
    pub open spec fn knows(&self, date: int, dates: Rows, days: Seq<Value>) -> bool {
        match self.entry_of(date) {
            Some(entry) => {
                let row = self.row_of(date);
                &&& is_only_date_with(dates, row, Value::Integer(date))
                &&& entry.week_slot < MAX_SLOT_COUNT
                &&& row[1] == slot_value(entry.week_slot as int)
                &&& marks_days(entry.day_marks, row[2], days)
                &&& is_only_day(entry.day_marks, entry.only_day)
            },
            None => forall|other: Row| #[trigger]
                dates.count(other) > 0 ==> other[0] != Value::Integer(date),
        }
    }

    pub open spec fn is_right(&self, dates: Rows, days: Seq<Value>) -> bool {
        forall|date: int| #[trigger] self.knows(date, dates, days)
    }

    /// Adding a date without a key changes nothing.
    proof fn date_without_key_is_not_found(&self, dates: Rows, days: Seq<Value>, row: Row)
        requires
            self.is_right(dates, days),
            row[0] == Value::Null,
        ensures
            self.is_right(dates.insert(row), days),
    {
        let more = dates.insert(row);
        assert forall|date: int| #[trigger] self.knows(date, more, days) by {
            assert(self.knows(date, dates, days));
            if let Some(entry) = self.entry_of(date) {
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

    /// Creates the lookup. Fails if two dates have the same key, if the keys are too far apart
    /// for a lookup, or if a week has no slot.
    pub fn create(batches: &[RecordBatch], day_names: &DayNames, dates: Ghost<Rows>) -> (lookup:
        Result<Self, UnaryError>)
        requires
            are_dates_of(batches@, dates@),
            day_names.is_right(),
        ensures
            lookup matches Ok(lookup) ==> lookup.is_right(dates@, day_names.values()),
    {
        let ghost days = day_names.values();
        let ghost nothing = Multiset::<Row>::empty();
        let (first_date, date_count) = match find_date_range(batches) {
            Some((first, last)) => (first, last as i64 - first as i64 + 1),
            None => (0, 0),
        };
        if date_count > MAX_DATE_COUNT {
            return Err(create_error("the keys of the dates are too far apart for a lookup"));
        }
        let date_count = date_count as usize;
        let unknown = DateEntry { is_known: false, week_slot: 0, day_marks: 0, only_day: 7 };
        let mut entries: Vec<DateEntry> = Vec::with_capacity(date_count);
        for i in 0..date_count
            invariant
                !unknown.is_known,
                entries.len() == i,
                forall|j: int| 0 <= j < i ==> !(#[trigger] entries[j]).is_known,
        {
            entries.push(unknown);
        }
        let mut lookup = DateLookup { first_date, entries, rows: Ghost(Map::empty()) };
        assert(lookup.is_right(nothing, days)) by {
            assert forall|date: int| #[trigger] lookup.knows(date, nothing, days) by {
                assert(lookup.entry_of(date) is None);
            }
        }
        assert(batches@.take(0) =~= Seq::empty());
        for b in 0..batches.len()
            invariant
                are_dates_of(batches@, dates@),
                day_names.is_right(),
                days == day_names.values(),
                lookup.entries.len() == date_count,
                lookup.first_date == first_date,
                lookup.is_right(rows_of_items(batches@.take(b as int), rows_in()), days),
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
            let weeks = batch.read_column::<i32>(1);
            let names = batch.read_column::<&[u8]>(2);
            let row_count = batch.count_rows();
            for i in 0..row_count
                invariant
                    are_date_rows(dates@),
                    rows == batch.rows(),
                    rows.to_multiset().subset_of(dates@),
                    row_count == rows.len(),
                    keys@.len() == rows.len(),
                    weeks@.len() == rows.len(),
                    names@.len() == rows.len(),
                    forall|row: int|
                        0 <= row < rows.len() ==> {
                            &&& (#[trigger] rows[row])[0] == value_or_null(keys@[row])
                            &&& rows[row][1] == value_or_null(weeks@[row])
                            &&& rows[row][2] == value_or_null(names@[row])
                        },
                    day_names.is_right(),
                    days == day_names.values(),
                    lookup.entries.len() == date_count,
                    lookup.first_date == first_date,
                    lookup.is_right(earlier.add(rows.take(i as int).to_multiset()), days),
            {
                let ghost row = rows[i as int];
                let ghost seen = earlier.add(rows.take(i as int).to_multiset());
                proof {
                    assert(rows.take(i + 1) =~= rows.take(i as int).push(row));
                    assert(earlier.add(rows.take(i + 1).to_multiset()) =~= seen.insert(row));
                    assert(rows.to_multiset().count(row) > 0);
                    assert(is_date_row(row));
                }
                match keys.read(i) {
                    None => {
                        proof {
                            lookup.date_without_key_is_not_found(seen, days, row);
                        }
                    },
                    Some(key) => {
                        let place = key as i64 - first_date as i64;
                        if place < 0 || place as u64 >= date_count as u64 {
                            return Err(create_error("a date has a key outside of the lookup"));
                        }
                        let place = place as usize;
                        if lookup.entries[place].is_known {
                            return Err(create_error("two dates have the same key"));
                        }
                        let week_slot = find_slot(weeks.read(i))?;
                        let day_marks = day_names.mark_days(names.read(i));
                        let ghost before = lookup;
                        lookup.entries[place] = DateEntry {
                            is_known: true,
                            week_slot: week_slot as u32,
                            day_marks,
                            only_day: find_only_day(day_marks),
                        };
                        lookup.rows = Ghost(before.rows@.insert(key as int, row));
                        proof {
                            let more = seen.insert(row);
                            assert(before.entry_of(key as int) is None);
                            assert(before.knows(key as int, seen, days));
                            assert(seen.count(row) == 0);
                            assert forall|date: int| #[trigger] lookup.knows(date, more, days) by {
                                assert(before.knows(date, seen, days));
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
                                            more.count(other) > 0 && other[0] == Value::Integer(
                                                date,
                                            ) implies other == found by {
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

    /// The entry of the date with this key, or `None` if there is no such date.
    #[inline(always)]
    pub fn find(&self, date: i32) -> (entry: Option<DateEntry>)
        ensures
            entry == self.entry_of(date as int),
    {
        let place = date as i64 - self.first_date as i64;
        if place < 0 || place as u64 >= self.entries.len() as u64 {
            return None;
        }
        let entry = self.entries[place as usize];
        if entry.is_known {
            Some(entry)
        } else {
            None
        }
    }
}

} // verus!
