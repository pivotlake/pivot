//! A table that finds the week and the day of a date by its key, without a hash: the keys of
//! the dates are close together, so there is an entry for every key from the smallest to the
//! largest.

use super::sales_by_day::{are_day_names, date_types, day_class, is_date_row};
use arrow_array::RecordBatch;
use sql_semantics::facts::arrivals::rows_in;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::bytes::are_same_bytes;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;
use vstd::slice::slice_to_vec;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// A table has an entry for each key, so the keys must not be further apart than this.
pub const MAX_DATE_COUNT: usize = 0x40_0000;

/// Every worker has sums for each week, so the weeks must not be further apart than this.
pub const MAX_WEEK_COUNT: usize = 0x1_0000;

/// The seven names of days that the query sums up the sales of.
pub struct DayNames {
    pub names: Vec<Vec<u8>>,
}

impl DayNames {
    pub open spec fn is_right(&self) -> bool {
        self.names.len() == 7
    }

    /// The names as the texts they are in SQL.
    pub open spec fn values(&self) -> Seq<Value> {
        Seq::new(7, |k: int| Value::Text(self.names[k]@))
    }

    pub proof fn values_are_day_names(&self)
        requires
            self.is_right(),
        ensures
            are_day_names(self.values()),
            forall|k: int| 0 <= k < 7 ==> 0 <= day_class(self.values(), #[trigger] self.values()[k]) < 7,
    {
    }

    /// The first of the names that is `name`, or 7 if none is.
    pub fn find_class(&self, name: Option<&[u8]>) -> (class: u8)
        requires
            self.is_right(),
        ensures
            class == day_class(self.values(), value_or_null(name)),
            class <= 7,
    {
        let text = match name {
            Some(text) => text,
            None => {
                return 7;
            },
        };
        for k in 0..7usize
            invariant
                self.is_right(),
                name == Some(text),
                forall|j: int| 0 <= j < k ==> self.values()[j] != Value::Text(text@),
        {
            assert(self.values()[k as int] == Value::Text(self.names[k as int]@));
            if are_same_bytes(text, self.names[k].as_slice()) {
                return k as u8;
            }
        }
        7
    }
}

/// Reads the names from the constants of the query, where they follow its argument.
pub fn read_day_names(constants: &RecordBatch) -> (names: DayNames)
    requires
        constants.rows().len() == 1,
        constants.rows()[0].len() >= 8,
        constants.column_types().len() >= 8,
        forall|k: int|
            1 <= k < 8 ==> (#[trigger] constants.column_types()[k]) == planner::types::Type::Utf8,
        forall|k: int| 1 <= k < 8 ==> (#[trigger] constants.rows()[0][k]) != Value::Null,
    ensures
        names.is_right(),
        names.values() == constants.rows()[0].subrange(1, 8),
{
    let mut names: Vec<Vec<u8>> = Vec::new();
    for k in 0..7usize
        invariant
            constants.rows().len() == 1,
            constants.rows()[0].len() >= 8,
            constants.column_types().len() >= 8,
            forall|k: int|
                1 <= k < 8 ==> (#[trigger] constants.column_types()[k])
                    == planner::types::Type::Utf8,
            forall|k: int| 1 <= k < 8 ==> (#[trigger] constants.rows()[0][k]) != Value::Null,
            names.len() == k,
            forall|j: int|
                0 <= j < k ==> Value::Text((#[trigger] names[j])@) == constants.rows()[0][1 + j],
    {
        assert(constants.column_types()[1 + k as int] == planner::types::Type::Utf8);
        let column = constants.read_column::<&[u8]>(1 + k);
        assert(constants.rows()[0][1 + k as int] == value_or_null(column@[0]));
        let name = column.read(0).unwrap();
        names.push(slice_to_vec(name));
    }
    let names = DayNames { names };
    assert(names.values() =~= constants.rows()[0].subrange(1, 8));
    names
}

/// The weeks that dates are in: `count` weeks from `first` on. Each of them is a group, and so
/// are the dates whose week is NULL. That group is the first one.
#[derive(Clone, Copy)]
pub struct Weeks {
    pub first: i32,
    pub count: usize,
}

impl Weeks {
    pub open spec fn is_right(&self) -> bool {
        &&& self.count <= MAX_WEEK_COUNT
        &&& self.first + self.count <= i32::MAX + 1
    }

    pub open spec fn group_count(&self) -> int {
        self.count + 1
    }

    /// The week of a group.
    pub open spec fn week_of(&self, group: int) -> Value {
        if group == 0 {
            Value::Null
        } else {
            Value::Integer(self.first + group - 1)
        }
    }

    /// The key of a group, which is its week.
    pub open spec fn key_of(&self, group: int) -> Row {
        seq![self.week_of(group)]
    }

    pub proof fn groups_have_their_own_keys(&self, group: int, other: int)
        requires
            self.key_of(group) == self.key_of(other),
        ensures
            group == other,
    {
        assert(self.key_of(group)[0] == self.week_of(group));
        assert(self.key_of(other)[0] == self.week_of(other));
    }

    /// `None` if the week is not one of these.
    pub fn find_group(&self, week: Option<i32>) -> (group: Option<usize>)
        requires
            self.is_right(),
        ensures
            group matches Some(group) ==> group < self.group_count() && self.key_of(group as int)
                == seq![value_or_null(week)],
    {
        match week {
            None => Some(0),
            Some(week) => {
                if week < self.first {
                    return None;
                }
                let past_first = (week as i64 - self.first as i64) as usize;
                if past_first >= self.count {
                    return None;
                }
                Some(past_first + 1)
            },
        }
    }

    pub fn find_week(&self, group: usize) -> (week: Option<i32>)
        requires
            self.is_right(),
            group < self.group_count(),
        ensures
            self.key_of(group as int) == seq![value_or_null(week)],
    {
        if group == 0 {
            None
        } else {
            Some((self.first as i64 + group as i64 - 1) as i32)
        }
    }
}

/// What the table has for one key.
#[derive(Clone, Copy)]
pub struct DateEntry {
    /// Whether a date has the key.
    pub is_date: bool,
    /// The group of the week of the date.
    pub group: u32,
    /// The class of the name of its day, see `day_class`.
    pub day: u8,
}

/// Whether `entry` is for the key `date`, and `row` is the only date with it.
pub open spec fn is_entry_of(
    entry: DateEntry,
    row: Row,
    date: int,
    weeks: Weeks,
    dates: Rows,
    names: Seq<Value>,
) -> bool {
    &&& dates.count(row) == 1
    &&& row[0] == Value::Integer(date)
    &&& entry.group < weeks.group_count()
    &&& weeks.key_of(entry.group as int) == seq![row[1]]
    &&& entry.day == day_class(names, row[2])
}

/// Whether the date `row` has its entry.
pub open spec fn has_entry(first: int, entries: Seq<DateEntry>, rows: Seq<Row>, row: Row) -> bool {
    row[0] matches Value::Integer(date) && first <= date < first + entries.len() && entries[date
        - first].is_date && rows[date - first] == row
}

/// Whether `entries` are the table of `dates`, where `rows[j]` is the date of entry `j`.
pub open spec fn are_entries_of(
    first: int,
    entries: Seq<DateEntry>,
    rows: Seq<Row>,
    weeks: Weeks,
    dates: Rows,
    names: Seq<Value>,
) -> bool {
    &&& rows.len() == entries.len()
    &&& forall|j: int|
        0 <= j < entries.len() && (#[trigger] entries[j]).is_date ==> is_entry_of(
            entries[j],
            rows[j],
            first + j,
            weeks,
            dates,
            names,
        )
    &&& forall|row: Row| #[trigger]
        dates.count(row) > 0 && row[0] != Value::Null ==> has_entry(first, entries, rows, row)
}

/// A date without a key is in no entry.
proof fn add_date_without_key(
    first: int,
    entries: Seq<DateEntry>,
    rows: Seq<Row>,
    weeks: Weeks,
    dates: Rows,
    names: Seq<Value>,
    row: Row,
)
    requires
        are_entries_of(first, entries, rows, weeks, dates, names),
        row[0] == Value::Null,
    ensures
        are_entries_of(first, entries, rows, weeks, dates.insert(row), names),
{
    let all = dates.insert(row);
    assert forall|j: int| 0 <= j < entries.len() && (#[trigger] entries[j]).is_date implies is_entry_of(
        entries[j],
        rows[j],
        first + j,
        weeks,
        all,
        names,
    ) by {
        assert(is_entry_of(entries[j], rows[j], first + j, weeks, dates, names));
        assert(rows[j] != row);
    }
    assert forall|other: Row| #[trigger] all.count(other) > 0 && other[0] != Value::Null implies has_entry(
        first,
        entries,
        rows,
        other,
    ) by {
        assert(dates.count(other) > 0);
    }
}

/// A date whose key has no entry yet gets it.
proof fn add_date_with_key(
    first: int,
    entries: Seq<DateEntry>,
    rows: Seq<Row>,
    weeks: Weeks,
    dates: Rows,
    names: Seq<Value>,
    row: Row,
    index: int,
    entry: DateEntry,
)
    requires
        are_entries_of(first, entries, rows, weeks, dates, names),
        0 <= index < entries.len(),
        !entries[index].is_date,
        row[0] == Value::Integer(first + index),
        entry.is_date,
        entry.group < weeks.group_count(),
        weeks.key_of(entry.group as int) == seq![row[1]],
        entry.day == day_class(names, row[2]),
    ensures
        are_entries_of(
            first,
            entries.update(index, entry),
            rows.update(index, row),
            weeks,
            dates.insert(row),
            names,
        ),
{
    let all = dates.insert(row);
    let new_entries = entries.update(index, entry);
    let new_rows = rows.update(index, row);
    assert forall|j: int|
        0 <= j < new_entries.len() && (#[trigger] new_entries[j]).is_date implies is_entry_of(
        new_entries[j],
        new_rows[j],
        first + j,
        weeks,
        all,
        names,
    ) by {
        if j == index {
            if dates.count(row) > 0 {
                assert(has_entry(first, entries, rows, row));
            }
        } else {
            assert(entries[j].is_date);
            assert(is_entry_of(entries[j], rows[j], first + j, weeks, dates, names));
            assert(rows[j] != row);
        }
    }
    assert forall|other: Row| #[trigger] all.count(other) > 0 && other[0] != Value::Null implies has_entry(
        first,
        new_entries,
        new_rows,
        other,
    ) by {
        if other != row {
            assert(dates.count(other) > 0);
            assert(has_entry(first, entries, rows, other));
        }
    }
}

/// Whether `batches` have all `dates`, in their three columns.
pub open spec fn are_date_batches(batches: Seq<RecordBatch>, dates: Rows) -> bool {
    &&& rows_of_items(batches, rows_in()) == dates
    &&& forall|b: int|
        0 <= b < batches.len() ==> (#[trigger] batches[b]).column_types() == date_types()
    &&& forall|row: Row| #[trigger] dates.count(row) > 0 ==> is_date_row(row)
}

/// The smallest and the largest integer in a column of the batches, if there is one.
fn find_range(batches: &[RecordBatch], column: usize) -> (range: Option<(i32, i32)>)
    requires
        column < 2,
        forall|b: int|
            0 <= b < batches.len() ==> (#[trigger] batches[b]).column_types() == date_types(),
    ensures
        range matches Some((smallest, largest)) ==> smallest <= largest,
{
    let mut range: Option<(i32, i32)> = None;
    for b in 0..batches.len()
        invariant
            column < 2,
            forall|b: int|
                0 <= b < batches.len() ==> (#[trigger] batches[b]).column_types() == date_types(),
            range matches Some((smallest, largest)) ==> smallest <= largest,
    {
        let batch = &batches[b];
        assert(batch.column_types() == date_types());
        let values = batch.read_column::<i32>(column);
        let row_count = batch.count_rows();
        for i in 0..row_count
            invariant
                values@.len() == row_count,
                range matches Some((smallest, largest)) ==> smallest <= largest,
        {
            if let Some(value) = values.read(i) {
                range = match range {
                    Some((smallest, largest)) => Some(
                        (
                            if value < smallest {
                                value
                            } else {
                                smallest
                            },
                            if value > largest {
                                value
                            } else {
                                largest
                            },
                        ),
                    ),
                    None => Some((value, value)),
                };
            }
        }
    }
    range
}

/// Finds the week and the day of a date by its key.
pub struct DateLookup {
    /// The key of the first entry.
    first: i32,
    entries: Vec<DateEntry>,
    weeks: Weeks,
    /// The date of each entry that has one.
    rows: Ghost<Seq<Row>>,
}

impl DateLookup {
    pub closed spec fn weeks(&self) -> Weeks {
        self.weeks
    }

    pub closed spec fn is_right(&self, dates: Rows, names: Seq<Value>) -> bool {
        &&& self.weeks.is_right()
        &&& self.first + self.entries.len() <= i32::MAX + 1
        &&& forall|row: Row| #[trigger] dates.count(row) > 0 ==> is_date_row(row)
        &&& are_entries_of(
            self.first as int,
            self.entries@,
            self.rows@,
            self.weeks,
            dates,
            names,
        )
    }

    pub fn get_weeks(&self) -> (weeks: Weeks)
        ensures
            weeks == self.weeks(),
    {
        self.weeks
    }

    pub proof fn weeks_are_right(&self, dates: Rows, names: Seq<Value>)
        requires
            self.is_right(dates, names),
        ensures
            self.weeks().is_right(),
            forall|row: Row| #[trigger] dates.count(row) > 0 ==> is_date_row(row),
    {
    }

    /// The table of `dates`, which are the rows of `batches`. `None` if two dates have the same
    /// key, or if the keys or the weeks are too far apart for a table.
    pub fn create(batches: &[RecordBatch], names: &DayNames, dates: Ghost<Rows>) -> (lookup:
        Option<Self>)
        requires
            are_date_batches(batches@, dates@),
            names.is_right(),
        ensures
            lookup matches Some(lookup) ==> lookup.is_right(dates@, names.values()),
    {
        let (first, date_count) = match find_range(batches, 0) {
            Some((smallest, largest)) => {
                let count = largest as i64 - smallest as i64 + 1;
                if count > MAX_DATE_COUNT as i64 {
                    return None;
                }
                (smallest, count as usize)
            },
            None => (0, 0),
        };
        let weeks = match find_range(batches, 1) {
            Some((smallest, largest)) => {
                let count = largest as i64 - smallest as i64 + 1;
                if count > MAX_WEEK_COUNT as i64 {
                    return None;
                }
                Weeks { first: smallest, count: count as usize }
            },
            None => Weeks { first: 0, count: 0 },
        };
        let no_date = DateEntry { is_date: false, group: 0, day: 0 };
        let mut entries: Vec<DateEntry> = Vec::with_capacity(date_count);
        for j in 0..date_count
            invariant
                !no_date.is_date,
                entries.len() == j,
                forall|k: int| 0 <= k < j ==> !(#[trigger] entries[k]).is_date,
        {
            entries.push(no_date);
        }
        let ghost names_values = names.values();
        let ghost mut rows = Seq::new(date_count as nat, |j: int| Seq::<Value>::empty());
        let ghost mut seen = Multiset::<Row>::empty();
        assert(batches@.take(0) =~= Seq::<RecordBatch>::empty());
        for b in 0..batches.len()
            invariant
                are_date_batches(batches@, dates@),
                names.is_right(),
                names_values == names.values(),
                weeks.is_right(),
                entries.len() == date_count,
                first + date_count <= i32::MAX + 1,
                seen == rows_of_items(batches@.take(b as int), rows_in()),
                are_entries_of(first as int, entries@, rows, weeks, seen, names_values),
        {
            let batch = &batches[b];
            let ghost batch_rows = batch.rows();
            let ghost seen_before = seen;
            proof {
                assert(batches@.take(b + 1).drop_last() =~= batches@.take(b as int));
                assert(batches@.take(b + 1).last() == batches@[b as int]);
                assert(batch.column_types() == date_types());
                assert(batch_rows.take(0) =~= Seq::<Row>::empty());
                assert(seen_before.add(batch_rows.take(0).to_multiset()) =~= seen_before);
            }
            let keys = batch.read_column::<i32>(0);
            let week_values = batch.read_column::<i32>(1);
            let day_names = batch.read_column::<&[u8]>(2);
            let row_count = batch.count_rows();
            for i in 0..row_count
                invariant
                    names.is_right(),
                    names_values == names.values(),
                    weeks.is_right(),
                    entries.len() == date_count,
                    first + date_count <= i32::MAX + 1,
                    row_count == batch_rows.len(),
                    keys@.len() == row_count,
                    week_values@.len() == row_count,
                    day_names@.len() == row_count,
                    forall|j: int|
                        0 <= j < row_count ==> {
                            &&& (#[trigger] batch_rows[j])[0] == value_or_null(keys@[j])
                            &&& batch_rows[j][1] == value_or_null(week_values@[j])
                            &&& batch_rows[j][2] == value_or_null(day_names@[j])
                        },
                    seen == seen_before.add(batch_rows.take(i as int).to_multiset()),
                    are_entries_of(first as int, entries@, rows, weeks, seen, names_values),
            {
                let ghost row = batch_rows[i as int];
                let ghost seen_earlier = seen;
                proof {
                    assert(batch_rows.take(i + 1) =~= batch_rows.take(i as int).push(row));
                    seen = seen_earlier.insert(row);
                    assert(seen =~= seen_before.add(batch_rows.take(i + 1).to_multiset()));
                }
                match keys.read(i) {
                    Some(key) => {
                        if key < first {
                            return None;
                        }
                        let index = (key as i64 - first as i64) as usize;
                        if index >= date_count {
                            return None;
                        }
                        if entries[index].is_date {
                            return None;
                        }
                        let Some(group) = weeks.find_group(week_values.read(i)) else {
                            return None;
                        };
                        let day = names.find_class(day_names.read(i));
                        let entry = DateEntry { is_date: true, group: group as u32, day };
                        proof {
                            add_date_with_key(
                                first as int,
                                entries@,
                                rows,
                                weeks,
                                seen_earlier,
                                names_values,
                                row,
                                index as int,
                                entry,
                            );
                            rows = rows.update(index as int, row);
                        }
                        entries[index] = entry;
                    },
                    None => {
                        proof {
                            add_date_without_key(
                                first as int,
                                entries@,
                                rows,
                                weeks,
                                seen_earlier,
                                names_values,
                                row,
                            );
                        }
                    },
                }
            }
            proof {
                assert(batch_rows.take(batch_rows.len() as int) =~= batch_rows);
            }
        }
        assert(batches@.take(batches.len() as int) =~= batches@);
        Some(DateLookup { first, entries, weeks, rows: Ghost(rows) })
    }

    /// The entry of the only date with the key `date`, and that date. `None` if no date has it.
    pub fn find(&self, date: i32, dates: Ghost<Rows>, names: Ghost<Seq<Value>>) -> (found: (
        Option<DateEntry>,
        Ghost<Row>,
    ))
        requires
            self.is_right(dates@, names@),
        ensures
            match found.0 {
                Some(entry) => {
                    let row = found.1@;
                    &&& is_entry_of(entry, row, date as int, self.weeks(), dates@, names@)
                    &&& forall|other: Row| #[trigger]
                        dates@.count(other) > 0 && other[0] == Value::Integer(date as int)
                            ==> other == row
                },
                None => forall|other: Row| #[trigger]
                    dates@.count(other) > 0 ==> other[0] != Value::Integer(date as int),
            },
    {
        let ghost no_row = Seq::<Value>::empty();
        proof {
            assert forall|other: Row| #[trigger]
                dates@.count(other) > 0 && other[0] == Value::Integer(
                    date as int,
                ) implies has_entry(self.first as int, self.entries@, self.rows@, other) by {}
        }
        if date < self.first {
            return (None, Ghost(no_row));
        }
        let index = (date as i64 - self.first as i64) as usize;
        if index >= self.entries.len() {
            return (None, Ghost(no_row));
        }
        let entry = self.entries[index];
        if entry.is_date {
            (Some(entry), Ghost(self.rows@[index as int]))
        } else {
            (None, Ghost(no_row))
        }
    }
}

} // verus!
