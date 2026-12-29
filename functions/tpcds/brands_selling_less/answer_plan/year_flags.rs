//! Which of the two years a date is in, found by its key without searching.

use super::date_bounds::{is_at_least_all, is_at_most_all};
use super::key_table::{
    KeyEntry, KeyTable, entries_have_their_own_keys, entry_is_found, find_entry_with, has_entry,
    have_numbers,
};
use super::tables::{are_date_rows, are_tables_of, date_types, is_date_row, rows_of_width};
use super::wanted::{flag_of_year, have_one_year_per_key, is_date_in};
use arrow_array::RecordBatch;
use dispatch::UnaryError;
use sql_semantics::facts::row_bags::{rows_of_items, rows_of_one_item_are_among_all};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether the two years are what the plan has for them: the later one and the one before
/// it. There are none if the later one is NULL.
pub open spec fn are_years_of(years: Option<(i32, i32)>, values: Seq<Value>) -> bool {
    &&& values.len() == 2
    &&& match years {
        Some((later, earlier)) => values[0] == Value::Integer(later as int) && values[1]
            == Value::Integer(earlier as int),
        None => values[0] == Value::Null && values[1] == Value::Null,
    }
}

/// Whether a date is in one of the two years.
pub open spec fn is_in_years(years: Seq<Value>) -> spec_fn(Row) -> bool {
    |date: Row| flag_of_year(date[1], years) is Some
}

/// The dates of the two years.
pub open spec fn dates_in_years(dates: Rows, years: Seq<Value>) -> Rows {
    dates.filter(is_in_years(years))
}

/// Whether every entry has the key of a date and one more than the flag of its year.
pub open spec fn lists_only_dates(entries: Seq<KeyEntry>, dates: Rows, years: Seq<Value>) -> bool {
    forall|j: int|
        0 <= j < entries.len() ==> {
            &&& 1 <= (#[trigger] entries[j]).number <= 2
            &&& i32::MIN <= entries[j].key <= i32::MAX
            &&& is_date_in(dates, years, Value::Integer(entries[j].key as int), entries[j].number - 1)
        }
}

/// Whether a date of the two years with a key has an entry.
pub open spec fn is_date_listed(entries: Seq<KeyEntry>, date: Row, years: Seq<Value>) -> bool {
    date[0] is Integer && flag_of_year(date[1], years) is Some ==> has_entry(
        entries,
        entries.len() as int,
        date[0]->Integer_0,
        (flag_of_year(date[1], years)->Some_0 + 1) as u16,
    )
}

/// Whether every one of `dates` that is in the two years and has a key has an entry.
pub open spec fn lists_all_dates(entries: Seq<KeyEntry>, dates: Rows, years: Seq<Value>) -> bool {
    forall|date: Row|
        #![trigger dates.count(date)]
        dates.count(date) > 0 ==> is_date_listed(entries, date, years)
}

/// A date with an entry still has it when there is one more entry.
proof fn listed_dates_stay_listed(
    entries: Seq<KeyEntry>,
    entry: KeyEntry,
    date: Row,
    years: Seq<Value>,
)
    requires
        is_date_listed(entries, date, years),
    ensures
        is_date_listed(entries.push(entry), date, years),
{
    if date[0] is Integer && flag_of_year(date[1], years) is Some {
        let key = date[0]->Integer_0;
        let number = (flag_of_year(date[1], years)->Some_0 + 1) as u16;
        let j = choose|j: int|
            0 <= j < entries.len() && (#[trigger] entries[j]).key == key && entries[j].number
                == number;
        let more = entries.push(entry);
        assert(more[j].key == key && more[j].number == number);
    }
}

/// One more date, with an entry if it is in the two years and has a key.
proof fn one_more_date_is_listed(
    entries: Seq<KeyEntry>,
    more: Seq<KeyEntry>,
    seen: Rows,
    years: Seq<Value>,
    date: Row,
)
    requires
        lists_all_dates(entries, seen, years),
        is_date_listed(more, date, years),
        more == entries || exists|entry: KeyEntry| more == entries.push(entry),
    ensures
        lists_all_dates(more, seen.insert(date), years),
{
    assert forall|other: Row|
        #![trigger seen.insert(date).count(other)]
        seen.insert(date).count(other) > 0 implies is_date_listed(more, other, years) by {
        if other != date {
            assert(seen.count(other) > 0);
            if more != entries {
                let entry = choose|entry: KeyEntry| more == entries.push(entry);
                listed_dates_stay_listed(entries, entry, other, years);
            }
        }
    }
}

/// One more entry for a date.
proof fn one_more_entry_is_of_a_date(
    entries: Seq<KeyEntry>,
    dates: Rows,
    years: Seq<Value>,
    entry: KeyEntry,
)
    requires
        lists_only_dates(entries, dates, years),
        1 <= entry.number <= 2,
        i32::MIN <= entry.key <= i32::MAX,
        is_date_in(dates, years, Value::Integer(entry.key as int), entry.number - 1),
    ensures
        lists_only_dates(entries.push(entry), dates, years),
{
    let more = entries.push(entry);
    assert forall|j: int| 0 <= j < more.len() implies {
        &&& 1 <= (#[trigger] more[j]).number <= 2
        &&& i32::MIN <= more[j].key <= i32::MAX
        &&& is_date_in(dates, years, Value::Integer(more[j].key as int), more[j].number - 1)
    } by {
        if j < entries.len() {
            assert(more[j] == entries[j]);
        }
    }
}

/// Adds an entry for each date of a batch that is in the two years and has a key.
fn list_dates_of_batch(
    batch: &RecordBatch,
    years: Option<(i32, i32)>,
    entries: &mut Vec<KeyEntry>,
    Ghost(dates): Ghost<Rows>,
    Ghost(earlier): Ghost<Rows>,
    Ghost(year_values): Ghost<Seq<Value>>,
)
    requires
        batch.column_types() == date_types(),
        are_date_rows(dates),
        batch.rows().to_multiset().subset_of(dates),
        are_years_of(years, year_values),
        lists_only_dates(old(entries)@, dates, year_values),
        lists_all_dates(old(entries)@, earlier, year_values),
    ensures
        lists_only_dates(final(entries)@, dates, year_values),
        lists_all_dates(final(entries)@, earlier.add(batch.rows().to_multiset()), year_values),
{
    let ghost rows = batch.rows();
    let keys = batch.read_column::<i32>(0);
    let date_years = batch.read_column::<i32>(1);
    let row_count = batch.count_rows();
    proof {
        assert(rows.take(0) =~= Seq::empty());
        assert(earlier.add(rows.take(0).to_multiset()) =~= earlier);
    }
    for i in 0..row_count
        invariant
            are_date_rows(dates),
            are_years_of(years, year_values),
            rows == batch.rows(),
            rows.to_multiset().subset_of(dates),
            row_count == rows.len(),
            keys@.len() == rows.len(),
            date_years@.len() == rows.len(),
            forall|row: int|
                0 <= row < rows.len() ==> {
                    &&& (#[trigger] rows[row])[0] == value_or_null(keys@[row])
                    &&& rows[row][1] == value_or_null(date_years@[row])
                },
            lists_only_dates(entries@, dates, year_values),
            lists_all_dates(entries@, earlier.add(rows.take(i as int).to_multiset()), year_values),
    {
        let ghost row = rows[i as int];
        let ghost seen = earlier.add(rows.take(i as int).to_multiset());
        let ghost listed = entries@;
        proof {
            assert(rows.take(i + 1) =~= rows.take(i as int).push(row));
            assert(earlier.add(rows.take(i + 1).to_multiset()) =~= seen.insert(row));
            assert(rows.to_multiset().count(row) > 0);
            assert(dates.count(row) > 0);
            assert(is_date_row(row));
        }
        let number = match (years, date_years.read(i)) {
            (Some((later, earlier_year)), Some(year)) => if year == later {
                1u16
            } else if year == earlier_year {
                2u16
            } else {
                0u16
            },
            _ => 0u16,
        };
        assert(flag_of_year(row[1], year_values) == if number > 0 {
            Some(number - 1)
        } else {
            None
        });
        match keys.read(i) {
            Some(key) if number > 0 => {
                let entry = KeyEntry { key: key as i64, number };
                entries.push(entry);
                proof {
                    assert(is_date_in(dates, year_values, Value::Integer(key as int), number - 1));
                    one_more_entry_is_of_a_date(listed, dates, year_values, entry);
                    assert(entries@[listed.len() as int].key == key && entries@[listed.len() as int].number
                        == number);
                    assert(is_date_listed(entries@, row, year_values));
                    one_more_date_is_listed(listed, entries@, seen, year_values, row);
                }
            },
            _ => {
                proof {
                    assert(is_date_listed(listed, row, year_values));
                    one_more_date_is_listed(listed, listed, seen, year_values, row);
                }
            },
        }
    }
    proof {
        assert(rows.take(rows.len() as int) =~= rows);
    }
}

/// Makes an entry for each date of the two years that has a key.
fn list_year_dates(
    batches: &[RecordBatch],
    years: Option<(i32, i32)>,
    Ghost(items): Ghost<Rows>,
    Ghost(dates): Ghost<Rows>,
    Ghost(year_values): Ghost<Seq<Value>>,
) -> (entries: Vec<KeyEntry>)
    requires
        are_tables_of(batches@, items, dates),
        are_years_of(years, year_values),
    ensures
        lists_only_dates(entries@, dates, year_values),
        lists_all_dates(entries@, dates, year_values),
{
    let mut entries: Vec<KeyEntry> = Vec::new();
    assert(batches@.take(0) =~= Seq::empty());
    for b in 0..batches.len()
        invariant
            are_tables_of(batches@, items, dates),
            are_years_of(years, year_values),
            lists_only_dates(entries@, dates, year_values),
            lists_all_dates(
                entries@,
                rows_of_items(batches@.take(b as int), rows_of_width(2)),
                year_values,
            ),
    {
        let batch = &batches[b];
        let ghost earlier = rows_of_items(batches@.take(b as int), rows_of_width(2));
        proof {
            assert(batches@.take(b + 1).drop_last() =~= batches@.take(b as int));
            assert(batches@.take(b + 1).last() == batches[b as int]);
            rows_of_one_item_are_among_all(batches@, b as int, rows_of_width(2));
        }
        if batch.num_columns() == 2 {
            assert(batch.column_types() == date_types());
            list_dates_of_batch(
                batch,
                years,
                &mut entries,
                Ghost(dates),
                Ghost(earlier),
                Ghost(year_values),
            );
        } else {
            assert(rows_of_width(2)(*batch) =~= Multiset::<Row>::empty());
            assert(earlier.add(Multiset::<Row>::empty()) =~= earlier);
        }
    }
    assert(batches@.take(batches.len() as int) =~= batches@);
    entries
}

/// The smallest and the largest key of the entries. Without entries, the first is above the
/// second.
fn find_bounds(entries: &Vec<KeyEntry>) -> (bounds: (i32, i32))
    requires
        forall|j: int|
            0 <= j < entries.len() ==> i32::MIN <= (#[trigger] entries[j]).key <= i32::MAX,
    ensures
        forall|j: int| 0 <= j < entries.len() ==> bounds.0 <= (#[trigger] entries[j]).key <= bounds.1,
{
    if entries.len() == 0 {
        return (1, 0);
    }
    let mut first = entries[0].key as i32;
    let mut last = entries[0].key as i32;
    for i in 1..entries.len()
        invariant
            forall|j: int|
                0 <= j < entries.len() ==> i32::MIN <= (#[trigger] entries[j]).key <= i32::MAX,
            forall|j: int| 0 <= j < i ==> first <= (#[trigger] entries[j]).key <= last,
    {
        let key = entries[i].key as i32;
        if key < first {
            first = key;
        }
        if key > last {
            last = key;
        }
    }
    (first, last)
}

/// For every date of the two years, which of them it is in, by its key.
pub struct YearFlags {
    table: KeyTable,
    /// No date of the two years has a key below this one.
    first_key: i32,
    /// No date of the two years has a key above this one.
    last_key: i32,
}

impl YearFlags {
    /// Which year the date with a key is in: 0 for the later one and 1 for the earlier one.
    pub closed spec fn flag_of_key(&self, key: int) -> Option<int> {
        match self.table.number_of(key) {
            Some(number) => Some(number - 1),
            None => None,
        }
    }

    /// Whether the lookup has what the dates say of the dates with a key.
    pub open spec fn knows(&self, key: int, dates: Rows, years: Seq<Value>) -> bool {
        match self.flag_of_key(key) {
            Some(flag) => 0 <= flag < 2 && is_date_in(dates, years, Value::Integer(key), flag),
            None => !is_date_in(dates, years, Value::Integer(key), 0) && !is_date_in(
                dates,
                years,
                Value::Integer(key),
                1,
            ),
        }
    }

    /// Whether no date of the two years has a key before the first or after the last one that
    /// the lookup has.
    pub closed spec fn has_bounds_of(&self, dates: Rows, years: Seq<Value>) -> bool {
        &&& is_at_most_all(dates_in_years(dates, years))(Value::Integer(self.first_key as int))
        &&& is_at_least_all(dates_in_years(dates, years))(Value::Integer(self.last_key as int))
    }

    pub open spec fn is_right(&self, dates: Rows, years: Seq<Value>) -> bool {
        &&& forall|key: int| #[trigger] self.knows(key, dates, years)
        &&& self.has_bounds_of(dates, years)
    }

    /// A key that no date of the two years is before, and one that none is after.
    pub fn find_key_range(&self, Ghost(dates): Ghost<Rows>, Ghost(years): Ghost<Seq<Value>>) -> (range: (
        i32,
        i32,
    ))
        requires
            self.has_bounds_of(dates, years),
        ensures
            is_at_most_all(dates_in_years(dates, years))(Value::Integer(range.0 as int)),
            is_at_least_all(dates_in_years(dates, years))(Value::Integer(range.1 as int)),
    {
        (self.first_key, self.last_key)
    }

    /// A table of the listed dates knows every key.
    proof fn table_knows_each_key(self, entries: Seq<KeyEntry>, dates: Rows, years: Seq<Value>, key: int)
        requires
            self.table.is_table_of(entries),
            lists_only_dates(entries, dates, years),
            lists_all_dates(entries, dates, years),
        ensures
            self.knows(key, dates, years),
    {
        if self.table.number_of(key) is Some {
            let j = find_entry_with(self.table, entries, key);
            assert(1 <= entries[j].number <= 2);
        } else {
            assert forall|flag: int| 0 <= flag < 2 implies !is_date_in(
                dates,
                years,
                Value::Integer(key),
                flag,
            ) by {
                if is_date_in(dates, years, Value::Integer(key), flag) {
                    let date = choose|date: Row| #[trigger]
                        dates.count(date) > 0 && date[0] == Value::Integer(key) && flag_of_year(
                            date[1],
                            years,
                        ) == Some(flag);
                    assert(is_date_listed(entries, date, years));
                    let j = choose|j: int|
                        0 <= j < entries.len() && (#[trigger] entries[j]).key == key
                            && entries[j].number == (flag + 1) as u16;
                    entry_is_found(self.table, entries, j);
                }
            }
        }
    }

    /// The dates with one key that are listed in a table are in one year.
    proof fn listed_dates_have_one_year(
        table: KeyTable,
        entries: Seq<KeyEntry>,
        dates: Rows,
        years: Seq<Value>,
    )
        requires
            table.is_table_of(entries),
            lists_all_dates(entries, dates, years),
        ensures
            have_one_year_per_key(dates, years),
    {
        assert forall|date: Row, other: Row|
            #![trigger dates.count(date), dates.count(other)]
            dates.count(date) > 0 && dates.count(other) > 0 && date[0] is Integer && date[0]
                == other[0] && flag_of_year(date[1], years) is Some && flag_of_year(
                other[1],
                years,
            ) is Some implies flag_of_year(date[1], years) == flag_of_year(other[1], years) by {
            let key = date[0]->Integer_0;
            assert(is_date_listed(entries, date, years));
            assert(is_date_listed(entries, other, years));
            let number = (flag_of_year(date[1], years)->Some_0 + 1) as u16;
            let other_number = (flag_of_year(other[1], years)->Some_0 + 1) as u16;
            let j = choose|j: int|
                0 <= j < entries.len() && (#[trigger] entries[j]).key == key && entries[j].number
                    == number;
            let k = choose|k: int|
                0 <= k < entries.len() && (#[trigger] entries[k]).key == key && entries[k].number
                    == other_number;
            entries_have_their_own_keys(table, entries, j, k);
        }
    }

    /// Creates the lookup of the dates in `years`. Fails if two dates of the two years have
    /// the same key, or if the keys are too far apart for a lookup.
    pub fn create(
        batches: &[RecordBatch],
        years: Option<(i32, i32)>,
        Ghost(items): Ghost<Rows>,
        Ghost(dates): Ghost<Rows>,
        Ghost(year_values): Ghost<Seq<Value>>,
    ) -> (result: Result<Self, UnaryError>)
        requires
            are_tables_of(batches@, items, dates),
            are_years_of(years, year_values),
        ensures
            result matches Ok(lookup) ==> lookup.is_right(dates, year_values)
                && have_one_year_per_key(dates, year_values),
    {
        let entries = list_year_dates(batches, years, Ghost(items), Ghost(dates), Ghost(year_values));
        assert(have_numbers(entries@));
        let (first_key, last_key) = find_bounds(&entries);
        let table = KeyTable::create(&entries)?;
        let lookup = YearFlags { table, first_key, last_key };
        proof {
            let year_dates = dates_in_years(dates, year_values);
            assert forall|key: int| #[trigger] lookup.knows(key, dates, year_values) by {
                lookup.table_knows_each_key(entries@, dates, year_values, key);
            }
            Self::listed_dates_have_one_year(table, entries@, dates, year_values);
            assert forall|date: Row|
                #![trigger year_dates.count(date)]
                year_dates.count(date) > 0 && date[0] is Integer implies first_key
                <= date[0]->Integer_0 <= last_key by {
                assert(dates.count(date) > 0);
                assert(is_date_listed(entries@, date, year_values));
                let key = date[0]->Integer_0;
                let number = (flag_of_year(date[1], year_values)->Some_0 + 1) as u16;
                let j = choose|j: int|
                    0 <= j < entries.len() && (#[trigger] entries[j]).key == key
                        && entries[j].number == number;
                assert(first_key <= entries[j].key <= last_key);
            }
        }
        Ok(lookup)
    }

    /// Which year the date with a key is in, if it is in one of the two.
    #[inline(always)]
    pub fn find(&self, key: i32) -> (flag: Option<u16>)
        ensures
            match flag {
                Some(flag) => self.flag_of_key(key as int) == Some(flag as int),
                None => self.flag_of_key(key as int) is None,
            },
    {
        let number = self.table.find(key as i64);
        if number == 0 {
            None
        } else {
            Some(number - 1)
        }
    }
}

} // verus!
