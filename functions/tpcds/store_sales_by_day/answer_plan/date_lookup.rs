//! A table that finds the day of a date of one year by its key, without a hash: the keys of the
//! dates of a year are close together, so there is an entry for every key from the smallest to
//! the largest.

use super::sales_by_day::{
    are_day_names, date_passes_in_its_year, date_types, dates_of_year, day_class, is_date_row,
    is_in_year, is_kept_date, key_and_day, nothing_is_kept_of_no_rows,
    one_more_row_is_kept_if_it_passes,
};
use arrow_array::RecordBatch;
use planner::types::Type;
use sql_semantics::facts::arrivals::rows_in;
use sql_semantics::facts::row_bags::{rows_of_items, rows_of_one_item_are_among_all};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::bytes::are_same_bytes;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::sql::operator::evaluate_each;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;
use vstd::slice::slice_to_vec;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// A table has an entry for each key, so the keys must not be further apart than this.
pub const MAX_DATE_COUNT: usize = 0x40_0000;

/// What the table has for a key that no date has.
pub const NO_DATE: u8 = u8::MAX;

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

/// Reads the names from the constants of the query, where they follow its two arguments.
pub fn read_day_names(constants: &RecordBatch) -> (names: DayNames)
    requires
        constants.rows().len() == 1,
        constants.rows()[0].len() >= 9,
        constants.column_types().len() >= 9,
        forall|k: int| 2 <= k < 9 ==> (#[trigger] constants.column_types()[k]) == Type::Utf8,
        forall|k: int| 2 <= k < 9 ==> (#[trigger] constants.rows()[0][k]) != Value::Null,
    ensures
        names.is_right(),
        names.values() == constants.rows()[0].subrange(2, 9),
{
    let mut names: Vec<Vec<u8>> = Vec::new();
    for k in 0..7usize
        invariant
            constants.rows().len() == 1,
            constants.rows()[0].len() >= 9,
            constants.column_types().len() >= 9,
            forall|k: int| 2 <= k < 9 ==> (#[trigger] constants.column_types()[k]) == Type::Utf8,
            forall|k: int| 2 <= k < 9 ==> (#[trigger] constants.rows()[0][k]) != Value::Null,
            names.len() == k,
            forall|j: int|
                0 <= j < k ==> Value::Text((#[trigger] names[j])@) == constants.rows()[0][2 + j],
    {
        assert(constants.column_types()[2 + k as int] == Type::Utf8);
        let column = constants.read_column::<&[u8]>(2 + k);
        assert(constants.rows()[0][2 + k as int] == value_or_null(column@[0]));
        let name = column.read(0).unwrap();
        names.push(slice_to_vec(name));
    }
    let names = DayNames { names };
    assert(names.values() =~= constants.rows()[0].subrange(2, 9));
    names
}

/// Reads one of the two arguments of the query, which are whole numbers or NULL.
pub fn read_argument(constants: &RecordBatch, column: usize) -> (argument: Option<i32>)
    requires
        constants.rows().len() == 1,
        column < constants.column_types().len(),
        constants.column_types()[column as int] == Type::Int32,
    ensures
        value_or_null(argument) == constants.rows()[0][column as int],
{
    let values = constants.read_column::<i32>(column);
    assert(constants.rows()[0][column as int] == value_or_null(values@[0]));
    values.read(0)
}

/// Reads how many rows a `LIMIT` or an `OFFSET` of the query says, which is not negative.
pub fn read_row_count(constants: &RecordBatch, column: usize) -> (count: usize)
    requires
        constants.rows().len() == 1,
        column < constants.column_types().len(),
        constants.column_types()[column as int] == Type::Int64,
        constants.rows()[0][column as int] matches Value::Integer(count) && count >= 0,
    ensures
        Value::Integer(count as int) == constants.rows()[0][column as int],
{
    let values = constants.read_column::<i64>(column);
    assert(constants.rows()[0][column as int] == value_or_null(values@[0]));
    values.read(0).unwrap() as usize
}

/// Whether `class` is for the key `date`, and `row` is the only date with it.
pub open spec fn is_class_of(class: u8, row: Row, date: int, dates: Rows, names: Seq<Value>) -> bool {
    &&& dates.count(row) == 1
    &&& row[0] == Value::Integer(date)
    &&& class == day_class(names, row[1])
}

/// Whether the date `row` has its entry.
pub open spec fn has_class(first: int, classes: Seq<u8>, rows: Seq<Row>, row: Row) -> bool {
    row[0] matches Value::Integer(date) && first <= date < first + classes.len() && classes[date
        - first] != NO_DATE && rows[date - first] == row
}

/// Whether `classes` are the table of `dates`, where `rows[j]` is the date of entry `j`.
pub open spec fn are_classes_of(
    first: int,
    classes: Seq<u8>,
    rows: Seq<Row>,
    dates: Rows,
    names: Seq<Value>,
) -> bool {
    &&& rows.len() == classes.len()
    &&& forall|j: int|
        0 <= j < classes.len() && #[trigger] classes[j] != NO_DATE ==> is_class_of(
            classes[j],
            rows[j],
            first + j,
            dates,
            names,
        )
    &&& forall|row: Row| #[trigger]
        dates.count(row) > 0 && row[0] != Value::Null ==> has_class(first, classes, rows, row)
}

/// A date without a key is in no entry.
proof fn add_date_without_key(
    first: int,
    classes: Seq<u8>,
    rows: Seq<Row>,
    dates: Rows,
    names: Seq<Value>,
    row: Row,
)
    requires
        are_classes_of(first, classes, rows, dates, names),
        row[0] == Value::Null,
    ensures
        are_classes_of(first, classes, rows, dates.insert(row), names),
{
    let all = dates.insert(row);
    assert forall|j: int| 0 <= j < classes.len() && #[trigger] classes[j] != NO_DATE implies is_class_of(
        classes[j],
        rows[j],
        first + j,
        all,
        names,
    ) by {
        assert(is_class_of(classes[j], rows[j], first + j, dates, names));
        assert(rows[j] != row);
    }
    assert forall|other: Row| #[trigger] all.count(other) > 0 && other[0] != Value::Null implies has_class(
        first,
        classes,
        rows,
        other,
    ) by {
        assert(dates.count(other) > 0);
    }
}

/// A date whose key has no entry yet gets it.
proof fn add_date_with_key(
    first: int,
    classes: Seq<u8>,
    rows: Seq<Row>,
    dates: Rows,
    names: Seq<Value>,
    row: Row,
    index: int,
    class: u8,
)
    requires
        are_classes_of(first, classes, rows, dates, names),
        0 <= index < classes.len(),
        classes[index] == NO_DATE,
        row[0] == Value::Integer(first + index),
        class != NO_DATE,
        class == day_class(names, row[1]),
    ensures
        are_classes_of(
            first,
            classes.update(index, class),
            rows.update(index, row),
            dates.insert(row),
            names,
        ),
{
    let all = dates.insert(row);
    let new_classes = classes.update(index, class);
    let new_rows = rows.update(index, row);
    assert forall|j: int|
        0 <= j < new_classes.len() && #[trigger] new_classes[j] != NO_DATE implies is_class_of(
        new_classes[j],
        new_rows[j],
        first + j,
        all,
        names,
    ) by {
        if j == index {
            if dates.count(row) > 0 {
                assert(has_class(first, classes, rows, row));
            }
        } else {
            assert(classes[j] != NO_DATE);
            assert(is_class_of(classes[j], rows[j], first + j, dates, names));
            assert(rows[j] != row);
        }
    }
    assert forall|other: Row| #[trigger] all.count(other) > 0 && other[0] != Value::Null implies has_class(
        first,
        new_classes,
        new_rows,
        other,
    ) by {
        if other != row {
            assert(dates.count(other) > 0);
            assert(has_class(first, classes, rows, other));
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

/// The smallest and the largest key of the dates in the year, if there is one.
fn find_key_range(batches: &[RecordBatch], year: i32) -> (range: Option<(i32, i32)>)
    requires
        forall|b: int|
            0 <= b < batches.len() ==> (#[trigger] batches[b]).column_types() == date_types(),
    ensures
        range matches Some((smallest, largest)) ==> smallest <= largest,
{
    let mut range: Option<(i32, i32)> = None;
    for b in 0..batches.len()
        invariant
            forall|b: int|
                0 <= b < batches.len() ==> (#[trigger] batches[b]).column_types() == date_types(),
            range matches Some((smallest, largest)) ==> smallest <= largest,
    {
        let batch = &batches[b];
        assert(batch.column_types() == date_types());
        let keys = batch.read_column::<i32>(0);
        let years = batch.read_column::<i32>(1);
        let row_count = batch.count_rows();
        for i in 0..row_count
            invariant
                keys@.len() == row_count,
                years@.len() == row_count,
                range matches Some((smallest, largest)) ==> smallest <= largest,
        {
            let is_of_year = match years.read(i) {
                Some(year_of_date) => year_of_date == year,
                None => false,
            };
            if is_of_year {
                if let Some(key) = keys.read(i) {
                    range = match range {
                        Some((smallest, largest)) => Some(
                            (
                                if key < smallest {
                                    key
                                } else {
                                    smallest
                                },
                                if key > largest {
                                    key
                                } else {
                                    largest
                                },
                            ),
                        ),
                        None => Some((key, key)),
                    };
                }
            }
        }
    }
    range
}

/// Finds the class of the day of a date by its key.
pub struct DateLookup {
    /// The key of the first entry.
    first: i32,
    /// The class of the name of the day of the date with each key, see `day_class`, or `NO_DATE`.
    classes: Vec<u8>,
    /// The date of each entry that has one.
    rows: Ghost<Seq<Row>>,
}

impl DateLookup {
    /// Whether it is the table of `dates`, which have a key and the name of a day each.
    pub closed spec fn is_right(&self, dates: Rows, names: Seq<Value>) -> bool {
        &&& self.first + self.classes.len() <= i32::MAX + 1
        &&& forall|row: Row| #[trigger] dates.count(row) > 0 ==> is_kept_date(row)
        &&& are_classes_of(self.first as int, self.classes@, self.rows@, dates, names)
    }

    pub proof fn dates_are_kept_dates(&self, dates: Rows, names: Seq<Value>)
        requires
            self.is_right(dates, names),
        ensures
            forall|row: Row| #[trigger] dates.count(row) > 0 ==> is_kept_date(row),
    {
    }

    /// The table of those of `dates` that are in `year`. The dates are the rows of `batches`.
    /// `None` if two dates of the year have the same key, or if their keys are too far apart
    /// for a table.
    pub fn create(
        batches: &[RecordBatch],
        names: &DayNames,
        year: Option<i32>,
        dates: Ghost<Rows>,
    ) -> (lookup: Option<Self>)
        requires
            are_date_batches(batches@, dates@),
            names.is_right(),
        ensures
            lookup matches Some(lookup) ==> lookup.is_right(
                dates_of_year(dates@, value_or_null(year)),
                names.values(),
            ),
    {
        let ghost year_value = value_or_null(year);
        let range = match year {
            Some(year) => find_key_range(batches, year),
            None => None,
        };
        let (first, date_count) = match range {
            Some((smallest, largest)) => {
                let count = largest as i64 - smallest as i64 + 1;
                if count > MAX_DATE_COUNT as i64 {
                    return None;
                }
                (smallest, count as usize)
            },
            None => (0, 0),
        };
        let mut classes: Vec<u8> = Vec::with_capacity(date_count);
        for j in 0..date_count
            invariant
                classes.len() == j,
                forall|k: int| 0 <= k < j ==> #[trigger] classes[k] == NO_DATE,
        {
            classes.push(NO_DATE);
        }
        let ghost names_values = names.values();
        let ghost mut rows = Seq::new(date_count as nat, |j: int| Seq::<Value>::empty());
        let ghost mut seen = Multiset::<Row>::empty();
        let ghost mut kept = Multiset::<Row>::empty();
        assert(batches@.take(0) =~= Seq::<RecordBatch>::empty());
        proof {
            nothing_is_kept_of_no_rows(is_in_year(year_value), key_and_day());
        }
        for b in 0..batches.len()
            invariant
                are_date_batches(batches@, dates@),
                names.is_right(),
                names_values == names.values(),
                year_value == value_or_null(year),
                classes.len() == date_count,
                first + date_count <= i32::MAX + 1,
                seen == rows_of_items(batches@.take(b as int), rows_in()),
                kept == dates_of_year(seen, year_value),
                forall|row: Row| #[trigger] kept.count(row) > 0 ==> is_kept_date(row),
                are_classes_of(first as int, classes@, rows, kept, names_values),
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
                rows_of_one_item_are_among_all(batches@, b as int, rows_in());
                assert forall|j: int| 0 <= j < batch_rows.len() implies is_date_row(
                    #[trigger] batch_rows[j],
                ) by {
                    assert(batch_rows.to_multiset().count(batch_rows[j]) > 0);
                    assert(dates@.count(batch_rows[j]) > 0);
                }
            }
            let keys = batch.read_column::<i32>(0);
            let years = batch.read_column::<i32>(1);
            let day_names = batch.read_column::<&[u8]>(2);
            let row_count = batch.count_rows();
            for i in 0..row_count
                invariant
                    names.is_right(),
                    names_values == names.values(),
                    year_value == value_or_null(year),
                    classes.len() == date_count,
                    first + date_count <= i32::MAX + 1,
                    row_count == batch_rows.len(),
                    keys@.len() == row_count,
                    years@.len() == row_count,
                    day_names@.len() == row_count,
                    forall|j: int|
                        0 <= j < row_count ==> {
                            &&& is_date_row(#[trigger] batch_rows[j])
                            &&& batch_rows[j][0] == value_or_null(keys@[j])
                            &&& batch_rows[j][1] == value_or_null(years@[j])
                            &&& batch_rows[j][2] == value_or_null(day_names@[j])
                        },
                    seen == seen_before.add(batch_rows.take(i as int).to_multiset()),
                    kept == dates_of_year(seen, year_value),
                    forall|row: Row| #[trigger] kept.count(row) > 0 ==> is_kept_date(row),
                    are_classes_of(first as int, classes@, rows, kept, names_values),
            {
                let ghost row = batch_rows[i as int];
                let ghost seen_earlier = seen;
                let ghost kept_earlier = kept;
                let ghost kept_row = seq![row[0], row[2]];
                proof {
                    assert(batch_rows.take(i + 1) =~= batch_rows.take(i as int).push(row));
                    seen = seen_earlier.insert(row);
                    assert(seen =~= seen_before.add(batch_rows.take(i + 1).to_multiset()));
                    one_more_row_is_kept_if_it_passes(
                        seen_earlier,
                        row,
                        is_in_year(year_value),
                        key_and_day(),
                    );
                    date_passes_in_its_year(row, year_value);
                    assert(evaluate_each(key_and_day(), row) =~= kept_row);
                    assert(is_kept_date(kept_row));
                }
                let is_of_year = match (years.read(i), year) {
                    (Some(year_of_date), Some(year)) => year_of_date == year,
                    _ => false,
                };
                if !is_of_year {
                    continue;
                }
                proof {
                    kept = kept_earlier.insert(kept_row);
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
                        if classes[index] != NO_DATE {
                            return None;
                        }
                        let class = names.find_class(day_names.read(i));
                        proof {
                            add_date_with_key(
                                first as int,
                                classes@,
                                rows,
                                kept_earlier,
                                names_values,
                                kept_row,
                                index as int,
                                class,
                            );
                            rows = rows.update(index as int, kept_row);
                        }
                        classes[index] = class;
                    },
                    None => {
                        proof {
                            add_date_without_key(
                                first as int,
                                classes@,
                                rows,
                                kept_earlier,
                                names_values,
                                kept_row,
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
        Some(DateLookup { first, classes, rows: Ghost(rows) })
    }

    /// The class of the day of the only date with the key `date`, and that date. `None` if no
    /// date has it.
    pub fn find(&self, date: i32, dates: Ghost<Rows>, names: Ghost<Seq<Value>>) -> (found: (
        Option<u8>,
        Ghost<Row>,
    ))
        requires
            self.is_right(dates@, names@),
        ensures
            match found.0 {
                Some(class) => {
                    let row = found.1@;
                    &&& class <= 7
                    &&& is_class_of(class, row, date as int, dates@, names@)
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
                ) implies has_class(self.first as int, self.classes@, self.rows@, other) by {}
        }
        if date < self.first {
            return (None, Ghost(no_row));
        }
        let index = (date as i64 - self.first as i64) as usize;
        if index >= self.classes.len() {
            return (None, Ghost(no_row));
        }
        let class = self.classes[index];
        if class != NO_DATE {
            (Some(class), Ghost(self.rows@[index as int]))
        } else {
            (None, Ghost(no_row))
        }
    }

    /// Two keys that every date has its key between. If there is no date with a key, the first
    /// is larger than the second, so that no key is between them.
    pub fn find_bounds(&self, dates: Ghost<Rows>, names: Ghost<Seq<Value>>) -> (bounds: (i32, i32))
        requires
            self.is_right(dates@, names@),
        ensures
            forall|row: Row| #[trigger]
                dates@.count(row) > 0 ==> (row[0] matches Value::Integer(key) ==> bounds.0 <= key
                    <= bounds.1),
    {
        proof {
            assert forall|row: Row| #[trigger] dates@.count(row) > 0 && row[0] is Integer implies has_class(
                self.first as int,
                self.classes@,
                self.rows@,
                row,
            ) by {}
        }
        if self.classes.len() == 0 {
            (i32::MAX, i32::MIN)
        } else {
            (self.first, (self.first as i64 + self.classes.len() as i64 - 1) as i32)
        }
    }
}

} // verus!
