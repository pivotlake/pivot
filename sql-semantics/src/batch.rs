//! A batch of rows, as an operator sees it.

#[cfg(not(verus_only))]
use crate::arrow_batch::{
    read_boolean, read_integer, read_microseconds, read_nanoseconds, read_text,
};
use crate::step::StepError;
#[cfg(verus_only)]
use crate::value::{Row, Value};
#[cfg(not(verus_only))]
use arrow_array::Array;
use vstd::prelude::*;

verus! {

/// A batch of rows held column by column.
///
/// Pivot implements this over an Arrow `RecordBatch`. What each function
/// `ensures` is a promise about that code, which is trusted and not proved.
pub trait Batch: Sized {
    /// The batch as rows. Only proofs use it.
    spec fn rows(&self) -> Seq<Row>;

    fn count_rows(&self) -> (count: u32)
        ensures
            count == self.rows().len(),
    ;

    /// The value in `column` of row `row`, or `None` when it is NULL.
    fn read<'a, T: ColumnValue<'a>>(&'a self, column: usize, row: u32) -> (value: Option<T>)
        requires
            row < self.rows().len(),
            is_null_or::<T>(self.rows()[row as int], column as int),
        ensures
            self.rows()[row as int][column as int] == match value {
                Some(value) => value.sql_value(),
                None => Value::Null,
            },
    ;

    /// The rows at `positions`, in that order.
    fn select_rows(&self, positions: &[u32]) -> (selected: Self)
        requires
            forall|i: int| 0 <= i < positions.len() ==> positions[i] < self.rows().len(),
        ensures
            selected.rows() == Seq::new(
                positions.len() as nat,
                |i: int| self.rows()[positions[i] as int],
            ),
    ;

    /// The columns at `columns`, in that order.
    fn select_columns(&self, columns: &[usize]) -> (selected: Self)
        requires
            forall|row: int|
                0 <= row < self.rows().len() ==> has_columns(#[trigger] self.rows()[row], columns@),
        ensures
            selected.rows() == self.rows().map_values(|row: Row| pick_columns(row, columns@)),
    ;

    /// This batch's columns, followed by those of `other`. Row `i` of one is put
    /// next to row `i` of the other, whether or not they belong together.
    fn join_columns(&self, other: &Self) -> (joined: Self)
        requires
            self.rows().len() == other.rows().len(),
        ensures
            joined.rows() == Seq::new(
                self.rows().len(),
                |i: int| self.rows()[i] + other.rows()[i],
            ),
    ;

    /// A batch with new values. Fails if a text is not UTF-8, or an integer has more
    /// than 38 digits.
    fn create(columns: Vec<NewColumn>) -> (created: Result<Self, StepError>)
        requires
            columns.len() > 0,
            columns[0].values().len() <= u32::MAX,
            forall|i: int|
                0 <= i < columns.len() ==> (#[trigger] columns[i]).values().len()
                    == columns[0].values().len(),
        ensures
            created matches Ok(created) ==> created.rows() == Seq::new(
                columns[0].values().len(),
                |row: int| columns@.map_values(|column: NewColumn| column.values()[row]),
            ),
    ;

    /// The rows of all `batches`, one batch after the other.
    fn concat(batches: Vec<Self>) -> (all: Self)
        requires
            batches.len() > 0,
            batches@.map_values(|batch: Self| batch.rows()).flatten_alt().len() <= u32::MAX,
        ensures
            all.rows() == batches@.map_values(|batch: Self| batch.rows()).flatten_alt(),
    ;
}

/// The values of a column to create, where `None` is NULL.
pub enum NewColumn {
    Integers(Vec<Option<i64>>),
    /// Of up to 38 digits.
    LargeIntegers(Vec<Option<i128>>),
    Microseconds(Vec<Option<Microseconds>>),
    /// Each text as its UTF-8 bytes.
    Texts(Vec<Option<Vec<u8>>>),
}

impl NewColumn {
    pub open spec fn values(&self) -> Seq<Value> {
        match self {
            NewColumn::Integers(values) => values@.map_values(
                |value: Option<i64>|
                    match value {
                        Some(value) => value.sql_value(),
                        None => Value::Null,
                    },
            ),
            NewColumn::LargeIntegers(values) => values@.map_values(
                |value: Option<i128>|
                    match value {
                        Some(value) => Value::Integer(value as int),
                        None => Value::Null,
                    },
            ),
            NewColumn::Microseconds(values) => values@.map_values(
                |value: Option<Microseconds>|
                    match value {
                        Some(value) => value.sql_value(),
                        None => Value::Null,
                    },
            ),
            NewColumn::Texts(values) => values@.map_values(|text: Option<Vec<u8>>| text_value(text)),
        }
    }
}

pub open spec fn text_value(text: Option<Vec<u8>>) -> Value {
    match text {
        Some(text) => Value::Text(text@),
        None => Value::Null,
    }
}

/// A type to read the values of a column as.
pub trait ColumnValue<'a>: Sized {
    /// The SQL value this is.
    spec fn sql_value(self) -> Value;

    /// Reads row `row` of `values`, which is not NULL.
    #[cfg(not(verus_only))]
    fn read_from(values: &'a dyn Array, row: usize) -> Self;
}

impl<'a> ColumnValue<'a> for bool {
    open spec fn sql_value(self) -> Value {
        Value::Boolean(self)
    }

    #[cfg(not(verus_only))]
    fn read_from(values: &'a dyn Array, row: usize) -> Self {
        read_boolean(values, row)
    }
}

/// Reads an integer column of any width.
impl<'a> ColumnValue<'a> for i64 {
    open spec fn sql_value(self) -> Value {
        Value::Integer(self as int)
    }

    #[cfg(not(verus_only))]
    fn read_from(values: &'a dyn Array, row: usize) -> Self {
        read_integer(values, row)
    }
}

/// Reads text, as its UTF-8 bytes.
impl<'a> ColumnValue<'a> for &'a [u8] {
    open spec fn sql_value(self) -> Value {
        Value::Text(self@)
    }

    #[cfg(not(verus_only))]
    fn read_from(values: &'a dyn Array, row: usize) -> Self {
        read_text(values, row)
    }
}

/// A point in time, as a column of type `TIMESTAMP` holds it: in microseconds since the
/// start of 1970 in UTC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Microseconds(pub i64);

impl<'a> ColumnValue<'a> for Microseconds {
    open spec fn sql_value(self) -> Value {
        Value::Timestamp(self.0 * 1000)
    }

    #[cfg(not(verus_only))]
    fn read_from(values: &'a dyn Array, row: usize) -> Self {
        read_microseconds(values, row)
    }
}

/// A point in time, as a column of type `TIMESTAMP_NS` holds it: in nanoseconds since the
/// start of 1970 in UTC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Nanoseconds(pub i64);

impl<'a> ColumnValue<'a> for Nanoseconds {
    open spec fn sql_value(self) -> Value {
        Value::Timestamp(self.0 as int)
    }

    #[cfg(not(verus_only))]
    fn read_from(values: &'a dyn Array, row: usize) -> Self {
        read_nanoseconds(values, row)
    }
}

/// Whether `column` of `row` is NULL or a value of type `T`.
pub open spec fn is_null_or<'a, T: ColumnValue<'a>>(row: Row, column: int) -> bool {
    0 <= column < row.len() && (row[column] == Value::Null || exists|value: T| #[trigger]
        value.sql_value() == row[column])
}

pub open spec fn has_columns(row: Row, columns: Seq<usize>) -> bool {
    forall|i: int| 0 <= i < columns.len() ==> #[trigger] columns[i] < row.len()
}

/// The values of `row` in `columns`, in that order.
pub open spec fn pick_columns(row: Row, columns: Seq<usize>) -> Row {
    columns.map_values(|column: usize| row[column as int])
}

} // verus!
