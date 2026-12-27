//! A batch of rows, as an operator sees it.

#[cfg(not(verus_only))]
use crate::pipeline::arrow_batch::{
    convert_column, convert_to_decimals, convert_to_large_integers, create_decimals,
    create_large_integers, create_texts,
};
use crate::pipeline::column::Column;
use crate::pipeline::verified_operator::OperatorError;
use crate::sql::function::FunctionEvaluator;
#[cfg(verus_only)]
use crate::sql::function::PivotFunction;
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
#[cfg(not(verus_only))]
use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array,
    StringViewArray, TimestampMicrosecondArray, TimestampNanosecondArray,
};
#[cfg(not(verus_only))]
use arrow_schema::{DataType, TimeUnit};
#[cfg(not(verus_only))]
use std::sync::Arc;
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

    /// The values in `column`, where `None` is NULL.
    fn read_column<'a, T: ColumnValue<'a>>(&self, column: usize) -> (values: Column<'a, T>)
        requires
            forall|row: int|
                0 <= row < self.rows().len() ==> is_null_or::<T>(
                    #[trigger] self.rows()[row],
                    column as int,
                ),
        ensures
            values@.len() == self.rows().len(),
            forall|row: int|
                0 <= row < self.rows().len() ==> #[trigger] self.rows()[row][column as int]
                    == value_or_null(values@[row]),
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

    /// What the function of `evaluator` returns for each row, whose columns are the arguments.
    /// Fails if the function does.
    fn call_function(&self, evaluator: &mut FunctionEvaluator) -> (results: Result<
        NewColumn,
        OperatorError,
    >)
        ensures
            final(evaluator).function() == old(evaluator).function(),
            results matches Ok(results) ==> results.values() == self.rows().map_values(
                |arguments: Row| old(evaluator).function().call(arguments),
            ),
    ;

    /// A batch with new values.
    fn create(columns: Vec<NewColumn>) -> (created: Self)
        requires
            columns.len() > 0,
            columns[0].values().len() <= u32::MAX,
            forall|i: int|
                0 <= i < columns.len() ==> (#[trigger] columns[i]).values().len()
                    == columns[0].values().len(),
        ensures
            created.rows() == Seq::new(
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

/// A column for [`Batch::create`].
#[verifier::external_body]
pub struct NewColumn {
    #[cfg(not(verus_only))]
    pub(crate) array: ArrayRef,
}

impl NewColumn {
    pub uninterp spec fn values(&self) -> Seq<Value>;

    /// A column with `values`, where `None` is NULL. Fails if Arrow cannot hold one of them,
    /// like a text that is not UTF-8.
    #[verifier::external_body]
    pub fn create<'a, T: ColumnValue<'a>>(values: Vec<Option<T>>) -> (created: Result<
        Self,
        OperatorError,
    >)
        ensures
            created matches Ok(created) ==> created.values() == values@.map_values(
                |value: Option<T>| value_or_null(value),
            ),
    {
        trusted_body!(Ok(NewColumn { array: T::create_array(values)? }))
    }
}

pub open spec fn value_or_null<'a, T: ColumnValue<'a>>(value: Option<T>) -> Value {
    match value {
        Some(value) => value.sql_value(),
        None => Value::Null,
    }
}

/// A type of the values of a column, to read them from one and to create one.
pub trait ColumnValue<'a>: Sized {
    /// How Arrow holds a column of these values.
    #[cfg(not(verus_only))]
    type Values: Array;

    /// The SQL value this is.
    spec fn sql_value(self) -> Value;

    /// The values of `column`, held as `Values`. A column that is held in another way is
    /// converted, such as one of narrower integers.
    #[cfg(not(verus_only))]
    fn read_all(column: &ArrayRef) -> Self::Values;

    /// Reads a row that is not NULL.
    ///
    /// # Safety
    ///
    /// `values` has more than `row` rows.
    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self;

    #[cfg(not(verus_only))]
    fn create_array(values: Vec<Option<Self>>) -> Result<ArrayRef, OperatorError>;
}

impl<'a> ColumnValue<'a> for bool {
    #[cfg(not(verus_only))]
    type Values = BooleanArray;

    open spec fn sql_value(self) -> Value {
        Value::Boolean(self)
    }

    #[cfg(not(verus_only))]
    fn read_all(column: &ArrayRef) -> Self::Values {
        convert_column(column, &DataType::Boolean)
    }

    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self {
        // SAFETY: the caller promises that there is such a row.
        unsafe { values.value_unchecked(row) }
    }

    #[cfg(not(verus_only))]
    fn create_array(values: Vec<Option<Self>>) -> Result<ArrayRef, OperatorError> {
        Ok(Arc::new(BooleanArray::from(values)))
    }
}

/// Reads an integer column of any width.
impl<'a> ColumnValue<'a> for i64 {
    #[cfg(not(verus_only))]
    type Values = Int64Array;

    open spec fn sql_value(self) -> Value {
        Value::Integer(self as int)
    }

    #[cfg(not(verus_only))]
    fn read_all(column: &ArrayRef) -> Self::Values {
        convert_column(column, &DataType::Int64)
    }

    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self {
        // SAFETY: the caller promises that there is such a row.
        unsafe { values.value_unchecked(row) }
    }

    #[cfg(not(verus_only))]
    fn create_array(values: Vec<Option<Self>>) -> Result<ArrayRef, OperatorError> {
        Ok(Arc::new(Int64Array::from(values)))
    }
}

/// Reads an integer column of any width, which includes `HUGEINT`. Arrow holds it with up to 38
/// digits.
impl<'a> ColumnValue<'a> for i128 {
    #[cfg(not(verus_only))]
    type Values = Decimal128Array;

    open spec fn sql_value(self) -> Value {
        Value::Integer(self as int)
    }

    #[cfg(not(verus_only))]
    fn read_all(column: &ArrayRef) -> Self::Values {
        convert_to_large_integers(column)
    }

    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self {
        // SAFETY: the caller promises that there is such a row.
        unsafe { values.value_unchecked(row) }
    }

    #[cfg(not(verus_only))]
    fn create_array(values: Vec<Option<Self>>) -> Result<ArrayRef, OperatorError> {
        create_large_integers(values)
    }
}

/// Text, as its UTF-8 bytes.
impl<'a> ColumnValue<'a> for &'a [u8] {
    #[cfg(not(verus_only))]
    type Values = StringViewArray;

    open spec fn sql_value(self) -> Value {
        Value::Text(self@)
    }

    #[cfg(not(verus_only))]
    fn read_all(column: &ArrayRef) -> Self::Values {
        convert_column(column, &DataType::Utf8View)
    }

    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self {
        // SAFETY: the caller promises that there is such a row.
        unsafe { values.value_unchecked(row) }.as_bytes()
    }

    #[cfg(not(verus_only))]
    fn create_array(values: Vec<Option<Self>>) -> Result<ArrayRef, OperatorError> {
        create_texts(values)
    }
}

/// A point in time, as a column of type `TIMESTAMP` holds it: in microseconds since the
/// start of 1970 in UTC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct Microseconds(pub i64);

impl<'a> ColumnValue<'a> for Microseconds {
    #[cfg(not(verus_only))]
    type Values = TimestampMicrosecondArray;

    open spec fn sql_value(self) -> Value {
        Value::Timestamp(self.0 * 1000)
    }

    #[cfg(not(verus_only))]
    fn read_all(column: &ArrayRef) -> Self::Values {
        convert_column(column, &DataType::Timestamp(TimeUnit::Microsecond, None))
    }

    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self {
        // SAFETY: the caller promises that there is such a row.
        Microseconds(unsafe { values.value_unchecked(row) })
    }

    #[cfg(not(verus_only))]
    fn create_array(values: Vec<Option<Self>>) -> Result<ArrayRef, OperatorError> {
        let values = values.into_iter().map(|time| time.map(|time| time.0));
        Ok(Arc::new(TimestampMicrosecondArray::from_iter(values)))
    }
}

/// A point in time, as a column of type `TIMESTAMP_NS` holds it: in nanoseconds since the
/// start of 1970 in UTC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct Nanoseconds(pub i64);

impl<'a> ColumnValue<'a> for Nanoseconds {
    #[cfg(not(verus_only))]
    type Values = TimestampNanosecondArray;

    open spec fn sql_value(self) -> Value {
        Value::Timestamp(self.0 as int)
    }

    #[cfg(not(verus_only))]
    fn read_all(column: &ArrayRef) -> Self::Values {
        convert_column(column, &DataType::Timestamp(TimeUnit::Nanosecond, None))
    }

    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self {
        // SAFETY: the caller promises that there is such a row.
        Nanoseconds(unsafe { values.value_unchecked(row) })
    }

    #[cfg(not(verus_only))]
    fn create_array(values: Vec<Option<Self>>) -> Result<ArrayRef, OperatorError> {
        let values = values.into_iter().map(|time| time.map(|time| time.0));
        Ok(Arc::new(TimestampNanosecondArray::from_iter(values)))
    }
}

/// A day, counted from the first of 1970.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct Days(pub i32);

impl<'a> ColumnValue<'a> for Days {
    #[cfg(not(verus_only))]
    type Values = Date32Array;

    open spec fn sql_value(self) -> Value {
        Value::Date(self.0 as int)
    }

    #[cfg(not(verus_only))]
    fn read_all(column: &ArrayRef) -> Self::Values {
        convert_column(column, &DataType::Date32)
    }

    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self {
        // SAFETY: the caller promises that there is such a row.
        Days(unsafe { values.value_unchecked(row) })
    }

    #[cfg(not(verus_only))]
    fn create_array(values: Vec<Option<Self>>) -> Result<ArrayRef, OperatorError> {
        let values = values.into_iter().map(|date| date.map(|date| date.0));
        Ok(Arc::new(Date32Array::from_iter(values)))
    }
}

/// `digits` divided by ten to the power of `scale`. A column can only be created from decimals
/// with the same scale, and up to 38 digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decimal {
    pub digits: i128,
    pub scale: i8,
}

impl<'a> ColumnValue<'a> for Decimal {
    #[cfg(not(verus_only))]
    type Values = Decimal128Array;

    open spec fn sql_value(self) -> Value {
        Value::Decimal { digits: self.digits as int, scale: self.scale as int }
    }

    #[cfg(not(verus_only))]
    fn read_all(column: &ArrayRef) -> Self::Values {
        convert_to_decimals(column)
    }

    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self {
        // SAFETY: the caller promises that there is such a row.
        Decimal { digits: unsafe { values.value_unchecked(row) }, scale: values.scale() }
    }

    #[cfg(not(verus_only))]
    fn create_array(values: Vec<Option<Self>>) -> Result<ArrayRef, OperatorError> {
        create_decimals(values)
    }
}

/// Reads a column of floats of either width.
impl<'a> ColumnValue<'a> for f64 {
    #[cfg(not(verus_only))]
    type Values = Float64Array;

    open spec fn sql_value(self) -> Value {
        Value::Float(self)
    }

    #[cfg(not(verus_only))]
    fn read_all(column: &ArrayRef) -> Self::Values {
        convert_column(column, &DataType::Float64)
    }

    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self {
        // SAFETY: the caller promises that there is such a row.
        unsafe { values.value_unchecked(row) }
    }

    #[cfg(not(verus_only))]
    fn create_array(values: Vec<Option<Self>>) -> Result<ArrayRef, OperatorError> {
        Ok(Arc::new(Float64Array::from(values)))
    }
}

/// Whether `column` of `row` is NULL or a value of type `T`.
pub open spec fn is_null_or<'a, T: ColumnValue<'a>>(row: Row, column: int) -> bool {
    0 <= column < row.len() && (row[column] == Value::Null || exists|value: T| #[trigger]
        value.sql_value() == row[column])
}

/// Whether `function` only returns NULL and values of type `T`.
pub open spec fn only_returns<'a, T: ColumnValue<'a>>(function: PivotFunction) -> bool {
    forall|arguments: Row| is_null_or::<T>(seq![#[trigger] function.call(arguments)], 0)
}

/// Whether `function` does not return a decimal with another scale.
pub open spec fn only_returns_scale(function: PivotFunction, scale: int) -> bool {
    forall|arguments: Row| has_scale(seq![#[trigger] function.call(arguments)], 0, scale)
}

/// Whether `column` of `row` is not a decimal with another scale.
pub open spec fn has_scale(row: Row, column: int, scale: int) -> bool {
    row[column] matches Value::Decimal { scale: other, .. } ==> other == scale
}

pub open spec fn has_columns(row: Row, columns: Seq<usize>) -> bool {
    forall|i: int| 0 <= i < columns.len() ==> #[trigger] columns[i] < row.len()
}

/// The values of `row` in `columns`, in that order.
pub open spec fn pick_columns(row: Row, columns: Seq<usize>) -> Row {
    columns.map_values(|column: usize| row[column as int])
}

} // verus!
