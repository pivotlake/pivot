//! A batch of rows, as an operator sees it.

#[cfg(not(verus_only))]
use crate::pipeline::chain::Chain;
use crate::pipeline::column::Column;
#[cfg(verus_only)]
use crate::pipeline::column_type::{
    HasColumnType, can_be_cast, is_narrow_decimal, is_null_or_value,
};
use crate::pipeline::new_column::NewColumn;
use crate::pipeline::ring_memory::SlabAllocator;
use crate::pipeline::verified_operator::OperatorError;
#[cfg(not(verus_only))]
use crate::pipeline::write_arrow::{WriteColumn, WriteDecimals, WriteElements, WriteTexts};
use crate::sql::function::FunctionEvaluator;
#[cfg(verus_only)]
use crate::sql::function::PivotFunction;
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
#[cfg(not(verus_only))]
use arrow_array::types::{
    Date32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, TimestampMicrosecondType,
    TimestampNanosecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
#[cfg(not(verus_only))]
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, RecordBatch, StringViewArray,
    TimestampMicrosecondArray, TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
#[cfg(not(verus_only))]
use arrow_schema::DECIMAL128_MAX_PRECISION;
#[cfg(not(verus_only))]
use dispatch::RecordBatchOperatorSpec;
#[cfg(not(verus_only))]
use dispatch::arrays::{BooleanBuilder, PrimitiveBuilder};
use planner::types::Type;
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

    /// The type of each column. Only proofs use it.
    spec fn column_types(&self) -> Seq<Type>;

    proof fn values_have_their_types(&self)
        ensures
            forall|row: int|
                0 <= row < self.rows().len() ==> (#[trigger] self.rows()[row]).len()
                    == self.column_types().len(),
            forall|row: int, column: int|
                0 <= row < self.rows().len() && 0 <= column < self.column_types().len()
                    ==> is_null_or_value(
                    #[trigger] self.rows()[row],
                    column,
                    #[trigger] self.column_types()[column],
                ),
    ;

    fn count_rows(&self) -> (count: u32)
        ensures
            count == self.rows().len(),
    ;

    /// The values in `column`, where `None` is NULL.
    fn read_column<'a, T: ColumnValue<'a>>(&self, column: usize) -> (values: Column<'a, T>)
        requires
            column < self.column_types().len(),
            T::can_read(self.column_types()[column as int]),
        ensures
            values@.len() == self.rows().len(),
            forall|row: int|
                0 <= row < self.rows().len() ==> #[trigger] self.rows()[row][column as int]
                    == value_or_null(values@[row]),
    ;

    /// The same values, with `column` held as `column_type`. Fails if that does not have one
    /// of them, like an integer that needs more bits.
    fn cast_column(&self, column: usize, column_type: Type) -> (result: Result<
        Self,
        OperatorError,
    >)
        requires
            column < self.column_types().len(),
            can_be_cast(self.column_types()[column as int], column_type),
        ensures
            result matches Ok(cast) ==> {
                &&& cast.rows() == self.rows()
                &&& cast.column_types() == self.column_types().update(column as int, column_type)
            },
    ;

    /// The rows at `positions`, in that order. Fails if there are more than a new column can
    /// have, see `MAX_NEW_ROWS`.
    fn select_rows(&self, allocator: &mut SlabAllocator, positions: &[u32]) -> (result: Result<
        Self,
        OperatorError,
    >)
        requires
            forall|i: int| 0 <= i < positions.len() ==> positions[i] < self.rows().len(),
        ensures
            result matches Ok(selected) ==> {
                &&& selected.rows() == Seq::new(
                    positions.len() as nat,
                    |i: int| self.rows()[positions[i] as int],
                )
                &&& selected.column_types() == self.column_types()
            },
    ;

    /// The columns at `columns`, in that order.
    fn select_columns(&self, columns: &[usize]) -> (selected: Self)
        requires
            has_columns(self.column_types(), columns@),
        ensures
            selected.rows() == self.rows().map_values(|row: Row| pick_columns(row, columns@)),
            selected.column_types() == pick_columns(self.column_types(), columns@),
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
            joined.column_types() == self.column_types() + other.column_types(),
    ;

    /// What the function of `evaluator` returns for each row, whose columns are the arguments.
    /// Fails if the function does.
    fn call_function(&self, evaluator: &mut FunctionEvaluator) -> (results: Result<
        NewColumn,
        OperatorError,
    >)
        requires
            self.column_types() == old(evaluator).function().argument_types(),
        ensures
            final(evaluator).function() == old(evaluator).function(),
            results matches Ok(results) ==> {
                let function = old(evaluator).function();
                &&& results.values() == self.rows().map_values(
                    |arguments: Row| function.call(arguments),
                )
                &&& results.column_type() == function.result_type()
            },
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
            created.column_types() == columns@.map_values(
                |column: NewColumn| column.column_type(),
            ),
    ;

    /// The rows of all `batches`, one batch after the other.
    fn concat(batches: Vec<Self>) -> (all: Self)
        requires
            batches.len() > 0,
            batches@.map_values(|batch: Self| batch.rows()).flatten_alt().len() <= u32::MAX,
            forall|i: int|
                0 <= i < batches.len() ==> (#[trigger] batches[i]).column_types()
                    == batches[0].column_types(),
        ensures
            all.rows() == batches@.map_values(|batch: Self| batch.rows()).flatten_alt(),
            all.column_types() == batches[0].column_types(),
    ;

    /// The same operators, for those of dispatch to take what they send.
    #[cfg(not(verus_only))]
    fn into_dispatch(chain: Chain<Self>) -> RecordBatchOperatorSpec;

    #[cfg(not(verus_only))]
    fn from_dispatch(batches: RecordBatchOperatorSpec) -> Chain<Self>;

    #[cfg(not(verus_only))]
    fn from_record_batch(batch: &RecordBatch) -> &Self;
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
    type Values: Array + Clone + 'static;

    /// Writes a new column of these values.
    #[cfg(not(verus_only))]
    type Writer: WriteColumn<Self>;

    /// The SQL value this is.
    spec fn sql_value(self) -> Value;

    /// Whether these can be read from a column of this type.
    spec fn can_read(column_type: Type) -> bool;

    /// An array with this value only.
    #[cfg(not(verus_only))]
    fn into_array(self) -> ArrayRef;

    /// Reads a row that is not NULL.
    ///
    /// # Safety
    ///
    /// `values` has more than `row` rows.
    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self;
}

impl<'a> ColumnValue<'a> for bool {
    #[cfg(not(verus_only))]
    type Values = BooleanArray;

    #[cfg(not(verus_only))]
    type Writer = WriteElements<BooleanBuilder>;

    open spec fn sql_value(self) -> Value {
        Value::Boolean(self)
    }

    open spec fn can_read(column_type: Type) -> bool {
        column_type == Self::column_type()
    }

    #[cfg(not(verus_only))]
    fn into_array(self) -> ArrayRef {
        Arc::new(BooleanArray::from(vec![self]))
    }

    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self {
        // SAFETY: the caller promises that there is such a row.
        unsafe { values.value_unchecked(row) }
    }
}

} // verus!
/// Integers of one width.
macro_rules! read_integers {
    ($(($integer:ident, $arrow_type:ident, $array:ident),)*) => {
        $(verus! {

        impl<'a> ColumnValue<'a> for $integer {
            #[cfg(not(verus_only))]
            type Values = $array;

            #[cfg(not(verus_only))]
            type Writer = WriteElements<PrimitiveBuilder<$arrow_type>>;

            open spec fn sql_value(self) -> Value {
                Value::Integer(self as int)
            }

            open spec fn can_read(column_type: Type) -> bool {
                column_type == Self::column_type()
            }

            #[cfg(not(verus_only))]
            fn into_array(self) -> ArrayRef {
                Arc::new($array::from_value(self, 1))
            }

            #[cfg(not(verus_only))]
            unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self {
                // SAFETY: the caller promises that there is such a row.
                unsafe { values.value_unchecked(row) }
            }
        }

        } // verus!
        )*
    };
}

read_integers! {
    (i8, Int8Type, Int8Array),
    (i16, Int16Type, Int16Array),
    (i32, Int32Type, Int32Array),
    (i64, Int64Type, Int64Array),
    (u8, UInt8Type, UInt8Array),
    (u16, UInt16Type, UInt16Array),
    (u32, UInt32Type, UInt32Array),
    (u64, UInt64Type, UInt64Array),
}

verus! {

/// Integers of up to 38 digits, as `HUGEINT` is held.
impl<'a> ColumnValue<'a> for i128 {
    #[cfg(not(verus_only))]
    type Values = Decimal128Array;

    #[cfg(not(verus_only))]
    type Writer = WriteDecimals;

    open spec fn sql_value(self) -> Value {
        Value::Integer(self as int)
    }

    open spec fn can_read(column_type: Type) -> bool {
        column_type == Self::column_type()
    }

    #[cfg(not(verus_only))]
    fn into_array(self) -> ArrayRef {
        Decimal { digits: self, scale: 0 }.into_array()
    }

    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self {
        // SAFETY: the caller promises that there is such a row.
        unsafe { values.value_unchecked(row) }
    }
}

/// Text, as its UTF-8 bytes.
impl<'a> ColumnValue<'a> for &'a [u8] {
    #[cfg(not(verus_only))]
    type Values = StringViewArray;

    #[cfg(not(verus_only))]
    type Writer = WriteTexts;

    open spec fn sql_value(self) -> Value {
        Value::Text(self@)
    }

    open spec fn can_read(column_type: Type) -> bool {
        column_type == Self::column_type()
    }

    #[cfg(not(verus_only))]
    fn into_array(self) -> ArrayRef {
        Arc::new(BinaryViewArray::from_iter_values([self]))
    }

    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self {
        // SAFETY: the caller promises that there is such a row.
        unsafe { values.value_unchecked(row) }.as_bytes()
    }
}

/// A point in time, as a column of type `TIMESTAMP` holds it, with a time zone or without: in
/// microseconds since the start of 1970 in UTC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct Microseconds(pub i64);

impl<'a> ColumnValue<'a> for Microseconds {
    #[cfg(not(verus_only))]
    type Values = TimestampMicrosecondArray;

    #[cfg(not(verus_only))]
    type Writer = WriteElements<PrimitiveBuilder<TimestampMicrosecondType>>;

    open spec fn sql_value(self) -> Value {
        Value::Timestamp(self.0 * 1000)
    }

    open spec fn can_read(column_type: Type) -> bool {
        column_type is Timestamp || column_type is TimestampTz
    }

    #[cfg(not(verus_only))]
    fn into_array(self) -> ArrayRef {
        Arc::new(TimestampMicrosecondArray::from_value(self.0, 1))
    }

    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self {
        // SAFETY: the caller promises that there is such a row.
        Microseconds(unsafe { values.value_unchecked(row) })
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

    #[cfg(not(verus_only))]
    type Writer = WriteElements<PrimitiveBuilder<TimestampNanosecondType>>;

    open spec fn sql_value(self) -> Value {
        Value::Timestamp(self.0 as int)
    }

    open spec fn can_read(column_type: Type) -> bool {
        column_type is TimestampNs || column_type is TimestampTzNs
    }

    #[cfg(not(verus_only))]
    fn into_array(self) -> ArrayRef {
        Arc::new(TimestampNanosecondArray::from_value(self.0, 1))
    }

    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self {
        // SAFETY: the caller promises that there is such a row.
        Nanoseconds(unsafe { values.value_unchecked(row) })
    }
}

/// A day, counted from the first of 1970.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct Days(pub i32);

impl<'a> ColumnValue<'a> for Days {
    #[cfg(not(verus_only))]
    type Values = Date32Array;

    #[cfg(not(verus_only))]
    type Writer = WriteElements<PrimitiveBuilder<Date32Type>>;

    open spec fn sql_value(self) -> Value {
        Value::Date(self.0 as int)
    }

    open spec fn can_read(column_type: Type) -> bool {
        column_type == Self::column_type()
    }

    #[cfg(not(verus_only))]
    fn into_array(self) -> ArrayRef {
        Arc::new(Date32Array::from_value(self.0, 1))
    }

    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self {
        // SAFETY: the caller promises that there is such a row.
        Days(unsafe { values.value_unchecked(row) })
    }
}

/// `digits` divided by ten to the power of `scale`. A new column only holds decimals with one
/// scale, and up to 38 digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decimal {
    pub digits: i128,
    pub scale: i8,
}

impl<'a> ColumnValue<'a> for Decimal {
    #[cfg(not(verus_only))]
    type Values = Decimal128Array;

    #[cfg(not(verus_only))]
    type Writer = WriteDecimals;

    open spec fn sql_value(self) -> Value {
        Value::Decimal { digits: self.digits as int, scale: self.scale as int }
    }

    open spec fn can_read(column_type: Type) -> bool {
        column_type is Decimal && !is_narrow_decimal(column_type)
    }

    #[cfg(not(verus_only))]
    fn into_array(self) -> ArrayRef {
        let digits = Decimal128Array::from_value(self.digits, 1);
        let decimal = digits.with_precision_and_scale(DECIMAL128_MAX_PRECISION, self.scale);
        Arc::new(decimal.expect("the scale of a decimal is at most 38"))
    }

    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self {
        // SAFETY: the caller promises that there is such a row.
        Decimal { digits: unsafe { values.value_unchecked(row) }, scale: values.scale() }
    }
}

impl<'a> ColumnValue<'a> for f64 {
    #[cfg(not(verus_only))]
    type Values = Float64Array;

    #[cfg(not(verus_only))]
    type Writer = WriteElements<PrimitiveBuilder<Float64Type>>;

    open spec fn sql_value(self) -> Value {
        Value::Float(self)
    }

    open spec fn can_read(column_type: Type) -> bool {
        column_type == Self::column_type()
    }

    #[cfg(not(verus_only))]
    fn into_array(self) -> ArrayRef {
        Arc::new(Float64Array::from_value(self, 1))
    }

    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self {
        // SAFETY: the caller promises that there is such a row.
        unsafe { values.value_unchecked(row) }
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

/// Whether `row` has all `columns`. It can also be the list of the types of all columns.
pub open spec fn has_columns<T>(row: Seq<T>, columns: Seq<usize>) -> bool {
    forall|i: int| 0 <= i < columns.len() ==> #[trigger] columns[i] < row.len()
}

/// What `row` has in `columns`, in that order.
pub open spec fn pick_columns<T>(row: Seq<T>, columns: Seq<usize>) -> Seq<T> {
    columns.map_values(|column: usize| row[column as int])
}

} // verus!
