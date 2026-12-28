//! The Rust types that the values of a column can be read and written as.

#[cfg(verus_only)]
use crate::pipeline::column_type::{HasColumnType, is_narrow_decimal};
#[cfg(not(verus_only))]
use crate::pipeline::write_arrow::{
    WriteColumn, WriteDecimals, WriteElements, WriteUuids, WriteViews,
};
#[cfg(verus_only)]
use crate::sql::float::widen;
#[cfg(verus_only)]
use crate::sql::function::PivotFunction;
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
#[cfg(not(verus_only))]
use arrow_array::types::{
    BinaryViewType, Date32Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, IntervalMonthDayNanoType, StringViewType, Time64MicrosecondType,
    TimestampMicrosecondType, TimestampNanosecondType, UInt8Type, UInt16Type, UInt32Type,
    UInt64Type,
};
#[cfg(not(verus_only))]
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, IntervalMonthDayNanoArray, StringViewArray, Time64MicrosecondArray,
    TimestampMicrosecondArray, TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
#[cfg(not(verus_only))]
use arrow_schema::DECIMAL128_MAX_PRECISION;
#[cfg(not(verus_only))]
use dispatch::arrays::{BooleanBuilder, PrimitiveBuilder};
#[cfg(verus_only)]
use planner::types::Type;
#[cfg(not(verus_only))]
use std::sync::Arc;
use vstd::prelude::*;

verus! {

// Pivot only runs where a `usize` has 64 bits. The Rust compiler checks this.
global size_of usize == 8;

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
    type Writer = WriteViews<StringViewType>;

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

/// The time of a day, as a column of type `TIME` holds it: in microseconds since the start of the
/// day.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct TimeOfDay(pub i64);

impl<'a> ColumnValue<'a> for TimeOfDay {
    #[cfg(not(verus_only))]
    type Values = Time64MicrosecondArray;

    #[cfg(not(verus_only))]
    type Writer = WriteElements<PrimitiveBuilder<Time64MicrosecondType>>;

    open spec fn sql_value(self) -> Value {
        Value::Time(self.0 as int)
    }

    open spec fn can_read(column_type: Type) -> bool {
        column_type == Self::column_type()
    }

    #[cfg(not(verus_only))]
    fn into_array(self) -> ArrayRef {
        Arc::new(Time64MicrosecondArray::from_value(self.0, 1))
    }

    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self {
        // SAFETY: the caller promises that there is such a row.
        TimeOfDay(unsafe { values.value_unchecked(row) })
    }
}

/// A span of time. Neither a month nor a day has a fixed length, so these stay apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Interval {
    pub months: i32,
    pub days: i32,
    pub nanoseconds: i64,
}

impl<'a> ColumnValue<'a> for Interval {
    #[cfg(not(verus_only))]
    type Values = IntervalMonthDayNanoArray;

    #[cfg(not(verus_only))]
    type Writer = WriteElements<PrimitiveBuilder<IntervalMonthDayNanoType>>;

    open spec fn sql_value(self) -> Value {
        Value::Interval {
            months: self.months as int,
            days: self.days as int,
            nanoseconds: self.nanoseconds as int,
        }
    }

    open spec fn can_read(column_type: Type) -> bool {
        column_type == Self::column_type()
    }

    #[cfg(not(verus_only))]
    fn into_array(self) -> ArrayRef {
        Arc::new(IntervalMonthDayNanoArray::from_value(self.into(), 1))
    }

    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self {
        // SAFETY: the caller promises that there is such a row.
        let interval = unsafe { values.value_unchecked(row) };
        Interval {
            months: interval.months,
            days: interval.days,
            nanoseconds: interval.nanoseconds,
        }
    }
}

/// A value of a column of type `BLOB`, which does not have to be text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bytes<'a>(pub &'a [u8]);

impl<'a> ColumnValue<'a> for Bytes<'a> {
    #[cfg(not(verus_only))]
    type Values = BinaryViewArray;

    #[cfg(not(verus_only))]
    type Writer = WriteViews<BinaryViewType>;

    open spec fn sql_value(self) -> Value {
        Value::Binary(self.0@)
    }

    open spec fn can_read(column_type: Type) -> bool {
        column_type == Self::column_type()
    }

    #[cfg(not(verus_only))]
    fn into_array(self) -> ArrayRef {
        Arc::new(BinaryViewArray::from_iter_values([self.0]))
    }

    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self {
        // SAFETY: the caller promises that there is such a row.
        Bytes(unsafe { values.value_unchecked(row) })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Uuid(pub [u8; 16]);

impl<'a> ColumnValue<'a> for Uuid {
    #[cfg(not(verus_only))]
    type Values = FixedSizeBinaryArray;

    #[cfg(not(verus_only))]
    type Writer = WriteUuids;

    open spec fn sql_value(self) -> Value {
        Value::Uuid(self.0@)
    }

    open spec fn can_read(column_type: Type) -> bool {
        column_type == Self::column_type()
    }

    #[cfg(not(verus_only))]
    fn into_array(self) -> ArrayRef {
        let uuid = FixedSizeBinaryArray::try_from_iter([self.0].iter());
        Arc::new(uuid.expect("an array can have values of 16 bytes"))
    }

    #[cfg(not(verus_only))]
    unsafe fn read_from(values: &'a Self::Values, row: usize) -> Self {
        // SAFETY: the caller promises that there is such a row.
        let bytes = unsafe { values.value_unchecked(row) };
        Uuid(bytes.try_into().expect("a UUID has 16 bytes"))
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

/// It is the same number as a float of 64 bits, which is how proofs see it.
impl<'a> ColumnValue<'a> for f32 {
    #[cfg(not(verus_only))]
    type Values = Float32Array;

    #[cfg(not(verus_only))]
    type Writer = WriteElements<PrimitiveBuilder<Float32Type>>;

    open spec fn sql_value(self) -> Value {
        Value::Float(widen(self))
    }

    open spec fn can_read(column_type: Type) -> bool {
        column_type == Self::column_type()
    }

    #[cfg(not(verus_only))]
    fn into_array(self) -> ArrayRef {
        Arc::new(Float32Array::from_value(self, 1))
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

} // verus!
