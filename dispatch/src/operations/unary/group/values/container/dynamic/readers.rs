//! Numeric column readers used by the dynamic container.
//!
//! - [`I64Reader`] — an integer column (UInt16/Int16/Int32/Int64) widened to `i64`, a
//!   `Decimal64` column's raw unscaled `i64` values read as-is, or a date or
//!   timestamp column read as the day or microsecond count it stores.
//! - [`F64Reader`] — a float column (Float32/Float64), widened to `f64`.
//! - [`U128Reader`] — a `Decimal128` column, read as a full `i128`.
//!
//! Each reader downcasts its Arrow column once when binding the batch. Reading
//! a row then returns one stable Rust type without inspecting the data type;
//! the op the reader feeds is chosen by the
//! [`OperationReader`](super::OperationReader) variant, not by the reader.

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal64Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, TimestampMicrosecondType, UInt16Type,
};
use arrow_array::{PrimitiveArray, RecordBatch};
use arrow_schema::{DataType, TimeUnit};

/// The values of an integer column read as `i64`. A `Decimal64` column reads as
/// its raw unscaled `i64` values (every value of a column shares its scale, so
/// the raw ordering and sums are the decimal ones), a `Date32` column as the
/// `i32` day counts it stores, and a `Timestamp` column as the `i64` microsecond
/// counts it stores.
pub enum I64Reader<'b> {
    U16(&'b [u16]),
    I16(&'b [i16]),
    I32(&'b [i32]),
    I64(&'b [i64]),
}

impl<'b> I64Reader<'b> {
    pub(crate) fn bind(batch: &'b RecordBatch, column: usize) -> Self {
        let col = batch.column(column);
        match col.data_type() {
            DataType::UInt16 => I64Reader::U16(col.as_primitive::<UInt16Type>().values()),
            DataType::Int16 => I64Reader::I16(col.as_primitive::<Int16Type>().values()),
            DataType::Int32 => I64Reader::I32(col.as_primitive::<Int32Type>().values()),
            DataType::Date32 => I64Reader::I32(col.as_primitive::<Date32Type>().values()),
            DataType::Int64 => I64Reader::I64(col.as_primitive::<Int64Type>().values()),
            DataType::Decimal64(_, _) => {
                I64Reader::I64(col.as_primitive::<Decimal64Type>().values())
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                I64Reader::I64(col.as_primitive::<TimestampMicrosecondType>().values())
            }
            other => panic!("integer aggregate over unsupported column type {other:?}"),
        }
    }
    #[inline(always)]
    pub(crate) fn read(&self, idx: usize) -> i64 {
        match self {
            I64Reader::U16(values) => (unsafe { *values.get_unchecked(idx) }) as i64,
            I64Reader::I16(values) => (unsafe { *values.get_unchecked(idx) }) as i64,
            I64Reader::I32(values) => (unsafe { *values.get_unchecked(idx) }) as i64,
            I64Reader::I64(values) => unsafe { *values.get_unchecked(idx) },
        }
    }
}

/// A float column bound at one of the supported widths, read as `f64`.
pub enum F64Reader<'b> {
    F32(&'b PrimitiveArray<Float32Type>),
    F64(&'b PrimitiveArray<Float64Type>),
}

impl<'b> F64Reader<'b> {
    pub(crate) fn bind(batch: &'b RecordBatch, column: usize) -> Self {
        let col = batch.column(column);
        match col.data_type() {
            DataType::Float32 => F64Reader::F32(col.as_primitive::<Float32Type>()),
            DataType::Float64 => F64Reader::F64(col.as_primitive::<Float64Type>()),
            other => panic!("float aggregate over unsupported column type {other:?}"),
        }
    }
    #[inline(always)]
    pub(crate) fn read(&self, idx: usize) -> f64 {
        match self {
            F64Reader::F32(a) => (unsafe { a.value_unchecked(idx) }) as f64,
            F64Reader::F64(a) => unsafe { a.value_unchecked(idx) },
        }
    }
}

/// A Decimal128 column read as `i128`, preserving wide partial aggregates.
pub struct U128Reader<'b>(&'b PrimitiveArray<Decimal128Type>);

impl<'b> U128Reader<'b> {
    pub(crate) fn bind(batch: &'b RecordBatch, column: usize) -> Self {
        let col = batch.column(column);
        match col.data_type() {
            DataType::Decimal128(_, _) => U128Reader(col.as_primitive::<Decimal128Type>()),
            other => panic!("wide aggregate over unsupported column type {other:?}"),
        }
    }
    #[inline(always)]
    pub(crate) fn read(&self, idx: usize) -> i128 {
        unsafe { self.0.value_unchecked(idx) }
    }
}
