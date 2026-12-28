//! New columns, whose values are in the memory of the ring. [`ColumnBuilder`] writes them one by
//! one. A [`RingArray`] of numbers or times, which can be written many at a time, becomes a column
//! as it is.
//!
//! For a column that repeats a few texts, write each text once, and use `dispatch::arrays::take`
//! on that column. Of a text with more than 12 bytes, it only copies where the text is. If a row
//! is NULL, the first column needs a NULL to take.

#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
use crate::pipeline::column::SliceValue;
#[cfg(verus_only)]
use crate::pipeline::column::is_marked;
use crate::pipeline::column_type::HasColumnType;
#[cfg(verus_only)]
use crate::pipeline::column_value::value_or_null;
use crate::pipeline::column_value::{
    ColumnValue, Days, Decimal, Microseconds, Nanoseconds, TimeOfDay,
};
use crate::pipeline::ring_memory::{RingArray, SlabAllocator};
#[cfg(not(verus_only))]
use crate::pipeline::write_arrow::{CreateWriter, WriteColumn, WriteDecimals, create_array};
use crate::sql::value::Value;
use arrow_array::ArrayRef;
#[cfg(not(verus_only))]
use arrow_array::types::{
    ArrowPrimitiveType, Date32Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, Time64MicrosecondType, TimestampMicrosecondType, TimestampNanosecondType, UInt8Type,
    UInt16Type, UInt32Type, UInt64Type,
};
use dispatch::UnaryError;
#[cfg(verus_only)]
use planner::types::Type;
#[cfg(verus_only)]
use std::marker::PhantomData;
use vstd::prelude::*;

verus! {

/// How many rows a new column can have. One buffer of the ring has to have room for them, and a
/// value takes up to 16 bytes there. An operator with more rows to send creates several batches.
pub const MAX_NEW_ROWS: usize = 131072;

/// A column that is being written.
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ColumnBuilder<'a, T: ColumnValue<'a>> {
    #[cfg(verus_only)]
    phantom: PhantomData<&'a T>,
    #[cfg(not(verus_only))]
    writer: T::Writer,
}

impl<'a, T: ColumnValue<'a>> View for ColumnBuilder<'a, T> {
    type V = Seq<Value>;

    /// The values written so far.
    uninterp spec fn view(&self) -> Seq<Value>;
}

impl<'a, T: ColumnValue<'a>> ColumnBuilder<'a, T> {
    /// How many values there is room for.
    pub uninterp spec fn capacity(&self) -> nat;

    pub uninterp spec fn column_type(&self) -> Type;

    #[verifier::external_body]
    pub fn new(allocator: &mut SlabAllocator, capacity: usize) -> (builder: Self) where
        T: HasColumnType,

        requires
            capacity <= MAX_NEW_ROWS,
        ensures
            builder@ == Seq::<Value>::empty(),
            builder.capacity() == capacity,
            builder.column_type() == T::column_type(),
    {
        trusted_body!(ColumnBuilder { writer: T::Writer::new(allocator, capacity) })
    }

    /// Writes the value of the next row, where `None` is NULL. Fails if Arrow cannot hold the
    /// value, like a text that is not UTF-8.
    #[verifier::external_body]
    pub fn push(&mut self, allocator: &mut SlabAllocator, value: Option<T>) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            old(self)@.len() < old(self).capacity(),
        ensures
            result is Ok ==> {
                &&& final(self)@ == old(self)@.push(value_or_null(value))
                &&& final(self).capacity() == old(self).capacity()
                &&& final(self).column_type() == old(self).column_type()
            },
    {
        trusted_body!(self.writer.write(allocator, value))
    }

    #[verifier::external_body]
    pub fn finish(self) -> (column: ArrayRef)
        ensures
            column.values() == self@,
            column.column_type() == self.column_type(),
    {
        trusted_body!(self.writer.finish())
    }
}

impl ColumnBuilder<'static, Decimal> {
    /// Fails to write a decimal with another scale.
    #[verifier::external_body]
    pub fn with_scale(allocator: &mut SlabAllocator, capacity: usize, scale: i8) -> (builder: Self)
        requires
            capacity <= MAX_NEW_ROWS,
            0 <= scale <= 38,
        ensures
            builder@ == Seq::<Value>::empty(),
            builder.capacity() == capacity,
            builder.column_type() == (Type::Decimal { precision: 38, scale }),
    {
        trusted_body!(ColumnBuilder {
            writer: WriteDecimals::with_scale(allocator, capacity, scale),
        })
    }
}

/// A number or a time that Arrow holds the way a [`RingArray`] does, whatever its value is. An
/// `i128` is not one, as a column only has integers of up to 38 digits.
pub trait ArrowNumber<'a>: SliceValue<'a> + HasColumnType {
    #[cfg(not(verus_only))]
    type ArrowType: ArrowPrimitiveType;
}

/// The value of each row, where a row without a mark is NULL. Each of `marks` is for eight rows.
pub open spec fn marked_values<'a, T: ColumnValue<'a>>(values: Seq<T>, marks: Seq<u8>) -> Seq<
    Value,
> {
    Seq::new(
        values.len(),
        |row: int|
            if is_marked(marks[row / 8], row % 8) {
                values[row].sql_value()
            } else {
                Value::Null
            },
    )
}

impl<T: Copy> RingArray<T> {
    /// A column of these values, without a NULL. It takes over their memory.
    #[verifier::external_body]
    pub fn into_column<'a>(self) -> (column: ArrayRef) where T: ArrowNumber<'a>
        requires
            self@.len() <= MAX_NEW_ROWS,
        ensures
            column.values() == self@.map_values(|value: T| value.sql_value()),
            column.column_type() == T::column_type(),
    {
        trusted_body!(create_array::<T, T::ArrowType>(self.values, None))
    }

    /// A column of these values, where each row without a mark is NULL. It takes over the memory of
    /// both lists.
    #[verifier::external_body]
    pub fn into_column_with_nulls<'a>(self, marks: RingArray<u8>) -> (column: ArrayRef) where
        T: ArrowNumber<'a>,

        requires
            self@.len() <= MAX_NEW_ROWS,
            self@.len() <= 8 * marks@.len(),
        ensures
            column.values() == marked_values(self@, marks@),
            column.column_type() == T::column_type(),
    {
        trusted_body!(create_array::<T, T::ArrowType>(self.values, Some(marks.values)))
    }
}

} // verus!
macro_rules! name_arrow_types {
    ($(($number:ident, $arrow_type:ident),)*) => {
        $(verus! {

        impl<'a> ArrowNumber<'a> for $number {
            #[cfg(not(verus_only))]
            type ArrowType = $arrow_type;
        }

        } // verus!
        )*
    };
}

name_arrow_types! {
    (i8, Int8Type),
    (i16, Int16Type),
    (i32, Int32Type),
    (i64, Int64Type),
    (u8, UInt8Type),
    (u16, UInt16Type),
    (u32, UInt32Type),
    (u64, UInt64Type),
    (f32, Float32Type),
    (f64, Float64Type),
    (Days, Date32Type),
    (Microseconds, TimestampMicrosecondType),
    (Nanoseconds, TimestampNanosecondType),
    (TimeOfDay, Time64MicrosecondType),
}
