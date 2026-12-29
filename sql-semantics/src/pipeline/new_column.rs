//! New columns, whose values are in the memory of the ring. [`ColumnBuilder`] writes them one by
//! one. A `SlabColumn` of numbers or times, which can be written many at a time, becomes a column
//! with [`create_column`] or [`create_column_with_nulls`]. [`create_decimal_column`] is for the
//! digits of decimals, and [`create_boolean_column`] for bits. `views` has the same for texts.
//! [`create_null_column`] has no values at all.
//!
//! For a column that repeats a few texts, write each text once, and use `dispatch::arrays::take`
//! on that column. Of a text with more than 12 bytes, it only copies where the text is. If a row
//! is NULL, the first column needs a NULL to take.

#[cfg(not(verus_only))]
use crate::pipeline::arrow_batch::reinterpret_as_type;
#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
use crate::pipeline::column::SliceValue;
#[cfg(verus_only)]
use crate::pipeline::column::is_marked;
use crate::pipeline::column_type::HasColumnType;
#[cfg(verus_only)]
use crate::pipeline::column_type::{has_digits, is_narrow_decimal};
#[cfg(verus_only)]
use crate::pipeline::column_value::value_or_null;
use crate::pipeline::column_value::{
    ColumnValue, Days, Decimal, Microseconds, Nanoseconds, TimeOfDay,
};
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::pipeline::ring_memory::SlabValues;
#[cfg(verus_only)]
use crate::pipeline::stored_integer::{can_be_reinterpreted, reinterpret, stored_value};
#[cfg(not(verus_only))]
use crate::pipeline::write_arrow::{
    CreateWriter, WriteColumn, WriteDecimals, create_array, create_array_with_nulls,
    create_booleans, create_decimals, create_nulls_of_type,
};
use crate::sql::value::Value;
use arrow_array::ArrayRef;
#[cfg(not(verus_only))]
use arrow_array::types::{
    ArrowPrimitiveType, Date32Type, Decimal64Type, Decimal128Type, DecimalType, Float32Type,
    Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, Time64MicrosecondType,
    TimestampMicrosecondType, TimestampNanosecondType, UInt8Type, UInt16Type, UInt32Type,
    UInt64Type,
};
use dispatch::UnaryError;
use dispatch::arrays::{BitmapBuilder, SlabColumn};
use planner::types::Type;
#[cfg(not(verus_only))]
use planner::types::physical_arrow_type;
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

/// A number or a time that Arrow holds the way Rust does, whatever its value is. An `i128` is not
/// one, as a column only has integers of up to 38 digits.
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

/// A column of these values, where each row without a mark is NULL. Without `marks`, none is. The
/// column takes over the memory of both lists.
#[verifier::external_body]
pub fn create_column<'a, T: Copy + ArrowNumber<'a>>(
    values: SlabColumn<T>,
    marks: Option<SlabColumn<u8>>,
) -> (column: ArrayRef)
    requires
        marks matches Some(marks) ==> values.values().len() <= 8 * marks.values().len(),
    ensures
        column.values() == match marks {
            Some(marks) => marked_values(values.values(), marks.values()),
            None => values.values().map_values(|value: T| value.sql_value()),
        },
        column.column_type() == T::column_type(),
{
    trusted_body!(create_array::<T, T::ArrowType>(values, marks))
}

/// `values`, where each without a mark is NULL. Without `marks`, none is.
pub open spec fn values_or_nulls(values: Seq<Value>, marks: Option<BitmapBuilder>) -> Seq<Value> {
    match marks {
        Some(marks) => Seq::new(
            values.len(),
            |row: int|
                if marks.values()[row] {
                    values[row]
                } else {
                    Value::Null
                },
        ),
        None => values,
    }
}

pub open spec fn has_mark(marks: Option<BitmapBuilder>, row: int) -> bool {
    marks matches Some(marks) ==> marks.values()[row]
}

/// The same as `create_column` for marks that were written one after the other.
#[verifier::external_body]
pub fn create_column_with_nulls<'a, T: Copy + ArrowNumber<'a>>(
    values: SlabColumn<T>,
    marks: BitmapBuilder,
) -> (column: ArrayRef)
    requires
        values.values().len() == marks.values().len(),
    ensures
        column.values() == values_or_nulls(
            values.values().map_values(|value: T| value.sql_value()),
            Some(marks),
        ),
        column.column_type() == T::column_type(),
{
    trusted_body!(create_array_with_nulls::<T, T::ArrowType>(values, Some(marks)))
}

/// The same as `Batch::reinterpret_column` for a column that is not in a batch.
#[verifier::external_body]
pub fn reinterpret_values(column: &ArrayRef, column_type: &Type) -> (result: Result<
    ArrayRef,
    UnaryError,
>)
    requires
        can_be_reinterpreted(column.column_type(), *column_type),
    ensures
        result matches Ok(changed) ==> {
            &&& changed.values() == column.values().map_values(
                |value: Value| reinterpret(value, column.column_type(), *column_type),
            )
            &&& changed.column_type() == *column_type
        },
{
    trusted_body!(
        reinterpret_as_type(column, &physical_arrow_type(column_type)).map_err(
            |error| UnaryError::Operator(error.into()),
        )
    )
}

/// A type that Arrow holds the digits of decimals as.
pub trait DecimalDigits: Copy {
    #[cfg(not(verus_only))]
    type ArrowType: DecimalType;

    spec fn digits(self) -> int;

    /// Whether a column of `column_type` has its values as this type.
    spec fn are_digits_in(column_type: Type) -> bool;
}

impl DecimalDigits for i64 {
    #[cfg(not(verus_only))]
    type ArrowType = Decimal64Type;

    open spec fn digits(self) -> int {
        self as int
    }

    open spec fn are_digits_in(column_type: Type) -> bool {
        is_narrow_decimal(column_type)
    }
}

/// Integers of 128 bits are decimals in Arrow.
impl DecimalDigits for i128 {
    #[cfg(not(verus_only))]
    type ArrowType = Decimal128Type;

    open spec fn digits(self) -> int {
        self as int
    }

    open spec fn are_digits_in(column_type: Type) -> bool {
        column_type is Int128 || column_type is Decimal && !is_narrow_decimal(column_type)
    }
}

/// How many digits a value of the type can have.
pub open spec fn most_digits(column_type: Type) -> nat {
    match column_type {
        Type::Decimal { precision, .. } => precision as nat,
        _ => 38,
    }
}

/// A column of decimals with these digits. Nothing checks while the query runs that there are not
/// too many. Fails if Arrow does not have the type.
#[verifier::external_body]
pub fn create_decimal_column<T: DecimalDigits>(
    values: SlabColumn<T>,
    marks: Option<BitmapBuilder>,
    column_type: &Type,
) -> (result: Result<ArrayRef, UnaryError>)
    requires
        T::are_digits_in(*column_type),
        marks matches Some(marks) ==> values.values().len() == marks.values().len(),
        forall|row: int|
            0 <= row < values.values().len() && has_mark(marks, row) ==> has_digits(
                (#[trigger] values.values()[row]).digits(),
                most_digits(*column_type),
            ),
    ensures
        result matches Ok(column) ==> {
            &&& column.values() == values_or_nulls(
                values.values().map_values(|value: T| stored_value(value.digits(), *column_type)),
                marks,
            )
            &&& column.column_type() == *column_type
        },
{
    trusted_body!({
        let (precision, scale) = match column_type {
            Type::Decimal { precision, scale } => (*precision, *scale),
            _ => (38, 0),
        };
        create_decimals::<T, T::ArrowType>(values, marks, precision, scale)
    })
}

/// A column of booleans, where a set bit is true.
#[verifier::external_body]
pub fn create_boolean_column(values: BitmapBuilder, marks: Option<BitmapBuilder>) -> (column:
    ArrayRef)
    requires
        marks matches Some(marks) ==> values.values().len() == marks.values().len(),
    ensures
        column.values() == values_or_nulls(
            values.values().map_values(|value: bool| Value::Boolean(value)),
            marks,
        ),
        column.column_type() == Type::Boolean,
{
    trusted_body!(create_booleans(values, marks))
}

/// A column of `row_count` rows that are all NULL.
#[verifier::external_body]
pub fn create_null_column(
    allocator: &mut SlabAllocator,
    column_type: &Type,
    row_count: usize,
) -> (column: ArrayRef)
    requires
        row_count <= MAX_NEW_ROWS,
    ensures
        column.values() == Seq::new(row_count as nat, |row: int| Value::Null),
        column.column_type() == *column_type,
{
    trusted_body!(create_nulls_of_type(allocator, &physical_arrow_type(column_type), row_count))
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
