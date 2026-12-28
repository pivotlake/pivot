//! What the values of a column can be, by its type.
//!
//! Two columns with the same values can have different types: a column of small integers can be
//! an `Int32` or an `Int64`. An operator can only read the types that it is written for.
//! `Batch::cast_column` changes the type of a column.

#[cfg(verus_only)]
use crate::pipeline::column_value::{
    Bytes, Days, Decimal, Interval, Microseconds, Nanoseconds, TimeOfDay, Uuid, has_scale,
    is_null_or,
};
#[cfg(verus_only)]
use crate::sql::number::{NumberType, cast};
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
use arrow_schema::{DataType, Field};
use planner::types::{StructField, Type, physical_arrow_type};
#[cfg(verus_only)]
use vstd::arithmetic::power::pow;
use vstd::prelude::*;

verus! {

#[verifier::external_type_specification]
pub struct ExType(Type);

#[verifier::external_type_specification]
pub struct ExStructField(StructField);

pub assume_specification[ <Type as Clone>::clone ](column_type: &Type) -> (copy: Type)
    ensures
        copy == *column_type,
;

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExDataType(DataType);

/// The type that `physical_arrow_type` was called with to get `data_type`. Arrow has the same
/// type for some of them.
pub uninterp spec fn pivot_type(data_type: DataType) -> Type;

pub assume_specification[ physical_arrow_type ](column_type: &Type) -> (data_type: DataType)
    ensures
        pivot_type(data_type) == *column_type,
;

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExField(Field);

/// The type of the column that `field` describes.
pub uninterp spec fn field_type(field: Field) -> Type;

pub open spec fn field_types(fields: Seq<Field>) -> Seq<Type> {
    fields.map_values(|field: Field| field_type(field))
}

/// Describes a column that can have NULLs.
#[verifier::external_body]
pub fn create_field(name: &str, column_type: &Type) -> (field: Field)
    ensures
        field_type(field) == *column_type,
{
    Field::new(name, physical_arrow_type(column_type), true)
}

/// Whether `column` of `row` is NULL or a value of `column_type`.
pub open spec fn is_null_or_value(row: Row, column: int, column_type: Type) -> bool {
    match column_type {
        Type::Int8 => is_null_or::<i8>(row, column),
        Type::Int16 => is_null_or::<i16>(row, column),
        Type::Int32 => is_null_or::<i32>(row, column),
        Type::Int64 => is_null_or::<i64>(row, column),
        Type::UInt8 => is_null_or::<u8>(row, column),
        Type::UInt16 => is_null_or::<u16>(row, column),
        Type::UInt32 => is_null_or::<u32>(row, column),
        Type::UInt64 => is_null_or::<u64>(row, column),
        Type::Int128 => {
            &&& is_null_or::<i128>(row, column)
            &&& row[column] matches Value::Integer(value) ==> has_digits(value, 38)
        },
        Type::Boolean => is_null_or::<bool>(row, column),
        Type::Date => is_null_or::<Days>(row, column),
        Type::Timestamp | Type::TimestampTz => is_null_or::<Microseconds>(row, column),
        Type::TimestampNs | Type::TimestampTzNs => is_null_or::<Nanoseconds>(row, column),
        Type::Decimal { precision, scale } => {
            &&& is_null_or::<Decimal>(row, column)
            &&& has_scale(row, column, scale as int)
            &&& row[column] matches Value::Decimal { digits, .. } ==> has_digits(
                digits,
                precision as nat,
            )
        },
        Type::Float32 => is_null_or::<f32>(row, column),
        Type::Float64 => is_null_or::<f64>(row, column),
        Type::Utf8 => is_null_or::<&[u8]>(row, column),
        Type::Variant => 0 <= column < row.len() && (row[column] is Null || row[column] is Variant),
        Type::Interval => is_null_or::<Interval>(row, column),
        Type::Struct(_) => 0 <= column < row.len() && (row[column] is Null
            || row[column] is Struct),
        Type::List(_) => 0 <= column < row.len() && (row[column] is Null || row[column] is List),
        Type::Map { .. } => 0 <= column < row.len() && (row[column] is Null || row[column] is Map),
        Type::Binary => is_null_or::<Bytes>(row, column),
        Type::Uuid => is_null_or::<Uuid>(row, column),
        Type::Time => is_null_or::<TimeOfDay>(row, column),
    }
}

pub open spec fn is_integer(column_type: Type) -> bool {
    match column_type {
        Type::Int8
        | Type::Int16
        | Type::Int32
        | Type::Int64
        | Type::UInt8
        | Type::UInt16
        | Type::UInt32
        | Type::UInt64
        | Type::Int128 => true,
        _ => false,
    }
}

pub open spec fn is_float(column_type: Type) -> bool {
    column_type is Float32 || column_type is Float64
}

/// Whether pivot keeps the digits of a decimal in 64 bits. Otherwise it needs 128.
pub open spec fn is_narrow_decimal(column_type: Type) -> bool {
    column_type matches Type::Decimal { precision, .. } && precision <= 18
}

/// Whether `compare` says which of two values of the type is greater.
pub open spec fn has_order(column_type: Type) -> bool {
    match column_type {
        Type::Interval
        | Type::Variant
        | Type::Struct(_)
        | Type::List(_)
        | Type::Map { .. }
        | Type::Uuid => false,
        _ => true,
    }
}

/// The type that SQL calculates with for the numbers of a column. `None` if it has no numbers.
pub open spec fn number_type(column_type: Type) -> Option<NumberType> {
    let integers = |smallest: int, largest: int| Some(NumberType::Integer { smallest, largest });
    match column_type {
        Type::Int8 => integers(i8::MIN as int, i8::MAX as int),
        Type::Int16 => integers(i16::MIN as int, i16::MAX as int),
        Type::Int32 => integers(i32::MIN as int, i32::MAX as int),
        Type::Int64 => integers(i64::MIN as int, i64::MAX as int),
        Type::UInt8 => integers(0, u8::MAX as int),
        Type::UInt16 => integers(0, u16::MAX as int),
        Type::UInt32 => integers(0, u32::MAX as int),
        Type::UInt64 => integers(0, u64::MAX as int),
        Type::Int128 => Some(NumberType::HugeInteger),
        Type::Float32 => Some(NumberType::Real),
        Type::Float64 => Some(NumberType::Double),
        Type::Decimal { precision, scale } => Some(
            NumberType::Decimal { precision: precision as nat, scale: scale as int },
        ),
        _ => None,
    }
}

/// Whether a column of type `from` can be cast to type `to`. The cast fails if `to` does not have
/// one of the values.
pub open spec fn can_be_cast(from: Type, to: Type) -> bool {
    ||| keeps_values(from, to)
    ||| number_type(from) is Some && number_type(to) is Some && !is_rounded_differently(from, to)
}

/// What a value of a column is after the column is cast to `column_type`.
pub open spec fn cast_to_type(value: Value, column_type: Type) -> Value {
    match number_type(column_type) {
        Some(target) => cast(value, target),
        None => value,
    }
}

/// Whether Arrow gives other floats for this cast than `cast` says. It turns an integer of 128 bits
/// into a float of 64 bits before one of 32, and no float is exactly 10^23, or a larger power of
/// ten.
pub open spec fn is_rounded_differently(from: Type, to: Type) -> bool {
    ||| from is Int128 && to is Float32
    ||| is_float(from) && has_many_places(to)
    ||| has_many_places(from) && is_float(to)
}

pub open spec fn has_many_places(column_type: Type) -> bool {
    column_type matches Type::Decimal { scale, .. } && scale > 22
}

/// Whether all values stay the same if a column of type `from` is cast to type `to`.
pub open spec fn keeps_values(from: Type, to: Type) -> bool {
    ||| from == to
    ||| is_integer(from) && is_integer(to)
    ||| from matches Type::Decimal { precision, scale } && to matches Type::Decimal {
        precision: most_digits,
        scale: same_scale,
    } && scale == same_scale && precision <= most_digits
    ||| (from is Timestamp || from is TimestampTz) && match to {
        Type::Timestamp | Type::TimestampTz | Type::TimestampNs | Type::TimestampTzNs => true,
        _ => false,
    }
    ||| (from is TimestampNs || from is TimestampTzNs) && (to is TimestampNs
        || to is TimestampTzNs)
}

/// Whether `value` has at most `count` digits.
pub open spec fn has_digits(value: int, count: nat) -> bool {
    -pow(10, count) < value < pow(10, count)
}

/// The type of a new column of these values. Decimals have none, as their type has a scale.
pub trait HasColumnType {
    spec fn column_type() -> Type;
}

impl HasColumnType for &[u8] {
    open spec fn column_type() -> Type {
        Type::Utf8
    }
}

impl HasColumnType for crate::pipeline::column_value::Bytes<'_> {
    open spec fn column_type() -> Type {
        Type::Binary
    }
}

} // verus!
macro_rules! define_column_types {
    ($(($value:ty, $column_type:ident),)*) => {
        $(verus! {

        impl HasColumnType for $value {
            open spec fn column_type() -> Type {
                Type::$column_type
            }
        }

        } // verus!
        )*
    };
}

define_column_types! {
    (i8, Int8),
    (i16, Int16),
    (i32, Int32),
    (i64, Int64),
    (u8, UInt8),
    (u16, UInt16),
    (u32, UInt32),
    (u64, UInt64),
    (i128, Int128),
    (bool, Boolean),
    (crate::pipeline::column_value::Days, Date),
    (crate::pipeline::column_value::Microseconds, Timestamp),
    (crate::pipeline::column_value::Nanoseconds, TimestampNs),
    (crate::pipeline::column_value::TimeOfDay, Time),
    (crate::pipeline::column_value::Interval, Interval),
    (crate::pipeline::column_value::Uuid, Uuid),
    (f32, Float32),
    (f64, Float64),
}
