//! The integers that Arrow holds for the values of a column.
//!
//! Arrow holds a day as its number, and a decimal as its digits. `Batch::reinterpret_column`
//! reads the same integers as values of another type.

#[cfg(verus_only)]
use crate::pipeline::column_type::is_narrow_decimal;
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
use arrow_array::ArrowPrimitiveType;
use arrow_array::types::{
    Date32Type, Decimal64Type, Decimal128Type, Int8Type, Int16Type, Int32Type, Int64Type,
    TimestampMicrosecondType, TimestampNanosecondType, UInt8Type, UInt16Type, UInt32Type,
    UInt64Type,
};
#[cfg(verus_only)]
use planner::types::Type;
use vstd::prelude::*;

verus! {

/// The bits of the integer that Arrow holds for a value of the type, for the types that share
/// them with another one. A boolean only has one bit, but can be held as 0 or 1 in 8.
pub open spec fn integer_width(column_type: Type) -> Option<nat> {
    match column_type {
        Type::Boolean | Type::Int8 => Some(8),
        Type::Date | Type::Int32 => Some(32),
        Type::Int64
        | Type::Timestamp
        | Type::TimestampTz
        | Type::TimestampNs
        | Type::TimestampTzNs => Some(64),
        Type::Int128 => Some(128),
        Type::Decimal { .. } => Some(
            if is_narrow_decimal(column_type) {
                64
            } else {
                128
            },
        ),
        _ => None,
    }
}

/// Whether the integers of a column of type `from` can be read as values of type `to`.
pub open spec fn can_be_reinterpreted(from: Type, to: Type) -> bool {
    from == to || integer_width(from) is Some && integer_width(from) == integer_width(to)
}

/// The integer that Arrow holds for `value` in a column of the type.
pub open spec fn stored_integer(value: Value, column_type: Type) -> int {
    match value {
        Value::Boolean(value) => if value {
            1
        } else {
            0
        },
        Value::Integer(value) => value,
        Value::Date(day) => day,
        Value::Timestamp(nanoseconds) => if has_microseconds(column_type) {
            nanoseconds / 1000
        } else {
            nanoseconds
        },
        Value::Decimal { digits, .. } => digits,
        _ => arbitrary(),
    }
}

/// The value of a column of the type that Arrow holds as `integer`.
pub open spec fn stored_value(integer: int, column_type: Type) -> Value {
    match column_type {
        Type::Boolean => Value::Boolean(integer != 0),
        Type::Date => Value::Date(integer),
        Type::Timestamp | Type::TimestampTz => Value::Timestamp(integer * 1000),
        Type::TimestampNs | Type::TimestampTzNs => Value::Timestamp(integer),
        Type::Decimal { scale, .. } => Value::Decimal { digits: integer, scale: scale as int },
        _ => Value::Integer(integer),
    }
}

pub open spec fn has_microseconds(column_type: Type) -> bool {
    column_type is Timestamp || column_type is TimestampTz
}

/// What `value` of a column of type `from` becomes when its integer is read as type `to`.
pub open spec fn reinterpret(value: Value, from: Type, to: Type) -> Value {
    if value == Value::Null || from == to {
        value
    } else {
        stored_value(stored_integer(value, from), to)
    }
}

/// The same for the first values of `row`, which has more columns if `from` and `to` are for its
/// first ones only.
pub open spec fn reinterpret_first(row: Row, from: Seq<Type>, to: Seq<Type>) -> Row {
    Seq::new(
        row.len(),
        |i: int|
            if i < to.len() {
                reinterpret(row[i], from[i], to[i])
            } else {
                row[i]
            },
    )
}

#[verifier::external_trait_specification]
#[verifier::external_trait_private_bound(arrow_array::types::primitive::PrimitiveTypeSealed)]
pub trait ExArrowPrimitiveType: 'static {
    type ExternalTraitSpecificationFor: ArrowPrimitiveType;
}

/// Arrow's name for the integers of a column.
pub trait ArrowInteger: ArrowPrimitiveType {
    /// The type of a column that is created with these. Those of decimals have as many digits
    /// as fit, and the scale that Arrow gives them.
    spec fn column_type() -> Type;
}

/// Whether Arrow has the same name for the integers of both. The name does not tell the time
/// zone of a time or the scale of a decimal.
pub open spec fn has_same_integers(column_type: Type, other: Type) -> bool {
    ||| column_type == other
    ||| has_microseconds(column_type) && has_microseconds(other)
    ||| has_nanoseconds(column_type) && has_nanoseconds(other)
    ||| is_narrow_decimal(column_type) && is_narrow_decimal(other)
    ||| has_wide_digits(column_type) && has_wide_digits(other)
}

pub open spec fn has_nanoseconds(column_type: Type) -> bool {
    column_type is TimestampNs || column_type is TimestampTzNs
}

/// Whether Arrow holds the values as decimals of 128 bits.
pub open spec fn has_wide_digits(column_type: Type) -> bool {
    column_type is Int128 || column_type is Decimal && !is_narrow_decimal(column_type)
}

} // verus!
macro_rules! define_arrow_integers {
    ($(($proxy:ident, $arrow_type:ident, $column_type:expr),)*) => {
        $(verus! {

        #[verifier::external_type_specification]
        #[verifier::external_body]
        pub struct $proxy($arrow_type);

        impl ArrowInteger for $arrow_type {
            open spec fn column_type() -> Type {
                $column_type
            }
        }

        } // verus!
        )*
    };
}

define_arrow_integers! {
    (ExInt8Type, Int8Type, Type::Int8),
    (ExInt16Type, Int16Type, Type::Int16),
    (ExInt32Type, Int32Type, Type::Int32),
    (ExInt64Type, Int64Type, Type::Int64),
    (ExUInt8Type, UInt8Type, Type::UInt8),
    (ExUInt16Type, UInt16Type, Type::UInt16),
    (ExUInt32Type, UInt32Type, Type::UInt32),
    (ExUInt64Type, UInt64Type, Type::UInt64),
    (ExDate32Type, Date32Type, Type::Date),
    (ExTimestampMicrosecondType, TimestampMicrosecondType, Type::Timestamp),
    (ExTimestampNanosecondType, TimestampNanosecondType, Type::TimestampNs),
    (ExDecimal64Type, Decimal64Type, Type::Decimal { precision: 18, scale: 6 }),
    (ExDecimal128Type, Decimal128Type, Type::Decimal { precision: 38, scale: 10 }),
}
