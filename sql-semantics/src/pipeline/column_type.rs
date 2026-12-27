//! How a column is held.

#[cfg(verus_only)]
use crate::pipeline::batch::{Days, Decimal, Microseconds, Nanoseconds, has_scale, is_null_or};
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
#[cfg(not(verus_only))]
use arrow_schema::{DECIMAL128_MAX_PRECISION, DataType, TimeUnit};
#[cfg(not(verus_only))]
use planner::types::{Type, physical_arrow_type};
#[cfg(verus_only)]
use vstd::arithmetic::power::pow;
use vstd::prelude::*;

verus! {

/// The type of a column. Two columns with the same values can have different ones: a column of
/// small integers can be an `Int32` or an `Int64`. An operator can only read the types that it
/// is written for. `Batch::cast_column` changes the type of a column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnType {
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    /// Integers of up to 38 digits, as `HUGEINT` is held.
    Int128,
    Boolean,
    /// `Days`
    Date,
    /// `Microseconds`, for `TIMESTAMP`
    Timestamp,
    /// `Microseconds`, for `TIMESTAMP WITH TIME ZONE`
    TimestampTz,
    /// `Nanoseconds`, for `TIMESTAMP_NS`
    TimestampNs,
    /// `Nanoseconds`, for `TIMESTAMP WITH TIME ZONE` with nanoseconds
    TimestampTzNs,
    /// Decimals of up to 18 digits, all with the same scale.
    Decimal64 { precision: u8, scale: i8 },
    /// Decimals of up to 38 digits, all with the same scale.
    Decimal128 { precision: u8, scale: i8 },
    Float32,
    Float64,
    Text,
    /// Any type that is not listed here, like a variant. A proof knows nothing about its
    /// values.
    Other,
}

impl ColumnType {
    /// Whether `column` of `row` is NULL or a value of this type.
    pub open spec fn is_null_or_value(self, row: Row, column: int) -> bool {
        match self {
            ColumnType::Int8 => is_null_or::<i8>(row, column),
            ColumnType::Int16 => is_null_or::<i16>(row, column),
            ColumnType::Int32 => is_null_or::<i32>(row, column),
            ColumnType::Int64 => is_null_or::<i64>(row, column),
            ColumnType::UInt8 => is_null_or::<u8>(row, column),
            ColumnType::UInt16 => is_null_or::<u16>(row, column),
            ColumnType::UInt32 => is_null_or::<u32>(row, column),
            ColumnType::UInt64 => is_null_or::<u64>(row, column),
            ColumnType::Int128 => {
                &&& is_null_or::<i128>(row, column)
                &&& row[column] matches Value::Integer(value) ==> has_digits(value, 38)
            },
            ColumnType::Boolean => is_null_or::<bool>(row, column),
            ColumnType::Date => is_null_or::<Days>(row, column),
            ColumnType::Timestamp | ColumnType::TimestampTz => is_null_or::<Microseconds>(
                row,
                column,
            ),
            ColumnType::TimestampNs | ColumnType::TimestampTzNs => is_null_or::<Nanoseconds>(
                row,
                column,
            ),
            ColumnType::Decimal64 { precision, scale }
            | ColumnType::Decimal128 { precision, scale } => {
                &&& is_null_or::<Decimal>(row, column)
                &&& has_scale(row, column, scale as int)
                &&& row[column] matches Value::Decimal { digits, .. } ==> has_digits(
                    digits,
                    precision as nat,
                )
            },
            ColumnType::Float32 | ColumnType::Float64 => is_null_or::<f64>(row, column),
            ColumnType::Text => is_null_or::<&[u8]>(row, column),
            ColumnType::Other => 0 <= column < row.len(),
        }
    }

    pub open spec fn is_integer(self) -> bool {
        match self {
            ColumnType::Int8
            | ColumnType::Int16
            | ColumnType::Int32
            | ColumnType::Int64
            | ColumnType::UInt8
            | ColumnType::UInt16
            | ColumnType::UInt32
            | ColumnType::UInt64
            | ColumnType::Int128 => true,
            _ => false,
        }
    }

    pub open spec fn is_decimal(self) -> bool {
        self is Decimal64 || self is Decimal128
    }

    pub open spec fn is_float(self) -> bool {
        self is Float32 || self is Float64
    }

    /// The scale of a type of decimals.
    pub open spec fn scale(self) -> int {
        match self {
            ColumnType::Decimal64 { scale, .. } | ColumnType::Decimal128 { scale, .. } => {
                scale as int
            },
            _ => arbitrary(),
        }
    }

    /// The precision of a type of decimals.
    pub open spec fn precision(self) -> int {
        match self {
            ColumnType::Decimal64 { precision, .. } | ColumnType::Decimal128 { precision, .. } => {
                precision as int
            },
            _ => arbitrary(),
        }
    }

    /// Whether a column of this type can be cast to `other` so that all values stay the same.
    /// The cast fails if `other` does not have one of them.
    pub open spec fn can_be_cast_to(self, other: ColumnType) -> bool {
        ||| self == other
        ||| self.is_integer() && other.is_integer()
        ||| self is Float32 && other is Float64
        ||| self.is_decimal() && other.is_decimal() && self.scale() == other.scale()
            && self.precision() <= other.precision()
        ||| (self is Timestamp || self is TimestampTz) && match other {
            ColumnType::Timestamp
            | ColumnType::TimestampTz
            | ColumnType::TimestampNs
            | ColumnType::TimestampTzNs => true,
            _ => false,
        }
        ||| (self is TimestampNs || self is TimestampTzNs) && (other is TimestampNs
            || other is TimestampTzNs)
    }

    #[cfg(not(verus_only))]
    pub(crate) fn data_type(self) -> DataType {
        match self {
            ColumnType::Int8 => DataType::Int8,
            ColumnType::Int16 => DataType::Int16,
            ColumnType::Int32 => DataType::Int32,
            ColumnType::Int64 => DataType::Int64,
            ColumnType::UInt8 => DataType::UInt8,
            ColumnType::UInt16 => DataType::UInt16,
            ColumnType::UInt32 => DataType::UInt32,
            ColumnType::UInt64 => DataType::UInt64,
            ColumnType::Int128 => DataType::Decimal128(DECIMAL128_MAX_PRECISION, 0),
            ColumnType::Boolean => DataType::Boolean,
            ColumnType::Date => DataType::Date32,
            ColumnType::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
            ColumnType::TimestampTz => physical_arrow_type(&Type::TimestampTz),
            ColumnType::TimestampNs => DataType::Timestamp(TimeUnit::Nanosecond, None),
            ColumnType::TimestampTzNs => physical_arrow_type(&Type::TimestampTzNs),
            ColumnType::Decimal64 { precision, scale } => DataType::Decimal64(precision, scale),
            ColumnType::Decimal128 { precision, scale } => DataType::Decimal128(precision, scale),
            ColumnType::Float32 => DataType::Float32,
            ColumnType::Float64 => DataType::Float64,
            ColumnType::Text => DataType::Utf8View,
            ColumnType::Other => panic!("nothing asks how a column of another type is held"),
        }
    }
}

/// Whether `value` has at most `count` digits.
pub open spec fn has_digits(value: int, count: nat) -> bool {
    -pow(10, count) < value < pow(10, count)
}

/// The type of a new column of these values. Decimals have none, as their type has a scale.
pub trait HasColumnType {
    spec fn column_type() -> ColumnType;
}

impl HasColumnType for &[u8] {
    open spec fn column_type() -> ColumnType {
        ColumnType::Text
    }
}

} // verus!
macro_rules! define_column_types {
    ($(($value:ty, $column_type:ident),)*) => {
        $(verus! {

        impl HasColumnType for $value {
            open spec fn column_type() -> ColumnType {
                ColumnType::$column_type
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
    (crate::pipeline::batch::Days, Date),
    (crate::pipeline::batch::Microseconds, Timestamp),
    (crate::pipeline::batch::Nanoseconds, TimestampNs),
    (f64, Float64),
}
