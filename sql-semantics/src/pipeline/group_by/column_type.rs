//! What the columns hold that a `GROUP BY` reads.

use crate::pipeline::batch::{Days, Microseconds, Nanoseconds};
#[cfg(verus_only)]
use crate::pipeline::batch::{Decimal, has_scale, is_null_or};
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
#[cfg(not(verus_only))]
use arrow_array::types::{
    ArrowPrimitiveType, Date32Type, Int8Type, Int16Type, Int32Type, Int64Type,
    TimestampMicrosecondType, TimestampNanosecondType, UInt8Type, UInt16Type, UInt32Type,
    UInt64Type,
};
#[cfg(not(verus_only))]
use arrow_schema::{DECIMAL64_MAX_PRECISION, DECIMAL128_MAX_PRECISION, DataType, TimeUnit};
#[cfg(not(verus_only))]
use dispatch::arrays::IntBits;
#[cfg(not(verus_only))]
use dispatch::{IntKeyExtractor, IntRead, KeyExtractor, Read};
#[cfg(not(verus_only))]
use std::hash::Hash;
use vstd::prelude::*;

verus! {

/// Values that pivot keeps as an integer of one width: integers, days and points in time.
pub trait IntegerValue: Sized {
    #[cfg(not(verus_only))]
    type ArrowType: ArrowPrimitiveType<Native: IntBits + Hash + Eq> + Send;

    #[cfg(not(verus_only))]
    type Extractor: KeyExtractor<Config = ()>;

    /// Whether `column` of `row` is NULL or one of these values.
    spec fn is_null_or_value(row: Row, column: int) -> bool;
}

/// Those that fit an `i64`, so all but `u64`.
pub trait SmallIntegerValue: IntegerValue {
    #[cfg(not(verus_only))]
    type Read: for <'b>Read<Val<'b> = i64>;
}

/// Those that can be added up.
pub trait SummedInteger: SmallIntegerValue {

}

/// What a column holds.
#[derive(Clone, Copy)]
pub enum ColumnType {
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    /// Integers of up to 38 digits.
    Int128,
    Boolean,
    /// See [`Days`].
    Date,
    /// See [`Microseconds`].
    Timestamp,
    /// See [`Nanoseconds`].
    TimestampNanoseconds,
    /// Decimals with this scale and up to 18 digits.
    Decimal64(i8),
    /// Decimals with this scale and up to 38 digits.
    Decimal128(i8),
    Float,
    Text,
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
                &&& row[column] matches Value::Integer(value) ==> has_38_digits(value)
            },
            ColumnType::Boolean => is_null_or::<bool>(row, column),
            ColumnType::Date => is_null_or::<Days>(row, column),
            ColumnType::Timestamp => is_null_or::<Microseconds>(row, column),
            ColumnType::TimestampNanoseconds => is_null_or::<Nanoseconds>(row, column),
            ColumnType::Decimal64(scale) => {
                &&& is_null_or::<Decimal>(row, column)
                &&& has_scale(row, column, scale as int)
                &&& row[column] matches Value::Decimal { digits, .. } ==> has_18_digits(digits)
            },
            ColumnType::Decimal128(scale) => {
                &&& is_null_or::<Decimal>(row, column)
                &&& has_scale(row, column, scale as int)
                &&& row[column] matches Value::Decimal { digits, .. } ==> has_38_digits(digits)
            },
            ColumnType::Float => is_null_or::<f64>(row, column),
            ColumnType::Text => is_null_or::<&[u8]>(row, column),
        }
    }

    #[cfg(not(verus_only))]
    pub(super) fn data_type(self) -> DataType {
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
            ColumnType::TimestampNanoseconds => DataType::Timestamp(TimeUnit::Nanosecond, None),
            ColumnType::Decimal64(scale) => DataType::Decimal64(DECIMAL64_MAX_PRECISION, scale),
            ColumnType::Decimal128(scale) => DataType::Decimal128(DECIMAL128_MAX_PRECISION, scale),
            ColumnType::Float => DataType::Float64,
            ColumnType::Text => DataType::Utf8View,
        }
    }
}

pub open spec fn has_18_digits(value: int) -> bool {
    -1_000_000_000_000_000_000 < value < 1_000_000_000_000_000_000
}

pub open spec fn has_38_digits(value: int) -> bool {
    -100_000_000_000_000_000_000_000_000_000_000_000_000 < value
        < 100_000_000_000_000_000_000_000_000_000_000_000_000
}

} // verus!
macro_rules! define_integer_values {
    ($(($value:ident, $arrow_type:ident),)*) => {
        $(verus! {

        impl IntegerValue for $value {
            #[cfg(not(verus_only))]
            type ArrowType = $arrow_type;

            #[cfg(not(verus_only))]
            type Extractor = IntKeyExtractor<$arrow_type>;

            open spec fn is_null_or_value(row: Row, column: int) -> bool {
                is_null_or::<$value>(row, column)
            }
        }

        } // verus!
        )*
    };
}

define_integer_values! {
    (i8, Int8Type),
    (i16, Int16Type),
    (i32, Int32Type),
    (i64, Int64Type),
    (u8, UInt8Type),
    (u16, UInt16Type),
    (u32, UInt32Type),
    (u64, UInt64Type),
    (Days, Date32Type),
    (Microseconds, TimestampMicrosecondType),
    (Nanoseconds, TimestampNanosecondType),
}

macro_rules! define_small_integer_values {
    ($($value:ident,)*) => {
        $(verus! {

        impl SmallIntegerValue for $value {
            #[cfg(not(verus_only))]
            type Read = IntRead<<$value as IntegerValue>::ArrowType>;
        }

        } // verus!
        )*
    };
}

define_small_integer_values!(
    i8,
    i16,
    i32,
    i64,
    u8,
    u16,
    u32,
    Days,
    Microseconds,
    Nanoseconds,
);

macro_rules! define_summed_integers {
    ($($integer:ident,)*) => {
        $(verus! {

        impl SummedInteger for $integer {

        }

        } // verus!
        )*
    };
}

define_summed_integers!(i8, i16, i32, i64, u8, u16, u32,);
