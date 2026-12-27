//! Values that a `GROUP BY` reads and keeps as integers.

use crate::pipeline::column_type::HasColumnType;
use crate::pipeline::column_value::{Days, Microseconds, Nanoseconds};
#[cfg(not(verus_only))]
use arrow_array::types::{
    ArrowPrimitiveType, Date32Type, Int8Type, Int16Type, Int32Type, Int64Type,
    TimestampMicrosecondType, TimestampNanosecondType, UInt8Type, UInt16Type, UInt32Type,
    UInt64Type,
};
#[cfg(not(verus_only))]
use dispatch::arrays::IntBits;
#[cfg(not(verus_only))]
use dispatch::{IntKeyExtractor, IntRead, KeyExtractor, Read};
use planner::types::Type;
#[cfg(not(verus_only))]
use std::hash::Hash;
use vstd::prelude::*;

verus! {

/// Values that pivot keeps as an integer of one width: integers, days and points in time.
pub trait IntegerValue: HasColumnType + Sized {
    #[cfg(not(verus_only))]
    type ArrowType: ArrowPrimitiveType<Native: IntBits + Hash + Eq> + Send;

    #[cfg(not(verus_only))]
    type Extractor: KeyExtractor<Config = ()>;

    #[cfg(not(verus_only))]
    const COLUMN_TYPE: Type;
}

/// Those that fit an `i64`, so all but `u64`.
pub trait SmallIntegerValue: IntegerValue {
    #[cfg(not(verus_only))]
    type Read: for <'b>Read<Val<'b> = i64>;
}

/// Those that can be added up.
pub trait SummedInteger: SmallIntegerValue {

}

} // verus!
macro_rules! define_integer_values {
    ($(($value:ident, $arrow_type:ident, $column_type:ident),)*) => {
        $(verus! {

        impl IntegerValue for $value {
            #[cfg(not(verus_only))]
            type ArrowType = $arrow_type;

            #[cfg(not(verus_only))]
            type Extractor = IntKeyExtractor<$arrow_type>;

            #[cfg(not(verus_only))]
            const COLUMN_TYPE: Type = Type::$column_type;
        }

        } // verus!
        )*
    };
}

define_integer_values! {
    (i8, Int8Type, Int8),
    (i16, Int16Type, Int16),
    (i32, Int32Type, Int32),
    (i64, Int64Type, Int64),
    (u8, UInt8Type, UInt8),
    (u16, UInt16Type, UInt16),
    (u32, UInt32Type, UInt32),
    (u64, UInt64Type, UInt64),
    (Days, Date32Type, Date),
    (Microseconds, TimestampMicrosecondType, Timestamp),
    (Nanoseconds, TimestampNanosecondType, TimestampNs),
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
