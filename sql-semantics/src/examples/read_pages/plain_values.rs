//! Reads the values that a page or a dictionary has in the PLAIN encoding.
//!
//! A date, a point in time and a decimal are read as the integers that Arrow holds for them, and
//! `Batch::reinterpret_column` makes a column of the right type of those.

#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
use crate::pipeline::bytes::{read_u32, read_u64};
use crate::pipeline::column_type::HasColumnType;
#[cfg(verus_only)]
use crate::pipeline::column_type::{is_narrow_decimal, is_null_or_value};
use crate::pipeline::column_value::ColumnValue;
use crate::pipeline::ring_memory::{RingVec, SlabAllocator};
#[cfg(verus_only)]
use crate::pipeline::stored_integer::reinterpret;
use crate::scan::decoding::packed_numbers::read_packed_number;
use crate::scan::decoding::signed_numbers::read_signed_number;
#[cfg(verus_only)]
use crate::scan::decoding::texts::is_place_of;
use crate::scan::decoding::texts::{TextPlace, find_texts};
#[cfg(verus_only)]
use crate::scan::page_encoding::{bytes_at, plain_value};
#[cfg(verus_only)]
use crate::sql::value::Value;
use dispatch::UnaryError;
use parquet_engine::PhysicalType;
use planner::types::Type;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

pub struct PlainValues<'a> {
    pub bytes: &'a [u8],
    pub physical_type: PhysicalType,
    /// Where each text is, if the values are texts.
    pub texts: RingVec<TextPlace>,
}

impl<'a> PlainValues<'a> {
    pub open spec fn is_valid(&self) -> bool {
        forall|i: int|
            0 <= i < self.texts@.len() ==> is_place_of(
                #[trigger] self.texts@[i],
                self.bytes@,
                i as nat,
            )
    }

    pub fn new(
        allocator: &mut SlabAllocator,
        bytes: &'a [u8],
        physical_type: PhysicalType,
    ) -> (result: Result<Self, UnaryError>)
        ensures
            result matches Ok(values) ==> {
                &&& values.is_valid()
                &&& values.bytes@ == bytes@
                &&& values.physical_type == physical_type
            },
    {
        let texts = match physical_type {
            PhysicalType::ByteArray => find_texts(allocator, bytes)?,
            _ => RingVec::new(),
        };
        Ok(PlainValues { bytes, physical_type, texts })
    }

    /// The value at `i` of a column of type `column_type`.
    pub open spec fn value(&self, column_type: Type, i: nat) -> Option<Value> {
        plain_value(self.bytes@, self.physical_type, column_type, i)
    }

    /// The bytes of the value at `i`, if they are there and each value has `len` bytes.
    fn find_bytes(&self, len: usize, i: usize) -> (start: Option<usize>)
        ensures
            start matches Some(start) ==> {
                &&& start + len <= self.bytes.len()
                &&& bytes_at(self.bytes@, len as nat, i as nat) == Some(
                    self.bytes@.subrange(start as int, start + len),
                )
            },
    {
        let start = i.checked_mul(len)?;
        if len <= self.bytes.len() && start <= self.bytes.len() - len {
            Some(start)
        } else {
            None
        }
    }

    fn read_32_bits(&self, i: usize) -> (bits: Option<u32>)
        ensures
            bits matches Some(bits) ==> (bytes_at(self.bytes@, 4, i as nat) matches Some(bytes)
                && number_of(bytes) == bits),
    {
        let start = self.find_bytes(4, i)?;
        Some(read_u32(self.bytes, start))
    }

    fn read_64_bits(&self, i: usize) -> (bits: Option<u64>)
        ensures
            bits matches Some(bits) ==> (bytes_at(self.bytes@, 8, i as nat) matches Some(bytes)
                && number_of(bytes) == bits),
    {
        let start = self.find_bytes(8, i)?;
        Some(read_u64(self.bytes, start))
    }

    /// The integer at `i`, if it is stored as one, for a column whose type has decimals.
    fn read_digits(&self, column_type: &Type, i: usize) -> (digits: Option<i128>)
        requires
            column_type is Decimal || column_type is Int128,
        ensures
            digits matches Some(digits) ==> is_stored_as(
                self.value(*column_type, i as nat),
                Value::Integer(digits as int),
                *column_type,
            ),
    {
        match self.physical_type {
            PhysicalType::Int32 => Some(self.read_32_bits(i)? as i32 as i128),
            PhysicalType::Int64 => Some(self.read_64_bits(i)? as i64 as i128),
            PhysicalType::FixedLenByteArray(len) if 0 < len && len <= 16 => {
                let start = self.find_bytes(len, i)?;
                Some(read_signed_number(slice_subrange(self.bytes, start, start + len)))
            },
            _ => None,
        }
    }
}

/// The type of the values that a column of type `column_type` is read as.
pub open spec fn held_type(column_type: Type) -> Type {
    match column_type {
        Type::Date => Type::Int32,
        Type::Timestamp | Type::TimestampTz => Type::Int64,
        Type::Decimal { .. } => if is_narrow_decimal(column_type) {
            Type::Int64
        } else {
            Type::Int128
        },
        _ => column_type,
    }
}

/// What `held` becomes when the column gets its own type.
pub open spec fn read_held(held: Value, column_type: Type) -> Value {
    reinterpret(held, held_type(column_type), column_type)
}

/// Whether `held` stands for the value `stored`. That is only known if the column can have it: a
/// decimal can have too many digits for one.
pub open spec fn is_stored_as(stored: Option<Value>, held: Value, column_type: Type) -> bool {
    let value = read_held(held, column_type);
    is_null_or_value(seq![value], 0, column_type) ==> stored == Some(value)
}

/// A type that columns are read as.
pub trait HeldValue<'a>: ColumnValue<'a> + HasColumnType {
    /// The value at `i`, or `None` if it is not there or not of this type.
    fn read_plain(values: &PlainValues<'a>, column_type: &Type, i: usize) -> (value: Option<Self>)
        requires
            values.is_valid(),
            held_type(*column_type) == Self::column_type(),
        ensures
            value matches Some(value) ==> is_stored_as(
                values.value(*column_type, i as nat),
                value.sql_value(),
                *column_type,
            ),
    ;
}

impl<'a> HeldValue<'a> for bool {
    fn read_plain(values: &PlainValues<'a>, column_type: &Type, i: usize) -> Option<bool> {
        match values.physical_type {
            PhysicalType::Boolean if i / 8 < values.bytes.len() && i < u32::MAX as usize => Some(
                read_packed_number(values.bytes, 1, i) == 1,
            ),
            _ => None,
        }
    }
}

impl<'a> HeldValue<'a> for &'a [u8] {
    fn read_plain(values: &PlainValues<'a>, column_type: &Type, i: usize) -> Option<&'a [u8]> {
        match values.physical_type {
            PhysicalType::ByteArray if i < values.texts.len() => {
                let TextPlace { start, end } = values.texts.get(i);
                Some(slice_subrange(values.bytes, start, end))
            },
            _ => None,
        }
    }
}

impl<'a> HeldValue<'a> for f32 {
    fn read_plain(values: &PlainValues<'a>, column_type: &Type, i: usize) -> Option<f32> {
        match values.physical_type {
            PhysicalType::Float => Some(f32::from_bits(values.read_32_bits(i)?)),
            _ => None,
        }
    }
}

impl<'a> HeldValue<'a> for f64 {
    fn read_plain(values: &PlainValues<'a>, column_type: &Type, i: usize) -> Option<f64> {
        match values.physical_type {
            PhysicalType::Double => Some(f64::from_bits(values.read_64_bits(i)?)),
            _ => None,
        }
    }
}

impl<'a> HeldValue<'a> for u64 {
    fn read_plain(values: &PlainValues<'a>, column_type: &Type, i: usize) -> Option<u64> {
        match values.physical_type {
            PhysicalType::Int64 => values.read_64_bits(i),
            _ => None,
        }
    }
}

impl<'a> HeldValue<'a> for i64 {
    fn read_plain(values: &PlainValues<'a>, column_type: &Type, i: usize) -> Option<i64> {
        match (values.physical_type, column_type) {
            (_, Type::Decimal { .. }) => {
                let digits = values.read_digits(column_type, i)?;
                if i64::MIN as i128 <= digits && digits <= i64::MAX as i128 {
                    Some(digits as i64)
                } else {
                    None
                }
            },
            (PhysicalType::Int64, _) => Some(values.read_64_bits(i)? as i64),
            _ => None,
        }
    }
}

impl<'a> HeldValue<'a> for i128 {
    fn read_plain(values: &PlainValues<'a>, column_type: &Type, i: usize) -> Option<i128> {
        values.read_digits(column_type, i)
    }
}

} // verus!
/// Integers that are stored with 32 bits.
macro_rules! read_small_integers {
    ($($integer:ident,)*) => {
        $(verus! {

        impl<'a> HeldValue<'a> for $integer {
            fn read_plain(values: &PlainValues<'a>, column_type: &Type, i: usize) -> Option<
                $integer,
            > {
                match values.physical_type {
                    PhysicalType::Int32 => Some(values.read_32_bits(i)? as $integer),
                    _ => None,
                }
            }
        }

        } // verus!
        )*
    };
}

read_small_integers! { i8, i16, i32, u8, u16, u32, }
