//! Reads the values that a page or a dictionary has, in any of the encodings.
//!
//! A date, a point in time and a decimal are read as the integers that Arrow holds for them, and
//! `Batch::reinterpret_column` makes a column of the right type of those.

#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
use crate::pipeline::bytes::{read_u32, read_u64};
use crate::pipeline::column_type::HasColumnType;
#[cfg(verus_only)]
use crate::pipeline::column_type::{is_narrow_decimal, is_null_or_value};
use crate::pipeline::column_value::{Bytes, ColumnValue};
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::pipeline::ring_memory::SlabValues;
#[cfg(verus_only)]
use crate::pipeline::stored_integer::reinterpret;
use crate::scan::decoding::differences::read_numbers_from_differences;
use crate::scan::decoding::packed_numbers::read_packed_number;
use crate::scan::decoding::page_parts::read_booleans;
#[cfg(verus_only)]
use crate::scan::decoding::runs::are_first_numbers;
use crate::scan::decoding::signed_numbers::read_signed_number;
use crate::scan::decoding::texts::{TextPlace, find_texts, find_texts_after_lengths};
#[cfg(verus_only)]
use crate::scan::delta_encoding::numbers_from_differences;
use crate::scan::page_encoding::ValueEncoding;
#[cfg(verus_only)]
use crate::scan::page_encoding::{
    boolean_runs, bytes_at, encoded_value, numbers_in_runs, value_of_32_bits, value_of_64_bits,
};
#[cfg(verus_only)]
use crate::sql::value::Value;
use dispatch::UnaryError;
use dispatch::arrays::SlabColumn;
use parquet_engine::{PageBytes, PhysicalType};
use planner::types::Type;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

/// What was found out about the values of a page before one of them is read.
pub enum FoundValues<'a> {
    /// These bytes have the values one after the other, and all have the same length.
    InPlace(&'a [u8]),
    /// Each text is at one of the places in the bytes.
    Texts(&'a [u8], SlabColumn<TextPlace>),
    /// The bits of integers.
    Integers(SlabColumn<u64>),
    /// A one is true.
    Booleans(SlabColumn<u32>),
}

/// The values of a page that are not missing, or those of a dictionary.
pub struct PageValues<'a> {
    pub physical_type: PhysicalType,
    pub found: FoundValues<'a>,
    /// What the page has for them.
    pub bytes: Ghost<Seq<u8>>,
    pub encoding: Ghost<ValueEncoding>,
}

/// How the values of a page with these bytes are stored. `None` if it has positions in a
/// dictionary, or cannot be read.
pub open spec fn encoding_of(page: PageBytes<'_>) -> Option<ValueEncoding> {
    match page {
        PageBytes::Plain(_) => Some(ValueEncoding::Plain),
        PageBytes::DeltaBinaryPacked(_) => Some(ValueEncoding::DeltaBinaryPacked),
        PageBytes::DeltaLengthByteArray(_) => Some(ValueEncoding::DeltaLengthByteArray),
        PageBytes::Rle(_) => Some(ValueEncoding::Rle),
        _ => None,
    }
}

impl<'a> PageValues<'a> {
    /// The value at `i` of a column of type `column_type`.
    pub open spec fn value(&self, column_type: Type, i: nat) -> Option<Value> {
        encoded_value(self.bytes@, self.encoding@, self.physical_type, column_type, i)
    }

    pub open spec fn is_valid(&self) -> bool {
        match self.found {
            FoundValues::InPlace(bytes) => {
                &&& self.encoding@ == ValueEncoding::Plain
                &&& self.bytes@ == bytes@
            },
            FoundValues::Texts(bytes, places) => {
                &&& self.physical_type is ByteArray
                &&& forall|i: int|
                    0 <= i < places.values().len() ==> self.is_text_at(
                        #[trigger] places.values()[i],
                        bytes@,
                        i,
                    )
            },
            FoundValues::Integers(numbers) => {
                &&& self.encoding@ == ValueEncoding::DeltaBinaryPacked
                &&& numbers_from_differences(self.bytes@) matches Some((all, _)) && all
                    == numbers.values()
            },
            FoundValues::Booleans(values) => {
                &&& self.encoding@ == ValueEncoding::Rle
                &&& self.physical_type is Boolean
                &&& boolean_runs(self.bytes@) matches Some(runs) && are_first_numbers(
                    values.values(),
                    numbers_in_runs(runs, 1),
                    values.values().len(),
                )
            },
        }
    }

    pub open spec fn is_text_at(&self, place: TextPlace, bytes: Seq<u8>, i: int) -> bool {
        &&& place.start <= place.end <= bytes.len()
        &&& self.value(Type::Utf8, i as nat) == Some(
            Value::Text(bytes.subrange(place.start as int, place.end as int)),
        )
        &&& self.value(Type::Binary, i as nat) == Some(
            Value::Binary(bytes.subrange(place.start as int, place.end as int)),
        )
    }

    /// Reads values that are one after the other, like those of a dictionary. Fails if there are
    /// more texts than `most`.
    pub fn new(
        allocator: &mut SlabAllocator,
        bytes: &'a [u8],
        physical_type: PhysicalType,
        most: usize,
    ) -> (result: Result<Self, UnaryError>)
        ensures
            result matches Ok(values) ==> {
                &&& values.is_valid()
                &&& values.bytes@ == bytes@
                &&& values.encoding@ == ValueEncoding::Plain
                &&& values.physical_type == physical_type
            },
    {
        let found = match physical_type {
            PhysicalType::ByteArray => FoundValues::Texts(
                bytes,
                find_texts(allocator, bytes, most)?,
            ),
            _ => FoundValues::InPlace(bytes),
        };
        Ok(
            PageValues {
                physical_type,
                found,
                bytes: Ghost(bytes@),
                encoding: Ghost(ValueEncoding::Plain),
            },
        )
    }

    /// Reads the values of a page with at most `most`, whose own bytes are in `bytes`. Fails if it
    /// has positions in a dictionary.
    pub fn of_page(
        allocator: &mut SlabAllocator,
        page: PageBytes<'_>,
        bytes: &'a [u8],
        physical_type: PhysicalType,
        most: usize,
    ) -> (result: Result<Self, UnaryError>)
        ensures
            result matches Ok(values) ==> {
                &&& values.is_valid()
                &&& values.bytes@ == bytes@
                &&& encoding_of(page) == Some(values.encoding@)
                &&& values.physical_type == physical_type
            },
    {
        let found = match (page, physical_type) {
            (PageBytes::Plain(_), _) => return PageValues::new(
                allocator,
                bytes,
                physical_type,
                most,
            ),
            (PageBytes::DeltaBinaryPacked(_), _) => {
                let read = read_numbers_from_differences(allocator, bytes, most)?;
                FoundValues::Integers(read.numbers)
            },
            (PageBytes::DeltaLengthByteArray(_), PhysicalType::ByteArray) => FoundValues::Texts(
                bytes,
                find_texts_after_lengths(allocator, bytes, most)?,
            ),
            (PageBytes::Rle(_), PhysicalType::Boolean) => FoundValues::Booleans(
                read_booleans(allocator, bytes, most)?,
            ),
            _ => return Err(create_error("a page has an encoding that its type cannot have")),
        };
        Ok(
            PageValues {
                physical_type,
                found,
                bytes: Ghost(bytes@),
                encoding: Ghost(encoding_of(page)->0),
            },
        )
    }

    /// The bytes of the value at `i`, if it is there and each value has `len` bytes.
    fn find_bytes(&self, len: usize, i: usize) -> (value: Option<&'a [u8]>)
        requires
            self.is_valid(),
        ensures
            value matches Some(value) ==> {
                &&& self.encoding@ == ValueEncoding::Plain
                &&& value.len() == len
                &&& bytes_at(self.bytes@, len as nat, i as nat) == Some(value@)
            },
    {
        let FoundValues::InPlace(bytes) = &self.found else {
            return None;
        };
        let start = i.checked_mul(len)?;
        if len <= bytes.len() && start <= bytes.len() - len {
            Some(slice_subrange(bytes, start, start + len))
        } else {
            None
        }
    }

    /// The value at `i` of a column whose values can have any length.
    fn read_bytes(&self, i: usize) -> (value: Option<&'a [u8]>)
        requires
            self.is_valid(),
        ensures
            value matches Some(value) ==> {
                &&& self.value(Type::Utf8, i as nat) == Some(Value::Text(value@))
                &&& self.value(Type::Binary, i as nat) == Some(Value::Binary(value@))
            },
    {
        match &self.found {
            FoundValues::Texts(bytes, places) if i < places.len() => {
                let TextPlace { start, end } = places.as_slice()[i];
                Some(slice_subrange(bytes, start, end))
            },
            _ => None,
        }
    }

    fn read_32_bits(&self, i: usize) -> (bits: Option<u32>)
        requires
            self.is_valid(),
        ensures
            bits matches Some(bits) ==> self.encoding@ == ValueEncoding::Plain && (bytes_at(
                self.bytes@,
                4,
                i as nat,
            ) matches Some(bytes) && number_of(bytes) == bits),
    {
        let bytes = self.find_bytes(4, i)?;
        proof {
            assert(bytes@.subrange(0, 4) =~= bytes@);
        }
        Some(read_u32(bytes, 0))
    }

    fn read_64_bits(&self, i: usize) -> (bits: Option<u64>)
        requires
            self.is_valid(),
        ensures
            bits matches Some(bits) ==> self.encoding@ == ValueEncoding::Plain && (bytes_at(
                self.bytes@,
                8,
                i as nat,
            ) matches Some(bytes) && number_of(bytes) == bits),
    {
        let bytes = self.find_bytes(8, i)?;
        proof {
            assert(bytes@.subrange(0, 8) =~= bytes@);
        }
        Some(read_u64(bytes, 0))
    }

    /// The bits of the integer at `i` of a column that has 32 for each.
    fn read_small_integer(&self, column_type: &Type, i: usize) -> (bits: Option<u32>)
        requires
            self.is_valid(),
            self.physical_type is Int32,
        ensures
            bits matches Some(bits) ==> self.value(*column_type, i as nat) == value_of_32_bits(
                bits,
                *column_type,
            ),
    {
        match &self.found {
            FoundValues::Integers(numbers) if i < numbers.len() => Some(
                numbers.as_slice()[i] as u32,
            ),
            _ => self.read_32_bits(i),
        }
    }

    /// The bits of the integer at `i` of a column that has 64 for each.
    fn read_integer(&self, column_type: &Type, i: usize) -> (bits: Option<u64>)
        requires
            self.is_valid(),
            self.physical_type is Int64,
        ensures
            bits matches Some(bits) ==> self.value(*column_type, i as nat) == value_of_64_bits(
                bits,
                *column_type,
            ),
    {
        match &self.found {
            FoundValues::Integers(numbers) if i < numbers.len() => Some(numbers.as_slice()[i]),
            _ => self.read_64_bits(i),
        }
    }

    /// The integer at `i`, if it is stored as one, for a column whose type has decimals.
    fn read_digits(&self, column_type: &Type, i: usize) -> (digits: Option<i128>)
        requires
            self.is_valid(),
            column_type is Decimal || column_type is Int128,
        ensures
            digits matches Some(digits) ==> is_stored_as(
                self.value(*column_type, i as nat),
                Value::Integer(digits as int),
                *column_type,
            ),
    {
        match self.physical_type {
            PhysicalType::Int32 => Some(self.read_small_integer(column_type, i)? as i32 as i128),
            PhysicalType::Int64 => Some(self.read_integer(column_type, i)? as i64 as i128),
            PhysicalType::FixedLenByteArray(len) if 0 < len && len <= 16 => {
                Some(read_signed_number(self.find_bytes(len, i)?))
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
    fn read_value(values: &PageValues<'a>, column_type: &Type, i: usize) -> (value: Option<Self>)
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
    fn read_value(values: &PageValues<'a>, column_type: &Type, i: usize) -> Option<bool> {
        match (values.physical_type, &values.found) {
            (PhysicalType::Boolean, FoundValues::InPlace(bytes)) if i / 8 < bytes.len() && i
                < u32::MAX as usize => Some(read_packed_number(bytes, 1, i) == 1),
            (_, FoundValues::Booleans(booleans)) if i < booleans.len() => Some(
                booleans.as_slice()[i] == 1,
            ),
            _ => None,
        }
    }
}

impl<'a> HeldValue<'a> for &'a [u8] {
    fn read_value(values: &PageValues<'a>, column_type: &Type, i: usize) -> Option<&'a [u8]> {
        values.read_bytes(i)
    }
}

impl<'a> HeldValue<'a> for Bytes<'a> {
    fn read_value(values: &PageValues<'a>, column_type: &Type, i: usize) -> Option<Bytes<'a>> {
        Some(Bytes(values.read_bytes(i)?))
    }
}

impl<'a> HeldValue<'a> for f32 {
    fn read_value(values: &PageValues<'a>, column_type: &Type, i: usize) -> Option<f32> {
        match values.physical_type {
            PhysicalType::Float => Some(f32::from_bits(values.read_32_bits(i)?)),
            _ => None,
        }
    }
}

impl<'a> HeldValue<'a> for f64 {
    fn read_value(values: &PageValues<'a>, column_type: &Type, i: usize) -> Option<f64> {
        match values.physical_type {
            PhysicalType::Double => Some(f64::from_bits(values.read_64_bits(i)?)),
            _ => None,
        }
    }
}

impl<'a> HeldValue<'a> for u64 {
    fn read_value(values: &PageValues<'a>, column_type: &Type, i: usize) -> Option<u64> {
        match values.physical_type {
            PhysicalType::Int64 => values.read_integer(column_type, i),
            _ => None,
        }
    }
}

impl<'a> HeldValue<'a> for i64 {
    fn read_value(values: &PageValues<'a>, column_type: &Type, i: usize) -> Option<i64> {
        match (values.physical_type, column_type) {
            (_, Type::Decimal { .. }) => {
                let digits = values.read_digits(column_type, i)?;
                if i64::MIN as i128 <= digits && digits <= i64::MAX as i128 {
                    Some(digits as i64)
                } else {
                    None
                }
            },
            (PhysicalType::Int64, _) => Some(values.read_integer(column_type, i)? as i64),
            _ => None,
        }
    }
}

impl<'a> HeldValue<'a> for i128 {
    fn read_value(values: &PageValues<'a>, column_type: &Type, i: usize) -> Option<i128> {
        values.read_digits(column_type, i)
    }
}

} // verus!
/// Integers that are stored with 32 bits.
macro_rules! read_small_integers {
    ($($integer:ident,)*) => {
        $(verus! {

        impl<'a> HeldValue<'a> for $integer {
            fn read_value(values: &PageValues<'a>, column_type: &Type, i: usize) -> Option<
                $integer,
            > {
                match values.physical_type {
                    PhysicalType::Int32 => Some(
                        values.read_small_integer(column_type, i)? as $integer,
                    ),
                    _ => None,
                }
            }
        }

        } // verus!
        )*
    };
}

read_small_integers! { i8, i16, i32, u8, u16, u32, }
