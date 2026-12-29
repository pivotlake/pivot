//! What the bytes of a Parquet page mean.
//!
//! This is the part of Parquet's format that is about the pages of a column whose values are not
//! nested. The values can be stored in several ways, see `ValueEncoding`.
//!
//! The definitions return `None` for what they do not describe, like a page whose bytes end too
//! early.

#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
#[cfg(verus_only)]
use crate::pipeline::column_type::has_digits;
#[cfg(verus_only)]
use crate::scan::delta_encoding::{numbers_from_differences, text_after_lengths};
#[cfg(verus_only)]
use crate::sql::float::{float_of_bits, single_of_bits};
#[cfg(verus_only)]
use crate::sql::value::Value;
use parquet_engine::PhysicalType;
#[cfg(verus_only)]
use planner::types::Type;
#[cfg(verus_only)]
use vstd::arithmetic::power2::pow2;
use vstd::prelude::*;

verus! {

#[verifier::external_type_specification]
pub struct ExPhysicalType(PhysicalType);

pub assume_specification[ <PhysicalType as PartialEq>::eq ](
    left: &PhysicalType,
    right: &PhysicalType,
) -> (is_same: bool)
    ensures
        is_same == (*left == *right),
;

/// The number at `i` in `bytes` that have one number after the other, each of `width` bits. The
/// first one is in the least significant bits of the first byte.
pub open spec fn packed_number(bytes: Seq<u8>, width: nat, i: int) -> nat {
    number_of(bytes) / pow2((i * width) as nat) % pow2(width)
}

/// How many bits it takes to write any number up to `largest`.
pub open spec fn bits_for(largest: nat) -> nat
    decreases largest,
{
    if largest == 0 {
        0
    } else {
        1 + bits_for(largest / 2)
    }
}

/// The number at the start of `bytes`, and in how many bytes it is. Each has 7 bits of it, the
/// least significant ones first, and one more bit that is set if another byte follows.
pub open spec fn varint(bytes: Seq<u8>) -> Option<(nat, nat)>
    decreases bytes.len(),
{
    if bytes.len() == 0 {
        None
    } else if bytes[0] < 128 {
        Some((bytes[0] as nat, 1))
    } else {
        match varint(bytes.drop_first()) {
            Some((number, len)) => Some(((bytes[0] - 128) as nat + 128 * number, 1 + len)),
            None => None,
        }
    }
}

/// `bytes` without the first `count`.
pub open spec fn after(bytes: Seq<u8>, count: nat) -> Seq<u8> {
    if count <= bytes.len() {
        bytes.skip(count as int)
    } else {
        Seq::empty()
    }
}

/// All numbers of `width` bits in `bytes`, which are split into runs. Each starts with a number
/// that says what follows: if it is even, one number that is there half as many times, and
/// otherwise half as many groups of eight numbers. A run that is cut short has no numbers.
pub open spec fn numbers_in_runs(bytes: Seq<u8>, width: nat) -> Seq<nat>
    decreases bytes.len(),
{
    match varint(bytes) {
        Some((header, header_len)) => {
            let run = after(bytes, header_len);
            let is_repeated = header % 2 == 0;
            let len = if is_repeated {
                repeated_number_len(width)
            } else {
                header / 2 * width
            };
            if header_len == 0 || len > run.len() {
                Seq::empty()
            } else {
                let numbers = if is_repeated {
                    repeat(number_of(run.take(len as int)), header / 2)
                } else {
                    unpack(run, width, header / 2 * 8)
                };
                numbers + numbers_in_runs(after(run, len), width)
            }
        },
        None => Seq::empty(),
    }
}

/// How many bytes the number of a run has that is there several times.
pub open spec fn repeated_number_len(width: nat) -> nat {
    (width + 7) / 8
}

pub open spec fn repeat(number: nat, count: nat) -> Seq<nat> {
    Seq::new(count, |i: int| number)
}

pub open spec fn unpack(bytes: Seq<u8>, width: nat, count: nat) -> Seq<nat> {
    Seq::new(count, |i: int| packed_number(bytes, width, i))
}

/// The value at `i` of `bytes` that have the values in the PLAIN encoding, for a column of type
/// `column_type`.
pub open spec fn plain_value(
    bytes: Seq<u8>,
    physical_type: PhysicalType,
    column_type: Type,
    i: nat,
) -> Option<Value> {
    match physical_type {
        PhysicalType::Boolean => if column_type is Boolean && i < 8 * bytes.len() {
            Some(Value::Boolean(packed_number(bytes, 1, i as int) == 1))
        } else {
            None
        },
        PhysicalType::ByteArray => match text_at(bytes, i) {
            Some(text) => value_of_bytes(text, column_type),
            None => None,
        },
        PhysicalType::Int32 => match bytes_at(bytes, 4, i) {
            Some(value) => value_of_32_bits(number_of(value) as u32, column_type),
            None => None,
        },
        PhysicalType::Int64 => match bytes_at(bytes, 8, i) {
            Some(value) => value_of_64_bits(number_of(value) as u64, column_type),
            None => None,
        },
        PhysicalType::Float => match bytes_at(bytes, 4, i) {
            Some(value) if column_type is Float32 => Some(
                Value::Real(single_of_bits(number_of(value) as u32)),
            ),
            _ => None,
        },
        PhysicalType::Double => match bytes_at(bytes, 8, i) {
            Some(value) if column_type is Float64 => Some(
                Value::Float(float_of_bits(number_of(value) as u64)),
            ),
            _ => None,
        },
        PhysicalType::FixedLenByteArray(len) => match bytes_at(bytes, len as nat, i) {
            Some(value) => value_of_digits(signed_number_of(value), column_type),
            None => None,
        },
    }
}

/// The value of a column that can have any number of bytes.
pub open spec fn value_of_bytes(bytes: Seq<u8>, column_type: Type) -> Option<Value> {
    match column_type {
        Type::Utf8 => Some(Value::Text(bytes)),
        Type::Binary => Some(Value::Binary(bytes)),
        _ => None,
    }
}

/// The value at `i` if each has `len` bytes.
pub open spec fn bytes_at(bytes: Seq<u8>, len: nat, i: nat) -> Option<Seq<u8>> {
    if i * len + len <= bytes.len() {
        Some(bytes.subrange((i * len) as int, (i * len + len) as int))
    } else {
        None
    }
}

/// The text at `i`. Each text follows its length, which has 4 bytes.
pub open spec fn text_at(bytes: Seq<u8>, i: nat) -> Option<Seq<u8>> {
    match text_start(bytes, i) {
        Some(start) => match text_end(bytes, start) {
            Some(end) => Some(bytes.subrange(start + 4int, end as int)),
            None => None,
        },
        None => None,
    }
}

/// Where the length of the text at `i` is.
pub open spec fn text_start(bytes: Seq<u8>, i: nat) -> Option<nat>
    decreases i,
{
    if i == 0 {
        Some(0)
    } else {
        match text_start(bytes, (i - 1) as nat) {
            Some(start) => text_end(bytes, start),
            None => None,
        }
    }
}

/// Where the text ends whose length is at `start`.
pub open spec fn text_end(bytes: Seq<u8>, start: nat) -> Option<nat> {
    let end = start + 4 + number_of(bytes.subrange(start as int, start + 4int));
    if start + 4 <= bytes.len() && end <= bytes.len() {
        Some(end)
    } else {
        None
    }
}

/// Smaller integers are also stored with 32 bits.
pub open spec fn value_of_32_bits(bits: u32, column_type: Type) -> Option<Value> {
    match column_type {
        Type::Int8 => Some(Value::Integer(bits as i8 as int)),
        Type::Int16 => Some(Value::Integer(bits as i16 as int)),
        Type::Int32 => Some(Value::Integer(bits as i32 as int)),
        Type::UInt8 => Some(Value::Integer(bits as u8 as int)),
        Type::UInt16 => Some(Value::Integer(bits as u16 as int)),
        Type::UInt32 => Some(Value::Integer(bits as int)),
        Type::Date => Some(Value::Date(bits as i32 as int)),
        _ => value_of_digits(bits as i32 as int, column_type),
    }
}

pub open spec fn value_of_64_bits(bits: u64, column_type: Type) -> Option<Value> {
    match column_type {
        Type::Int64 => Some(Value::Integer(bits as i64 as int)),
        Type::UInt64 => Some(Value::Integer(bits as int)),
        Type::Timestamp | Type::TimestampTz => Some(Value::Timestamp(bits as i64 * 1000)),
        _ => value_of_digits(bits as i64 as int, column_type),
    }
}

/// The value of a decimal column that a file stores as an integer: its digits. A file is broken
/// if there are more of them than the column can have.
pub open spec fn value_of_digits(digits: int, column_type: Type) -> Option<Value> {
    match column_type {
        Type::Decimal { precision, scale } if has_digits(digits, precision as nat) => Some(
            Value::Decimal { digits, scale: scale as int },
        ),
        Type::Int128 if has_digits(digits, 38) => Some(Value::Integer(digits)),
        _ => None,
    }
}

/// `bytes` as one number that can be negative, with the most significant byte first.
pub open spec fn signed_number_of(bytes: Seq<u8>) -> int {
    let number = number_of(bytes.reverse()) as int;
    if bytes.len() > 0 && bytes[0] >= 128 {
        number - pow2(8 * bytes.len())
    } else {
        number
    }
}

/// The parts of a page: its levels, and the values that are not missing. If a value can be
/// missing, there is a number for each row, its level, which is `max_level` if the value is
/// there. The bytes with the levels follow their length, which has 4 bytes.
pub open spec fn split_page(page: Seq<u8>, max_level: nat) -> Option<(Seq<u8>, Seq<u8>)> {
    let values_start = 4 + number_of(page.take(4));
    if max_level == 0 {
        Some((Seq::empty(), page))
    } else if 4 <= page.len() && values_start <= page.len() {
        Some((page.subrange(4, values_start as int), page.skip(values_start as int)))
    } else {
        None
    }
}

/// The level of each row, from the first part of a page.
pub open spec fn page_levels(level_bytes: Seq<u8>, max_level: nat) -> Seq<nat> {
    numbers_in_runs(level_bytes, bits_for(max_level))
}

/// How many of the first `row_count` rows have a value.
pub open spec fn count_values(levels: Seq<nat>, max_level: nat, row_count: nat) -> nat
    decreases row_count,
{
    if max_level == 0 || row_count == 0 {
        row_count
    } else {
        let earlier = count_values(levels, max_level, (row_count - 1) as nat);
        if levels[row_count - 1] == max_level {
            earlier + 1
        } else {
            earlier
        }
    }
}

/// The positions in the dictionary that a page has as its values. They follow a byte that says
/// how many bits each of them has.
pub open spec fn page_positions(value_bytes: Seq<u8>) -> Seq<nat> {
    if value_bytes.len() == 0 {
        Seq::empty()
    } else {
        numbers_in_runs(value_bytes.skip(1), value_bytes[0] as nat)
    }
}

/// How a page stores the values that are not missing.
pub enum ValueEncoding {
    /// One after the other.
    Plain,
    /// As positions in the dictionary with these bytes, which has its values one after the other.
    Dictionary(Seq<u8>),
    /// As the differences between them. They are integers.
    DeltaBinaryPacked,
    /// Their lengths are stored in that way, and the texts follow.
    DeltaLengthByteArray,
    /// As runs, which follow their length in 4 bytes. They are booleans.
    Rle,
}

/// The value at `i` of those that are not missing.
pub open spec fn encoded_value(
    values: Seq<u8>,
    encoding: ValueEncoding,
    physical_type: PhysicalType,
    column_type: Type,
    i: nat,
) -> Option<Value> {
    match encoding {
        ValueEncoding::Plain => plain_value(values, physical_type, column_type, i),
        ValueEncoding::Dictionary(dictionary) => {
            let positions = page_positions(values);
            if i < positions.len() {
                plain_value(dictionary, physical_type, column_type, positions[i as int])
            } else {
                None
            }
        },
        ValueEncoding::DeltaBinaryPacked => match numbers_from_differences(values) {
            Some((numbers, _)) if i < numbers.len() => match physical_type {
                PhysicalType::Int32 => value_of_32_bits(numbers[i as int] as u32, column_type),
                PhysicalType::Int64 => value_of_64_bits(numbers[i as int], column_type),
                _ => None,
            },
            _ => None,
        },
        ValueEncoding::DeltaLengthByteArray => match text_after_lengths(values, i) {
            Some(text) if physical_type is ByteArray => value_of_bytes(text, column_type),
            _ => None,
        },
        ValueEncoding::Rle => match boolean_runs(values) {
            Some(runs) if physical_type is Boolean && column_type is Boolean => {
                let numbers = numbers_in_runs(runs, 1);
                if i < numbers.len() {
                    Some(Value::Boolean(numbers[i as int] == 1))
                } else {
                    None
                }
            },
            _ => None,
        },
    }
}

/// The runs in `bytes`, which start with their length.
pub open spec fn boolean_runs(bytes: Seq<u8>) -> Option<Seq<u8>> {
    let end = 4 + number_of(bytes.take(4));
    if 4 <= bytes.len() && end <= bytes.len() {
        Some(bytes.subrange(4, end as int))
    } else {
        None
    }
}

/// The level of a row of `page`.
pub open spec fn level_in_page(page: Seq<u8>, max_level: nat, row: nat) -> Option<nat> {
    match split_page(page, max_level) {
        Some((level_bytes, _)) => {
            let levels = page_levels(level_bytes, max_level);
            if max_level == 0 {
                Some(0)
            } else if row < levels.len() {
                Some(levels[row as int])
            } else {
                None
            }
        },
        None => None,
    }
}

/// The value of a row of `page`.
pub open spec fn value_in_page(
    page: Seq<u8>,
    max_level: nat,
    row: nat,
    encoding: ValueEncoding,
    physical_type: PhysicalType,
    column_type: Type,
) -> Option<Value> {
    match split_page(page, max_level) {
        Some((level_bytes, values)) => {
            let levels = page_levels(level_bytes, max_level);
            let i = count_values(levels, max_level, row);
            if max_level > 0 && row >= levels.len() {
                None
            } else if max_level > 0 && levels[row as int] != max_level {
                Some(Value::Null)
            } else {
                encoded_value(values, encoding, physical_type, column_type, i)
            }
        },
        None => None,
    }
}

} // verus!
