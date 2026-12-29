//! The values, rows and tables a query works on, and the types of the values.

use crate::sql::variant::VariantValue;
use planner::types::{StructField, Type};
#[cfg(verus_only)]
use vstd::float::FloatBitsProperties;
use vstd::multiset::Multiset;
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

pub assume_specification[ <Type as PartialEq>::eq ](left: &Type, right: &Type) -> (is_same: bool)
    ensures
        is_same ==> *left == *right,
;

/// One SQL value.
pub enum Value {
    Null,
    Boolean(bool),
    /// An integer of any width.
    Integer(int),
    /// Text, as its UTF-8 bytes.
    Text(Seq<u8>),
    /// A point in time, in nanoseconds since the start of 1970 in UTC.
    Timestamp(int),
    /// A day, counted from the first of 1970.
    Date(int),
    /// `digits` divided by ten to the power of `scale`. All values of a column have one scale.
    Decimal { digits: int, scale: int },
    /// A float of 64 bits, which is a `DOUBLE`.
    Float(f64),
    /// A float of 32 bits, which is a `REAL`.
    Real(f32),
    /// The time of a day, in microseconds since its start.
    Time(int),
    /// Neither a month nor a day has a fixed length, so these stay apart.
    Interval { months: int, days: int, nanoseconds: int },
    Variant(VariantValue),
    Binary(Seq<u8>),
    Uuid(Seq<u8>),
    /// The values of the fields.
    Struct(Seq<Value>),
    List(Seq<Value>),
    /// The keys, each with its value.
    Map(Seq<(Value, Value)>),
}

/// The values of a row, by column index.
pub type Row = Seq<Value>;

/// The rows of a table or of an operator's output. A row can be there more than
/// once, and the rows are in no order.
pub type Rows = Multiset<Row>;

/// Which rows are right, where there can be several right outputs.
pub type PossibleRows = spec_fn(Rows) -> bool;

/// Whether the text or the binary value `left` sorts before `right`, comparing byte by byte. It
/// sorts before every longer one that starts with it.
pub open spec fn are_bytes_before(left: Seq<u8>, right: Seq<u8>) -> bool
    decreases left.len(),
{
    if left.len() == 0 || right.len() == 0 {
        left.len() < right.len()
    } else if left[0] != right[0] {
        left[0] < right[0]
    } else {
        are_bytes_before(left.drop_first(), right.drop_first())
    }
}

/// Where a float is in the order pivot compares floats in, which is that of `f64::total_cmp`.
/// Every float has its own place: `-0.0` is before `0.0`, and NaN is after all numbers, or
/// before them if its sign is negative.
pub open spec fn find_place_of_float(value: f64) -> int {
    let magnitude = value.to_bits_abs_spec() as int;
    if value.is_sign_negative_spec() {
        -1 - magnitude
    } else {
        magnitude
    }
}

/// The same for a float of 32 bits.
pub open spec fn find_place_of_single(value: f32) -> int {
    let magnitude = value.to_bits_abs_spec() as int;
    if value.is_sign_negative_spec() {
        -1 - magnitude
    } else {
        magnitude
    }
}

} // verus!
