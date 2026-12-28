//! What a variant holds, and what a query reads out of one.

#[cfg(verus_only)]
use crate::sql::value::Value;
#[cfg(verus_only)]
use planner::types::Type;
use vstd::prelude::*;
#[cfg(verus_only)]
use vstd::utf8::encode_utf8;

verus! {

/// What a variant holds.
pub enum VariantValue {
    /// The `null` of JSON. It is a value, unlike the NULL of SQL.
    Null,
    Boolean(bool),
    /// An integer, and how many bytes the binary encoding of variants takes for it.
    Integer { number: int, byte_count: u8 },
    /// A float of 64 bits.
    Double(f64),
    /// Text, as its UTF-8 bytes.
    Text(Seq<u8>),
    /// The value of each field, by the name of the field, as its UTF-8 bytes.
    Object(IMap<Seq<u8>, VariantValue>),
    List(Seq<VariantValue>),
    /// A value of another type, such as a date: the number that the binary encoding has for the
    /// type, and the bytes of the value.
    Other { type_id: u8, bytes: Seq<u8> },
    /// The definitions do not say what this is. The bytes are those of `variant_encoding`.
    Unknown { metadata: Seq<u8>, value: Seq<u8> },
}

/// What `variant` has in the field `name`. Only an object has fields.
pub open spec fn field_of(variant: VariantValue, name: Seq<u8>) -> Option<VariantValue> {
    match variant {
        VariantValue::Object(fields) => if fields.dom().contains(name) {
            Some(fields[name])
        } else {
            None
        },
        VariantValue::Unknown { .. } => field_of_unknown(variant, name),
        _ => None,
    }
}

pub uninterp spec fn field_of_unknown(variant: VariantValue, name: Seq<u8>) -> Option<
    VariantValue,
>;

/// What `variant` has at `path`. The path names a field of the variant, then a field of that one,
/// and so on.
pub open spec fn part_at_path(variant: VariantValue, path: Seq<Seq<char>>) -> Option<VariantValue>
    decreases path.len(),
{
    if path.len() == 0 {
        Some(variant)
    } else {
        match field_of(variant, encode_utf8(path[0])) {
            Some(field) => part_at_path(field, path.skip(1)),
            None => None,
        }
    }
}

/// `part` cast to `as_type`. If it cannot be cast, the query fails.
pub open spec fn cast_part(part: VariantValue, as_type: Type) -> Value {
    match part {
        VariantValue::Null => if as_type is Utf8 {
            // `null`
            Value::Text(seq![110u8, 117, 108, 108])
        } else {
            Value::Null
        },
        VariantValue::Boolean(value) if as_type is Boolean => Value::Boolean(value),
        VariantValue::Integer { number, .. } if is_integer_of(number, as_type) => Value::Integer(
            number,
        ),
        VariantValue::Double(value) if as_type is Float64 => Value::Float(value),
        // A file cannot have a longer text.
        VariantValue::Text(text) if as_type is Utf8 && text.len() <= u32::MAX => Value::Text(
            text,
        ),
        _ => pivot_cast_of(part, as_type),
    }
}

/// What pivot makes of the parts that `cast_part` says nothing else about. Those are for example
/// the text of an object, and a number that is read out of a text.
pub uninterp spec fn pivot_cast_of(part: VariantValue, as_type: Type) -> Value;

/// Whether a column of `integer_type` can hold `number`.
pub open spec fn is_integer_of(number: int, integer_type: Type) -> bool {
    match integer_type {
        Type::Int8 => i8::MIN <= number <= i8::MAX,
        Type::Int16 => i16::MIN <= number <= i16::MAX,
        Type::Int32 => i32::MIN <= number <= i32::MAX,
        Type::Int64 => i64::MIN <= number <= i64::MAX,
        Type::UInt8 => 0 <= number <= u8::MAX,
        Type::UInt16 => 0 <= number <= u16::MAX,
        Type::UInt32 => 0 <= number <= u32::MAX,
        Type::UInt64 => 0 <= number <= u64::MAX,
        _ => false,
    }
}

/// The value of a column for `part`, which is NULL if there is none. Without a type to cast it to,
/// it stays a variant.
pub open spec fn value_of_part(part: Option<VariantValue>, as_type: Option<Type>) -> Value {
    match (part, as_type) {
        (None, _) => Value::Null,
        (Some(part), None) => Value::Variant(part),
        (Some(part), Some(as_type)) => cast_part(part, as_type),
    }
}

/// What a query reads at `path` of `variant`.
pub open spec fn find_at_path(
    variant: VariantValue,
    path: Seq<Seq<char>>,
    as_type: Option<Type>,
) -> Value {
    value_of_part(part_at_path(variant, path), as_type)
}

/// The same for a value that can be NULL.
pub open spec fn value_at_path(value: Value, path: Seq<Seq<char>>, as_type: Option<Type>) -> Value {
    match value {
        Value::Variant(variant) => find_at_path(variant, path, as_type),
        Value::Null => Value::Null,
        _ => arbitrary(),
    }
}

} // verus!
