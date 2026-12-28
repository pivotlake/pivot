//! Reading a part of a variant in several steps, and the types of what is read.

use crate::pipeline::column_type::is_null_or_value;
use crate::pipeline::column_value::ColumnValue;
use crate::pipeline::extract::{pivot_casts_have_their_type, texts_have_slices};
use crate::sql::value::Value;
use crate::sql::variant::{
    VariantValue, cast_part, field_of, find_at_path, is_integer_of, part_at_path, value_at_path,
};
use planner::types::Type;
use vstd::prelude::*;
use vstd::utf8::encode_utf8;

verus! {

/// What is at `second` of the part at `first` is what is at both paths as one.
pub proof fn parts_can_be_found_in_steps(
    variant: VariantValue,
    first: Seq<Seq<char>>,
    second: Seq<Seq<char>>,
)
    ensures
        part_at_path(variant, first + second) == match part_at_path(variant, first) {
            Some(part) => part_at_path(part, second),
            None => None,
        },
    decreases first.len(),
{
    if first.len() == 0 {
        assert(first + second =~= second);
    } else {
        assert((first + second).skip(1) =~= first.skip(1) + second);
        if let Some(field) = field_of(variant, encode_utf8(first[0])) {
            parts_can_be_found_in_steps(field, first.skip(1), second);
        }
    }
}

/// Reading a path of what is at another path is the same as reading both paths as one.
pub proof fn paths_can_be_read_as_one(
    variant: VariantValue,
    first: Seq<Seq<char>>,
    second: Seq<Seq<char>>,
    as_type: Option<Type>,
)
    ensures
        value_at_path(find_at_path(variant, first, None), second, as_type) == find_at_path(
            variant,
            first + second,
            as_type,
        ),
{
    parts_can_be_found_in_steps(variant, first, second);
}

/// What is read has the type that it is cast to.
pub proof fn values_at_paths_have_their_type(
    variant: VariantValue,
    path: Seq<Seq<char>>,
    as_type: Type,
)
    ensures
        is_null_or_value(seq![find_at_path(variant, path, Some(as_type))], 0, as_type),
{
    assert(is_null_or_value(seq![Value::Null], 0, as_type));
    if let Some(part) = part_at_path(variant, path) {
        casts_have_their_type(part, as_type);
    }
}

proof fn texts_can_be_held(text: Seq<u8>)
    requires
        text.len() <= u32::MAX,
    ensures
        is_null_or_value(seq![Value::Text(text)], 0, Type::Utf8),
{
    texts_have_slices(text);
    let slice = choose|slice: &[u8]| slice@ == text;
    assert(slice.sql_value() == seq![Value::Text(text)][0]);
}

pub proof fn casts_have_their_type(part: VariantValue, as_type: Type)
    ensures
        is_null_or_value(seq![cast_part(part, as_type)], 0, as_type),
{
    pivot_casts_have_their_type(part, as_type);
    assert(is_null_or_value(seq![Value::Null], 0, as_type));
    let value = seq![cast_part(part, as_type)][0];
    match part {
        VariantValue::Null => texts_can_be_held(seq![110u8, 117, 108, 108]),
        VariantValue::Text(text) => if text.len() <= u32::MAX {
            texts_can_be_held(text);
        },
        VariantValue::Boolean(boolean) => assert(boolean.sql_value() == Value::Boolean(boolean)),
        VariantValue::Double(float) => assert(float.sql_value() == Value::Float(float)),
        VariantValue::Integer { number, .. } => if is_integer_of(number, as_type) {
            match as_type {
                Type::Int8 => assert((number as i8).sql_value() == value),
                Type::Int16 => assert((number as i16).sql_value() == value),
                Type::Int32 => assert((number as i32).sql_value() == value),
                Type::Int64 => assert((number as i64).sql_value() == value),
                Type::UInt8 => assert((number as u8).sql_value() == value),
                Type::UInt16 => assert((number as u16).sql_value() == value),
                Type::UInt32 => assert((number as u32).sql_value() == value),
                _ => assert((number as u64).sql_value() == value),
            }
        },
        _ => {},
    }
}

} // verus!
