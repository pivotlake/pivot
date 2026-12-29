//! Reading what a variant has at a path.
//!
//! A scan can read only the parts of a file that have the values at a path. An operator can read
//! a path out of the variants of a batch, and create variants.

#[cfg(not(verus_only))]
use crate::pipeline::arrow_batch;
#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
#[cfg(verus_only)]
use crate::pipeline::column_type::{is_null_or_value, pivot_type};
#[cfg(verus_only)]
use crate::scan::stored_variants::variant_of_value;
#[cfg(verus_only)]
use crate::scan::variant_encoding::variant_of;
#[cfg(verus_only)]
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use crate::sql::value::Value;
#[cfg(verus_only)]
use crate::sql::variant::{VariantValue, pivot_cast_of};
use arrow_array::ArrayRef;
use dispatch::{UnaryError, VariantExtract};
#[cfg(verus_only)]
use planner::types::Type;
use vstd::prelude::*;

verus! {

#[verifier::external_type_specification]
pub struct ExVariantExtract(VariantExtract);

/// The path of `extract`: the names of its fields.
pub open spec fn path_of(extract: VariantExtract) -> Seq<Seq<char>> {
    extract.path@.map_values(|field: String| field@)
}

/// The type that `extract` casts the value at its path to.
pub open spec fn cast_of(extract: VariantExtract) -> Option<Type> {
    match extract.as_type {
        Some(data_type) => Some(pivot_type(data_type)),
        None => None,
    }
}

/// What `extract` reads out of `variant`.
pub open spec fn read_extract(variant: Expression, extract: VariantExtract) -> Expression {
    Expression::ValueAtPath {
        variant: Box::new(variant),
        path: path_of(extract),
        as_type: cast_of(extract),
    }
}

/// The type of the values that `extract` reads.
pub open spec fn extracted_type(extract: VariantExtract) -> Type {
    match cast_of(extract) {
        Some(as_type) => as_type,
        None => Type::Variant,
    }
}

/// What pivot casts itself has the type that it is cast to.
pub axiom fn pivot_casts_have_their_type(part: VariantValue, as_type: Type)
    ensures
        is_null_or_value(seq![pivot_cast_of(part, as_type)], 0, as_type),
;

/// There is a slice with any bytes that fit into the memory.
pub axiom fn texts_have_slices(text: Seq<u8>)
    requires
        text.len() <= u32::MAX,
    ensures
        exists|slice: &[u8]| slice@ == text,
;

/// Puts variants together from the two pieces that each has in the binary encoding. A row where one
/// of the two is missing is NULL. `Batch::read_extract` can cast them.
#[verifier::external_body]
pub fn create_variants(metadata: ArrayRef, values: ArrayRef) -> (variants: ArrayRef)
    requires
        metadata.column_type() is Binary,
        values.column_type() is Binary,
        metadata.values().len() == values.values().len(),
    ensures
        variants.column_type() is Variant,
        variants.values() == Seq::new(
            values.values().len(),
            |i: int| create_variant(metadata.values()[i], values.values()[i]),
        ),
{
    trusted_body!(arrow_batch::create_variants(metadata, values))
}

/// The same for variants some of which have their value in `typed_values`, without the binary
/// encoding. Fails if a row has a value in both, or if there is no variant for the type.
#[verifier::external_body]
pub fn create_typed_variants(
    metadata: ArrayRef,
    values: Option<ArrayRef>,
    typed_values: ArrayRef,
) -> (variants: Result<ArrayRef, UnaryError>)
    requires
        metadata.column_type() is Binary,
        metadata.values().len() == typed_values.values().len(),
        values matches Some(values) ==> {
            &&& values.column_type() is Binary
            &&& values.values().len() == typed_values.values().len()
        },
    ensures
        variants matches Ok(variants) ==> {
            &&& variants.column_type() is Variant
            &&& variants.values().len() == typed_values.values().len()
            &&& forall|i: int|
                0 <= i < variants.values().len() ==> #[trigger] variants.values()[i]
                    == create_typed_variant(
                    metadata.values()[i],
                    match values {
                        Some(values) => values.values()[i],
                        None => Value::Null,
                    },
                    typed_values.values()[i],
                    typed_values.column_type(),
                )
        },
{
    trusted_body!(arrow_batch::create_typed_variants(metadata, values, typed_values))
}

/// The variant with `typed_value`, or with `value` if that is NULL.
pub open spec fn create_typed_variant(
    metadata: Value,
    value: Value,
    typed_value: Value,
    typed_as: Type,
) -> Value {
    if metadata is Null || typed_value is Null {
        create_variant(metadata, value)
    } else {
        Value::Variant(variant_of_value(typed_value, typed_as))
    }
}

/// The variant with these bytes, or NULL.
pub open spec fn create_variant(metadata: Value, value: Value) -> Value {
    match (metadata, value) {
        (Value::Binary(metadata), Value::Binary(value)) => Value::Variant(
            variant_of(metadata, value),
        ),
        _ => Value::Null,
    }
}

/// Makes a variant of each value that is not NULL. Fails if there is no variant for the type.
#[verifier::external_body]
pub fn convert_to_variants(values: &ArrayRef) -> (variants: Result<ArrayRef, UnaryError>)
    ensures
        variants matches Ok(variants) ==> {
            &&& variants.column_type() is Variant
            &&& variants.values() == values.values().map_values(
                |value: Value|
                    if value is Null {
                        Value::Null
                    } else {
                        Value::Variant(variant_of_value(value, values.column_type()))
                    },
            )
        },
{
    trusted_body!(arrow_batch::convert_to_variants(values))
}

} // verus!
