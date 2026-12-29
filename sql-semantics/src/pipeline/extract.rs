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
use crate::pipeline::ring_memory::SlabValues;
#[cfg(verus_only)]
use crate::scan::stored_variants::{FoundVariant, join_object, variant_of_value};
#[cfg(verus_only)]
use crate::scan::variant_encoding::variant_of;
#[cfg(verus_only)]
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use crate::sql::value::Value;
#[cfg(verus_only)]
use crate::sql::variant::{VariantValue, pivot_cast_of};
use arrow_array::ArrayRef;
use dispatch::arrays::BitmapBuilder;
use dispatch::{UnaryError, VariantExtract};
#[cfg(verus_only)]
use planner::types::Type;
use vstd::prelude::*;
#[cfg(verus_only)]
use vstd::string::StringSliceAdditionalSpecFns;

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

/// The same for variants that can be objects some of whose fields are columns of their own: each
/// of the `fields` has the variants of the field at the same place of `names`, or NULL where a row
/// does not have it. The bits of `are_objects` say which rows have such an object. Its other fields
/// are in `others`, which also has the variants that are something else.
///
/// Fails if one of the `fields` was not created with the same `metadata`, or if two have the same
/// name. Reading an object fails later if `others` has a field with one of the `names`.
#[verifier::external_body]
pub fn create_object_variants(
    metadata: ArrayRef,
    others: Option<ArrayRef>,
    names: &[&str],
    fields: &[ArrayRef],
    are_objects: BitmapBuilder,
) -> (variants: Result<ArrayRef, UnaryError>)
    requires
        metadata.column_type() is Binary,
        metadata.values().len() == are_objects.values().len(),
        others matches Some(others) ==> {
            &&& others.column_type() is Binary
            &&& others.values().len() == are_objects.values().len()
        },
        names.len() == fields.len(),
        forall|field: int|
            0 <= field < fields.len() ==> {
                &&& (#[trigger] fields[field]).column_type() is Variant
                &&& fields[field].values().len() == are_objects.values().len()
            },
    ensures
        variants matches Ok(variants) ==> {
            &&& variants.column_type() is Variant
            &&& variants.values().len() == are_objects.values().len()
            &&& forall|i: int|
                0 <= i < variants.values().len() ==> #[trigger] variants.values()[i]
                    == create_object_variant(
                    metadata.values()[i],
                    match others {
                        Some(others) => others.values()[i],
                        None => Value::Null,
                    },
                    encoded_names(names@),
                    values_in_row(fields@, i),
                    are_objects.values()[i],
                )
        },
{
    trusted_body!(
        arrow_batch::create_object_variants(metadata, others, names, fields, are_objects)
    )
}

/// The names as the binary encoding has them.
pub open spec fn encoded_names(names: Seq<&str>) -> Seq<Seq<u8>> {
    names.map_values(|name: &str| name.spec_bytes())
}

/// What each of the `columns` has in a row.
pub open spec fn values_in_row(columns: Seq<ArrayRef>, row: int) -> Seq<Value> {
    columns.map_values(|column: ArrayRef| column.values()[row])
}

/// The fields whose value is a variant, and not NULL.
pub open spec fn create_fields(names: Seq<Seq<u8>>, values: Seq<Value>) -> IMap<
    Seq<u8>,
    VariantValue,
>
    decreases names.len(),
{
    if names.len() == 0 {
        IMap::empty()
    } else {
        let earlier = create_fields(names.drop_last(), values.drop_last());
        match values.last() {
            Value::Variant(variant) => earlier.insert(names.last(), variant),
            _ => earlier,
        }
    }
}

/// The variant of a row whose fields with these `names` have the values `fields`, or NULL.
pub open spec fn create_object_variant(
    metadata: Value,
    others: Value,
    names: Seq<Seq<u8>>,
    fields: Seq<Value>,
    is_object: bool,
) -> Value {
    let encoded = match create_variant(metadata, others) {
        Value::Variant(variant) => FoundVariant::Found(variant),
        _ => FoundVariant::Nothing,
    };
    match join_object(encoded, create_fields(names, fields), names, is_object) {
        FoundVariant::Found(variant) if !(metadata is Null) => Value::Variant(variant),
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
