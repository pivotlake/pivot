//! What pivot promises about the columns that a file stores a variant in, for an operator that
//! decodes them itself.
//!
//! A file can take fields out of the variants of a column and store each of them in columns of its
//! own. What it stores apart, and what is left in the binary encoding of `variant_encoding`, is
//! what `DecodeRange::stored_variant` returns. The promise is that the values of the table are what
//! `variant_in_row` puts together from there.
//!
//! A file is broken if the binary encoding of an object also has a field that is stored apart. Some
//! readers of pivot fail then, and others take one of the two. Pivot's scan does not check that.

#[cfg(verus_only)]
use crate::scan::page_encoding::level_in_page;
#[cfg(verus_only)]
use crate::scan::parquet_table::Table;
#[cfg(verus_only)]
use crate::scan::scan_operators::RowsToDecode;
#[cfg(verus_only)]
use crate::scan::stored_pages::{
    encoded_page, has_page_with, page_with, stored_at, type_in_range, value_in_table,
};
#[cfg(verus_only)]
use crate::scan::variant_encoding::variant_of;
#[cfg(verus_only)]
use crate::sql::value::Value;
use crate::sql::variant::VariantValue;
#[cfg(verus_only)]
use crate::sql::variant::{part_at_path, value_of_part};
#[cfg(verus_only)]
use parquet_engine::{DecodeRange, StoredColumn};
use parquet_engine::{
    ObjectPresence, StoredField, StoredObject, StoredVariant, TypedValue, VariantNode,
};
#[cfg(verus_only)]
use planner::types::Type;
use vstd::prelude::*;
#[cfg(verus_only)]
use vstd::string::StringSliceAdditionalSpecFns;

verus! {

#[verifier::external_type_specification]
pub struct ExStoredVariant<'a>(StoredVariant<'a>);

#[verifier::external_type_specification]
pub struct ExVariantNode<'a>(VariantNode<'a>);

#[verifier::external_type_specification]
pub struct ExTypedValue<'a>(TypedValue<'a>);

#[verifier::external_type_specification]
pub struct ExStoredObject<'a>(StoredObject<'a>);

#[verifier::external_type_specification]
pub struct ExObjectPresence<'a>(ObjectPresence<'a>);

#[verifier::external_type_specification]
pub struct ExStoredField<'a>(StoredField<'a>);

/// What the columns of a variant, or of a field, have in a row.
pub enum FoundVariant {
    /// The row has no such field.
    Nothing,
    Found(VariantValue),
    /// The definitions do not say.
    Unknown,
}

/// What a column has in the binary encoding.
pub open spec fn encoded_variant(
    column: Option<StoredColumn<'_>>,
    metadata: Seq<u8>,
    position: int,
) -> FoundVariant {
    match column {
        None => FoundVariant::Nothing,
        Some(column) => match stored_at(column, Type::Binary, position) {
            Some(Value::Null) => FoundVariant::Nothing,
            Some(Value::Binary(value)) => FoundVariant::Found(variant_of(metadata, value)),
            _ => FoundVariant::Unknown,
        },
    }
}

/// The variant for a value of a column of type `column_type`.
pub open spec fn variant_of_value(value: Value, column_type: Type) -> VariantValue {
    match (value, column_type) {
        (Value::Boolean(value), Type::Boolean) => VariantValue::Boolean(value),
        (Value::Integer(number), Type::Int8) => VariantValue::Integer { number, byte_count: 1 },
        (Value::Integer(number), Type::Int16) => VariantValue::Integer { number, byte_count: 2 },
        (Value::Integer(number), Type::Int32) => VariantValue::Integer { number, byte_count: 4 },
        (Value::Integer(number), Type::Int64) => VariantValue::Integer { number, byte_count: 8 },
        (Value::Float(value), Type::Float64) => VariantValue::Double(value),
        (Value::Text(text), Type::Utf8) => VariantValue::Text(text),
        _ => pivot_variant_of(value, column_type),
    }
}

/// The variant that pivot makes of a value of any other type.
pub uninterp spec fn pivot_variant_of(value: Value, column_type: Type) -> VariantValue;

/// Whether the row has an object at all, even if none of its fields has a value. `None` if the
/// definitions do not say.
pub open spec fn has_object(presence: ObjectPresence<'_>, position: int) -> Option<bool> {
    let column = presence.column;
    let page = page_with(column, position);
    match encoded_page(page.bytes(), column.dictionary_page()) {
        Some((bytes, _)) if has_page_with(column, position) => {
            let row = (position - page.first_row()) as nat;
            match level_in_page(bytes, column.max_definition_level() as nat, row) {
                Some(level) => Some(level >= presence.level),
                None => None,
            }
        },
        _ => None,
    }
}

/// The names of `fields`.
pub open spec fn names_of(fields: Seq<StoredField<'_>>) -> Seq<Seq<char>> {
    fields.map_values(|field: StoredField<'_>| field.name@)
}

/// The names as the binary encoding has them.
pub open spec fn encoded_names_of(fields: Seq<StoredField<'_>>) -> Seq<Seq<u8>> {
    fields.map_values(|field: StoredField<'_>| field.name.spec_bytes())
}

/// The fields of an object that is stored in two ways: `others` in the binary encoding, and
/// `fields` apart from it. A field with one of the `stored_names` is not looked for in `others`.
pub open spec fn join_fields(
    others: IMap<Seq<u8>, VariantValue>,
    fields: IMap<Seq<u8>, VariantValue>,
    stored_names: Seq<Seq<u8>>,
) -> IMap<Seq<u8>, VariantValue> {
    IMap::new(
        |name: Seq<u8>|
            fields.dom().contains(name) || others.dom().contains(name) && !stored_names.contains(
                name,
            ),
        |name: Seq<u8>|
            if fields.dom().contains(name) {
                fields[name]
            } else {
                others[name]
            },
    )
}

/// What a row has in total if it has `encoded` in the binary encoding, and the `fields` of an
/// object that are stored apart from it under the `stored_names`. `is_object` says whether there is
/// such an object at all, even if none of these fields has a value.
pub open spec fn join_object(
    encoded: FoundVariant,
    fields: IMap<Seq<u8>, VariantValue>,
    stored_names: Seq<Seq<u8>>,
    is_object: bool,
) -> FoundVariant {
    match encoded {
        FoundVariant::Found(VariantValue::Object(others)) => FoundVariant::Found(
            VariantValue::Object(join_fields(others, fields, stored_names)),
        ),
        FoundVariant::Unknown => FoundVariant::Unknown,
        _ if is_object => FoundVariant::Found(VariantValue::Object(fields)),
        _ => encoded,
    }
}

/// The fields that have a value in the row, or `None` if the definitions do not say.
pub open spec fn fields_in_row(
    fields: Seq<StoredField<'_>>,
    metadata: Seq<u8>,
    position: int,
) -> Option<IMap<Seq<u8>, VariantValue>>
    decreases fields, 0nat,
    via fields_get_smaller
{
    if fields.len() == 0 {
        Some(IMap::empty())
    } else {
        let field = fields.last();
        let value = variant_in_node(field.node, metadata, position);
        match (fields_in_row(fields.drop_last(), metadata, position), value) {
            (Some(others), FoundVariant::Nothing) => Some(others),
            (Some(others), FoundVariant::Found(value)) => Some(
                others.insert(field.name.spec_bytes(), value),
            ),
            _ => None,
        }
    }
}

/// What a node has in the row group's row at `position`. A value that is stored apart comes before
/// one in the binary encoding, and the fields of an object can be in both.
pub open spec fn variant_in_node(
    node: VariantNode<'_>,
    metadata: Seq<u8>,
    position: int,
) -> FoundVariant
    decreases node, 0nat,
    via nodes_get_smaller
{
    let encoded = encoded_variant(node.value, metadata, position);
    match node.typed_value {
        None => encoded,
        Some(TypedValue::Scalar(column, column_type)) => match stored_at(
            column,
            column_type,
            position,
        ) {
            Some(Value::Null) => encoded,
            Some(value) => FoundVariant::Found(variant_of_value(value, column_type)),
            None => FoundVariant::Unknown,
        },
        Some(TypedValue::Object(object)) => match fields_in_row(
            object.fields@,
            metadata,
            position,
        ) {
            Some(fields) => {
                let is_object = match object.presence {
                    Some(presence) => has_object(presence, position),
                    None => Some(exists|name: Seq<u8>| fields.dom().contains(name)),
                };
                match is_object {
                    Some(is_object) => join_object(
                        encoded,
                        fields,
                        encoded_names_of(object.fields@),
                        is_object,
                    ),
                    None => FoundVariant::Unknown,
                }
            },
            None => FoundVariant::Unknown,
        },
    }
}

#[via_fn]
proof fn fields_get_smaller(fields: Seq<StoredField<'_>>, metadata: Seq<u8>, position: int) {
    broadcast use vstd::seq::group_seq_axioms;

    if fields.len() > 0 {
        assert(decreases_to!(fields => fields.last()));
        assert(decreases_to!(fields => fields.drop_last()));
    }
}

#[via_fn]
proof fn nodes_get_smaller(node: VariantNode<'_>, metadata: Seq<u8>, position: int) {
    broadcast use vstd::std_specs::vec::axiom_vec_decreases_to_view;

    if let Some(TypedValue::Object(object)) = node.typed_value {
        assert(decreases_to!(object.fields => object.fields@));
    }
}

/// What `node` has at `path`. A field that is stored apart is nowhere else.
pub open spec fn part_in_node(
    node: VariantNode<'_>,
    metadata: Seq<u8>,
    position: int,
    path: Seq<Seq<char>>,
) -> FoundVariant
    decreases path.len(),
{
    if path.len() == 0 {
        variant_in_node(node, metadata, position)
    } else {
        match find_stored_field(node, path[0]) {
            Some(field) => part_in_node(field, metadata, position, path.skip(1)),
            None => match encoded_variant(node.value, metadata, position) {
                FoundVariant::Found(variant) => match part_at_path(variant, path) {
                    Some(part) => FoundVariant::Found(part),
                    None => FoundVariant::Nothing,
                },
                nothing => nothing,
            },
        }
    }
}

/// The columns of the first field of `node` with this name that is stored apart.
pub open spec fn find_stored_field<'a>(node: VariantNode<'a>, name: Seq<char>) -> Option<
    VariantNode<'a>,
> {
    match node.typed_value {
        Some(TypedValue::Object(object)) => match names_of(object.fields@).index_of_first(name) {
            Some(i) => Some(object.fields@[i].node),
            None => None,
        },
        _ => None,
    }
}

/// The names of a path.
pub open spec fn names_in_path(path: Seq<String>) -> Seq<Seq<char>> {
    path.map_values(|name: String| name@)
}

/// The value of an output column in the row group's row at `position`, cast to `as_type` if there
/// is one. `None` if the definitions do not say.
pub open spec fn variant_in_row(
    stored: StoredVariant<'_>,
    as_type: Option<Type>,
    position: int,
) -> Option<Value> {
    let metadata = match stored.metadata {
        Some(column) => stored_at(column, Type::Binary, position),
        None => Some(Value::Binary(Seq::empty())),
    };
    match metadata {
        Some(Value::Null) => Some(Value::Null),
        Some(Value::Binary(metadata)) => {
            let path = names_in_path(stored.path@);
            match part_in_node(stored.node, metadata, position, path) {
                FoundVariant::Found(part) => Some(value_of_part(Some(part), as_type)),
                FoundVariant::Nothing => if stored.metadata is Some && path.len() == 0 {
                    // The variant is there, but no column has it.
                    Some(value_of_part(Some(VariantValue::Null), as_type))
                } else {
                    Some(Value::Null)
                },
                FoundVariant::Unknown => None,
            }
        },
        _ => None,
    }
}

/// The type that the variants of a column are cast to, whose values have `column_type`.
pub open spec fn cast_to(column_type: Type) -> Option<Type> {
    if column_type is Variant {
        None
    } else {
        Some(column_type)
    }
}

/// The columns that the values of `column` are read from, if they are variants or read out of one.
pub assume_specification[ DecodeRange::stored_variant ](range: &DecodeRange, column: usize) -> (stored:
    Option<StoredVariant<'_>>)
    requires
        column < range.request().columns.len(),
    ensures
        stored matches Some(stored) ==> {
            let as_type = cast_to(type_in_range(*range, column as int));
            forall|position: int|
                #![trigger variant_in_row(stored, as_type, position)]
                #![trigger value_in_table(*range, column as int, position)]
                0 <= position < range.request().row_group_rows().len() ==> (variant_in_row(
                    stored,
                    as_type,
                    position,
                ) matches Some(value) ==> value_in_table(*range, column as int, position) == value)
        },
;

} // verus!
