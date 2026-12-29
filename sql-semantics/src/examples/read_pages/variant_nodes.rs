//! Makes variants of the columns that a file stores them in. If fields of an object are stored
//! apart, their columns become a part of the new column, and nothing is copied.

use super::column_readers::{DecoderMemory, KeptColumn};
use super::columns::RowsToRead;
#[cfg(verus_only)]
use super::columns::has_stored_values;
use super::object_rows::KeptObjectRows;
#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
use crate::pipeline::column::Column;
use crate::pipeline::column_value::Bytes;
#[cfg(verus_only)]
use crate::pipeline::column_value::value_or_null;
#[cfg(verus_only)]
use crate::pipeline::extract::{
    create_fields, create_object_variant, encoded_names, values_in_row,
};
use crate::pipeline::extract::{create_object_variants, create_typed_variants, create_variants};
use crate::pipeline::nested_column::NullRows;
#[cfg(verus_only)]
use crate::pipeline::new_column::MAX_NEW_ROWS;
use crate::pipeline::new_column::create_null_column;
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::pipeline::ring_memory::{SlabValues, group_ring_memory};
#[cfg(verus_only)]
use crate::scan::stored_pages::stored_at;
#[cfg(verus_only)]
use crate::scan::stored_variants::{
    FoundVariant, encoded_names_of, encoded_variant, fields_in_row, has_object, variant_in_node,
};
#[cfg(verus_only)]
use crate::sql::value::Value;
#[cfg(verus_only)]
use crate::sql::variant::VariantValue;
use arrow_array::ArrayRef;
use dispatch::UnaryError;
use dispatch::arrays::BitmapBuilder;
use parquet_engine::{StoredColumn, TypedValue, VariantNode};
#[cfg(verus_only)]
use parquet_engine::{StoredField, StoredObject};
use planner::types::Type;
use vstd::prelude::*;
#[cfg(verus_only)]
use vstd::string::StringSliceAdditionalSpecFns;

verus! {

broadcast use group_ring_memory;

/// What is kept of the columns of a node that were read last.
pub struct KeptNode {
    encoded: KeptColumn,
    typed: KeptColumn,
    object_rows: KeptObjectRows,
}

impl KeptNode {
    pub closed spec fn is_valid(&self) -> bool {
        &&& self.encoded.is_valid()
        &&& self.typed.is_valid()
        &&& self.object_rows.is_valid()
    }

    fn create() -> (kept: Self)
        ensures
            kept.is_valid(),
    {
        KeptNode {
            encoded: KeptColumn::create(),
            typed: KeptColumn::create(),
            object_rows: KeptObjectRows::create(),
        }
    }
}

pub open spec fn are_valid_nodes(kept: Seq<KeptNode>) -> bool {
    forall|node: int| 0 <= node < kept.len() ==> (#[trigger] kept[node]).is_valid()
}

/// Whether `names` is a column with the metadata of a variant for each of `row_count` rows, or
/// NULL.
pub open spec fn has_names(names: ArrayRef, row_count: nat) -> bool {
    &&& names.column_type() is Binary
    &&& names.values().len() == row_count
    &&& forall|i: int|
        0 <= i < row_count ==> (#[trigger] names.values()[i] is Null || names.values()[i] is Binary)
}

/// Whether `value` is the variant that `node` has in the row group's row at `position`, or NULL if
/// it has none there, or if there are no `names`.
pub open spec fn is_variant_of(
    value: Value,
    node: VariantNode<'_>,
    names: Value,
    position: int,
) -> bool {
    match names {
        Value::Binary(metadata) => match variant_in_node(node, metadata, position) {
            FoundVariant::Nothing => value is Null,
            FoundVariant::Found(variant) => value == Value::Variant(variant),
            FoundVariant::Unknown => false,
        },
        _ => value is Null,
    }
}

/// Whether `variants` has what `node` has in `rows`.
pub open spec fn are_variants_of(
    variants: ArrayRef,
    node: VariantNode<'_>,
    names: ArrayRef,
    rows: RowsToRead<'_>,
) -> bool {
    &&& variants.column_type() is Variant
    &&& variants.values().len() == rows.len()
    &&& forall|i: int|
        0 <= i < rows.len() ==> is_variant_of(
            #[trigger] variants.values()[i],
            node,
            names.values()[i],
            rows.position(i),
        )
}

/// Whether `values` are the bytes that `stored` has in `rows`.
pub open spec fn are_bytes_of(
    values: Option<ArrayRef>,
    stored: Option<StoredColumn<'_>>,
    rows: RowsToRead<'_>,
) -> bool {
    match (values, stored) {
        (Some(values), Some(stored)) => {
            &&& has_stored_values(values, stored, Type::Binary, rows)
            &&& forall|i: int|
                0 <= i < rows.len() ==> (#[trigger] values.values()[i] is Null
                    || values.values()[i] is Binary)
        },
        (None, None) => true,
        _ => false,
    }
}

/// Makes a variant for each row out of the columns of `node`, whose `names` are its metadata.
///
/// `kept` has something for each node in the order that they are read in, and `place` says where
/// that of `node` is. This also returns the place of the node that is read next.
pub fn read_node(
    memory: &mut DecoderMemory,
    kept: &mut Vec<KeptNode>,
    place: usize,
    names: &ArrayRef,
    node: &VariantNode<'_>,
    rows: RowsToRead<'_>,
) -> (result: Result<(ArrayRef, usize), UnaryError>)
    requires
        are_valid_nodes(old(kept)@),
        place <= old(kept).len(),
        0 < rows.len() <= MAX_NEW_ROWS,
        rows.are_in_order(),
        has_names(*names, rows.len()),
    ensures
        result matches Ok((variants, next)) ==> {
            &&& are_valid_nodes(final(kept)@)
            &&& place < next <= final(kept).len()
            &&& are_variants_of(variants, *node, *names, rows)
        },
    decreases node, 1nat,
{
    hide(stored_at);
    if place == kept.len() {
        kept.push(KeptNode::create());
    }
    let encoded = read_bytes(memory, &mut kept[place].encoded, &node.value, rows)?;
    let variants = match &node.typed_value {
        None => {
            let values = match encoded {
                Some(encoded) => encoded,
                None => create_null_column(&mut memory.batches, &Type::Binary, rows.count()),
            };
            create_variants(names.clone(), values)
        },
        Some(TypedValue::Scalar(stored, scalar_type)) => {
            let typed = kept[place].typed.read(memory, *stored, scalar_type, rows)?;
            create_typed_variants(names.clone(), encoded, typed)?
        },
        Some(TypedValue::Object(_)) => {
            return read_object(memory, kept, place, names, encoded, node, rows);
        },
    };
    Ok((variants, place + 1))
}

/// The same for a node with fields that are stored apart. What is not among those is in `encoded`.
fn read_object(
    memory: &mut DecoderMemory,
    kept: &mut Vec<KeptNode>,
    place: usize,
    names: &ArrayRef,
    encoded: Option<ArrayRef>,
    node: &VariantNode<'_>,
    rows: RowsToRead<'_>,
) -> (result: Result<(ArrayRef, usize), UnaryError>)
    requires
        are_valid_nodes(old(kept)@),
        place < old(kept).len(),
        0 < rows.len() <= MAX_NEW_ROWS,
        rows.are_in_order(),
        has_names(*names, rows.len()),
        are_bytes_of(encoded, node.value, rows),
    ensures
        result matches Ok((variants, next)) ==> {
            &&& are_valid_nodes(final(kept)@)
            &&& place < next <= final(kept).len()
            &&& are_variants_of(variants, *node, *names, rows)
        },
    decreases node, 0nat,
{
    hide(stored_at);
    let Some(TypedValue::Object(object)) = &node.typed_value else {
        return Err(create_error("no fields are stored apart"));
    };
    let mut field_names: Vec<&str> = Vec::with_capacity(object.fields.len());
    let mut fields: Vec<ArrayRef> = Vec::with_capacity(object.fields.len());
    let mut next = place + 1;
    for i in 0..object.fields.len()
        invariant
            are_valid_nodes(kept@),
            place < next <= kept.len(),
            node.typed_value == Some(TypedValue::Object(*object)),
            0 < rows.len() <= MAX_NEW_ROWS,
            rows.are_in_order(),
            has_names(*names, rows.len()),
            field_names.len() == i,
            fields.len() == i,
            forall|k: int|
                #![trigger fields[k]]
                #![trigger object.fields[k]]
                0 <= k < i ==> {
                    &&& field_names[k] == object.fields[k].name
                    &&& are_variants_of(fields[k], object.fields[k].node, *names, rows)
                },
    {
        let field = &object.fields[i];
        proof {
            field_is_smaller(*node, *object, i as int);
        }
        let (variants, after) = read_node(memory, kept, next, names, &field.node, rows)?;
        next = after;
        field_names.push(field.name);
        fields.push(variants);
    }
    let are_objects = match &object.presence {
        Some(presence) => kept[place].object_rows.read(memory, presence, rows)?,
        None => find_rows_with_values(&mut memory.batches, &fields, rows.count()),
    };
    let ghost objects = are_objects.values();
    let ghost all_encoded = encoded;
    let ghost all_fields = fields@;
    let variants = create_object_variants(
        names.clone(),
        encoded,
        &field_names,
        &fields,
        are_objects,
    )?;
    proof {
        assert(encoded_names(field_names@) =~= encoded_names_of(object.fields@));
        assert forall|i: int| 0 <= i < rows.len() implies is_variant_of(
            #[trigger] variants.values()[i],
            *node,
            names.values()[i],
            rows.position(i),
        ) by {
            let values = values_in_row(all_fields, i);
            assert forall|k: int| 0 <= k < object.fields.len() implies is_variant_of(
                #[trigger] values[k],
                object.fields[k].node,
                names.values()[i],
                rows.position(i),
            ) by {
                assert(are_variants_of(all_fields[k], object.fields[k].node, *names, rows));
            }
            let encoded = match all_encoded {
                Some(encoded) => encoded.values()[i],
                None => Value::Null,
            };
            if object.presence is None {
                assert(objects[i] == exists|k: int|
                    0 <= k < values.len() && !(#[trigger] values[k] is Null)) by {
                    if objects[i] {
                        let k = choose|k: int|
                            0 <= k < all_fields.len() && !((#[trigger] all_fields[k]).values()[i]
                                is Null);
                        assert(!(values[k] is Null));
                    }
                    if exists|k: int| 0 <= k < values.len() && !(#[trigger] values[k] is Null) {
                        let k = choose|k: int|
                            0 <= k < values.len() && !(#[trigger] values[k] is Null);
                        assert(!(all_fields[k].values()[i] is Null));
                    }
                }
            }
            object_has_its_parts(
                *node,
                *object,
                names.values()[i],
                rows.position(i),
                encoded,
                values,
                objects[i],
            );
        }
    }
    Ok((variants, next))
}

/// Reads a column with binary data, if there is one.
pub fn read_bytes(
    memory: &mut DecoderMemory,
    kept: &mut KeptColumn,
    stored: &Option<StoredColumn<'_>>,
    rows: RowsToRead<'_>,
) -> (result: Result<Option<ArrayRef>, UnaryError>)
    requires
        0 < rows.len() <= MAX_NEW_ROWS,
        rows.are_in_order(),
        old(kept).is_valid(),
    ensures
        result matches Ok(values) ==> {
            &&& final(kept).is_valid()
            &&& are_bytes_of(values, *stored, rows)
        },
{
    let Some(stored) = stored else {
        return Ok(None);
    };
    let values = kept.read(memory, *stored, &Type::Binary, rows)?;
    // What values a column can have is known once it is open.
    let open: Column<'_, Bytes<'_>> = Column::new(&values);
    proof {
        assert forall|i: int| 0 <= i < rows.len() implies (#[trigger] values.values()[i] is Null
            || values.values()[i] is Binary) by {
            assert(values.values()[i] == value_or_null(open@[i]));
        }
    }
    Ok(Some(values))
}

/// A bit for each row, which is set if one of the columns has a value in it.
fn find_rows_with_values(
    allocator: &mut SlabAllocator,
    columns: &[ArrayRef],
    row_count: usize,
) -> (bits: BitmapBuilder)
    requires
        row_count <= MAX_NEW_ROWS,
        forall|k: int|
            0 <= k < columns.len() ==> (#[trigger] columns[k]).values().len() == row_count,
    ensures
        bits.values().len() == row_count,
        forall|row: int|
            0 <= row < row_count ==> #[trigger] bits.values()[row] == exists|k: int|
                0 <= k < columns.len() && !((#[trigger] columns[k]).values()[row] is Null),
{
    let mut null_rows: Vec<NullRows> = Vec::with_capacity(columns.len());
    for k in 0..columns.len()
        invariant
            null_rows.len() == k,
            forall|j: int|
                0 <= j < k ==> (#[trigger] null_rows[j])@ == columns[j].values().map_values(
                    |value: Value| value is Null,
                ),
    {
        null_rows.push(NullRows::new(&columns[k]));
    }
    let mut bits = BitmapBuilder::with_capacity(allocator, row_count);
    for row in 0..row_count
        invariant
            row_count <= MAX_NEW_ROWS,
            null_rows.len() == columns.len(),
            forall|k: int|
                0 <= k < columns.len() ==> (#[trigger] columns[k]).values().len() == row_count,
            forall|j: int|
                0 <= j < columns.len() ==> (#[trigger] null_rows[j])@
                    == columns[j].values().map_values(|value: Value| value is Null),
            bits.capacity() == row_count,
            bits.values().len() == row,
            forall|i: int|
                0 <= i < row ==> #[trigger] bits.values()[i] == exists|k: int|
                    0 <= k < columns.len() && !((#[trigger] columns[k]).values()[i] is Null),
    {
        let mut has_value = false;
        for k in 0..null_rows.len()
            invariant
                row < row_count <= MAX_NEW_ROWS,
                null_rows.len() == columns.len(),
                forall|k: int|
                    0 <= k < columns.len() ==> (#[trigger] columns[k]).values().len() == row_count,
                forall|j: int|
                    0 <= j < columns.len() ==> (#[trigger] null_rows[j])@
                        == columns[j].values().map_values(|value: Value| value is Null),
                has_value == exists|j: int|
                    0 <= j < k && !((#[trigger] columns[j]).values()[row as int] is Null),
        {
            let is_null = null_rows[k].contains(row as u32);
            proof {
                assert(null_rows[k as int]@[row as int] == (columns[k as int].values()[row as int]
                    is Null));
            }
            if !is_null {
                has_value = true;
            }
        }
        bits.append_run(has_value, 1);
    }
    bits
}

proof fn field_is_smaller(node: VariantNode<'_>, object: StoredObject<'_>, i: int)
    requires
        node.typed_value == Some(TypedValue::Object(object)),
        0 <= i < object.fields.len(),
    ensures
        decreases_to!(node => object.fields[i].node),
{
    broadcast use vstd::std_specs::vec::axiom_vec_decreases_to_view;
    broadcast use vstd::seq::group_seq_axioms;

    if let Some(TypedValue::Object(object)) = node.typed_value {
        assert(decreases_to!(node => object.fields));
        assert(decreases_to!(object.fields => object.fields@));
        assert(decreases_to!(object.fields@ => object.fields@[i]));
        assert(decreases_to!(object.fields@[i] => object.fields@[i].node));
    }
}

/// The variant of a row whose fields have these `values`.
proof fn object_has_its_parts(
    node: VariantNode<'_>,
    object: StoredObject<'_>,
    names: Value,
    position: int,
    encoded: Value,
    values: Seq<Value>,
    is_object: bool,
)
    requires
        node.typed_value == Some(TypedValue::Object(object)),
        names is Null || names is Binary,
        encoded is Null || encoded is Binary,
        match node.value {
            Some(value) => stored_at(value, Type::Binary, position) == Some(encoded),
            None => encoded is Null,
        },
        values.len() == object.fields.len(),
        forall|k: int|
            0 <= k < values.len() ==> is_variant_of(
                #[trigger] values[k],
                object.fields[k].node,
                names,
                position,
            ),
        match object.presence {
            Some(presence) => has_object(presence, position) == Some(is_object),
            None => is_object == exists|k: int|
                0 <= k < values.len() && !(#[trigger] values[k] is Null),
        },
    ensures
        is_variant_of(
            create_object_variant(
                names,
                encoded,
                encoded_names_of(object.fields@),
                values,
                is_object,
            ),
            node,
            names,
            position,
        ),
{
    hide(stored_at);
    hide(has_object);
    if let Value::Binary(metadata) = names {
        let field_names = encoded_names_of(object.fields@);
        fields_have_their_values(object.fields@, metadata, position, values);
        let fields = create_fields(field_names, values);
        assert(fields_in_row(object.fields@, metadata, position) == Some(fields));
        if object.presence is None {
            fields_are_values(field_names, values);
        }
        assert(encoded_variant(node.value, metadata, position) == match encoded {
            Value::Binary(value) => FoundVariant::Found(
                crate::scan::variant_encoding::variant_of(metadata, value),
            ),
            _ => FoundVariant::Nothing,
        });
    }
}

/// The fields of a row whose nodes have these `values`.
proof fn fields_have_their_values(
    fields: Seq<StoredField<'_>>,
    metadata: Seq<u8>,
    position: int,
    values: Seq<Value>,
)
    requires
        values.len() == fields.len(),
        forall|k: int|
            0 <= k < values.len() ==> is_variant_of(
                #[trigger] values[k],
                fields[k].node,
                Value::Binary(metadata),
                position,
            ),
    ensures
        fields_in_row(fields, metadata, position) == Some(
            create_fields(encoded_names_of(fields), values),
        ),
    decreases fields.len(),
{
    if fields.len() > 0 {
        let (earlier, earlier_values) = (fields.drop_last(), values.drop_last());
        assert forall|k: int| 0 <= k < earlier_values.len() implies is_variant_of(
            #[trigger] earlier_values[k],
            earlier[k].node,
            Value::Binary(metadata),
            position,
        ) by {
            assert(earlier_values[k] == values[k]);
        }
        fields_have_their_values(earlier, metadata, position, earlier_values);
        assert(encoded_names_of(fields).drop_last() =~= encoded_names_of(earlier));
        assert(is_variant_of(
            values[values.len() - 1],
            fields[fields.len() - 1].node,
            Value::Binary(metadata),
            position,
        ));
    }
}

/// There is a field for each value that is not NULL.
proof fn fields_are_values(names: Seq<Seq<u8>>, values: Seq<Value>)
    requires
        names.len() == values.len(),
        forall|k: int|
            0 <= k < values.len() ==> (#[trigger] values[k] is Null || values[k] is Variant),
    ensures
        (exists|name: Seq<u8>| create_fields(names, values).dom().contains(name)) == exists|k: int|
            0 <= k < values.len() && !(#[trigger] values[k] is Null),
    decreases names.len(),
{
    if names.len() > 0 {
        let (earlier_names, earlier) = (names.drop_last(), values.drop_last());
        assert forall|k: int| 0 <= k < earlier.len() implies (#[trigger] earlier[k] is Null
            || earlier[k] is Variant) by {
            assert(earlier[k] == values[k]);
        }
        fields_are_values(earlier_names, earlier);
        let fields = create_fields(names, values);
        let last = values.len() - 1;
        if !(values[last] is Null) {
            assert(fields.dom().contains(names.last()));
        } else {
            assert(fields == create_fields(earlier_names, earlier));
            if exists|k: int| 0 <= k < values.len() && !(#[trigger] values[k] is Null) {
                let k = choose|k: int| 0 <= k < values.len() && !(#[trigger] values[k] is Null);
                assert(!(earlier[k] is Null));
            }
            if exists|k: int| 0 <= k < earlier.len() && !(#[trigger] earlier[k] is Null) {
                let k = choose|k: int| 0 <= k < earlier.len() && !(#[trigger] earlier[k] is Null);
                assert(!(values[k] is Null));
            }
        }
    } else {
        assert(!create_fields(names, values).dom().contains(Seq::empty()));
    }
}

} // verus!
