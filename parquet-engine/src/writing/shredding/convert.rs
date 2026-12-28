//! Change a variant's typed paths without rebuilding the whole document.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, StructArray, cast::AsArray};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, Fields};
use dispatch::memory::SlabAllocator;
use indexmap::IndexMap;

use super::{
    shred::{empty_fallback, fallback},
    shred_column, unshred_column,
};
use crate::writing::error::{WriteError, WriteResult};

/// The layout describes the chosen logical types. The output schema also
/// includes the binary fallback beside each typed field.
pub(in crate::writing) fn convert_layout(
    input: &ArrayRef,
    output_type: &DataType,
    layout: Option<&DataType>,
    allocator: &mut SlabAllocator,
) -> WriteResult<ArrayRef> {
    let document = input.as_struct();
    let Some(layout) = layout else {
        if let Some(object) = typed_object(document)
            && fallback::supports(object)
        {
            let value = fallback::plain_object(document, document, object, allocator)?;
            return Ok(Arc::new(StructArray::try_new(
                fields(output_type)?.clone(),
                vec![document["metadata"].clone(), value],
                document.nulls().cloned(),
            )?));
        }
        return unshred_column(input, allocator);
    };
    let Some(object) = typed_object(document) else {
        // A plain document or a scalar typed by another writer has no
        // object fields that we can carry over as columns.
        let plain = unshred_column(input, allocator)?;
        return shred_column(&plain, layout, allocator);
    };
    convert_object(document, document, object, output_type, layout, allocator)
}

fn typed_object(pair: &StructArray) -> Option<&StructArray> {
    pair.column_by_name("typed_value")?.as_struct_opt()
}

fn fields(data_type: &DataType) -> WriteResult<&Fields> {
    match data_type {
        DataType::Struct(fields) => Ok(fields),
        _ => Err(WriteError::UnsupportedType(data_type.clone())),
    }
}

/// For {host, region, service} becoming {host, region, environment}, keep
/// host and region intact. Only service and the old fallback go into the
/// temporary object from which we extract environment.
fn convert_object(
    document: &StructArray,
    input: &StructArray,
    object: &StructArray,
    output_type: &DataType,
    layout: &DataType,
    allocator: &mut SlabAllocator,
) -> WriteResult<ArrayRef> {
    let output = fields(output_type)?;
    let (_, typed) = output
        .find("typed_value")
        .ok_or_else(|| WriteError::Schema("shredded object has no typed_value field".into()))?;
    let typed_fields = fields(typed.data_type())?;
    let mut remaining: IndexMap<_, _> = object
        .fields()
        .iter()
        .zip(object.columns())
        .map(|(field, column)| (field.name(), (field, column)))
        .collect();
    let mut columns = Vec::with_capacity(typed_fields.len());
    let mut added = Vec::new();

    // Reuse matching subtrees as a unit. Descend only where two object
    // layouts disagree, so changing user.id leaves user.name untouched.
    for (target, logical) in typed_fields.iter().zip(fields(layout)?) {
        let name = target.name();
        if let Some(&(_, source)) = remaining.get(name) {
            if source.data_type() == target.data_type() {
                columns.push(Some(source.clone()));
                remaining.swap_remove(name);
                continue;
            }
            if let DataType::Struct(_) = logical.data_type()
                && let Some(pair) = source.as_struct_opt()
                && let Some(nested) = typed_object(pair)
            {
                columns.push(Some(convert_object(
                    document,
                    pair,
                    nested,
                    target.data_type(),
                    logical.data_type(),
                    allocator,
                )?));
                remaining.swap_remove(name);
                continue;
            }
        }

        // Leave a slot in output order. A type change counts as both a
        // removal and an addition, so outliers keep their original value.
        added.push(logical.clone());
        columns.push(None);
    }

    let mut fallback = input
        .column_by_name("value")
        .cloned()
        .unwrap_or_else(|| empty_fallback(object.len(), allocator));
    if !remaining.is_empty() {
        let (removed_fields, removed_columns): (Vec<_>, Vec<_>) = remaining
            .into_values()
            .map(|(field, column)| (field.clone(), column.clone()))
            .unzip();
        let removed = StructArray::try_new(
            removed_fields.into(),
            removed_columns,
            object.nulls().cloned(),
        )?;
        fallback = if fallback::supports(&removed) {
            fallback::merge(document, fallback, &removed, allocator)?
        } else {
            // Other writers can use types outside our shredder's repertoire.
            let partial = partial_document(document, fallback, Some(removed))?;
            unshred_column(&partial, allocator)?.as_struct()["value"].clone()
        };
    }

    if !added.is_empty() {
        let partial = partial_document(document, fallback, None)?;
        let extracted = shred_column(&partial, &DataType::Struct(added.into()), allocator)?;
        let extracted = extracted.as_struct();
        fallback = extracted["value"].clone();
        let promoted = extracted["typed_value"].as_struct();
        for (slot, column) in columns
            .iter_mut()
            .filter(|slot| slot.is_none())
            .zip(promoted.columns())
        {
            *slot = Some(column.clone());
        }
    }

    // An object can be present even when its entire fallback is null.
    // Preserve the input validity at both the object and document levels.
    let typed = StructArray::try_new(
        typed_fields.clone(),
        columns.into_iter().flatten().collect(),
        object.nulls().cloned(),
    )?;
    let mut result = Vec::with_capacity(output.len());
    if let Some(metadata) = input.column_by_name("metadata") {
        result.push(metadata.clone());
    }
    result.push(fallback);
    result.push(Arc::new(typed));
    Ok(Arc::new(StructArray::try_new(
        output.clone(),
        result,
        input.nulls().cloned(),
    )?))
}

/// Nested objects share their document's dictionary. Attach it temporarily
/// so the ordinary variant kernels can process just the fields that moved.
fn partial_document(
    document: &StructArray,
    fallback: ArrayRef,
    removed: Option<StructArray>,
) -> WriteResult<ArrayRef> {
    let metadata = &document["metadata"];
    let mut fields = vec![
        Field::new("metadata", metadata.data_type().clone(), false),
        Field::new("value", fallback.data_type().clone(), true),
    ];
    let mut columns = vec![metadata.clone(), fallback.clone()];
    let nulls = if let Some(object) = removed {
        fields.push(Field::new("typed_value", object.data_type().clone(), true));
        // A nested field is missing only when both representations are absent.
        // An empty object has a valid typed struct, and explicit null has bytes.
        let present = object
            .nulls()
            .zip(fallback.nulls())
            .map(|(typed, binary)| NullBuffer::new(typed.inner() | binary.inner()));
        columns.push(Arc::new(object));
        NullBuffer::union(document.nulls(), present.as_ref())
    } else {
        // A missing fallback has no fields to promote. Do not turn it
        // into an explicit variant null.
        NullBuffer::union(document.nulls(), fallback.nulls())
    };
    Ok(Arc::new(StructArray::try_new(
        fields.into(),
        columns,
        nulls,
    )?))
}
