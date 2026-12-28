//! Tables with a column of documents, and projections that read paths of them.

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Fields, Schema};
use dispatch::{Projection, VariantExtract};
use parquet_variant_compute::{json_to_variant, shred_variant};
use planner::types::{Type, physical_arrow_type};
use std::sync::Arc;

/// A column that numbers the rows, and one with the documents. Those have columns of their own for
/// the fields in `layout`.
pub fn create_documents(
    documents: impl Iterator<Item = Option<String>>,
    layout: Option<DataType>,
) -> RecordBatch {
    let text: ArrayRef = Arc::new(StringArray::from_iter(documents));
    let mut variants = json_to_variant(&text).unwrap();
    if let Some(layout) = layout {
        variants = shred_variant(&variants, &layout).unwrap();
    }
    let numbers = Int64Array::from_iter_values(0..text.len() as i64);
    let fields = vec![
        Field::new("number", DataType::Int64, false),
        variants.field("document"),
    ];
    let columns: Vec<ArrayRef> = vec![Arc::new(numbers), Arc::new(variants.into_inner())];
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

pub fn create_layout(fields: Vec<(&str, DataType)>) -> DataType {
    let fields = fields.into_iter();
    let fields = fields.map(|(name, data_type)| Field::new(name, data_type, true));
    DataType::Struct(Fields::from_iter(fields))
}

/// The number of a row, and then what each of `paths` leads to in its document.
pub fn create_projection(paths: &[(&[&str], Option<Type>)]) -> (Projection, Vec<Type>) {
    let mut projection = Projection::columns([0]);
    projection.extracts = vec![None];
    let mut types = vec![Type::Int64];
    for (path, as_type) in paths {
        projection.column_indices.push(1);
        projection.extracts.push(Some(VariantExtract {
            path: path.iter().map(|name| name.to_string()).collect(),
            as_type: as_type.as_ref().map(physical_arrow_type),
        }));
        types.push(as_type.clone().unwrap_or(Type::Variant));
    }
    (projection, types)
}
