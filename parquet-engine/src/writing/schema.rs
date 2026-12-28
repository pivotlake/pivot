use arrow_schema::{Field, Schema};
use planner::catalog::Column;
use std::collections::HashMap;
use std::sync::Arc;

/// The Arrow schema a table's files are written under: its declared columns
/// in order, each tagged the way the writer and the readers need. A column
/// `nullability` marks as not nullable is written REQUIRED, so a NULL in it
/// fails the write rather than landing in a file other readers trust. With
/// `field_ids`, each field also carries the Parquet field id (in `columns`
/// order) a format that resolves columns by id assigned it.
pub fn write_schema(
    columns: &[Column],
    nullability: &[bool],
    field_ids: Option<&[i32]>,
) -> Arc<Schema> {
    let fields = columns
        .iter()
        .enumerate()
        .map(|(position, column)| {
            let field = Field::new(
                column.name.clone(),
                planner::types::physical_arrow_type(&column.col_type),
                nullability[position],
            );
            // The Arrow extension tag lives on the field, not on the data
            // type, so a variant built from `physical_arrow_type` alone is
            // indistinguishable from any other struct. Put the tag back, or
            // the shredding stage further down this pipeline does not
            // recognize the column and writes the documents unshredded.
            let mut metadata = match column.col_type {
                planner::types::Type::Variant => crate::variant_extension_metadata(),
                _ => HashMap::new(),
            };
            if let Some(field_ids) = field_ids {
                metadata.insert(
                    crate::PARQUET_FIELD_ID_METADATA_KEY.to_string(),
                    field_ids[position].to_string(),
                );
            }
            field.with_metadata(metadata)
        })
        .collect::<Vec<_>>();
    Arc::new(Schema::new(fields))
}
