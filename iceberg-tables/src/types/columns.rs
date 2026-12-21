//! An Iceberg schema as the planner's columns.

use std::collections::{BTreeMap, HashMap};

use iceberg::spec::{
    PrimitiveType, Schema, SchemaRef, TableMetadata, Transform, Type as IcebergType,
};
use parquet_engine::TableColumns;
use planner::catalog::Column;
use planner::types::{StructField, Type};

use crate::{Error, Result};

/// The table property naming, by field id, the Pivot type of every column
/// whose Iceberg type is wider than or different from it: the narrow and
/// unsigned integers, which Iceberg stores as `int`/`long`. A reader without
/// the property sees the Iceberg types; Pivot restores its own.
pub const LOGICAL_TYPES_PROPERTY: &str = "pivot.logical-types";

/// The declared columns of the table `metadata` describes: the top-level
/// fields of its current schema, each read as the Pivot type the table's
/// [`LOGICAL_TYPES_PROPERTY`] records for it when it records one, else as
/// its Iceberg type. A property that cannot be read refuses the whole table.
pub(crate) fn read_table_columns(table: &str, metadata: &TableMetadata) -> Result<TableColumns> {
    let logical_types = read_logical_types(metadata.properties())?;
    read_schema_columns(table, metadata.current_schema(), &logical_types)
}

/// The Pivot types [`LOGICAL_TYPES_PROPERTY`] records, by field id. A
/// property that does not parse, or names a type Pivot never records, is an
/// error: the table was written by something this reader does not
/// understand, and guessing a type would read its columns wrongly.
pub(crate) fn read_logical_types(
    properties: &HashMap<String, String>,
) -> Result<HashMap<i32, Type>> {
    let Some(raw) = properties.get(LOGICAL_TYPES_PROPERTY) else {
        return Ok(HashMap::new());
    };
    let recorded: BTreeMap<String, String> =
        serde_json::from_str(raw).map_err(|source| Error::MalformedProperty {
            property: LOGICAL_TYPES_PROPERTY.to_string(),
            message: source.to_string(),
        })?;
    recorded
        .into_iter()
        .map(|(id, name)| {
            let id = id.parse::<i32>().map_err(|_| Error::MalformedProperty {
                property: LOGICAL_TYPES_PROPERTY.to_string(),
                message: format!("`{id}` is not a field id"),
            })?;
            let pivot_type =
                parse_recorded_type(&name).ok_or_else(|| Error::MalformedProperty {
                    property: LOGICAL_TYPES_PROPERTY.to_string(),
                    message: format!("`{name}` is not a recorded Pivot type"),
                })?;
            Ok((id, pivot_type))
        })
        .collect()
}

/// The Pivot type `name` spells, among those the property records.
fn parse_recorded_type(name: &str) -> Option<Type> {
    [
        Type::Int8,
        Type::Int16,
        Type::UInt8,
        Type::UInt16,
        Type::UInt32,
        Type::UInt64,
    ]
    .into_iter()
    .find(|candidate| candidate.to_string() == name)
}

/// `schema`'s top-level fields as the table's declared columns, each matched
/// to a file's columns by its Iceberg field id. A field `logical_types`
/// names (a Pivot type the table recorded as narrower than, or different
/// from, the field's Iceberg type) reads as that type. A field of a type no
/// scan reads yet is declared all the same, so the table's other columns are
/// served and a query that reads the field is refused by name. A field with
/// an initial default, which files predating it would have to read instead of
/// NULL, refuses the whole table.
fn read_schema_columns(
    table: &str,
    schema: &Schema,
    logical_types: &HashMap<i32, Type>,
) -> Result<TableColumns> {
    let mut columns = Vec::new();
    let mut field_ids = Vec::new();
    let mut list_elements = HashMap::new();
    for field in schema.as_struct().fields() {
        let mut leaf = field.as_ref();
        let mut depth = 0;
        loop {
            if let Some(default) = &leaf.initial_default {
                return Err(Error::UnsupportedColumnDefault {
                    table: table.to_string(),
                    column: field.name.clone(),
                    default: format!("{default:?}"),
                });
            }
            let IcebergType::List(list) = leaf.field_type.as_ref() else {
                break;
            };
            list_elements.insert(leaf.id, list.element_field.id);
            leaf = &list.element_field;
            depth += 1;
        }
        let mut col_type = logical_types
            .get(&leaf.id)
            .cloned()
            .or_else(|| to_pivot_type(&leaf.field_type))
            .ok_or_else(|| Error::UnsupportedColumnType {
                table: table.to_string(),
                column: field.name.clone(),
                iceberg_type: field.field_type.to_string(),
            })?;
        for _ in 0..depth {
            col_type = Type::List(Box::new(col_type));
        }
        columns.push(Column {
            name: field.name.clone(),
            col_type,
        });
        field_ids.push(field.id);
    }
    Ok(TableColumns::by_field_id(columns, field_ids).with_list_elements(list_elements))
}

/// The Pivot type an Iceberg type reads as. Every Iceberg type has one, so a
/// table is served whatever its columns hold; a type no scan reads yet (see
/// [`Type::is_scannable`]) refuses only the queries that read such a column.
/// `fixed` reads as `Binary`. `None` is a decimal whose precision or scale is
/// outside what the Iceberg spec allows.
pub fn to_pivot_type(iceberg_type: &IcebergType) -> Option<Type> {
    let primitive = match iceberg_type {
        IcebergType::Primitive(primitive) => primitive,
        IcebergType::Variant(_) => return Some(Type::Variant),
        IcebergType::Struct(struct_type) => {
            let fields = struct_type
                .fields()
                .iter()
                .map(|field| {
                    Some(StructField {
                        name: field.name.clone(),
                        field_type: to_pivot_type(&field.field_type)?,
                    })
                })
                .collect::<Option<Vec<_>>>()?;
            return Some(Type::Struct(fields));
        }
        IcebergType::List(list_type) => {
            let element = to_pivot_type(&list_type.element_field.field_type)?;
            return Some(Type::List(Box::new(element)));
        }
        IcebergType::Map(map_type) => {
            return Some(Type::Map {
                key: Box::new(to_pivot_type(&map_type.key_field.field_type)?),
                value: Box::new(to_pivot_type(&map_type.value_field.field_type)?),
            });
        }
    };
    Some(match primitive {
        PrimitiveType::Boolean => Type::Boolean,
        PrimitiveType::Int => Type::Int32,
        PrimitiveType::Long => Type::Int64,
        PrimitiveType::Float => Type::Float32,
        PrimitiveType::Double => Type::Float64,
        PrimitiveType::Decimal { precision, scale } => Type::Decimal {
            precision: u8::try_from(*precision).ok()?,
            scale: i8::try_from(*scale).ok()?,
        },
        PrimitiveType::Date => Type::Date,
        PrimitiveType::Timestamp => Type::Timestamp,
        PrimitiveType::Timestamptz => Type::TimestampTz,
        PrimitiveType::String => Type::Utf8,
        PrimitiveType::Time => Type::Time,
        PrimitiveType::TimestampNs => Type::TimestampNs,
        PrimitiveType::TimestamptzNs => Type::TimestampTzNs,
        PrimitiveType::Uuid => Type::Uuid,
        PrimitiveType::Fixed(_) | PrimitiveType::Binary => Type::Binary,
    })
}

/// The columns `fields` (a sort order's, each a source field id and its
/// transform) name directly, in order. A transformed field (bucket,
/// truncate, a date part) is not a column of the table.
pub(crate) fn identity_columns<'a>(
    schema: &SchemaRef,
    fields: impl Iterator<Item = (i32, &'a Transform)>,
) -> Vec<String> {
    fields
        .filter(|(_, transform)| **transform == Transform::Identity)
        .filter_map(|(source_id, _)| {
            schema
                .as_struct()
                .field_by_id(source_id)
                .filter(|field| !matches!(field.field_type.as_ref(), IcebergType::List(_)))
                .map(|field| field.name.as_str())
        })
        .map(str::to_string)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceberg::spec::{ListType, Literal, NestedField};
    use parquet_engine::ColumnResolution;
    use std::sync::Arc;

    fn schema(fields: Vec<NestedField>) -> Schema {
        Schema::builder()
            .with_fields(fields.into_iter().map(Arc::new))
            .build()
            .unwrap()
    }

    #[test]
    fn primitive_fields_become_columns_matched_by_their_ids() {
        let schema = schema(vec![
            NestedField::required(7, "id", IcebergType::Primitive(PrimitiveType::Long)),
            NestedField::optional(3, "name", IcebergType::Primitive(PrimitiveType::String)),
            NestedField::optional(
                5,
                "price",
                IcebergType::Primitive(PrimitiveType::Decimal {
                    precision: 10,
                    scale: 2,
                }),
            ),
        ]);

        let columns = read_schema_columns("t", &schema, &HashMap::new()).unwrap();

        let names: Vec<&str> = columns
            .columns()
            .iter()
            .map(|column| column.name.as_str())
            .collect();
        assert_eq!(names, ["id", "name", "price"]);
        assert!(
            matches!(columns.resolution(), ColumnResolution::ByFieldId(ids) if **ids == [7, 3, 5])
        );
        assert_eq!(
            columns.columns()[2].col_type,
            Type::Decimal {
                precision: 10,
                scale: 2
            }
        );
    }

    #[test]
    fn a_field_with_an_initial_default_refuses_the_table_naming_the_column() {
        let schema = schema(vec![
            NestedField::required(1, "id", IcebergType::Primitive(PrimitiveType::Long)),
            NestedField::optional(2, "score", IcebergType::Primitive(PrimitiveType::Long))
                .with_initial_default(Literal::long(7)),
        ]);

        let error = read_schema_columns("t", &schema, &HashMap::new()).unwrap_err();

        assert!(
            matches!(&error, Error::UnsupportedColumnDefault { column, .. } if column == "score"),
            "{error}"
        );
    }

    #[test]
    fn a_list_field_keeps_its_column_id_and_element_type() {
        let schema = schema(vec![
            NestedField::required(1, "id", IcebergType::Primitive(PrimitiveType::Long)),
            NestedField::optional(
                2,
                "tags",
                IcebergType::List(ListType::new(Arc::new(NestedField::list_element(
                    3,
                    IcebergType::Primitive(PrimitiveType::String),
                    true,
                )))),
            ),
        ]);

        let columns = read_schema_columns("t", &schema, &HashMap::new()).unwrap();

        assert_eq!(
            columns.columns()[1].col_type,
            Type::List(Box::new(Type::Utf8))
        );
        assert!(
            matches!(columns.resolution(), ColumnResolution::ByFieldId(ids) if **ids == [1, 2])
        );
    }
}
