//! A managed table's declared shape as Iceberg metadata, and back: its columns
//! as an Iceberg schema, its partition terms and sort columns as a spec and a
//! sort order, and the Pivot types Iceberg has no spelling for as a table
//! property.

use std::collections::BTreeMap;
use std::sync::Arc;

use iceberg::spec::{
    ListType, NestedField, NullOrder, PrimitiveType, Schema, SortDirection, SortField, SortOrder,
    TableMetadata, Transform, Type as IcebergType, UnboundPartitionSpec, VariantType,
};
use planner::catalog::Column;
use planner::types::Type;

use crate::types::partitioning::PartitionTerm;
use crate::{Error, Result};

pub use crate::types::columns::LOGICAL_TYPES_PROPERTY;

/// Whether `schema` has the field `field_id` as a primitive, so a manifest
/// written under it records bounds for the field.
pub(crate) fn holds_primitive_field(schema: &Schema, field_id: i32) -> bool {
    schema
        .field_by_id(field_id)
        .is_some_and(|field| field.field_type.as_primitive_type().is_some())
}

/// The Iceberg name-mapping property, written when a table adopts Parquet
/// files that carry no field ids so readers resolve their columns by name.
pub const NAME_MAPPING_PROPERTY: &str = "schema.name-mapping.default";

/// `columns` as an Iceberg schema: every field optional (the catalog carries
/// no NOT NULL). Number all top-level fields first, then assign distinct
/// ids to list elements in depth-first order.
pub fn build_schema(columns: &[Column]) -> Result<Schema> {
    let mut fields = Vec::with_capacity(columns.len());
    let mut next_element_id = i32::try_from(columns.len() + 1).expect("a table has few columns");
    for (position, column) in columns.iter().enumerate() {
        let id = i32::try_from(position + 1).expect("a table has few columns");
        let field_type =
            iceberg_type_with_ids(&column.col_type, &mut next_element_id).ok_or_else(|| {
                Error::UnsupportedPivotType {
                    column: column.name.clone(),
                    pivot_type: column.col_type.to_string(),
                }
            })?;
        fields.push(Arc::new(NestedField::optional(
            id,
            &column.name,
            field_type,
        )));
    }
    Schema::builder()
        .with_schema_id(0)
        .with_fields(fields)
        .build()
        .map_err(Error::spec)
}

/// The Iceberg type a Pivot column type is declared as, or `None` for a type
/// with no Iceberg form (`Int128`, `Interval`) and for a struct, list or map,
/// whose nested fields would each need an Iceberg field id. A `Variant` is
/// Iceberg's own `variant`: one field with one id, whose Parquet group of
/// `metadata`, `value` and shredded `typed_value` the format defines.
pub fn to_iceberg_type(pivot_type: &Type) -> Option<IcebergType> {
    iceberg_type_with_ids(pivot_type, &mut 1)
}

fn iceberg_type_with_ids(pivot_type: &Type, next_id: &mut i32) -> Option<IcebergType> {
    let primitive = match pivot_type {
        Type::List(element) => {
            if **element == Type::Variant {
                return None;
            }
            let id = *next_id;
            *next_id = id.checked_add(1)?;
            let element_type = iceberg_type_with_ids(element, next_id)?;
            return Some(IcebergType::List(ListType::new(Arc::new(
                NestedField::list_element(id, element_type, false),
            ))));
        }
        Type::Boolean => PrimitiveType::Boolean,
        Type::Int8 | Type::Int16 | Type::Int32 | Type::UInt8 | Type::UInt16 => PrimitiveType::Int,
        Type::Int64 | Type::UInt32 | Type::UInt64 => PrimitiveType::Long,
        Type::Float32 => PrimitiveType::Float,
        Type::Float64 => PrimitiveType::Double,
        Type::Decimal { precision, scale } => PrimitiveType::Decimal {
            precision: u32::from(*precision),
            scale: u32::try_from(*scale).ok()?,
        },
        Type::Utf8 => PrimitiveType::String,
        Type::Date => PrimitiveType::Date,
        Type::Timestamp => PrimitiveType::Timestamp,
        Type::TimestampTz => PrimitiveType::Timestamptz,
        Type::Variant => return Some(IcebergType::Variant(VariantType)),
        Type::Binary => PrimitiveType::Binary,
        Type::Time => PrimitiveType::Time,
        Type::TimestampNs => PrimitiveType::TimestampNs,
        Type::TimestampTzNs => PrimitiveType::TimestamptzNs,
        Type::Uuid => PrimitiveType::Uuid,
        Type::Int128 | Type::Interval | Type::Struct(_) | Type::Map { .. } => {
            return None;
        }
    };
    Some(IcebergType::Primitive(primitive))
}

/// Whether `pivot_type` is stored under a different Iceberg type and so must
/// be recorded in [`LOGICAL_TYPES_PROPERTY`] to be read back as itself.
fn needs_logical_type_record(pivot_type: &Type) -> bool {
    matches!(
        pivot_type,
        Type::Int8 | Type::Int16 | Type::UInt8 | Type::UInt16 | Type::UInt32 | Type::UInt64
    )
}

/// The [`LOGICAL_TYPES_PROPERTY`] value for `columns` under `schema`: a JSON
/// object from field id to Pivot type name, or `None` when every column's
/// Iceberg type reads back as itself. Keyed by the ids the built schema
/// carries, so it survives any reassignment the metadata builder applies.
pub fn logical_types_property(schema: &Schema, columns: &[Column]) -> Option<String> {
    let recorded: BTreeMap<String, String> = columns
        .iter()
        .filter_map(|column| {
            let mut field = schema.as_struct().field_by_name(&column.name)?.as_ref();
            let mut data_type = &column.col_type;
            while let (IcebergType::List(list), Type::List(child)) =
                (field.field_type.as_ref(), data_type)
            {
                field = &list.element_field;
                data_type = child;
            }
            needs_logical_type_record(data_type)
                .then(|| (field.id.to_string(), data_type.to_string()))
        })
        .collect();
    (!recorded.is_empty())
        .then(|| serde_json::to_string(&recorded).expect("a string map serializes"))
}

/// The partition spec of the terms `partition_by`, in order: one field per
/// term, a column's by identity and named after it, a transform's named by
/// the convention Iceberg's writers share ([`PartitionTerm::field_name`]).
/// Partition field ids start at 1000, the Iceberg convention. A term is
/// refused, by name, when it does not parse, names no column of `schema`,
/// applies a transform Iceberg does not take over its column's type, or
/// cannot stand beside the other fields and the columns.
pub fn build_partition_spec(
    schema: &Schema,
    partition_by: &[String],
) -> Result<UnboundPartitionSpec> {
    let mut builder = UnboundPartitionSpec::builder().with_spec_id(0);
    for term in partition_by {
        let refuse = |message: String| Error::InvalidPartitionTerm {
            term: term.clone(),
            message,
        };
        let PartitionTerm {
            transform,
            column,
            field_name,
        } = PartitionTerm::parse(term)?;
        let source = schema
            .as_struct()
            .field_by_name(&column)
            .ok_or_else(|| refuse(format!("`{column}` is not a declared column of the table")))?;
        if matches!(source.field_type.as_ref(), IcebergType::List(_)) {
            return Err(refuse(format!(
                "LIST column `{column}` cannot be a partition key"
            )));
        }
        transform
            .result_type(&source.field_type)
            .map_err(|error| refuse(error.message().to_string()))?;
        // A field named like a column could not be told from it: Iceberg
        // lets only a column's own identity field share its name.
        if transform != Transform::Identity
            && schema.as_struct().field_by_name(&field_name).is_some()
        {
            return Err(refuse(format!(
                "its partition field would be named `{field_name}`, as a column of the table is"
            )));
        }
        builder = builder
            .add_partition_field(source.id, field_name, transform)
            .map_err(|error| refuse(error.message().to_string()))?;
    }
    Ok(builder.build())
}

/// An ascending, nulls-first identity sort order over `sort_by`, in order;
/// the unsorted order when there are no sort columns.
pub fn build_sort_order(schema: &Schema, sort_by: &[String]) -> Result<SortOrder> {
    if sort_by.is_empty() {
        return Ok(SortOrder::unsorted_order());
    }
    let mut builder = SortOrder::builder();
    builder.with_order_id(1);
    for column in sort_by {
        let source =
            schema
                .as_struct()
                .field_by_name(column)
                .ok_or_else(|| Error::UnknownSortColumn {
                    column: column.clone(),
                })?;
        if matches!(source.field_type.as_ref(), IcebergType::List(_)) {
            return Err(Error::ListSortColumn {
                column: column.clone(),
            });
        }
        builder.with_sort_field(SortField {
            source_id: source.id,
            transform: Transform::Identity,
            direction: SortDirection::Ascending,
            null_order: NullOrder::First,
        });
    }
    builder.build_unbound().map_err(Error::spec)
}

/// The id Iceberg reserves for the unsorted order. A manifest entry carries
/// it for a data file whose rows are in no table order, which is what
/// Iceberg's Java writers record for such a file.
pub const UNSORTED_ORDER_ID: i32 = 0;

/// The id of `metadata`'s default sort order when a file whose rows are
/// ordered by the order's columns, each ascending with NULLs first, is in
/// that order: the order [`build_sort_order`] declares, which is the only one
/// Pivot's writer produces. `None` for the unsorted order, for an order with
/// a transformed, descending or nulls-last field, and for one over a column
/// that is not among `columns` or whose values Pivot orders differently from
/// Iceberg: a `UInt64` is stored as a signed `long`, so its upper half sorts
/// last in Pivot and first in Iceberg.
pub fn find_writer_sort_order_id(metadata: &TableMetadata, columns: &[Column]) -> Option<i32> {
    let order = metadata.default_sort_order();
    if order.is_unsorted() {
        return None;
    }
    let schema = metadata.current_schema();
    let is_written_in_order = |field: &SortField| {
        field.transform == Transform::Identity
            && field.direction == SortDirection::Ascending
            && field.null_order == NullOrder::First
            && schema
                .name_by_field_id(field.source_id)
                .and_then(|name| columns.iter().find(|column| column.name == name))
                .is_some_and(|column| !matches!(column.col_type, Type::UInt64 | Type::List(_)))
    };
    if !order.fields.iter().all(is_written_in_order) {
        return None;
    }
    i32::try_from(order.order_id).ok()
}

/// The name mapping for files written without field ids. An element has
/// its own id and is resolved relative to its enclosing list.
pub fn name_mapping_property(schema: &Schema) -> String {
    fn mapping(field: &NestedField) -> serde_json::Value {
        let mut entry = serde_json::json!({
            "field-id": field.id,
            "names": [&field.name],
        });
        if let IcebergType::List(list) = field.field_type.as_ref() {
            entry["fields"] = serde_json::Value::Array(vec![mapping(&list.element_field)]);
        }
        entry
    }

    let fields = schema
        .as_struct()
        .fields()
        .iter()
        .map(|field| mapping(field))
        .collect();
    serde_json::Value::Array(fields).to_string()
}
