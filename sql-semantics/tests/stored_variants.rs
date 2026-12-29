//! Puts documents together whose fields are stored apart, the way that `stored_variants` says, and
//! compares them with what pivot's scan returns.

mod common;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, ArrayRef, RecordBatch, StructArray};
use arrow_schema::DataType;
use common::decoded_tables::{cut_ranges, scan_table};
use common::documents::{create_documents, create_layout, create_projection};
use common::write_table_with;
use dispatch::Dispatch;
use dispatch::arrays::variant::unshred_batch_variants;
use parquet_engine::{
    DecodeRange, ObjectPresence, PageBytes, RowSelection, StoredColumn, TypedValue, VariantNode,
};
use parquet_variant::Variant;
use parquet_variant_compute::{VariantArray, cast_to_variant};
use parquet_variant_json::VariantToJson;
use planner::types::Type;
use serde_json::{Map, Value as Json};
use sql_semantics::examples::read_pages::column_readers::KeptColumn;
use sql_semantics::examples::read_pages::columns::RowsToRead;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::scan::decoding::page_parts::{count_bits, find_page_parts};
use sql_semantics::scan::decoding::runs::RunReader;
use std::collections::BTreeMap;

/// What the columns of a node have in the rows of a range.
struct NodeValues {
    encoded: Option<ArrayRef>,
    typed: Option<TypedValues>,
}

enum TypedValues {
    Scalar(VariantArray),
    /// Which rows have the object, if the file says so, and its fields.
    Object(Option<Vec<bool>>, Vec<(String, NodeValues)>),
}

struct RangeReader {
    allocator: SlabAllocator,
    first_row: u32,
    row_count: usize,
}

impl RangeReader {
    fn read_column(&mut self, stored: StoredColumn<'_>, column_type: &Type) -> ArrayRef {
        let rows = RowsToRead::From {
            first_row: self.first_row,
            count: self.row_count,
        };
        let mut column = KeptColumn::create();
        column
            .read(&mut self.allocator, stored, column_type, rows)
            .unwrap()
    }

    fn read_node(&mut self, node: &VariantNode<'_>) -> NodeValues {
        let encoded = node.value.as_ref();
        let encoded = encoded.map(|value| self.read_column(*value, &Type::Binary));
        let typed = node.typed_value.as_ref().map(|typed| match typed {
            TypedValue::Scalar(stored, scalar_type) => {
                let values = self.read_column(*stored, scalar_type);
                TypedValues::Scalar(cast_to_variant(&values).unwrap())
            }
            TypedValue::Object(object) => {
                let presence = object.presence.as_ref();
                let presence = presence.map(|presence| self.read_presence(presence));
                let fields = object.fields.iter();
                let fields =
                    fields.map(|field| (field.name.to_string(), self.read_node(&field.node)));
                TypedValues::Object(presence, fields.collect())
            }
        });
        NodeValues { encoded, typed }
    }

    /// Reads which rows have an object from the definition levels.
    fn read_presence(&self, presence: &ObjectPresence<'_>) -> Vec<bool> {
        let mut has_object = BTreeMap::new();
        for page in presence.column.pages() {
            let (PageBytes::Plain(buffers) | PageBytes::Dictionary(buffers)) = page.bytes() else {
                panic!("the tables of these tests have no other pages");
            };
            let bytes = buffers.concat();
            let max_level = presence.column.max_definition_level();
            let parts = find_page_parts(&bytes, max_level).unwrap();
            let mut levels = vec![0; page.row_count() as usize];
            RunReader::new(parts.levels, count_bits(max_level))
                .read_numbers(parts.levels, &mut levels)
                .unwrap();
            for (row, level) in (page.first_row()..).zip(levels) {
                has_object.insert(row, level >= presence.level as u32);
            }
        }
        let rows = self.first_row..self.first_row + self.row_count as u32;
        rows.map(|row| has_object[&row]).collect()
    }
}

impl NodeValues {
    fn read_encoded(&self, names: &[u8], row: usize) -> Option<Json> {
        let values = self.encoded.as_ref()?.as_binary_view();
        let is_value = values.is_valid(row);
        is_value.then(|| {
            Variant::new(names, values.value(row))
                .to_json_value()
                .unwrap()
        })
    }

    fn join(&self, names: &[u8], row: usize) -> Option<Json> {
        let encoded = self.read_encoded(names, row);
        match &self.typed {
            None => encoded,
            Some(TypedValues::Scalar(values)) => match values.is_valid(row) {
                true => Some(values.value(row).to_json_value().unwrap()),
                false => encoded,
            },
            Some(TypedValues::Object(presence, fields)) => {
                let values = fields
                    .iter()
                    .filter_map(|(name, values)| Some((name.clone(), values.join(names, row)?)));
                let values: Map<String, Json> = values.collect();
                let has_object = match presence {
                    Some(presence) => presence[row],
                    None => !values.is_empty(),
                };
                match encoded {
                    Some(Json::Object(mut others)) => {
                        others.retain(|name, _| fields.iter().all(|(field, _)| field != name));
                        others.extend(values);
                        Some(Json::Object(others))
                    }
                    _ if has_object => Some(Json::Object(values)),
                    encoded => encoded,
                }
            }
        }
    }

    fn find(&self, names: &[u8], row: usize, path: &[String]) -> Option<Json> {
        let Some((name, rest)) = path.split_first() else {
            return self.join(names, row);
        };
        if let Some(TypedValues::Object(_, fields)) = &self.typed
            && let Some((_, field)) = fields.iter().find(|(field, _)| field == name)
        {
            return field.find(names, row, rest);
        }
        let mut part = self.read_encoded(names, row)?;
        for name in path {
            part = part.as_object_mut()?.remove(name)?;
        }
        Some(part)
    }
}

/// The value of output column `column` in each row of a range, after the number of the row.
fn join_variants(range: &DecodeRange, column: usize) -> Vec<(i64, Option<Json>)> {
    let rows = range.rows_of_request();
    let mut reader = RangeReader {
        allocator: SlabAllocator::new(false),
        first_row: rows.start,
        row_count: rows.len(),
    };
    let numbers = reader.read_column(range.stored_column(0).unwrap(), &Type::Int64);
    let numbers = numbers.as_primitive::<Int64Type>();
    let stored = range.stored_variant(column).unwrap();
    let node = reader.read_node(&stored.node);
    let metadata = stored.metadata;
    let metadata = metadata.map(|metadata| reader.read_column(metadata, &Type::Binary));
    let values = (0..reader.row_count).map(|row| {
        let names = match &metadata {
            Some(names) if names.is_null(row) => return None,
            Some(names) => names.as_binary_view().value(row),
            None => &[],
        };
        let missing = (metadata.is_some() && stored.path.is_empty()).then_some(Json::Null);
        node.find(names, row, stored.path).or(missing)
    });
    numbers.values().iter().copied().zip(values).collect()
}

/// The same out of a batch that pivot's scan returns.
fn read_variants(batch: &RecordBatch, column: usize) -> Vec<(i64, Option<Json>)> {
    let batch = unshred_batch_variants(batch.clone()).unwrap();
    let numbers = batch.column(0).as_primitive::<Int64Type>().values().iter();
    let variants: &StructArray = batch.column(column).as_struct();
    let variants = VariantArray::try_new(variants).unwrap();
    let values = (0..variants.len()).map(|row| {
        let is_value = variants.is_valid(row);
        is_value.then(|| variants.value(row).to_json_value().unwrap())
    });
    numbers.copied().zip(values).collect()
}

const DOCUMENTS: [Option<&str>; 14] = [
    None,
    Some("null"),
    Some("{}"),
    Some("7"),
    Some(r#"{"other": 1}"#),
    Some(r#"{"id": 7, "user": {"name": "a name", "zip": 12, "other": [1]}}"#),
    Some(r#"{"id": "text", "user": {"name": 7}}"#),
    Some(r#"{"id": null, "user": {"name": null}}"#),
    Some(r#"{"id": 8, "user": {}}"#),
    Some(r#"{"user": {}}"#),
    Some(r#"{"id": 9, "user": null}"#),
    Some(r#"{"id": 9, "user": "text"}"#),
    Some(r#"{"user": {"other": {}}}"#),
    Some(r#"{"id": {}, "user": {"zip": 7}, "other": {"id": 1}}"#),
];

/// Each row group has documents of its own, so that some have no value in a column at all.
#[test]
fn documents_are_joined_like_pivot_does() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let user = create_layout(vec![("name", DataType::Utf8View), ("zip", DataType::Int64)]);
    let layouts = [
        None,
        Some(create_layout(vec![("id", DataType::Int64)])),
        Some(create_layout(vec![("user", user.clone())])),
        Some(create_layout(vec![("id", DataType::Int64), ("user", user)])),
    ];
    let paths: [(&[&str], Option<Type>); 4] = [
        (&[], None),
        (&["user"], None),
        (&["id"], None),
        (&["user", "name"], None),
    ];
    let (mut columns, _) = create_projection(&paths);
    // Then the column itself, which is not the same as an empty path of it.
    columns.column_indices.push(1);
    columns.extracts.push(None);

    let mut different = Vec::new();
    for layout in layouts {
        let documents = (0..400).map(|row| {
            let document = match row / 100 {
                0 => DOCUMENTS[row % DOCUMENTS.len()],
                1 => DOCUMENTS[8],
                2 => DOCUMENTS[2 + row % 2 * 7],
                _ => DOCUMENTS[7],
            };
            document.map(str::to_string)
        });
        let rows = create_documents(documents, layout.clone());
        let (_directory, table) = write_table_with(&dispatch, &rows, |properties| {
            properties.set_max_row_group_row_count(Some(100))
        });
        for column in 1..columns.column_indices.len() {
            let ranges = cut_ranges(&dispatch, &table, &columns, &RowSelection::All);
            let joined = ranges.map_each(move |range| Ok(join_variants(&range, column)));
            let joined = BTreeMap::from_iter(joined.collect().unwrap().into_iter().flatten());
            let scanned = scan_table(&dispatch, &table, &columns).unwrap();
            let scanned = scanned
                .iter()
                .flat_map(|batch| read_variants(batch, column));
            for (row, expected) in scanned {
                if joined[&row] != expected {
                    different.push(format!(
                        "{:?} of row {row} is {:?} and not {expected:?}",
                        paths[column - 1].0,
                        joined[&row]
                    ));
                }
            }
        }
    }
    dispatch.exit();

    assert!(different.is_empty(), "{different:#?}");
}
