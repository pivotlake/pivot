//! Decodes variants with an operator that reads their bytes itself. The proof of it is about what
//! `stored_variants` and `variant_encoding` say that the pages mean, so these compare the rows with
//! those of pivot's scan.

mod common;

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, UInt32Array};
use arrow_cast::cast;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use arrow_select::take::take_record_batch;
use common::decoded_tables::{cut_ranges, read_selected_rows, scan_table};
use common::documents::{create_documents, create_layout, create_projection};
use common::{sort_rows, write_table_with, write_table_with_pivot};
use dispatch::arrays::variant::unshred_batch_variants;
use dispatch::{Dispatch, Projection};
use parquet::basic::Encoding;
use parquet::schema::types::ColumnPath;
use parquet_engine::{ParquetTable, RowSelection, TypedValue};
use parquet_variant_compute::{VariantArray, cast_to_variant, shred_variant};
use parquet_variant_json::VariantToJson;
use planner::types::Type;
use std::collections::BTreeSet;
use std::sync::Arc;

const ROW_COUNT: usize = 15_000;

/// Documents of many shapes, with nested objects, and with fields that are missing, null, or not
/// always of the same type. Some rows have none.
fn write_document(row: usize) -> Option<String> {
    let nested = match row % 7 {
        0 => r#"{"name": null}"#.to_string(),
        1 => r#"{"other": [1, {"name": "in a list"}]}"#.to_string(),
        2 => "null".to_string(),
        3 => format!("{row}"),
        _ => format!(r#"{{"name": "user {}", "zip": {}}}"#, row % 900, row % 50),
    };
    match row % 41 {
        0 => None,
        1 => Some("null".to_string()),
        2 => Some(r#""only a text""#.to_string()),
        3 => Some("[1, 2, 3]".to_string()),
        4 => Some(r#"{"unknown": true}"#.to_string()),
        _ => Some(format!(
            r#"{{"id": {}, "size": {}.5, "isNew": {}, "user": {nested}, "long": "{}", "é": "ü"}}"#,
            (row as i64 - 4_000) * 1_000_003,
            row % 1_000,
            row.is_multiple_of(2),
            "text ".repeat(row % 30),
        )),
    }
}

/// The values of each column as text, in the order of the rows. A variant is written as JSON.
fn write_columns(batches: &[RecordBatch]) -> Vec<Vec<Option<String>>> {
    let batches = Vec::from_iter(batches.iter().map(|batch| {
        let batch = unshred_batch_variants(batch.clone()).unwrap();
        let columns = batch.columns().iter().enumerate();
        let columns = columns.map(|(i, column)| (i.to_string(), write_column(column)));
        let numbers = ("number".to_string(), batch.column(0).clone());
        RecordBatch::try_from_iter([numbers].into_iter().chain(columns)).unwrap()
    }));
    let rows = sort_rows(&batches);
    let columns = rows.columns()[1..].iter();
    let columns = columns.map(|column| {
        let values = column.as_string::<i32>().iter();
        values.map(|value| value.map(str::to_string)).collect()
    });
    columns.collect()
}

fn write_column(column: &ArrayRef) -> ArrayRef {
    let DataType::Struct(_) = column.data_type() else {
        return cast(column, &DataType::Utf8).unwrap();
    };
    let variants = VariantArray::try_new(column).unwrap();
    let values = (0..variants.len()).map(|row| {
        let is_value = variants.is_valid(row);
        is_value.then(|| variants.value(row).to_json_string().unwrap())
    });
    Arc::new(StringArray::from_iter(values))
}

/// Asserts that the operator reads the same at `paths` as pivot's scan, and that there are values
/// at all of them.
fn assert_reads_paths(
    dispatch: &Dispatch,
    table: &Arc<ParquetTable>,
    paths: &[(&[&str], Option<Type>)],
) {
    let (columns, types) = create_projection(paths);

    let read = read_selected_rows(dispatch, table, &columns, &types, &RowSelection::All);
    let scanned = scan_table(dispatch, table, &columns);

    let (read, scanned) = (
        write_columns(&read.unwrap()),
        write_columns(&scanned.unwrap()),
    );
    for (i, (read, scanned)) in read.iter().zip(&scanned).enumerate().skip(1) {
        let path = &paths[i - 1];
        let different = (0..scanned.len()).find(|&row| read[row] != scanned[row]);
        if let Some(row) = different {
            panic!(
                "{path:?} of row {row} is {:?} and not {:?}",
                read[row], scanned[row]
            );
        }
        assert!(scanned.iter().any(Option::is_some), "{path:?} has no value");
    }
}

/// Paths whose values can be read in all documents.
const PATHS: &[(&[&str], Option<Type>)] = &[
    (&["id"], Some(Type::Int64)),
    (&["id"], Some(Type::Float64)),
    (&["id"], Some(Type::Utf8)),
    (&["id"], None),
    (&["size"], Some(Type::Float64)),
    (&["size"], None),
    (&["isNew"], Some(Type::Boolean)),
    (&["isNew"], Some(Type::Int64)),
    (&["user", "name"], Some(Type::Utf8)),
    (&["user", "name"], None),
    (&["user", "zip"], Some(Type::Int32)),
    (&["user", "other"], Some(Type::Utf8)),
    (&["long"], Some(Type::Utf8)),
    (&["é"], Some(Type::Utf8)),
    (&["unknown"], Some(Type::Boolean)),
];

/// The same, and all paths whose fields are not stored apart.
fn list_paths_of_whole_objects() -> Vec<(&'static [&'static str], Option<Type>)> {
    let objects: [(&[&str], Option<Type>); 4] = [
        (&[], None),
        (&[], Some(Type::Utf8)),
        (&["user"], None),
        (&["user"], Some(Type::Utf8)),
    ];
    [PATHS, &objects].concat()
}

#[test]
fn reads_documents_that_are_stored_whole() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let rows = create_documents((0..ROW_COUNT).map(write_document), None);
    let (_directory, table) = write_table_with(&dispatch, &rows, |properties| properties);

    assert_reads_paths(&dispatch, &table, &list_paths_of_whole_objects());

    dispatch.exit();
}

#[test]
fn reads_fields_that_are_stored_apart() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let user = create_layout(vec![
        ("name", DataType::Utf8View),
        ("zip", DataType::Int8),
        ("never", DataType::Int64),
    ]);
    let layouts = [
        vec![("id", DataType::Int64), ("long", DataType::Utf8View)],
        // None of the ids fits, and all sizes stay floats.
        vec![("id", DataType::Boolean), ("size", DataType::Float64)],
        vec![("isNew", DataType::Boolean), ("user", user.clone())],
        vec![("user", create_layout(vec![("no such field", user)]))],
    ];
    for layout in layouts {
        let documents = (0..ROW_COUNT).map(write_document);
        let rows = create_documents(documents, Some(create_layout(layout)));
        for has_dictionary in [false, true] {
            let (_directory, table) = write_table_with(&dispatch, &rows, |properties| {
                properties.set_dictionary_enabled(has_dictionary)
            });
            assert_reads_paths(&dispatch, &table, PATHS);
        }
    }
    dispatch.exit();
}

/// Every document has the same fields, so that pivot stores each of them apart.
#[test]
fn reads_documents_that_pivot_wrote() {
    let dispatch = Dispatch::spin_up(4, 1024, None);
    let mut typed_columns = 0;
    for different_values in [100, 1_000_000] {
        let documents = (0..ROW_COUNT * 5).map(|row| {
            let id = row * 7_919 % different_values;
            Some(format!(
                r#"{{"id": {id}, "name": "name {id}", "user": {{"zip": {}, "isNew": {}}}}}"#,
                id % 9_000,
                row.is_multiple_of(3)
            ))
        });
        let rows = create_documents(documents, None);
        let (_directory, table) = write_table_with_pivot(&dispatch, &rows);
        let paths: [(&[&str], Option<Type>); 7] = [
            (&["id"], Some(Type::Int64)),
            (&["id"], Some(Type::Int32)),
            (&["id"], None),
            (&["name"], Some(Type::Utf8)),
            (&["name"], None),
            (&["user", "zip"], Some(Type::Int64)),
            (&["user", "isNew"], Some(Type::Boolean)),
        ];

        assert_reads_paths(&dispatch, &table, &paths);
        typed_columns += count_typed_columns(&dispatch, &table, &create_projection(&paths).0);
    }
    dispatch.exit();

    assert!(typed_columns > 0);
}

/// In how many columns of the ranges the values at the path are stored apart, and not as variants.
fn count_typed_columns(
    dispatch: &Dispatch,
    table: &Arc<ParquetTable>,
    columns: &Projection,
) -> usize {
    let column_count = columns.column_indices.len();
    let ranges = cut_ranges(dispatch, table, columns, &RowSelection::All);
    let counts = ranges.map_each(move |range| {
        let columns = 1..column_count;
        let is_typed = |&column: &usize| match range.stored_variant(column) {
            Some(stored) => matches!(stored.node.typed_value, Some(TypedValue::Scalar(..))),
            None => range.stored_column(column).is_some(),
        };
        Ok(columns.filter(is_typed).count())
    });
    counts.collect().unwrap().into_iter().sum()
}

/// A column with the type that a path is read as is given to the operator like any other one.
#[test]
fn reads_a_path_as_a_column_in_each_encoding() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let layout = create_layout(vec![
        ("id", DataType::Int64),
        ("name", DataType::Utf8View),
        ("isNew", DataType::Boolean),
    ]);
    let documents = (0..ROW_COUNT).map(|row| {
        let is_new = row.is_multiple_of(2);
        let id = row * 7_919 % 100_000;
        Some(match row % 5 {
            0 => format!(r#"{{"id": {id}}}"#),
            _ => format!(r#"{{"id": {id}, "name": "name {row}", "isNew": {is_new}}}"#),
        })
    });
    let rows = create_documents(documents, Some(layout));
    let (_directory, table) = write_table_with(&dispatch, &rows, |properties| {
        let encodings = [
            ("id", Encoding::DELTA_BINARY_PACKED),
            ("name", Encoding::DELTA_LENGTH_BYTE_ARRAY),
            ("isNew", Encoding::RLE),
        ];
        let properties = properties.set_dictionary_enabled(false);
        encodings
            .into_iter()
            .fold(properties, |properties, (field, encoding)| {
                let parts = ["document", "typed_value", field, "typed_value"];
                let path = ColumnPath::new(parts.map(str::to_string).to_vec());
                properties.set_column_encoding(path, encoding)
            })
    });
    let paths: [(&[&str], Option<Type>); 3] = [
        (&["id"], Some(Type::Int64)),
        (&["name"], Some(Type::Utf8)),
        (&["isNew"], Some(Type::Boolean)),
    ];

    assert_reads_paths(&dispatch, &table, &paths);
    let (columns, _) = create_projection(&paths);
    let ranges = cut_ranges(&dispatch, &table, &columns, &RowSelection::All);
    let are_columns =
        ranges.map_each(|range| Ok((1..4).all(|column| range.stored_column(column).is_some())));
    let are_columns = BTreeSet::from_iter(are_columns.collect().unwrap());
    dispatch.exit();

    assert_eq!(Vec::from_iter(are_columns), [true]);
}

/// Scalars of every type that a variant can have, each cast to many types. Where pivot fails, the
/// operator fails too.
#[test]
fn casts_scalars_like_pivot() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let types = [
        DataType::Boolean,
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::Float32,
        DataType::Float64,
        DataType::Date32,
        DataType::Timestamp(TimeUnit::Microsecond, None),
        DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
        DataType::Decimal128(7, 2),
        DataType::Decimal128(15, 2),
        DataType::Decimal128(30, 2),
        DataType::Utf8,
    ];
    let decimal = |precision, scale| Type::Decimal { precision, scale };
    let casts = [
        None,
        Some(Type::Boolean),
        Some(Type::Int8),
        Some(Type::Int64),
        Some(Type::UInt32),
        Some(Type::Int128),
        Some(Type::Float32),
        Some(Type::Float64),
        Some(decimal(9, 3)),
        Some(decimal(30, 1)),
        Some(Type::Date),
        Some(Type::Timestamp),
        Some(Type::TimestampTz),
        Some(Type::Utf8),
    ];
    let mut cast_count = 0;
    for data_type in types {
        let variants = cast_to_variant(&create_values(&data_type)).unwrap();
        let apart = shred_variant(&variants, &data_type).unwrap();
        for variants in [variants, apart] {
            let numbers = Int64Array::from_iter_values(0..variants.len() as i64);
            let fields = vec![
                Field::new("number", DataType::Int64, false),
                variants.field("document"),
            ];
            let columns: Vec<ArrayRef> = vec![Arc::new(numbers), Arc::new(variants.into_inner())];
            let rows = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
            let (_directory, table) = write_table_with(&dispatch, &rows, |properties| properties);
            for as_type in &casts {
                let (columns, types) = create_projection(&[(&[], as_type.clone())]);

                let read =
                    read_selected_rows(&dispatch, &table, &columns, &types, &RowSelection::All);
                let scanned = scan_table(&dispatch, &table, &columns);

                let read = read.ok().map(|batches| write_columns(&batches));
                let scanned = scanned.ok().map(|batches| write_columns(&batches));
                assert_eq!(read, scanned, "{data_type} as {as_type:?}");
                cast_count += usize::from(read.is_some());
            }
        }
    }
    dispatch.exit();

    assert!(cast_count > 150, "only {cast_count} casts did not fail");
}

/// Some values around zero, with halves if the type has them. Every ninth is NULL.
fn create_values(data_type: &DataType) -> ArrayRef {
    let halves = (0..90).map(|row| (row % 9 != 0).then_some((row - 50) as f64 * 0.5));
    let halves: ArrayRef = Arc::new(Float64Array::from_iter(halves));
    let values = match data_type {
        DataType::Date32 => cast(&halves, &DataType::Int32).unwrap(),
        DataType::Timestamp(..) => cast(&halves, &DataType::Int64).unwrap(),
        _ => halves,
    };
    cast(&values, data_type).unwrap()
}

#[test]
fn reads_the_selected_rows_of_a_path() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let layout = create_layout(vec![("id", DataType::Int64)]);
    let rows = create_documents((0..ROW_COUNT).map(write_document), Some(layout));
    let (_directory, table) = write_table_with(&dispatch, &rows, |properties| properties);
    let (columns, types) = create_projection(PATHS);
    let every_seventh = Vec::from_iter((3..ROW_COUNT as u32).step_by(7));
    let indices = RowSelection::Indices(every_seventh.clone().into());

    let read = read_selected_rows(&dispatch, &table, &columns, &types, &indices);
    let scanned = sort_rows(&scan_table(&dispatch, &table, &columns).unwrap());
    dispatch.exit();

    let expected = take_record_batch(&scanned, &UInt32Array::from(every_seventh)).unwrap();
    assert_eq!(write_columns(&read.unwrap()), write_columns(&[expected]));
}

/// The first document of each pair has a value that the type does not have.
#[test]
fn fails_where_pivot_fails() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    for (value, as_type) in [
        (r#""text""#, Type::Int64),
        ("300", Type::Int8),
        ("[1]", Type::Boolean),
        ("{}", Type::Float64),
    ] {
        let documents = (0..100).map(|row| match row {
            50 => Some(format!(r#"{{"field": {value}}}"#)),
            _ => Some(r#"{"field": 1}"#.to_string()),
        });
        let rows = create_documents(documents, None);
        let (_directory, table) = write_table_with(&dispatch, &rows, |properties| properties);
        let (columns, types) = create_projection(&[(&["field"], Some(as_type))]);

        let read = read_selected_rows(&dispatch, &table, &columns, &types, &RowSelection::All);
        let scanned = scan_table(&dispatch, &table, &columns);

        assert!(scanned.is_err(), "{value}");
        assert!(read.is_err(), "{value}");
    }
    dispatch.exit();
}

#[test]
fn fails_for_an_object_whose_fields_are_stored_apart() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let layout = create_layout(vec![("id", DataType::Int64)]);
    let rows = create_documents((0..100).map(write_document), Some(layout));
    let (_directory, table) = write_table_with(&dispatch, &rows, |properties| properties);
    let (columns, types) = create_projection(&[(&[], None)]);

    let read = read_selected_rows(&dispatch, &table, &columns, &types, &RowSelection::All);
    dispatch.exit();

    assert!(read.is_err());
}
