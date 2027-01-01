//! Decodes pages with an operator that reads their bytes itself. The proof of it is about what
//! `page_encoding` says that the bytes mean, so these compare the rows with those of pivot's scan.

mod common;

use arrow_array::{
    ArrayRef, Float32Array, Float64Array, Int64Array, RecordBatch, StringViewArray, UInt32Array,
};
use arrow_cast::cast;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use arrow_select::take::take_record_batch;
use common::decoded_tables::{cut_ranges, read_selected_rows, scan_table};
use common::documents::create_documents;
use common::{join_batches, sort_rows, write_table_with, write_table_with_pivot};
use dispatch::arrays::variant::unify_variant_layouts;
use dispatch::{Dispatch, Projection, VariantExtract, copy_out};
use object_storage::DataFile;
use parquet::basic::{Compression, Encoding};
use parquet::file::properties::WriterPropertiesBuilder;
use parquet_engine::{
    PageBytes, ParquetTable, RowSelection, StoredPage, TableColumns, load_file_row_groups,
};
use planner::catalog::Column;
use planner::types::{Type, physical_arrow_type};
use sql_semantics::examples::read_pages::table::read_table;
use std::collections::BTreeSet;
use std::sync::Arc;

const ROW_COUNT: usize = 50_000;

/// A column of each type that is stored one value at a time, with its type. They have up to
/// `value_count` different values. Without `has_nulls`, no value can be missing.
fn create_columns(value_count: usize, has_nulls: bool) -> (RecordBatch, Vec<Type>) {
    // Has rows where every third value is missing, and longer stretches with all or none.
    let is_missing = |row: usize| match row / 9_000 {
        1 => true,
        2 => false,
        _ => row.is_multiple_of(3),
    };
    let values = || {
        (0..ROW_COUNT).map(|row| {
            let value = (row * 7_919 % value_count) as i64;
            (!has_nulls || !is_missing(row)).then_some(value)
        })
    };
    let from_integers = |data_type: DataType, convert: fn(i64) -> i64| {
        let integers: ArrayRef = Arc::new(Int64Array::from_iter(
            values().map(|value| value.map(convert)),
        ));
        cast(&integers, &data_type).unwrap()
    };
    let days: fn(i64) -> i64 = |value| value - 20_000;
    let days = cast(&from_integers(DataType::Int32, days), &DataType::Date32).unwrap();
    let singles = values().map(|value| value.map(|value| value as f32 * -0.37));
    let doubles = values().map(|value| value.map(|value| (value as f64 - 1.0).ln()));
    let texts =
        values().map(|value| value.map(|value| format!("{value} ").repeat(value as usize % 7)));
    let decimal = |precision, scale| Type::Decimal { precision, scale };
    let microseconds = DataType::Timestamp(TimeUnit::Microsecond, None);
    let utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));

    let columns: Vec<(Type, ArrayRef)> = vec![
        (
            Type::Boolean,
            from_integers(DataType::Boolean, |value| value % 2),
        ),
        (
            Type::Int8,
            from_integers(DataType::Int8, |value| value % 256 - 128),
        ),
        (
            Type::Int16,
            from_integers(DataType::Int16, |value| value - 32_768),
        ),
        (
            Type::Int32,
            from_integers(DataType::Int32, |value| (value - 1) * 40_003),
        ),
        (
            Type::Int64,
            from_integers(DataType::Int64, |value| (value - 1) * 100_000_000_003),
        ),
        (
            Type::UInt8,
            from_integers(DataType::UInt8, |value| value % 256),
        ),
        (
            Type::UInt16,
            from_integers(DataType::UInt16, |value| value + 20_000),
        ),
        (
            Type::UInt32,
            from_integers(DataType::UInt32, |value| value * 100_003),
        ),
        (
            Type::UInt64,
            from_integers(DataType::UInt64, |value| value * 200_000_000_003),
        ),
        (Type::Float32, Arc::new(Float32Array::from_iter(singles))),
        (Type::Float64, Arc::new(Float64Array::from_iter(doubles))),
        (Type::Date, days),
        (
            Type::Timestamp,
            from_integers(microseconds, |value| (value - 1) * 1_000_000_007),
        ),
        (
            Type::TimestampTz,
            from_integers(utc, |value| (value - 1) * 1_000_000_007),
        ),
        (
            decimal(7, 2),
            from_integers(DataType::Decimal128(7, 2), |value| value - 1),
        ),
        (
            decimal(15, 4),
            from_integers(DataType::Decimal128(15, 4), |value| (value - 1) * 1_000_003),
        ),
        (
            decimal(30, 5),
            from_integers(DataType::Decimal128(30, 5), |value| {
                (value - 1) * 100_000_000_003
            }),
        ),
        (
            Type::Int128,
            from_integers(DataType::Decimal128(38, 0), |value| {
                (value - 1) * 100_000_000_003
            }),
        ),
        (Type::Utf8, Arc::new(StringViewArray::from_iter(texts))),
    ];
    create_batch(columns, has_nulls)
}

/// A batch with these columns, after one that numbers the rows.
fn create_batch(columns: Vec<(Type, ArrayRef)>, has_nulls: bool) -> (RecordBatch, Vec<Type>) {
    let numbers = Int64Array::from_iter_values(0..columns[0].1.len() as i64);
    let numbered = (Type::Int64, Arc::new(numbers) as ArrayRef);
    let (types, arrays): (Vec<_>, Vec<_>) = [vec![numbered], columns].concat().into_iter().unzip();
    let fields = arrays.iter().enumerate().map(|(i, array)| {
        let can_be_null = has_nulls && i > 0;
        Field::new(
            format!("column {i}"),
            array.data_type().clone(),
            can_be_null,
        )
    });
    let schema = Schema::new(Vec::from_iter(fields));
    (
        RecordBatch::try_new(Arc::new(schema), arrays).unwrap(),
        types,
    )
}

/// What the pages of each column have their values in.
fn list_encodings(
    dispatch: &Dispatch,
    table: &Arc<ParquetTable>,
    types: &[Type],
) -> Vec<BTreeSet<&'static str>> {
    let columns = Projection::columns(0..types.len());
    let ranges = cut_ranges(dispatch, table, &columns, &RowSelection::All);
    let column_count = types.len();
    let encodings = ranges.map_each(move |range| {
        let encodings = (0..column_count).map(|column| {
            let pages = range.stored_column(column).unwrap().pages().iter();
            let encodings = pages.map(|page| match page.bytes() {
                PageBytes::Plain(_) => "plain",
                PageBytes::Dictionary(_) => "dictionary",
                PageBytes::DeltaBinaryPacked(_) => "differences",
                PageBytes::DeltaLengthByteArray(_) => "lengths and texts",
                PageBytes::Rle(_) => "runs",
                PageBytes::OtherEncoding => "other",
                PageBytes::Skipped => "skipped",
            });
            BTreeSet::from_iter(encodings)
        });
        Ok(Vec::from_iter(encodings))
    });
    let mut all = vec![BTreeSet::new(); types.len()];
    for of_range in encodings.collect().unwrap() {
        for (all, encodings) in all.iter_mut().zip(of_range) {
            all.extend(encodings);
        }
    }
    all
}

/// Asserts that `read` has the rows of `expected`, whose columns can have other names.
fn assert_same_columns(read: &[RecordBatch], expected: &RecordBatch) {
    let read = sort_rows(read);
    assert_eq!(read.num_columns(), expected.num_columns());
    for (i, (column, expected)) in read.columns().iter().zip(expected.columns()).enumerate() {
        assert!(
            column == expected,
            "column {i} is {column:?} and not {expected:?}"
        );
    }
}

/// Asserts that the operator reads the same rows of a table as pivot's scan.
fn assert_reads_table(dispatch: &Dispatch, table: &Arc<ParquetTable>, types: &[Type]) {
    let columns = Projection::columns(0..types.len());
    let read = read_selected_rows(dispatch, table, &columns, types, &RowSelection::All);
    let scanned = scan_table(dispatch, table, &columns).unwrap();
    assert_same_columns(&read.unwrap(), &sort_rows(&scanned));
}

/// Writes columns of every type, and asserts that they are read.
fn assert_reads_columns(
    value_count: usize,
    has_nulls: bool,
    change: fn(WriterPropertiesBuilder) -> WriterPropertiesBuilder,
) {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let (rows, types) = create_columns(value_count, has_nulls);
    let (_directory, table) = write_table_with(&dispatch, &rows, change);

    assert_reads_table(&dispatch, &table, &types);

    dispatch.exit();
}

#[test]
fn reads_plain_pages() {
    for has_nulls in [false, true] {
        assert_reads_columns(20_000, has_nulls, |properties| {
            properties.set_dictionary_enabled(false)
        });
    }
}

#[test]
fn reads_dictionary_pages() {
    for value_count in [1, 2, 300, 5_000] {
        for has_nulls in [false, true] {
            assert_reads_columns(value_count, has_nulls, |properties| properties);
        }
    }
}

/// A column goes on with plain pages when its dictionary got too long.
#[test]
fn reads_columns_that_have_both() {
    assert_reads_columns(20_000, true, |properties| {
        properties.set_dictionary_page_size_limit(10_000)
    });
}

/// The columns of the types that can be stored in it have the encoding.
fn set_encoding(
    properties: WriterPropertiesBuilder,
    columns: impl IntoIterator<Item = usize>,
    encoding: Encoding,
) -> WriterPropertiesBuilder {
    columns
        .into_iter()
        .fold(properties, |properties, column: usize| {
            properties.set_column_encoding(format!("column {column}").into(), encoding)
        })
}

/// Integers have differences, booleans have runs, and texts follow the lengths of all of them.
fn store_differences_and_runs(properties: WriterPropertiesBuilder) -> WriterPropertiesBuilder {
    let properties = properties.set_dictionary_enabled(false);
    let properties = set_encoding(properties, [1], Encoding::RLE);
    let integers = (2..=9).chain(12..=16);
    let properties = set_encoding(properties, integers, Encoding::DELTA_BINARY_PACKED);
    set_encoding(properties, [19], Encoding::DELTA_LENGTH_BYTE_ARRAY)
}

#[test]
fn reads_pages_with_differences_and_runs() {
    for value_count in [1, 300, 20_000] {
        for has_nulls in [false, true] {
            assert_reads_columns(value_count, has_nulls, store_differences_and_runs);
        }
    }
}

/// The first pages of each batch have all of their values, and the later ones do not.
#[test]
fn reads_batches_that_start_without_nulls() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let has_value = |row: usize| row % 8_192 < 5_000 || !row.is_multiple_of(3);
    let numbers = (0..ROW_COUNT).map(|row| has_value(row).then_some(row as i64));
    let numbers: ArrayRef = Arc::new(Int64Array::from_iter(numbers));
    let booleans = cast(&numbers, &DataType::Boolean).unwrap();
    let columns = vec![(Type::Int64, numbers), (Type::Boolean, booleans)];
    let (rows, types) = create_batch(columns, true);
    let (_directory, table) = write_table_with(&dispatch, &rows, |properties| {
        properties
            .set_data_page_row_count_limit(1_000)
            .set_write_batch_size(1_000)
    });

    assert_reads_table(&dispatch, &table, &types);

    dispatch.exit();
}

/// Numbers whose differences take each number of bits up to 64.
fn create_numbers_with_any_differences() -> (RecordBatch, Vec<Type>) {
    let numbers = (0..ROW_COUNT).map(|row| {
        let largest = u64::MAX.unbounded_shr((row / 700 % 65) as u32) as i64;
        largest.wrapping_mul(row as i64 * 7_919 % 5)
    });
    let numbers: ArrayRef = Arc::new(Int64Array::from_iter_values(numbers));
    create_batch(vec![(Type::Int64, numbers)], false)
}

#[test]
fn reads_differences_of_any_size() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let (rows, types) = create_numbers_with_any_differences();
    let (_directory, table) = write_table_with(&dispatch, &rows, |properties| {
        let properties = properties.set_dictionary_enabled(false);
        set_encoding(properties, [0, 1], Encoding::DELTA_BINARY_PACKED)
    });

    assert_reads_table(&dispatch, &table, &types);

    dispatch.exit();
}

#[test]
fn reads_tables_that_pivot_wrote() {
    let dispatch = Dispatch::spin_up(4, 1024, None);
    let mut encodings = BTreeSet::new();

    for value_count in [300, 20_000] {
        for has_nulls in [false, true] {
            let (rows, types) = create_columns(value_count, has_nulls);
            let (_directory, table) = write_table_with_pivot(&dispatch, &rows);
            assert_reads_table(&dispatch, &table, &types);
            encodings.extend(
                list_encodings(&dispatch, &table, &types)
                    .into_iter()
                    .flatten(),
            );
        }
    }
    dispatch.exit();

    let expected = ["dictionary", "differences", "lengths and texts", "plain"];
    assert_eq!(Vec::from_iter(encodings), expected);
}

/// Pivot's scan does not read these texts either.
#[test]
fn fails_for_an_encoding_that_pivot_does_not_read() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let texts = StringViewArray::from_iter_values((0..100).map(|row| format!("text {row}")));
    let (rows, types) = create_batch(vec![(Type::Utf8, Arc::new(texts))], false);
    let (_directory, table) = write_table_with(&dispatch, &rows, |properties| {
        let properties = properties.set_dictionary_enabled(false);
        set_encoding(properties, [1], Encoding::DELTA_BYTE_ARRAY)
    });

    let columns = Projection::columns([0, 1]);
    let read = read_selected_rows(&dispatch, &table, &columns, &types, &RowSelection::All);
    dispatch.exit();

    assert!(read.is_err());
}

#[test]
fn reads_the_selected_rows() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let (rows, types) = create_columns(300, true);
    let (_directory, table) = write_table_with(&dispatch, &rows, |properties| properties);
    let columns = Projection::columns(0..types.len());
    let scanned = sort_rows(&scan_table(&dispatch, &table, &columns).unwrap());
    let every_seventh = Vec::from_iter((3..ROW_COUNT as u32).step_by(7));

    let range = RowSelection::Range(6_500..30_001);
    let in_range = read_selected_rows(&dispatch, &table, &columns, &types, &range);
    let indices = RowSelection::Indices(every_seventh.clone().into());
    let at_indices = read_selected_rows(&dispatch, &table, &columns, &types, &indices);
    dispatch.exit();

    let expected = scanned.slice(6_500, 30_001 - 6_500);
    assert_same_columns(&in_range.unwrap(), &expected);
    let expected = take_record_batch(&scanned, &UInt32Array::from(every_seventh)).unwrap();
    assert_same_columns(&at_indices.unwrap(), &expected);
}

/// Some rows are close to each other, some are in long stretches, and some are far from others.
fn is_selected(row: u32) -> bool {
    match row / 4_000 % 5 {
        0 => row * 7 % 10 < 4,
        1 => row % 600 < 250,
        2 => row % 977 == 5,
        3 => row % 90 == 7,
        _ => row % 90 != 7,
    }
}

#[test]
fn reads_selected_rows_of_every_encoding() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let selected = Vec::from_iter((0..ROW_COUNT as u32).filter(|&row| is_selected(row)));
    let selection = RowSelection::Indices(selected.clone().into());
    let selected = UInt32Array::from(selected);
    let ways_to_store: [fn(WriterPropertiesBuilder) -> WriterPropertiesBuilder; 3] = [
        |properties| properties,
        |properties| properties.set_dictionary_enabled(false),
        store_differences_and_runs,
    ];

    for has_nulls in [false, true] {
        for store in ways_to_store {
            let (rows, types) = create_columns(300, has_nulls);
            let (_directory, table) = write_table_with(&dispatch, &rows, store);
            let columns = Projection::columns(0..types.len());
            let scanned = sort_rows(&scan_table(&dispatch, &table, &columns).unwrap());

            let read = read_selected_rows(&dispatch, &table, &columns, &types, &selection);

            let expected = take_record_batch(&scanned, &selected).unwrap();
            assert_same_columns(&read.unwrap(), &expected);
        }
    }

    dispatch.exit();
}

/// So few rows that the numbers between them do not have to be unpacked.
#[test]
fn reads_few_selected_rows_of_pages_with_differences() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let is_selected = |row: &u32| row % 977 < 3 || row * 7_919 % 65_537 < 700;
    let selected = Vec::from_iter((0..ROW_COUNT as u32).filter(is_selected));
    let selection = RowSelection::Indices(selected.clone().into());
    let selected = UInt32Array::from(selected);
    let (columns, column_types) = create_columns(20_000, false);
    let (numbers, number_types) = create_numbers_with_any_differences();
    let tables = [
        (
            write_table_with(&dispatch, &columns, store_differences_and_runs),
            column_types,
        ),
        (
            write_table_with(&dispatch, &numbers, |properties| {
                let properties = properties.set_dictionary_enabled(false);
                set_encoding(properties, [0, 1], Encoding::DELTA_BINARY_PACKED)
            }),
            number_types.clone(),
        ),
        (write_table_with_pivot(&dispatch, &numbers), number_types),
    ];

    for ((_directory, table), types) in tables {
        let columns = Projection::columns(0..types.len());
        let scanned = sort_rows(&scan_table(&dispatch, &table, &columns).unwrap());

        let read = read_selected_rows(&dispatch, &table, &columns, &types, &selection);

        let expected = take_record_batch(&scanned, &selected).unwrap();
        assert_same_columns(&read.unwrap(), &expected);
    }

    dispatch.exit();
}

/// Each value is there for many rows in a row, and some pages also have others between them.
#[test]
fn reads_selected_rows_of_repeated_values() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let selected = Vec::from_iter((0..ROW_COUNT as u32).filter(|&row| is_selected(row)));
    let selection = RowSelection::Indices(selected.clone().into());
    let numbers = (0..ROW_COUNT).map(|row| match row / 3_000 % 3 {
        0 => row % 5,
        _ => row / 700,
    });
    let numbers = Int64Array::from_iter_values(numbers.map(|number| number as i64));
    let texts = (0..ROW_COUNT).map(|row| format!("the text of row {}", row / 90));
    let columns: Vec<(Type, ArrayRef)> = vec![
        (Type::Int64, Arc::new(numbers)),
        (
            Type::Utf8,
            Arc::new(StringViewArray::from_iter_values(texts)),
        ),
    ];
    let (rows, types) = create_batch(columns, false);
    let (_directory, table) = write_table_with(&dispatch, &rows, |properties| properties);

    let columns = Projection::columns(0..types.len());
    let read = read_selected_rows(&dispatch, &table, &columns, &types, &selection);
    let scanned = sort_rows(&scan_table(&dispatch, &table, &columns).unwrap());
    dispatch.exit();

    let expected = take_record_batch(&scanned, &UInt32Array::from(selected)).unwrap();
    assert_same_columns(&read.unwrap(), &expected);
}

/// Most values are there for less than 40 rows in a row, and some for 300. One selection leaves out
/// single rows, and the other one also has long stretches.
#[test]
fn reads_selections_that_leave_out_few_rows() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let single_rows = |row: &u32| row * 7_919 % 65_537 > 1_300;
    let stretches = |row: &u32| row % 1_100 > 90 && (row % 8_000 < 5_000 || single_rows(row));
    let selections = [
        Vec::from_iter((0..ROW_COUNT as u32).filter(single_rows)),
        Vec::from_iter((0..ROW_COUNT as u32).filter(stretches)),
    ];
    let runs = (0..).map(|run| {
        (
            run * run % 11,
            if run % 50 == 0 { 300 } else { run * run % 39 },
        )
    });
    let numbers = runs.flat_map(|(number, len)| std::iter::repeat_n(number, len));
    let numbers = Vec::from_iter(numbers.take(ROW_COUNT));
    let (batch, types) = create_batch(
        vec![
            (
                Type::Int64,
                Arc::new(Int64Array::from_iter_values(
                    numbers.iter().map(|&number| number as i64),
                )),
            ),
            (
                Type::Utf8,
                Arc::new(StringViewArray::from_iter_values(
                    numbers.iter().map(|number| format!("text {number}")),
                )),
            ),
        ],
        false,
    );
    let (_directory, table) = write_table_with(&dispatch, &batch, |properties| properties);
    let columns = Projection::columns(0..types.len());
    let scanned = sort_rows(&scan_table(&dispatch, &table, &columns).unwrap());

    for selected in selections {
        let selection = RowSelection::Indices(selected.clone().into());

        let read = read_selected_rows(&dispatch, &table, &columns, &types, &selection);

        let expected = take_record_batch(&scanned, &UInt32Array::from(selected)).unwrap();
        assert_same_columns(&read.unwrap(), &expected);
    }

    dispatch.exit();
}

#[test]
fn reads_plain_pages_with_many_empty_texts() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let texts = (0..ROW_COUNT).map(|row| match row % 1_000 {
        0..700 => String::new(),
        700..800 if row % 3 > 0 => String::new(),
        _ => format!("the text of row {row}"),
    });
    let texts = Arc::new(StringViewArray::from_iter_values(texts));
    let (batch, types) = create_batch(vec![(Type::Utf8, texts)], false);
    let (_directory, table) = write_table_with(&dispatch, &batch, |properties| {
        properties.set_dictionary_enabled(false)
    });
    let columns = Projection::columns(0..types.len());
    let scanned = sort_rows(&scan_table(&dispatch, &table, &columns).unwrap());

    for distance in [1, 7, 90, 1_013] {
        let selected = Vec::from_iter((0..ROW_COUNT as u32).step_by(distance));
        let selection = RowSelection::Indices(selected.clone().into());

        let read = read_selected_rows(&dispatch, &table, &columns, &types, &selection);

        let expected = take_record_batch(&scanned, &UInt32Array::from(selected)).unwrap();
        assert_same_columns(&read.unwrap(), &expected);
    }
}

/// The columns are not in the order that they have in the table, and one is there twice.
#[test]
fn reads_all_rows_of_a_table() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let (rows, types) = create_columns(300, true);
    let (_directory, table) = write_table_with(&dispatch, &rows, |properties| properties);
    let columns = vec![0, 19, 5, 13, 5];
    let read_types = columns.iter().map(|&column: &usize| types[column].clone());

    let batches = read_table(
        dispatch.dispatcher(),
        &table,
        columns.clone(),
        read_types.collect(),
    );
    let read = batches.map_each(|batch| copy_out(&batch)).collect();
    let scanned = scan_table(&dispatch, &table, &Projection::columns(columns)).unwrap();
    dispatch.exit();

    assert_same_columns(&read.unwrap(), &sort_rows(&scanned));
}

/// The second file was written before the table got its other columns.
#[test]
fn reads_columns_that_a_file_does_not_have() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let (rows, mut types) = create_columns(300, true);
    let documents = (0..ROW_COUNT).map(|row| Some(format!(r#"{{"id": {row}}}"#)));
    let documents = create_documents(documents, None);
    let columns = [rows.columns(), &documents.columns()[1..]].concat();
    let fields = [rows.schema().fields(), &documents.schema().fields()[1..]].concat();
    let rows = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    types.push(Type::Variant);
    let later_numbers = (0..ROW_COUNT).map(|row| (ROW_COUNT + row) as i64);
    let later_numbers: ArrayRef = Arc::new(Int64Array::from_iter_values(later_numbers));
    let schema = Arc::new(rows.schema().project(&[0]).unwrap());
    let only_numbers = RecordBatch::try_new(schema, vec![later_numbers]).unwrap();
    let files = [rows.clone(), only_numbers]
        .map(|rows| write_table_with(&dispatch, &rows, |properties| properties));
    let schema = rows.schema();
    let declared = schema
        .fields()
        .iter()
        .zip(&types)
        .map(|(field, col_type)| Column {
            name: field.name().clone(),
            col_type: col_type.clone(),
        });
    let ids = Vec::from_iter(0..types.len() as i32);
    let declared = TableColumns::by_field_id(Vec::from_iter(declared), ids);
    let files = files.each_ref().map(|(directory, _)| {
        let path = directory.path().join("data.parquet");
        let size = path.metadata().unwrap().len();
        DataFile::local(path, size)
    });
    let files = load_file_row_groups(dispatch.dispatcher(), &files, declared).unwrap();
    let row_groups = files.into_iter().flat_map(|file| file.row_groups);
    let table = Arc::new(ParquetTable::new(row_groups.collect()));
    // The table's own columns, and then a field of the documents.
    let mut columns = Projection::columns(0..types.len());
    columns.extracts = vec![None; types.len()];
    for as_type in [Some(Type::Int64), Some(Type::Utf8), None] {
        columns.column_indices.push(types.len() - 1);
        columns.extracts.push(Some(VariantExtract {
            path: vec!["id".to_string()],
            as_type: as_type.as_ref().map(physical_arrow_type),
        }));
    }
    let extracted = [Type::Int64, Type::Utf8, Type::Variant];
    let types = [types, extracted.to_vec()].concat();

    let read = read_selected_rows(&dispatch, &table, &columns, &types, &RowSelection::All);
    let scanned = scan_table(&dispatch, &table, &columns).unwrap();
    dispatch.exit();

    // The files hold variants in different ways.
    let read = unify_variant_layouts(read.unwrap()).unwrap();
    let scanned = unify_variant_layouts(scanned).unwrap();
    assert_eq!(join_batches(&read).num_rows(), 2 * ROW_COUNT);
    assert_same_columns(&read, &sort_rows(&scanned));
}

fn is_split(page: &StoredPage) -> bool {
    match page.bytes() {
        PageBytes::Plain(buffers)
        | PageBytes::Dictionary(buffers)
        | PageBytes::DeltaBinaryPacked(buffers)
        | PageBytes::DeltaLengthByteArray(buffers) => buffers.len() > 1,
        _ => false,
    }
}

/// A page is split where a buffer of the ring ends that the file was read into. These have more than
/// half as many bytes as a buffer.
#[test]
fn reads_pages_that_are_split_over_buffers() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let row_count = 500_000;
    let numbers = |to_number: fn(i64) -> i64| -> (Type, ArrayRef) {
        let numbers = Int64Array::from_iter_values((0..row_count).map(to_number));
        (Type::Int64, Arc::new(numbers))
    };
    let texts = StringViewArray::from_iter_values((0..row_count).map(|row| format!("text {row}")));
    let columns = vec![
        numbers(|row| row * 7_919),
        numbers(|row| row * 7_919 % 250_007),
        numbers(|row| row.wrapping_mul(7_919 << 48 | 104_729)),
        (Type::Utf8, Arc::new(texts) as ArrayRef),
    ];
    let (rows, types) = create_batch(columns, false);
    let (_directory, table) = write_table_with(&dispatch, &rows, |properties| {
        let properties = properties
            .set_max_row_group_row_count(Some(row_count as usize))
            .set_dictionary_enabled(false)
            .set_column_dictionary_enabled("column 2".into(), true)
            .set_dictionary_page_size_limit(64 << 20)
            .set_data_page_size_limit(64 << 20)
            .set_data_page_row_count_limit(200_000)
            .set_compression(Compression::UNCOMPRESSED);
        let properties = set_encoding(properties, [3], Encoding::DELTA_BINARY_PACKED);
        set_encoding(properties, [4], Encoding::DELTA_LENGTH_BYTE_ARRAY)
    });
    let selected = Vec::from_iter((0..row_count as u32).filter(|&row| is_selected(row)));
    let selection = RowSelection::Indices(selected.clone().into());
    let columns = Projection::columns(0..types.len());

    assert_reads_table(&dispatch, &table, &types);
    let read = read_selected_rows(&dispatch, &table, &columns, &types, &selection);
    let ranges = cut_ranges(&dispatch, &table, &columns, &RowSelection::All);
    let split = ranges.map_each(|range| {
        let has_split_page = |column: &usize| {
            let pages = range.stored_column(*column).unwrap().pages();
            pages.iter().any(|page| is_split(page))
        };
        Ok(Vec::from_iter((1..=4).filter(has_split_page)))
    });
    let split = BTreeSet::from_iter(split.collect().unwrap().concat());
    dispatch.exit();

    assert_eq!(split, BTreeSet::from([1, 2, 3, 4]));
    let expected = take_record_batch(&rows, &UInt32Array::from(selected)).unwrap();
    assert_same_columns(&read.unwrap(), &expected);
}

/// The texts of the column have more bytes than one buffer of the ring, and are all in one page.
#[test]
fn reads_pages_that_are_larger_than_a_buffer() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let texts = (0..ROW_COUNT).map(|row| format!("{row} ").repeat(row % 50));
    let texts: ArrayRef = Arc::new(StringViewArray::from_iter_values(texts));
    let (rows, types) = create_batch(vec![(Type::Utf8, texts)], true);
    let selected = Vec::from_iter((0..ROW_COUNT as u32).filter(|&row| is_selected(row)));
    let selection = RowSelection::Indices(selected.clone().into());
    let expected = take_record_batch(&rows, &UInt32Array::from(selected)).unwrap();
    let columns = Projection::columns(0..types.len());

    for has_dictionary in [false, true] {
        for encoding in [Encoding::PLAIN, Encoding::DELTA_LENGTH_BYTE_ARRAY] {
            let (_directory, table) = write_table_with(&dispatch, &rows, |properties| {
                set_encoding(properties, [1], encoding)
                    .set_dictionary_enabled(has_dictionary)
                    .set_dictionary_page_size_limit(64 << 20)
                    .set_data_page_size_limit(64 << 20)
                    .set_data_page_row_count_limit(ROW_COUNT)
                    .set_compression(Compression::UNCOMPRESSED)
            });
            assert_reads_table(&dispatch, &table, &types);
            let read = read_selected_rows(&dispatch, &table, &columns, &types, &selection);
            assert_same_columns(&read.unwrap(), &expected);
        }
    }

    dispatch.exit();
}

/// Even a list of 4 bytes for each text of the page is longer than a buffer of the ring.
#[test]
fn reads_a_page_with_more_lengths_than_a_buffer_has_room_for() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let row_count = 600_000;
    let texts = (0..row_count).map(|row| format!("{row} ").repeat(row % 4));
    let texts: ArrayRef = Arc::new(StringViewArray::from_iter_values(texts));
    let (rows, types) = create_batch(vec![(Type::Utf8, texts)], false);
    let (_directory, table) = write_table_with(&dispatch, &rows, |properties| {
        set_encoding(properties, [1], Encoding::DELTA_LENGTH_BYTE_ARRAY)
            .set_dictionary_enabled(false)
            .set_max_row_group_row_count(Some(row_count))
            .set_data_page_size_limit(64 << 20)
            .set_data_page_row_count_limit(row_count)
    });
    let selected = Vec::from_iter((0..row_count as u32).filter(|&row| is_selected(row)));
    let selection = RowSelection::Indices(selected.clone().into());
    let columns = Projection::columns(0..types.len());

    assert_reads_table(&dispatch, &table, &types);
    let read = read_selected_rows(&dispatch, &table, &columns, &types, &selection);
    dispatch.exit();

    let expected = take_record_batch(&rows, &UInt32Array::from(selected)).unwrap();
    assert_same_columns(&read.unwrap(), &expected);
}
