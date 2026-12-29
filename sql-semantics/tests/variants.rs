//! Operators that take batches which hold the same variant column in different ways.

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, Int64Array, RecordBatch, StringArray, StructArray,
};
use arrow_cast::cast;
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use dispatch::arrays::BitmapBuilder;
use dispatch::arrays::variant::unshred_batch_variants;
use dispatch::memory::init_test_free_pool;
use dispatch::{
    Dispatch, JoinKind, JoinSpec, OrderBy, Projection, RangeCompare, RangeJoinSpec,
    RecordBatchOperatorSpec, VariantExtract, copy_out, values_input,
};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use parquet_engine::{ParquetTable, table_input_with_filter_and_eq_predicates};
use parquet_variant::{VariantPath, VariantPathElement};
use parquet_variant_compute::{VariantArray, json_to_variant, shred_variant};
use parquet_variant_json::VariantToJson;
use planner::expression::{cast_variant_array, extract_variant_path};
use planner::types::{Type, physical_arrow_type};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column_type::create_field;
use sql_semantics::pipeline::extract::{
    convert_to_variants, create_object_variants, create_typed_variants, create_variants,
};
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::scan::predicate::create_predicate_on_extract;
use sql_semantics::sql::compare_type::CompareType;
use std::fs::File;
use std::ops::Range;
use std::sync::Arc;
use tempfile::TempDir;

const BATCH_ROWS: i64 = 100;
const ROWS_PER_ROW_GROUP: usize = 1_000;

/// The document of a row, or `None` for a row without one.
fn write_document(row: i64) -> Option<String> {
    (row % 9 != 0).then(|| format!(r#"{{"name":"row {row}","row":{row}}}"#))
}

/// Rows with a number and a document. Those fields of the documents that `field_columns` names have
/// a column of their own.
fn create_batch(rows: Range<i64>, field_columns: &[&str]) -> RecordBatch {
    let text: ArrayRef = Arc::new(StringArray::from_iter(rows.clone().map(write_document)));
    let mut documents = json_to_variant(&text).unwrap();
    if !field_columns.is_empty() {
        let columns = field_columns.iter().map(|&field| match field {
            "row" => Field::new("row", DataType::Int64, true),
            other => Field::new(other, DataType::Utf8View, true),
        });
        let layout = DataType::Struct(columns.collect());
        documents = shred_variant(&documents, &layout).unwrap();
    }
    let fields = vec![
        Field::new("number", DataType::Int64, true),
        documents.field("document"),
    ];
    let numbers = Int64Array::from_iter_values(rows);
    RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        vec![Arc::new(numbers), Arc::new(documents.into_inner())],
    )
    .unwrap()
}

/// Every second batch has a column of its own for the numbers in the documents.
fn create_batches(rows: Range<i64>) -> Vec<RecordBatch> {
    let starts = rows.clone().step_by(BATCH_ROWS as usize);
    let batches = starts.enumerate().map(|(batch, start)| {
        let rows = start..(start + BATCH_ROWS).min(rows.end);
        create_batch(rows, if batch % 2 == 1 { &["row"] } else { &[] })
    });
    batches.collect()
}

/// Writes a table of two files, with half of the rows each. Only the second one has columns for
/// fields of the documents.
fn write_table(
    dispatch: &Dispatch,
    row_count: i64,
    field_columns: &[&str],
) -> (TempDir, Arc<ParquetTable>) {
    let directory = TempDir::new().unwrap();
    let half = row_count / 2;
    let halves = [(0..half, [].as_slice()), (half..row_count, field_columns)];
    let paths = halves.map(|(rows, field_columns)| {
        let path = directory.path().join(format!("{}.parquet", rows.start));
        let batch = create_batch(rows, field_columns);
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(ROWS_PER_ROW_GROUP))
            .build();
        let file = File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        path
    });
    let table = ParquetTable::from_files(dispatch.dispatcher(), &paths, &[]).unwrap();
    (directory, Arc::new(table))
}

fn create_extract(path: &[&str], as_type: Option<Type>) -> VariantExtract {
    VariantExtract {
        path: path.iter().map(|field| field.to_string()).collect(),
        as_type: as_type.as_ref().map(physical_arrow_type),
    }
}

fn write_values(values: &ArrayRef) -> Vec<Option<String>> {
    let text = physical_arrow_type(&Type::Utf8);
    let is_variant = matches!(values.data_type(), DataType::Struct(_));
    let values = match is_variant {
        true => cast_variant_array(values, &text).unwrap(),
        false => cast(values, &text).unwrap(),
    };
    let values = values.as_string_view().iter();
    values.map(|value| value.map(str::to_string)).collect()
}

fn run(
    create_chain: impl FnOnce(&dyn Fn(Range<i64>) -> RecordBatchOperatorSpec) -> RecordBatchOperatorSpec,
) -> Vec<RecordBatch> {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let create_input = |rows| {
        let input = values_input(dispatch.dispatcher(), create_batches(rows));
        RecordBatchOperatorSpec::from_spec(input)
    };
    let batches = create_chain(&create_input).collect().unwrap();
    dispatch.exit();
    batches
}

/// The numbers in one column and the documents in another one.
fn read_rows(
    batches: &[RecordBatch],
    number_column: usize,
    document_column: usize,
) -> Vec<(Option<i64>, Option<String>)> {
    let mut rows = Vec::new();
    for batch in batches {
        let batch = unshred_batch_variants(batch.clone()).unwrap();
        let numbers = batch.column(number_column).as_primitive::<Int64Type>();
        let documents = VariantArray::try_new(batch.column(document_column)).unwrap();
        let documents = (0..batch.num_rows()).map(|row| {
            let is_document = documents.is_valid(row);
            is_document.then(|| documents.value(row).to_json_string().unwrap())
        });
        rows.extend(numbers.iter().zip(documents));
    }
    rows
}

fn expect_rows(rows: impl Iterator<Item = i64>) -> Vec<(Option<i64>, Option<String>)> {
    rows.map(|row| (Some(row), write_document(row))).collect()
}

/// The fields of the rows that `create_batches` returns.
fn create_fields() -> Vec<Field> {
    vec![
        create_field("number", &Type::Int64),
        create_field("document", &Type::Variant),
    ]
}

#[test]
fn sorts_variants() {
    let by_number = || vec![OrderBy::new(0, true, false)];

    let all = run(|create_input| create_input(0..5_000).order_by_normalizing(by_number()));
    let first = run(|create_input| {
        let input = create_input(0..5_000);
        input.order_by_limit_offset(by_number(), 300, 10, None)
    });

    assert_eq!(read_rows(&all, 0, 1), expect_rows((0..5_000).rev()));
    assert_eq!(read_rows(&first, 0, 1), expect_rows((4_690..4_990).rev()));
}

#[test]
fn joins_variants_of_both_inputs() {
    let create_spec = |kind| JoinSpec {
        kind,
        probe_key_indices: vec![0],
        build_key_indices: vec![0],
        probe_output_indices: vec![0, 1],
        build_output_indices: vec![0, 1],
        probe_fields: create_fields(),
        build_fields: create_fields(),
        residual_filters: None,
        build_filters: Vec::new(),
    };
    let join = |kind| {
        run(|create_input| {
            let (probe, build) = (create_input(0..3_000), create_input(2_000..4_000));
            probe.join_normalizing_build(build, &[DataType::Int64], create_spec(kind))
        })
    };

    let pairs = join(JoinKind::Inner);
    let with_probe_rows = join(JoinKind::ProbeOuter);
    let with_build_rows = join(JoinKind::BuildOuter);

    for (batches, number_column, expected) in [
        (&pairs, 0, 2_000..3_000),
        (&pairs, 2, 2_000..3_000),
        (&with_probe_rows, 0, 0..3_000),
        (&with_build_rows, 2, 2_000..4_000),
    ] {
        let mut rows = read_rows(batches, number_column, number_column + 1);
        rows.sort();
        assert_eq!(rows, expect_rows(expected));
    }
}

#[test]
fn joins_variants_of_the_probe_input_without_changing_the_build_input() {
    let spec = JoinSpec {
        kind: JoinKind::ProbeSemi,
        probe_key_indices: vec![0],
        build_key_indices: vec![0],
        probe_output_indices: vec![0, 1],
        build_output_indices: Vec::new(),
        probe_fields: create_fields(),
        build_fields: Vec::new(),
        residual_filters: None,
        build_filters: Vec::new(),
    };

    let batches = run(|create_input| {
        create_input(0..3_000).join(create_input(500..900), &[DataType::Int64], spec)
    });

    let mut rows = read_rows(&batches, 0, 1);
    rows.sort();
    assert_eq!(rows, expect_rows(500..900));
}

#[test]
fn joins_variants_on_a_range_of_keys() {
    let spec = RangeJoinSpec {
        probe_key_index: 0,
        build_key_index: 0,
        compare: RangeCompare::Less,
        probe_output_indices: vec![0, 1],
        build_output_indices: vec![0, 1],
        probe_fields: create_fields(),
        build_fields: create_fields(),
    };

    let batches = run(|create_input| {
        let (probe, build) = (create_input(997..1_200), create_input(0..1_000));
        probe.range_join_normalizing_build(build, &DataType::Int64, spec)
    });

    let (mut probe_rows, mut build_rows) = (read_rows(&batches, 0, 1), read_rows(&batches, 2, 3));
    probe_rows.sort();
    build_rows.sort();
    assert_eq!(probe_rows, expect_rows([997, 997, 998].into_iter()));
    assert_eq!(build_rows, expect_rows([998, 999, 999].into_iter()));
}

#[test]
fn puts_batches_with_variants_into_one() {
    let batches = create_batches(0..350);

    let all = <RecordBatch as Batch>::concat(batches);

    assert_eq!(read_rows(&[all], 0, 1), expect_rows(0..350));
}

#[test]
fn a_scan_and_an_operator_read_the_same_at_a_path() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let (_directory, table) = write_table(&dispatch, 6_000, &["row"]);
    let extracts = [
        create_extract(&["row"], Some(Type::Int64)),
        create_extract(&["name"], Some(Type::Utf8)),
        create_extract(&["name"], None),
        create_extract(&["no such field"], Some(Type::Int64)),
        create_extract(&["row", "no such field"], None),
        create_extract(&[], None),
    ];
    let mut projection = Projection::columns([0, 1]);
    projection.column_indices.extend([1; 6]);
    projection.extracts = vec![None, None];
    projection.extracts.extend(extracts.clone().map(Some));

    let scan = table_input_with_filter_and_eq_predicates(
        dispatch.dispatcher(),
        &table,
        projection,
        false,
        None,
        None,
        Arc::new(Vec::new()),
    );
    let batches = scan.into_spec().map_each(|batch| copy_out(&batch));
    let batches = batches.collect().unwrap();
    dispatch.exit();

    for batch in &batches {
        let numbers = batch.column(0).as_primitive::<Int64Type>().values();
        let has_document = |row: &i64| write_document(*row).is_some();
        let rows = numbers
            .iter()
            .map(|row| has_document(row).then(|| row.to_string()));
        let names = numbers
            .iter()
            .map(|row| has_document(row).then(|| format!("row {row}")));
        assert_eq!(write_values(batch.column(2)), Vec::from_iter(rows));
        assert_eq!(write_values(batch.column(3)), Vec::from_iter(names));
        for (i, extract) in extracts.iter().enumerate() {
            let read = batch.read_extract(1, extract).unwrap();
            let scanned = write_values(batch.column(2 + i));
            assert_eq!(scanned, write_values(&read), "{extract:?}");
        }
    }
    let row_count: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(row_count, 6_000);
}

#[test]
fn a_value_at_a_path_leaves_out_row_groups() {
    let dispatch = Dispatch::spin_up(1, 64, None);
    let (_directory, table) = write_table(&dispatch, 6_000, &["row", "name"]);
    dispatch.exit();
    let row = create_extract(&["row"], Some(Type::Int64));

    let equal = create_predicate_on_extract(1, &row, CompareType::Equal, 4_321_i64).unwrap();
    let left = table.prune_row_groups(&[equal]);

    // Without a column for the numbers, the first file does not say which ones it has.
    assert_eq!(table.row_groups().len(), 6);
    assert_eq!(left.row_groups().len(), 4);
}

#[test]
fn an_extract_fails_for_a_value_that_does_not_have_its_type() {
    let batch = create_batch(0..100, &["row"]);
    let name = create_extract(&["name"], Some(Type::Int64));

    let numbers = batch.read_extract(1, &name);

    assert!(numbers.is_err());
}

#[test]
fn a_path_can_be_read_in_two_parts() {
    let documents = [
        None,
        Some("null"),
        Some("7"),
        Some("[1, 2]"),
        Some("{}"),
        Some(r#"{"a": null}"#),
        Some(r#"{"a": 7}"#),
        Some(r#"{"a": {"b": null}}"#),
        Some(r#"{"a": {"b": "7"}}"#),
        Some(r#"{"a": {"b": "text"}}"#),
        Some(r#"{"a": {"b": {"c": 7}}}"#),
    ];
    let create_batch = |variants: ArrayRef| {
        let field = VariantArray::try_new(&variants).unwrap().field("document");
        RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![variants]).unwrap()
    };
    let path = ["a", "b"];
    for document in documents {
        let text: ArrayRef = Arc::new(StringArray::from(vec![document]));
        let batch = create_batch(Arc::new(json_to_variant(&text).unwrap().into_inner()));
        for as_type in [None, Some(Type::Int64), Some(Type::Utf8)] {
            for (first, second) in (0..=path.len()).map(|length| path.split_at(length)) {
                let whole = batch.read_extract(0, &create_extract(&path, as_type.clone()));
                let first = batch.read_extract(0, &create_extract(first, None)).unwrap();
                let second = create_extract(second, as_type.clone());
                let in_two_parts = create_batch(first).read_extract(0, &second);

                let whole = whole.ok().map(|values| write_values(&values));
                let in_two_parts = in_two_parts.ok().map(|values| write_values(&values));
                assert_eq!(in_two_parts, whole, "{document:?}: {second:?}");
            }
        }
    }
}

/// The variants as JSON, or `None` for a NULL.
fn write_variants(variants: &ArrayRef) -> Vec<Option<String>> {
    let numbers: ArrayRef = Arc::new(Int64Array::from_iter_values(0..variants.len() as i64));
    let batch = RecordBatch::create(vec![numbers, variants.clone()]);
    let rows = read_rows(&[batch], 0, 1).into_iter();
    rows.map(|(_, variant)| variant).collect()
}

/// 60 rows, of which every fifth has no names. A third has a value in the binary encoding, and
/// another third has a typed one.
#[test]
fn creates_variants_out_of_their_parts() {
    let document = |row: i64| (row % 3 == 0).then(|| format!(r#"{{"name":{row}}}"#));
    let texts: ArrayRef = Arc::new(StringArray::from_iter((0..60).map(document)));
    let documents = json_to_variant(&texts).unwrap();
    let names = documents.metadata_field().as_binary_view().value(0);
    let names = (0..60).map(|row| (row % 5 != 0).then_some(names));
    let names: ArrayRef = Arc::new(BinaryViewArray::from_iter(names));
    let encoded = documents.value_field().unwrap().as_binary_view();
    let encoded = (0..60).map(|row| (row % 3 == 0).then(|| encoded.value(row)));
    let encoded: ArrayRef = Arc::new(BinaryViewArray::from_iter(encoded));
    let numbers = (0..60).map(|row| (row % 3 == 1).then_some(row - 30));
    let numbers: ArrayRef = Arc::new(Int64Array::from_iter(numbers));
    let days = cast(&numbers, &DataType::Int32).unwrap();
    let texts = cast(&numbers, &DataType::Utf8View).unwrap();

    let variants = create_variants(names.clone(), encoded.clone());

    let has_names = |row: &i64| row % 5 != 0;
    let expected = (0..60).map(|row| document(row).filter(|_| has_names(&row)));
    assert_eq!(write_variants(&variants), Vec::from_iter(expected));
    for (values, data_type) in [
        (&numbers, DataType::Boolean),
        (&numbers, DataType::Int8),
        (&numbers, DataType::Int16),
        (&numbers, DataType::Int32),
        (&numbers, DataType::Int64),
        (&numbers, DataType::Float32),
        (&numbers, DataType::Float64),
        (&numbers, DataType::Decimal64(9, 2)),
        (&numbers, DataType::Decimal64(18, 2)),
        (&numbers, DataType::Decimal128(30, 2)),
        (&days, DataType::Date32),
        (&numbers, DataType::Timestamp(TimeUnit::Microsecond, None)),
        (
            &numbers,
            DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
        ),
        (&numbers, DataType::Timestamp(TimeUnit::Nanosecond, None)),
        (&texts, DataType::Utf8View),
        (&texts, DataType::BinaryView),
    ] {
        let typed = cast(values, &data_type).unwrap();
        let converted = write_variants(&convert_to_variants(&typed).unwrap());

        let only_typed = create_typed_variants(names.clone(), None, typed.clone()).unwrap();
        let both = create_typed_variants(names.clone(), Some(encoded.clone()), typed).unwrap();

        let of_typed = |row: i64| converted[row as usize].clone().filter(|_| has_names(&row));
        let of_both = |row: i64| of_typed(row).or(document(row).filter(|_| has_names(&row)));
        assert!(converted.iter().flatten().count() == 20, "{data_type}");
        assert_eq!(
            write_variants(&only_typed),
            Vec::from_iter((0..60).map(of_typed))
        );
        assert_eq!(write_variants(&both), Vec::from_iter((0..60).map(of_both)));
    }
}

/// The variants that `documents` have a column for because they are in `field`. Their metadata are
/// the `names`.
fn read_field_variants(documents: &VariantArray, field: &str, names: &ArrayRef) -> ArrayRef {
    let fields = documents.typed_value_field().unwrap().as_struct();
    let parts = fields.column_by_name(field).unwrap().as_struct();
    let encoded = parts.column_by_name("value").cloned();
    let typed = parts.column_by_name("typed_value").unwrap().clone();
    create_typed_variants(names.clone(), encoded, typed).unwrap()
}

/// Which rows of the column are not NULL.
fn list_values(allocator: &mut SlabAllocator, column: &ArrayRef) -> BitmapBuilder {
    let mut bits = BitmapBuilder::with_capacity(allocator, column.len());
    for row in 0..column.len() {
        bits.append_run(column.is_valid(row), 1);
    }
    bits
}

#[test]
fn creates_objects_out_of_the_columns_of_their_fields() {
    init_test_free_pool(16);
    let mut allocator = SlabAllocator::new(false);
    let documents = [
        Some(r#"{"id":7,"other":[1,{"id":2}],"user":{"name":"a"}}"#),
        Some(r#"{"id":"text","user":null}"#),
        Some(r#"{"other":{},"user":"text"}"#),
        Some(r#"{"id":null}"#),
        Some("{}"),
        Some("null"),
        Some("[1]"),
        None,
    ];
    let texts: ArrayRef = Arc::new(StringArray::from_iter(documents));
    let layout = DataType::Struct(Fields::from(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("never", DataType::Utf8View, true),
        Field::new("user", DataType::Utf8View, true),
    ]));
    let apart = shred_variant(&json_to_variant(&texts).unwrap(), &layout).unwrap();
    let names = apart.metadata_field().as_binary_view().iter();
    let names = names
        .zip(documents)
        .map(|(names, document)| names.filter(|_| document.is_some()));
    let names: ArrayRef = Arc::new(BinaryViewArray::from_iter(names));
    let others = apart.value_field();
    let field_names = ["id", "never", "user"];
    let fields = field_names.map(|field| read_field_variants(&apart, field, &names));
    let mut find_objects = || list_values(&mut allocator, apart.typed_value_field().unwrap());

    let variants = create_object_variants(
        names.clone(),
        others.cloned(),
        &field_names,
        &fields,
        find_objects(),
    );
    let only_fields = create_object_variants(names, None, &["id"], &fields[..1], find_objects());

    let expected = documents.map(|document| document.map(str::to_string));
    assert_eq!(write_variants(&variants.unwrap()), expected);
    let ids = [
        r#"{"id":7}"#,
        r#"{"id":"text"}"#,
        "{}",
        r#"{"id":null}"#,
        "{}",
    ];
    let ids = ids.map(|document| Some(document.to_string()));
    let expected = [&ids[..], &[None, None, None]].concat();
    assert_eq!(write_variants(&only_fields.unwrap()), expected);
}

/// Reads `path` out of each of the variants.
fn write_path(variants: &ArrayRef, path: &str) -> Vec<Option<String>> {
    let path = VariantPath::from_iter([VariantPathElement::field(path)]);
    write_variants(&extract_variant_path(variants, path, None).unwrap())
}

/// The bits of `are_objects`, the columns of the fields and the binary encoding can contradict each
/// other. The names are "id" and "other".
#[test]
fn joins_the_parts_of_an_object_if_one_of_them_is_missing() {
    init_test_free_pool(16);
    let mut allocator = SlabAllocator::new(false);
    let texts = [r#"{"id":1,"other":2}"#; 6];
    let texts: ArrayRef = Arc::new(StringArray::from_iter_values(texts));
    let names: ArrayRef = json_to_variant(&texts).unwrap().metadata_field().clone();
    let other: &[u8] = &[2, 1, 1, 0, 2, 12, 2];
    let number: &[u8] = &[12, 5];
    let others = [
        Some(other),
        Some(other),
        None,
        Some(number),
        None,
        Some(other),
    ];
    let others: ArrayRef = Arc::new(BinaryViewArray::from_iter(others));
    let ids = [Some(7), None, Some(7), Some(7), None, Some(7)];
    let ids: ArrayRef = Arc::new(Int64Array::from_iter(ids));
    let ids = create_typed_variants(names.clone(), None, ids).unwrap();
    let objects: ArrayRef = Arc::new(Int64Array::from_iter([
        None,
        None,
        None,
        None,
        Some(1),
        Some(1),
    ]));
    let objects = list_values(&mut allocator, &objects);

    let variants = create_object_variants(names, Some(others), &["id"], &[ids], objects).unwrap();

    let expect = |values: [Option<&str>; 6]| values.map(|value| value.map(str::to_string));
    let both = Some(r#"{"id":7,"other":2}"#);
    let documents = [
        both,
        Some(r#"{"other":2}"#),
        None,
        Some("5"),
        Some("{}"),
        both,
    ];
    assert_eq!(write_variants(&variants), expect(documents));
    let ids = [Some("7"), None, None, None, None, Some("7")];
    assert_eq!(write_path(&variants, "id"), expect(ids));
    let others = [Some("2"), Some("2"), None, None, None, Some("2")];
    assert_eq!(write_path(&variants, "other"), expect(others));
}

/// The names of the field are the same, but in a column of their own.
#[test]
fn fails_for_a_field_with_other_metadata() {
    init_test_free_pool(16);
    let mut allocator = SlabAllocator::new(false);
    let numbers: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let create_names = || Arc::new(BinaryViewArray::from_iter_values([[1, 0, 0]])) as ArrayRef;
    let field = create_typed_variants(create_names(), None, numbers.clone()).unwrap();
    let objects = list_values(&mut allocator, &numbers);

    let variants = create_object_variants(create_names(), None, &["id"], &[field], objects);

    assert!(variants.is_err());
}

#[test]
fn fails_for_two_fields_with_the_same_name() {
    init_test_free_pool(16);
    let mut allocator = SlabAllocator::new(false);
    let numbers: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let names: ArrayRef = Arc::new(BinaryViewArray::from_iter_values([[1, 0, 0]]));
    let field = create_typed_variants(names.clone(), None, numbers.clone()).unwrap();
    let objects = list_values(&mut allocator, &numbers);

    let fields = [field.clone(), field];
    let variants = create_object_variants(names, None, &["id", "id"], &fields, objects);

    assert!(variants.is_err());
}

#[test]
fn fails_for_values_that_a_variant_cannot_have() {
    let names: ArrayRef = Arc::new(BinaryViewArray::from_iter_values([[1, 0, 0]]));
    let encoded: ArrayRef = Arc::new(BinaryViewArray::from_iter_values([[0]]));
    let number: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let unsigned = cast(&number, &DataType::UInt64).unwrap();
    let field = Arc::new(Field::new("name", DataType::Int64, true));
    let object: ArrayRef = Arc::new(StructArray::from(vec![(field, number.clone())]));

    let two_values = create_typed_variants(names.clone(), Some(encoded), number);
    let unsigned = create_typed_variants(names.clone(), None, unsigned);
    let object = create_typed_variants(names, None, object);

    assert!(two_values.is_err() && unsigned.is_err() && object.is_err());
}
