//! Operators that take batches which hold the same variant column in different ways.

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Fields};
use dispatch::arrays::variant::unshred_batch_variants;
use dispatch::{
    Dispatch, JoinKind, JoinSpec, OrderBy, RangeCompare, RangeJoinSpec, RecordBatchOperatorSpec,
    values_input,
};
use parquet_variant_compute::{VariantArray, json_to_variant, shred_variant};
use parquet_variant_json::VariantToJson;
use planner::types::Type;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column_type::create_field;
use std::ops::Range;
use std::sync::Arc;

const BATCH_ROWS: i64 = 100;

/// The document of a row, or `None` for a row without one.
fn write_document(row: i64) -> Option<String> {
    (row % 9 != 0).then(|| format!(r#"{{"name":"row {row}","row":{row}}}"#))
}

/// Rows with a number and a document. Every second batch has a column of its own for the numbers
/// in the documents.
fn create_batches(rows: Range<i64>) -> Vec<RecordBatch> {
    let starts = rows.clone().step_by(BATCH_ROWS as usize);
    let batches = starts.enumerate().map(|(batch, start)| {
        let rows = start..(start + BATCH_ROWS).min(rows.end);
        let text: ArrayRef = Arc::new(StringArray::from_iter(rows.clone().map(write_document)));
        let mut documents = json_to_variant(&text).unwrap();
        if batch % 2 == 1 {
            let number = Field::new("row", DataType::Int64, true);
            let layout = DataType::Struct(Fields::from(vec![number]));
            documents = shred_variant(&documents, &layout).unwrap();
        }
        let numbers: ArrayRef = Arc::new(Int64Array::from_iter_values(rows));
        let documents: ArrayRef = Arc::new(documents.into_inner());
        RecordBatch::try_from_iter_with_nullable([
            ("number", numbers, true),
            ("document", documents, true),
        ])
        .unwrap()
    });
    batches.collect()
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
