//! Finds rows by a number in their documents with a proved chain.

mod common;
mod planning;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use common::sort_rows;
use parquet_variant_compute::json_to_variant;
use planning::run_both_ways;
use sql_semantics::examples::document_rows::answer_plan::PROVED_PLAN;
use std::sync::Arc;

/// Every seventh row has no document, and every eleventh document no number.
fn create_documents(row_count: i64) -> RecordBatch {
    let write_document = |row: i64| match row {
        _ if row % 7 == 0 => None,
        _ if row % 11 == 0 => Some(r#"{"name": "no row"}"#.to_string()),
        _ => Some(format!(r#"{{"row": {}}}"#, row % 1_000)),
    };
    let text = StringArray::from_iter((0..row_count).map(write_document));
    let documents = json_to_variant(&(Arc::new(text) as ArrayRef)).unwrap();
    let fields = vec![
        Field::new("number", DataType::Int64, true),
        documents.field("document"),
    ];
    let numbers = Int64Array::from_iter_values(0..row_count);
    RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        vec![Arc::new(numbers), Arc::new(documents.into_inner())],
    )
    .unwrap()
}

#[test]
fn returns_the_rows_whose_document_has_the_number() {
    let documents = create_documents(250_000);
    let sql = "SELECT number, CAST(document->'row' AS BIGINT) AS document_row
        FROM documents WHERE CAST(document->'row' AS BIGINT) = 321";

    let (expected, answer) = run_both_ways(&PROVED_PLAN, &[("documents", &documents)], sql);

    let expected = sort_rows(&expected);
    assert!(expected.num_rows() > 100);
    assert_eq!(sort_rows(&answer.unwrap()).columns(), expected.columns());
}
