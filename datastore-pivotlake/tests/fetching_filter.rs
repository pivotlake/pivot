//! A scan that applies a filter's conditions while it reads: it emits the
//! rows a filter above an ordinary scan would, with every column.

mod common;

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, Scalar, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use tempfile::TempDir;

use common::*;
use dispatch::Projection;
use parquet_engine::{
    FetchingFilterPlan, ParquetTable, ScanEqualityPredicate, table_input_with_fetching_filter,
};
use planner::expression::{Compare, CompareType, Expression, Ref};
use planner::types::Type;

const ROWS: i64 = 10_000;
const ROWS_PER_ROW_GROUP: usize = 1_000;

/// A table of `row_count` rows in row groups of `rows_per_row_group`: `id`
/// counts up from 0, `name` is `name-<id>`, and `bucket` is `id % 10`.
fn table_of_ids_names_and_buckets(
    dispatch: &DispatchGuard,
    row_count: i64,
    rows_per_row_group: usize,
) -> (TempDir, Arc<ParquetTable>) {
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8View, false),
            Field::new("bucket", DataType::Utf8View, false),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(0..row_count)),
            Arc::new(StringViewArray::from_iter_values(
                (0..row_count).map(|id| format!("name-{id}")),
            )),
            Arc::new(StringViewArray::from_iter_values(
                (0..row_count).map(|id| format!("bucket-{}", id % 10)),
            )),
        ],
    )
    .unwrap();
    let dir = TempDir::new().unwrap();
    let file = std::fs::File::create(dir.path().join("data.parquet")).unwrap();
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(rows_per_row_group))
        .build();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let table = parquet_table_from_dir(dispatch, dir.path());
    (dir, table)
}

fn compare_id(compare_type: CompareType, id: i64) -> Expression {
    let constant: ArrayRef = Arc::new(Int64Array::from(vec![id]));
    compare_column(0, Type::Int64, compare_type, constant)
}

fn bucket_is(bucket: &str) -> Expression {
    let constant: ArrayRef = Arc::new(StringViewArray::from(vec![bucket]));
    compare_column(2, Type::Utf8, CompareType::Equal, constant)
}

fn compare_column(
    column_idx: usize,
    return_type: Type,
    compare_type: CompareType,
    constant: ArrayRef,
) -> Expression {
    Expression::Compare(Compare {
        left: Box::new(Expression::Ref(Ref {
            column_idx,
            return_type,
            name: None,
        })),
        right: Box::new(Expression::Constant(Scalar::new(constant))),
        compare_type,
        return_type: Type::Boolean,
    })
}

/// The `(id, name)` of every row a scan of all three columns emits for
/// `conditions`, in the order of the ids.
fn scan_ids_and_names(
    dispatch: &DispatchGuard,
    table: &Arc<ParquetTable>,
    conditions: &[Expression],
) -> Vec<(i64, String)> {
    let plan = FetchingFilterPlan::try_new(table, &Projection::all(3), conditions).unwrap();
    let batches = table_input_with_fetching_filter(dispatch, plan, None, Arc::default())
        .collect()
        .unwrap();
    let mut rows: Vec<(i64, String)> = collect_i64s(&batches, 0)
        .into_iter()
        .zip(collect_strings(&batches, 1))
        .collect();
    rows.sort_unstable();
    rows
}

#[test]
fn the_few_rows_that_pass_come_with_the_columns_no_condition_reads() {
    let dispatch = dispatch(4);
    let (_dir, table) = table_of_ids_names_and_buckets(&dispatch, ROWS, ROWS_PER_ROW_GROUP);

    let rows = scan_ids_and_names(&dispatch, &table, &[compare_id(CompareType::Equal, 4_321)]);

    assert_eq!(rows, [(4_321, "name-4321".to_string())]);
}

#[test]
fn a_condition_most_rows_pass_emits_each_of_them_once() {
    let dispatch = dispatch(4);
    let (_dir, table) = table_of_ids_names_and_buckets(&dispatch, ROWS, ROWS_PER_ROW_GROUP);

    let rows = scan_ids_and_names(
        &dispatch,
        &table,
        &[compare_id(CompareType::GreaterEqual, 10)],
    );

    let expected: Vec<(i64, String)> = (10..ROWS).map(|id| (id, format!("name-{id}"))).collect();
    assert_eq!(rows, expected);
}

#[test]
fn the_rows_that_pass_in_a_large_row_group_come_with_their_other_columns() {
    let dispatch = dispatch(4);
    let (_dir, table) = table_of_ids_names_and_buckets(&dispatch, 300_000, 300_000);

    let rows = scan_ids_and_names(
        &dispatch,
        &table,
        &[compare_id(CompareType::GreaterEqual, 10)],
    );

    let expected: Vec<(i64, String)> = (10..300_000).map(|id| (id, format!("name-{id}"))).collect();
    assert_eq!(rows, expected);
}

#[test]
fn a_row_must_pass_the_conditions_of_every_read() {
    let dispatch = dispatch(4);
    let (_dir, table) = table_of_ids_names_and_buckets(&dispatch, ROWS, ROWS_PER_ROW_GROUP);

    let rows = scan_ids_and_names(
        &dispatch,
        &table,
        &[bucket_is("bucket-7"), compare_id(CompareType::Less, 30)],
    );

    assert_eq!(
        rows,
        [
            (7, "name-7".to_string()),
            (17, "name-17".to_string()),
            (27, "name-27".to_string())
        ]
    );
}

#[test]
fn a_row_must_pass_every_condition_on_the_same_column() {
    let dispatch = dispatch(4);
    let (_dir, table) = table_of_ids_names_and_buckets(&dispatch, ROWS, ROWS_PER_ROW_GROUP);
    let name_5: ArrayRef = Arc::new(StringViewArray::from(vec!["name-5"]));
    let name_7: ArrayRef = Arc::new(StringViewArray::from(vec!["name-7"]));

    let rows = scan_ids_and_names(
        &dispatch,
        &table,
        &[
            compare_column(1, Type::Utf8, CompareType::Greater, name_5),
            compare_column(1, Type::Utf8, CompareType::Less, name_7),
        ],
    );

    let names = (0..ROWS).map(|id| (id, format!("name-{id}")));
    let expected: Vec<(i64, String)> = names
        .filter(|(_, name)| name.as_str() > "name-5" && name.as_str() < "name-7")
        .collect();
    assert_eq!(rows, expected);
}

#[test]
fn a_scan_of_pages_an_earlier_scan_left_in_memory_emits_the_same_rows() {
    let dispatch = dispatch(4);
    let (_dir, table) = table_of_ids_names_and_buckets(&dispatch, ROWS, ROWS_PER_ROW_GROUP);
    let conditions = [bucket_is("bucket-3"), compare_id(CompareType::Less, 20)];
    let first_scan = scan_ids_and_names(&dispatch, &table, &conditions);

    let second_scan = scan_ids_and_names(&dispatch, &table, &conditions);

    assert_eq!(
        first_scan,
        [(3, "name-3".to_string()), (13, "name-13".to_string())]
    );
    assert_eq!(second_scan, first_scan);
}

#[test]
fn a_condition_no_row_passes_emits_nothing() {
    let dispatch = dispatch(4);
    let (_dir, table) = table_of_ids_names_and_buckets(&dispatch, ROWS, ROWS_PER_ROW_GROUP);

    let rows = scan_ids_and_names(&dispatch, &table, &[compare_id(CompareType::Less, 0)]);

    assert!(rows.is_empty());
}

#[test]
fn row_groups_a_dictionary_rules_out_emit_nothing() {
    let dispatch = dispatch(4);
    let (_dir, table) = table_of_ids_names_and_buckets(&dispatch, ROWS, ROWS_PER_ROW_GROUP);
    let absent_bucket: ArrayRef = Arc::new(StringViewArray::from(vec!["bucket-absent"]));
    let eq_predicates = vec![ScanEqualityPredicate {
        column_idx: 2,
        path: Vec::new(),
        value: Scalar::new(absent_bucket),
    }];
    let conditions = [bucket_is("bucket-absent")];
    let plan = FetchingFilterPlan::try_new(&table, &Projection::all(3), &conditions).unwrap();

    let batches = table_input_with_fetching_filter(&dispatch, plan, None, Arc::new(eq_predicates))
        .collect()
        .unwrap();

    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
}

#[test]
fn a_limit_above_the_scan_stops_it_early() {
    let dispatch = dispatch(4);
    let (_dir, table) = table_of_ids_names_and_buckets(&dispatch, ROWS, ROWS_PER_ROW_GROUP);
    let conditions = [compare_id(CompareType::GreaterEqual, 0)];
    let plan = FetchingFilterPlan::try_new(&table, &Projection::all(3), &conditions).unwrap();

    let batches = table_input_with_fetching_filter(&dispatch, plan, None, Arc::default())
        .limit(5, 0)
        .collect()
        .unwrap();

    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 5);
}

#[test]
fn conditions_that_read_every_emitted_column_together_are_left_to_a_filter_above() {
    let dispatch = dispatch(1);
    let (_dir, table) = table_of_ids_names_and_buckets(&dispatch, ROWS, ROWS_PER_ROW_GROUP);
    let conditions = [compare_id(CompareType::Equal, 1)];

    let plan = FetchingFilterPlan::try_new(&table, &Projection::columns([0]), &conditions);

    assert!(plan.is_none());
}
