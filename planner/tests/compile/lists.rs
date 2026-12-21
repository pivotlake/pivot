//! SQL list values and columns read through the planner and Parquet scan.

use crate::common::*;
use arrow_array::types::Int32Type;
use arrow_array::{ArrayRef, ListArray, RecordBatch};
use planner::catalog::Column;
use planner::types::Type;
use rstest::rstest;
use serde_json::json;
use std::sync::Arc;

fn add_list_table(planner: &TestingPlanner) {
    let lists = ListArray::from_iter_primitive::<Int32Type, _, _>([
        None,
        Some(vec![]),
        Some(vec![None]),
        Some(vec![Some(2), None, Some(3)]),
    ]);
    let batch = RecordBatch::try_from_iter([("items", Arc::new(lists) as ArrayRef)]).unwrap();
    planner.add_table_files(
        "collections",
        vec![Column {
            name: "items".into(),
            col_type: Type::List(Box::new(Type::Int32)),
        }],
        &[batch],
    );
}

#[rstest]
fn typed_list_literals_preserve_nested_nulls_and_empty_children(
    mut testing_planner: TestingPlanner,
) {
    let rows = run(
        &mut testing_planner,
        "SELECT [[1, NULL], NULL, [], [2, 3]]::INTEGER[][] AS matrix, []::VARCHAR[] AS labels",
    );

    assert_eq!(
        rows,
        [json!({"matrix": [[1, null], null, [], [2, 3]], "labels": []})]
    );
}

#[rstest]
fn empty_and_null_only_literals_preserve_their_shapes(mut testing_planner: TestingPlanner) {
    let batches = run_batches(
        &mut testing_planner,
        "SELECT [] AS empty_items, [NULL] AS null_item, NULL::INTEGER[] AS absent",
    );

    let list_type = planner::types::physical_arrow_type(&Type::List(Box::new(Type::Int32)));
    for column in batches[0].columns() {
        assert_eq!(column.data_type(), &list_type);
    }
    assert_eq!(batches[0].column(2).null_count(), 1);
    assert_eq!(
        batches_to_json(&batches),
        [json!({"empty_items": [], "null_item": [null]})]
    );
}

#[rstest]
fn list_cast_parses_one_json_array_per_input_row(mut testing_planner: TestingPlanner) {
    let rows = run(
        &mut testing_planner,
        "SELECT s::INTEGER[] AS samples FROM (VALUES ('[1,null,3]'), ('[]')) AS t(s) ORDER BY length(samples)",
    );

    assert_eq!(
        rows,
        [json!({"samples": []}), json!({"samples": [1, null, 3]})]
    );
}

#[rstest]
fn a_malformed_list_literal_is_rejected_before_execution(mut testing_planner: TestingPlanner) {
    let error = testing_planner
        .plan("SELECT '[] []'::INTEGER[]")
        .expect_err("two arrays in one field");

    assert!(error.to_string().contains("one JSON array"), "{error}");
}

#[rstest]
fn list_constants_are_repeated_for_each_input_row(mut testing_planner: TestingPlanner) {
    let rows = run(
        &mut testing_planner,
        "SELECT '[1,null]'::INTEGER[] AS items, array_length([1, NULL]) AS n
         FROM example_table WHERE a <= 2",
    );

    assert_eq!(rows, vec![json!({"items": [1, null], "n": 2}); 2]);
}

#[rstest]
fn list_constructors_interleave_columns_and_constants_by_row(mut testing_planner: TestingPlanner) {
    let rows = run(
        &mut testing_planner,
        "SELECT [a, NULL, b] AS items, [[a], [b, 7]] AS groups FROM example_table WHERE a <= 2 ORDER BY a",
    );

    assert_eq!(
        rows,
        [
            json!({"items": [1, null, 10], "groups": [[1], [10, 7]]}),
            json!({"items": [2, null, 20], "groups": [[2], [20, 7]]}),
        ]
    );
}

#[rstest]
fn list_lengths_count_null_elements_and_skip_null_rows(mut testing_planner: TestingPlanner) {
    add_list_table(&testing_planner);

    let rows = run(
        &mut testing_planner,
        "SELECT items, length(items) AS n FROM collections WHERE items IS NOT NULL ORDER BY n",
    );

    assert_eq!(
        rows,
        [
            json!({"items": [], "n": 0}),
            json!({"items": [null], "n": 1}),
            json!({"items": [2, null, 3], "n": 3}),
        ]
    );
}

#[rstest]
fn a_list_can_be_counted_and_its_elements_can_be_widened(mut testing_planner: TestingPlanner) {
    add_list_table(&testing_planner);

    let count = run(
        &mut testing_planner,
        "SELECT count(items) AS n FROM collections",
    );
    let rows = run(
        &mut testing_planner,
        "SELECT items::BIGINT[] AS items FROM collections WHERE len(items) = 3",
    );

    assert_eq!(count, [json!({"n": 3})]);
    assert_eq!(rows, [json!({"items": [2, null, 3]})]);
}

#[rstest]
#[case("SELECT * FROM collections WHERE items = [2, 3]")]
#[case("SELECT min(items) FROM collections")]
#[case("SELECT items FROM collections ORDER BY items")]
#[case("SELECT items FROM collections GROUP BY items")]
#[case("SELECT count(DISTINCT items) FROM collections")]
#[case("SELECT row_number() OVER (PARTITION BY items) FROM collections")]
#[case("SELECT contains(items, 3) FROM collections")]
#[case("SELECT [['{}'::VARIANT]]")]
fn unsupported_whole_list_operations_fail_during_planning(
    mut testing_planner: TestingPlanner,
    #[case] sql: &str,
) {
    add_list_table(&testing_planner);

    let error = testing_planner
        .plan(sql)
        .expect_err("unsupported operation")
        .to_string();

    assert!(error.contains("LIST"), "{error}");
}
