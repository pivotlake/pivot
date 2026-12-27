//! Returns the slowest requests in order, with a proved chain that leaves out row groups.

mod common;
mod planning;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use common::join_batches;
use planning::run_both_ways;
use sql_semantics::examples::slowest_requests::answer_plan::PROVED_PLAN;
use sql_semantics::proved_plan::Error;
use std::sync::Arc;

/// Later requests are slower, and many are as slow as others. Some have no latency.
fn create_requests(row_count: i64) -> RecordBatch {
    let ids = Int64Array::from_iter_values((0..row_count).map(|row| row * 7_919 % row_count));
    let latency = |row: i64| (row % 13 != 0).then_some(row / 1_000 * 50 + row * 31 % 40);
    let latencies = Int64Array::from_iter((0..row_count).map(latency));
    let columns: [(_, ArrayRef, _); 2] = [
        ("id", Arc::new(ids), true),
        ("latency", Arc::new(latencies), true),
    ];
    RecordBatch::try_from_iter_with_nullable(columns).unwrap()
}

#[test]
fn returns_any_page_in_the_order_of_the_plan() {
    let requests = create_requests(500_000);

    for (page, row_count) in [
        ("LIMIT 10", 10),
        ("LIMIT 100 OFFSET 30", 100),
        ("LIMIT 5 OFFSET 900000", 0),
        ("LIMIT 2000 OFFSET 499000", 1_000),
    ] {
        let sql = format!("SELECT id, latency FROM requests ORDER BY latency DESC, id {page}");
        let (expected, answer) = run_both_ways(&PROVED_PLAN, &[("requests", &requests)], &sql);

        let expected = join_batches(&expected);
        assert_eq!(expected.num_rows(), row_count, "{page}");
        assert_eq!(join_batches(&answer.unwrap()).columns(), expected.columns());
    }
}

#[test]
fn refuses_null_as_the_slowest() {
    let requests = create_requests(1_000);
    let sql = "SELECT id, latency FROM requests ORDER BY latency DESC NULLS FIRST, id LIMIT 10";

    let (_, answer) = run_both_ways(&PROVED_PLAN, &[("requests", &requests)], sql);

    assert!(matches!(answer, Err(Error::OtherOutput)));
}
