//! Sums up the durations of requests over time with a proved chain.

mod common;
mod planning;

use arrow_array::{Array, ArrayRef, Int32Array, RecordBatch, TimestampMicrosecondArray};
use common::sort_rows;
use dispatch::Dispatch;
use planning::{plan, run_both_ways};
use sql_semantics::examples::latency_over_time::answer_plan::PROVED_PLAN;
use std::sync::Arc;

/// Requests with one second between each. Every thirteenth has no time. Those of every
/// third hour have no duration, and neither has every seventh.
fn create_requests(row_count: usize) -> RecordBatch {
    let rows = 0..row_count as i64;
    let times = rows
        .clone()
        .map(|row| (row % 13 != 0).then_some(row * 1_000_000 - 200_000_000_000));
    let has_duration = |row: i64| row % 7 != 0 && row / 3600 % 3 != 0;
    let durations = rows.map(|row| has_duration(row).then_some((row * 7919 % 10_007) as i32 - 50));
    RecordBatch::try_from_iter([
        (
            "duration",
            Arc::new(Int32Array::from_iter(durations)) as ArrayRef,
        ),
        (
            "time",
            Arc::new(TimestampMicrosecondArray::from_iter(times)),
        ),
    ])
    .unwrap()
}

fn sum_over_time(width: &str, start: &str, end: &str) -> String {
    format!(
        "SELECT time_bucket(INTERVAL '{width}', time) AS bucket,
            sum(duration), min(duration), max(duration)
        FROM requests
        WHERE time >= TIMESTAMP '{start}' AND time < TIMESTAMP '{end}' GROUP BY bucket"
    )
}

#[test]
fn sums_up_every_bucket_of_any_width() {
    let requests = create_requests(500_000);
    let five_minutes = sum_over_time("5 minutes", "1969-12-31 03:01:07", "1970-01-03");
    let three_days = sum_over_time("3 days", "1969-12-01", "1970-02-01");

    let (expected, answer) = run_both_ways(&PROVED_PLAN, &[("requests", &requests)], &five_minutes);
    let (expected_days, answer_days) =
        run_both_ways(&PROVED_PLAN, &[("requests", &requests)], &three_days);

    let expected = sort_rows(&expected);
    assert!(expected.num_rows() > 500);
    assert!(expected.column(1).null_count() > 0);
    assert_eq!(sort_rows(&answer.unwrap()).columns(), expected.columns());
    let expected_days = sort_rows(&expected_days);
    assert!(expected_days.num_rows() > 1);
    assert_eq!(
        sort_rows(&answer_days.unwrap()).columns(),
        expected_days.columns()
    );
}

#[test]
fn fails_if_the_range_has_too_many_buckets() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let sql = sum_over_time("1 millisecond", "1969-12-31", "1970-01-03");
    let (_directories, _, plan) = plan(&dispatch, &[("requests", &create_requests(500_000))], &sql);

    let answer = PROVED_PLAN.create_chain_for(&plan, dispatch.dispatcher());
    let batches = answer.unwrap().collect();

    let message = batches.unwrap_err().to_string();
    assert!(message.contains("too many buckets"), "{message}");
    dispatch.exit();
}
