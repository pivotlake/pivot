//! Counts log rows by service with a proved chain.

mod common;
mod planning;

use arrow_array::{ArrayRef, RecordBatch, StringViewArray, TimestampMicrosecondArray};
use common::sort_rows;
use planning::run_both_ways;
use sql_semantics::examples::log_counts::answer_plan::PROVED_PLAN;
use sql_semantics::proved_plan::Error;
use std::sync::Arc;

/// Log rows with one second between each. Every eleventh has no service, and every
/// thirteenth no time.
fn create_log_rows(row_count: usize) -> RecordBatch {
    let rows = 0..row_count as i64;
    let times = rows
        .clone()
        .map(|row| (row % 13 != 0).then_some(row * 1_000_000));
    let services = rows.clone().map(|row| {
        (row % 11 != 0).then(|| match row % 4 {
            0 => format!("instance {}", row % 5_000),
            other => format!("service {other}"),
        })
    });
    let messages = rows.map(|row| format!("message {row}"));
    RecordBatch::try_from_iter([
        (
            "message",
            Arc::new(StringViewArray::from_iter_values(messages)) as ArrayRef,
        ),
        ("service", Arc::new(StringViewArray::from_iter(services))),
        (
            "time",
            Arc::new(TimestampMicrosecondArray::from_iter(times)),
        ),
    ])
    .unwrap()
}

fn count_by_service(start: &str, end: &str) -> String {
    format!(
        "SELECT service, count(*) FROM logs
        WHERE time >= TIMESTAMP '{start}' AND time < TIMESTAMP '{end}' GROUP BY service"
    )
}

#[test]
fn counts_the_rows_of_each_service() {
    let rows = create_log_rows(500_000);
    let sql = count_by_service("1970-01-02", "1970-01-05");

    let (expected, answer) = run_both_ways(&PROVED_PLAN, &rows, &sql);

    let expected = sort_rows(&expected);
    assert!(expected.num_rows() > 1_000);
    assert_eq!(sort_rows(&answer.unwrap()).columns(), expected.columns());
}

#[test]
fn returns_no_service_if_no_row_is_in_the_range() {
    let rows = create_log_rows(100_000);
    let sql = count_by_service("1980-01-01", "1980-01-02");

    let (expected, answer) = run_both_ways(&PROVED_PLAN, &rows, &sql);

    assert_eq!(count_rows(&expected), 0);
    assert_eq!(count_rows(&answer.unwrap()), 0);
}

#[test]
fn refuses_to_count_something_else() {
    let rows = create_log_rows(1_000);
    let sql = "SELECT service, count(message) FROM logs GROUP BY service";

    let (_, answer) = run_both_ways(&PROVED_PLAN, &rows, sql);

    assert!(matches!(answer, Err(Error::OtherOutput)));
}

fn count_rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}
