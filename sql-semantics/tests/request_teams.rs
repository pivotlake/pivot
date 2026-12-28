//! Returns the team behind each request with a proved join.

mod common;
mod planning;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringViewArray};
use planning::run_both_ways;
use sql_semantics::examples::request_teams::answer_plan::PROVED_PLAN;
use sql_semantics::examples::request_teams::skip_requests;
use sql_semantics::proved_plan::Error;
use std::sync::Arc;

const FIND_TEAMS: &str = "SELECT requests.id, services.team FROM requests
    JOIN services ON requests.service = services.id";

/// Requests to 5,000 services, of which every seventeenth names none.
fn create_requests(row_count: usize) -> RecordBatch {
    let ids = 0..row_count as i64;
    let services = ids
        .clone()
        .map(|id| (id % 17 != 0).then_some(id * 31 % 5_000));
    let columns: [(&str, ArrayRef); 2] = [
        ("id", Arc::new(Int64Array::from_iter_values(ids))),
        ("service", Arc::new(Int64Array::from_iter(services))),
    ];
    RecordBatch::try_from_iter(columns).unwrap()
}

/// 4,000 services. Some have no team, some have two, and one has no id.
fn create_services() -> RecordBatch {
    let ids = (0..4_000_i64).chain((0..100).map(|i| i * 40)).map(Some);
    let ids = ids.chain([None]);
    let teams = (0..4_101).map(|row| (row % 13 != 0).then(|| format!("team-{}", row % 97)));
    let columns: [(&str, ArrayRef); 2] = [
        ("id", Arc::new(Int64Array::from_iter(ids))),
        ("team", Arc::new(StringViewArray::from_iter(teams))),
    ];
    RecordBatch::try_from_iter(columns).unwrap()
}

fn list_rows(batches: &[RecordBatch]) -> Vec<(i64, Option<String>)> {
    let mut rows = Vec::new();
    for batch in batches {
        let ids = batch.column(0).as_primitive::<Int64Type>().values();
        let teams = batch.column(1).as_string_view().iter();
        let teams = teams.map(|team| team.map(str::to_string));
        rows.extend(ids.iter().copied().zip(teams));
    }
    rows.sort();
    rows
}

#[test]
fn returns_every_team_of_each_request() {
    let requests = create_requests(500_000);
    let services = create_services();
    let tables = [("requests", &requests), ("services", &services)];

    let (expected, answer) = run_both_ways(&PROVED_PLAN, &tables, FIND_TEAMS);
    let (_, joined) = run_both_ways(&skip_requests::PROVED_PLAN, &tables, FIND_TEAMS);

    let expected = list_rows(&expected);
    assert!(expected.len() > 300_000);
    assert!(expected.iter().any(|(_, team)| team.is_none()));
    assert!(expected.windows(2).any(|rows| rows[0].0 == rows[1].0));
    assert!(list_rows(&answer.unwrap()) == expected);
    assert!(list_rows(&joined.unwrap()) == expected);
}

#[test]
fn returns_nothing_if_no_service_matches() {
    let requests = create_requests(1_000);
    let services = create_services().slice(4_100, 1);
    let tables = [("requests", &requests), ("services", &services)];

    let (expected, answer) = run_both_ways(&PROVED_PLAN, &tables, FIND_TEAMS);
    let (_, joined) = run_both_ways(&skip_requests::PROVED_PLAN, &tables, FIND_TEAMS);

    assert!(list_rows(&expected).is_empty());
    assert!(list_rows(&answer.unwrap()).is_empty());
    assert!(list_rows(&joined.unwrap()).is_empty());
}

#[test]
fn refuses_other_joins() {
    let requests = create_requests(1_000);
    let services = create_services();
    let tables = [("requests", &requests), ("services", &services)];

    let (_, on_other_columns) = run_both_ways(
        &PROVED_PLAN,
        &tables,
        &FIND_TEAMS.replace("requests.service =", "requests.id ="),
    );
    let (_, outer) = run_both_ways(
        &PROVED_PLAN,
        &tables,
        &FIND_TEAMS.replace("JOIN", "LEFT JOIN"),
    );

    assert!(matches!(on_other_columns, Err(Error::OtherOutput)));
    assert!(matches!(outer, Err(Error::OtherOutput)));
}
