//! End-to-end tests for live stats: after `SET live_stats_interval_ms`, the
//! server sends notices about a statement while it runs: what its planning
//! reports, its operators, and then every worker's per-operator counters and
//! each custom stat an operator reports.

mod common;

use common::{Conn, RawConn, conn, select_rows, server_port};
use rstest::rstest;

/// What every live-stats notice's message starts with; the rest is one
/// message as JSON.
const LIVE_STATS_NOTICE_PREFIX: &str = "live_stats: ";

/// Run `statements` in order on one fresh connection and return every message
/// the server sent for the last of them.
async fn run_on_one_connection(statements: &'static [&'static str]) -> Vec<(u8, Vec<u8>)> {
    let port = server_port();
    tokio::task::spawn_blocking(move || {
        let mut raw = RawConn::connect(port);
        let mut last_response = Vec::new();
        for statement in statements {
            raw.query(statement);
            last_response = raw.read_until_ready();
        }
        last_response
    })
    .await
    .unwrap()
}

/// The live-stats messages among `messages`, in the order they were sent: the
/// JSON of each notice whose message field starts with
/// [`LIVE_STATS_NOTICE_PREFIX`]. A notice's payload is a list of fields, each
/// a type byte and a NUL-terminated string; `M` is the message.
fn parse_live_stats(messages: &[(u8, Vec<u8>)]) -> Vec<serde_json::Value> {
    messages
        .iter()
        .filter(|(kind, _)| *kind == b'N')
        .filter_map(|(_, payload)| {
            payload.split(|byte| *byte == 0).find_map(|field| {
                let message = std::str::from_utf8(field.strip_prefix(b"M")?).unwrap();
                let json = message.strip_prefix(LIVE_STATS_NOTICE_PREFIX)?;
                Some(serde_json::from_str(json).unwrap())
            })
        })
        .collect()
}

/// The operators of the statement's dataflow, as its description among
/// `live_stats` lists them. The stats a scan's planning reports are sent
/// before it.
fn find_described_operators(live_stats: &[serde_json::Value]) -> &Vec<serde_json::Value> {
    live_stats
        .iter()
        .find(|message| message["type"] == "operators_description")
        .unwrap()["operators"]
        .as_array()
        .unwrap()
}

/// The custom stats among `live_stats`.
fn custom_stats(live_stats: &[serde_json::Value]) -> Vec<serde_json::Value> {
    live_stats
        .iter()
        .filter(|message| message["type"] == "custom_stat")
        .cloned()
        .collect()
}

#[rstest]
#[awt]
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_with_live_stats_on_names_the_row_group_it_fetched(#[future] conn: Conn) {
    conn.simple_query("CREATE TABLE live_stats_scanned (id BIGINT)")
        .await
        .unwrap();
    conn.simple_query("INSERT INTO live_stats_scanned VALUES (1), (2), (3)")
        .await
        .unwrap();

    let response = run_on_one_connection(&[
        "SET live_stats_interval_ms = 1",
        "SELECT id FROM live_stats_scanned",
    ])
    .await;

    let fetched: Vec<serde_json::Value> = custom_stats(&parse_live_stats(&response))
        .into_iter()
        .filter(|stat| stat["name"] == "row_group_read" || stat["name"] == "row_group_from_memory")
        .collect();
    assert_eq!(fetched.len(), 1);
    assert_eq!(fetched[0]["operator"], 0);
    assert_eq!(fetched[0]["value"]["row_group"], 0);
    assert!(
        fetched[0]["value"]["file"]
            .as_str()
            .unwrap()
            .ends_with(".parquet")
    );
}

#[rstest]
#[awt]
#[tokio::test(flavor = "multi_thread")]
async fn a_dataflows_operators_and_their_inputs_are_described_before_any_workers_counters(
    #[future] conn: Conn,
) {
    conn.simple_query("CREATE TABLE live_stats_operators (id BIGINT)")
        .await
        .unwrap();
    conn.simple_query("INSERT INTO live_stats_operators VALUES (1)")
        .await
        .unwrap();

    let response = run_on_one_connection(&[
        "SET live_stats_interval_ms = 1",
        "SELECT id FROM live_stats_operators",
    ])
    .await;

    let live_stats = parse_live_stats(&response);
    let find_first = |message_type: &str| {
        live_stats
            .iter()
            .position(|message| message["type"] == message_type)
            .unwrap()
    };
    assert!(find_first("operators_description") < find_first("statistics"));
    let operators = find_described_operators(&live_stats);
    assert_eq!(operators[0]["name"], "RowGroupFetcher");
    assert_eq!(operators[0]["inputs"], serde_json::json!([]));
    assert_eq!(operators[1]["inputs"], serde_json::json!([0]));
}

#[rstest]
#[awt]
#[tokio::test(flavor = "multi_thread")]
async fn a_filter_over_a_table_scan_is_applied_by_the_scan(#[future] conn: Conn) {
    conn.simple_query("CREATE TABLE scan_applies_filter (id BIGINT, name VARCHAR)")
        .await
        .unwrap();
    conn.simple_query("INSERT INTO scan_applies_filter VALUES (1, 'a'), (2, 'b')")
        .await
        .unwrap();

    let response = run_on_one_connection(&[
        "SET live_stats_interval_ms = 1",
        "SELECT name FROM scan_applies_filter WHERE id = 2",
    ])
    .await;

    let live_stats = parse_live_stats(&response);
    let operator_names: Vec<&str> = find_described_operators(&live_stats)
        .iter()
        .map(|operator| operator["name"].as_str().unwrap())
        .collect();
    assert!(operator_names.contains(&"FetchingFilter"));
    assert!(!operator_names.contains(&"Filter"));
}

#[rstest]
#[awt]
#[tokio::test(flavor = "multi_thread")]
async fn a_statements_plan_is_described_before_the_operators_created_for_its_nodes(
    #[future] conn: Conn,
) {
    conn.simple_query("CREATE TABLE live_stats_planned (id BIGINT)")
        .await
        .unwrap();
    conn.simple_query("INSERT INTO live_stats_planned VALUES (1), (2)")
        .await
        .unwrap();

    let response = run_on_one_connection(&[
        "SET live_stats_interval_ms = 1",
        "SELECT id FROM live_stats_planned WHERE id > 1",
    ])
    .await;

    let live_stats = parse_live_stats(&response);
    assert_eq!(live_stats[0]["type"], "plan_description");
    let plan_nodes = live_stats[0]["nodes"].as_array().unwrap();
    assert_eq!(plan_nodes[0]["plan_node"], 0);
    assert_eq!(plan_nodes[0]["inputs"], serde_json::json!([1]));
    assert_eq!(plan_nodes.last().unwrap()["inputs"], serde_json::json!([]));
    let scan_operator = &find_described_operators(&live_stats)[0];
    assert_eq!(scan_operator["plan_node"], plan_nodes.len() - 1);
}

#[rstest]
#[awt]
#[tokio::test(flavor = "multi_thread")]
async fn a_group_by_is_described_by_its_own_name(#[future] conn: Conn) {
    conn.simple_query("CREATE TABLE live_stats_grouped (id BIGINT)")
        .await
        .unwrap();
    conn.simple_query("INSERT INTO live_stats_grouped VALUES (1), (2)")
        .await
        .unwrap();

    let response = run_on_one_connection(&[
        "SET live_stats_interval_ms = 1",
        "SELECT id, count(*) FROM live_stats_grouped GROUP BY id",
    ])
    .await;

    let live_stats = parse_live_stats(&response);
    let operator_names: Vec<&str> = find_described_operators(&live_stats)
        .iter()
        .map(|operator| operator["name"].as_str().unwrap())
        .collect();
    assert!(operator_names.contains(&"Group"), "{operator_names:?}");
    assert!(
        !operator_names.contains(&"PipelineBreaker"),
        "{operator_names:?}"
    );
}

#[rstest]
#[awt]
#[tokio::test(flavor = "multi_thread")]
async fn explain_analyze_returns_the_plan_with_the_rows_each_node_produced(#[future] conn: Conn) {
    conn.simple_query("CREATE TABLE explain_analyzed (id BIGINT)")
        .await
        .unwrap();
    conn.simple_query("INSERT INTO explain_analyzed VALUES (1), (2), (2)")
        .await
        .unwrap();

    let analyzed_plan: Vec<String> = select_rows(
        &conn,
        "EXPLAIN ANALYZE SELECT id, count(*) FROM explain_analyzed GROUP BY id",
    )
    .await
    .into_iter()
    .map(|row| row[0].clone().unwrap())
    .collect();

    let find_line = |start: &str| {
        analyzed_plan
            .iter()
            .find(|line| line.trim_start().starts_with(start))
            .unwrap_or_else(|| panic!("no line starts with {start}: {analyzed_plan:#?}"))
    };
    assert!(
        find_line("Input(").contains("(rows=3 cpu="),
        "{analyzed_plan:#?}"
    );
    assert!(
        find_line("Aggregate(").contains("(rows=2 cpu="),
        "{analyzed_plan:#?}"
    );
    assert!(
        find_line("files in table: 1, files selected: 1")
            .contains("row groups in selected files: 1"),
        "{analyzed_plan:#?}"
    );
    assert!(
        find_line("Execution Time:").ends_with(" ms"),
        "{analyzed_plan:#?}"
    );
}

#[rstest]
#[awt]
#[tokio::test(flavor = "multi_thread")]
async fn explain_analyze_shows_how_many_of_a_tables_files_a_filtered_scan_selected(
    #[future] conn: Conn,
) {
    conn.simple_query("CREATE TABLE explain_analyzed_files (id BIGINT)")
        .await
        .unwrap();
    for inserted_ids in ["(1), (2)", "(101), (102)", "(201), (202)"] {
        conn.simple_query(&format!(
            "INSERT INTO explain_analyzed_files VALUES {inserted_ids}"
        ))
        .await
        .unwrap();
    }

    let analyzed_plan: Vec<String> = select_rows(
        &conn,
        "EXPLAIN ANALYZE SELECT id FROM explain_analyzed_files WHERE id > 200",
    )
    .await
    .into_iter()
    .map(|row| row[0].clone().unwrap())
    .collect();

    assert!(
        analyzed_plan.iter().any(|line| line
            .trim_start()
            .starts_with("files in table: 3, files selected: 1")),
        "{analyzed_plan:#?}"
    );
}

#[rstest]
#[awt]
#[tokio::test(flavor = "multi_thread")]
async fn an_operators_plan_node_is_the_line_of_explain_it_was_created_for(#[future] conn: Conn) {
    conn.simple_query("CREATE TABLE live_stats_plan_nodes (id BIGINT)")
        .await
        .unwrap();
    conn.simple_query("INSERT INTO live_stats_plan_nodes VALUES (1), (2)")
        .await
        .unwrap();
    let explained_plan = select_rows(
        &conn,
        "EXPLAIN SELECT id, count(*) FROM live_stats_plan_nodes GROUP BY id",
    )
    .await;
    let find_explain_line = |operator: &str| {
        explained_plan
            .iter()
            .position(|row| {
                row[0]
                    .as_deref()
                    .unwrap()
                    .trim_start()
                    .starts_with(operator)
            })
            .unwrap() as u64
    };

    let response = run_on_one_connection(&[
        "SET live_stats_interval_ms = 1",
        "SELECT id, count(*) FROM live_stats_plan_nodes GROUP BY id",
    ])
    .await;

    let live_stats = parse_live_stats(&response);
    let operators = find_described_operators(&live_stats);
    let find_plan_node = |name: &str| {
        operators
            .iter()
            .find(|operator| operator["name"] == name)
            .unwrap()["plan_node"]
            .as_u64()
            .unwrap()
    };
    assert_eq!(find_plan_node("Group"), find_explain_line("Aggregate("));
    assert_eq!(
        find_plan_node("RowGroupFetcher"),
        find_explain_line("Input(")
    );
    assert_eq!(find_plan_node("Decoder"), find_explain_line("Input("));
}

#[rstest]
#[awt]
#[tokio::test(flavor = "multi_thread")]
async fn a_joins_probe_is_described_with_its_build_side_as_a_side_input(#[future] conn: Conn) {
    conn.simple_query("CREATE TABLE live_stats_joined (id BIGINT)")
        .await
        .unwrap();
    conn.simple_query("INSERT INTO live_stats_joined VALUES (1), (2)")
        .await
        .unwrap();

    let response = run_on_one_connection(&[
        "SET live_stats_interval_ms = 1",
        "SELECT a.id FROM live_stats_joined a JOIN live_stats_joined b ON a.id = b.id",
    ])
    .await;

    let live_stats = parse_live_stats(&response);
    let operators = find_described_operators(&live_stats);
    let operators_with_side_inputs: Vec<&serde_json::Value> = operators
        .iter()
        .filter(|operator| !operator["side_inputs"].as_array().unwrap().is_empty())
        .collect();
    assert_eq!(operators_with_side_inputs.len(), 1, "{operators:?}");
    let probe = operators_with_side_inputs[0];
    assert_eq!(probe["name"], "Probe", "{operators:?}");
    let side_inputs = probe["side_inputs"].as_array().unwrap();
    assert_eq!(side_inputs.len(), 1, "{operators:?}");
    assert!(
        !probe["inputs"]
            .as_array()
            .unwrap()
            .contains(&side_inputs[0]),
        "{operators:?}"
    );
}

#[rstest]
#[awt]
#[tokio::test(flavor = "multi_thread")]
async fn the_workers_last_messages_count_the_rows_a_scan_decoded(#[future] conn: Conn) {
    conn.simple_query("CREATE TABLE live_stats_counted (id BIGINT)")
        .await
        .unwrap();
    conn.simple_query("INSERT INTO live_stats_counted VALUES (1), (2), (3)")
        .await
        .unwrap();

    let response = run_on_one_connection(&[
        "SET live_stats_interval_ms = 1",
        "SELECT id FROM live_stats_counted",
    ])
    .await;

    let live_stats = parse_live_stats(&response);
    let decoder_idx = find_described_operators(&live_stats)
        .iter()
        .position(|operator| operator["name"] == "Decoder")
        .unwrap();
    let rows_sent_by_decoders: u64 = live_stats
        .iter()
        .filter(|message| message["finished"] == true)
        .map(|message| {
            message["operators"][decoder_idx]["rows_sent"]
                .as_u64()
                .unwrap()
        })
        .sum();
    assert_eq!(rows_sent_by_decoders, 3);
}

#[rstest]
#[awt]
#[tokio::test(flavor = "multi_thread")]
async fn every_worker_that_sent_counters_ends_with_a_last_message(#[future] conn: Conn) {
    conn.simple_query("CREATE TABLE live_stats_finished (id BIGINT)")
        .await
        .unwrap();
    conn.simple_query("INSERT INTO live_stats_finished VALUES (1)")
        .await
        .unwrap();

    let response = run_on_one_connection(&[
        "SET live_stats_interval_ms = 1",
        "SELECT id FROM live_stats_finished",
    ])
    .await;

    let live_stats = parse_live_stats(&response);
    let mut is_last_message_finished_by_worker = std::collections::BTreeMap::new();
    for message in &live_stats {
        if message["type"] == "statistics" {
            is_last_message_finished_by_worker.insert(
                message["worker"].as_u64().unwrap(),
                message["finished"] == true,
            );
        }
    }
    assert!(!is_last_message_finished_by_worker.is_empty());
    assert!(
        is_last_message_finished_by_worker
            .values()
            .all(|is_finished| *is_finished),
        "{is_last_message_finished_by_worker:?}"
    );
}

#[rstest]
#[awt]
#[tokio::test(flavor = "multi_thread")]
async fn an_interval_of_zero_turns_live_stats_off(#[future] conn: Conn) {
    conn.simple_query("CREATE TABLE live_stats_off (id BIGINT)")
        .await
        .unwrap();
    conn.simple_query("INSERT INTO live_stats_off VALUES (1)")
        .await
        .unwrap();

    let response = run_on_one_connection(&[
        "SET live_stats_interval_ms = 1",
        "SET live_stats_interval_ms = 0",
        "SELECT id FROM live_stats_off",
    ])
    .await;

    assert!(parse_live_stats(&response).is_empty());
}
