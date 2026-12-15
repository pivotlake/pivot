//! SQL DELETE against a managed table, from binding through durable commit.

mod iceberg_support;

use datastore_pivotlake::TableFormat;
use datastore_pivotlake::test_support::{
    live_data_file_names, metadata_versions, retained_snapshots,
};
use iceberg_support::{Database, collect_i64s, parquet_files_in, single_i64};

fn daily_table() -> Database {
    let mut db = Database::new();
    db.execute("CREATE TABLE events (id BIGINT, ts TIMESTAMP) PARTITIONED BY (day(ts))");
    db
}

fn ids(db: &mut Database) -> Vec<i64> {
    collect_i64s(&db.execute("SELECT id FROM events ORDER BY id"), 0)
}

fn versions(db: &Database) -> Vec<u64> {
    metadata_versions(&db.root_uri(), &db.table_directory("events")).unwrap()
}

#[test]
fn delete_removes_every_file_of_several_days_in_one_snapshot() {
    let mut db = daily_table();
    db.execute("INSERT INTO events VALUES (1, '2024-02-28 13:00'), (2, '2024-02-29 18:00'), (3, '2024-03-01'), (4, NULL)");
    db.execute("INSERT INTO events VALUES (5, '2024-02-28'), (6, '2024-02-29 23:59:59.999999')");
    let directory = db.table_directory("events");
    let objects = parquet_files_in(&db.table_path("events"));
    let snapshots = retained_snapshots(&db.root_uri(), &directory).unwrap();

    let result =
        db.execute("DELETE FROM events WHERE DATE '2024-02-28' <= ts AND ts < DATE '2024-03-01'");

    assert_eq!(single_i64(&result), 4);
    assert_eq!(ids(&mut db), [3, 4]);
    assert_eq!(
        live_data_file_names(&db.root_uri(), &directory)
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        retained_snapshots(&db.root_uri(), &directory).unwrap(),
        snapshots + 1
    );
    assert_eq!(parquet_files_in(&db.table_path("events")), objects);
    assert_eq!(ids(&mut Database::reopen(db.close())), [3, 4]);
}

#[test]
fn reject_partial_days_even_when_all_current_files_are_whole_matches() {
    let mut db = daily_table();
    db.execute("INSERT INTO events VALUES (1, '2024-02-28 11:00'), (2, '2024-02-29 08:00')");
    db.execute("INSERT INTO events VALUES (3, '2024-02-29 16:00')");
    let before = versions(&db);

    for predicate in [
        "ts < TIMESTAMP '2024-02-29 12:00'",
        "ts <= DATE '2024-02-29'",
        "ts = TIMESTAMP '2024-02-29 00:00'",
        "id = 2",
        "ts < DATE '2024-02-29' OR id = 2",
        "ts < DATE '2024-02-29' AND ts > TIMESTAMP '2024-02-27 13:00'",
        "ts < DATE '2024-02-29' OR ts > TIMESTAMP '2099-01-01 09:00'",
    ] {
        let error = db
            .try_execute(&format!("DELETE FROM events WHERE {predicate}"))
            .unwrap_err();
        assert!(error.contains("whole partitions"), "{predicate}: {error}");
    }

    assert_eq!(versions(&db), before);
    assert_eq!(ids(&mut db), [1, 2, 3]);
}

#[test]
fn validate_an_empty_table_and_skip_committing_empty_matches() {
    let mut db = daily_table();
    let before = versions(&db);

    let error = db
        .try_execute("DELETE FROM events WHERE ts > TIMESTAMP '2024-02-29 15:00'")
        .unwrap_err();
    let result = db.execute("DELETE FROM events WHERE ts >= DATE '2024-02-29'");

    assert!(error.contains("PARTITIONED BY (day(ts))"), "{error}");
    assert_eq!(single_i64(&result), 0);
    assert_eq!(versions(&db), before);
}

#[test]
fn false_and_unknown_conditions_never_clear_the_table() {
    let mut db = daily_table();
    db.execute("INSERT INTO events VALUES (1, '2024-02-29'), (2, NULL)");
    let before = versions(&db);

    for predicate in ["FALSE", "NULL", "NOT (ts < NULL)", "1 = 2"] {
        let rows = db.execute(&format!("DELETE FROM events WHERE {predicate}"));
        assert_eq!(single_i64(&rows), 0);
    }

    assert_eq!(versions(&db), before);
    assert_eq!(ids(&mut db), [1, 2]);
}

#[test]
fn daily_retention_uses_the_calendar_day_at_statement_start() {
    let mut db = daily_table();
    db.execute("INSERT INTO events VALUES (1, CURRENT_DATE - INTERVAL '31 days'), (2, CURRENT_DATE - INTERVAL '30 days')");

    let result = db.execute("DELETE FROM events WHERE ts < CURRENT_DATE - INTERVAL '30 days'");

    assert_eq!(single_i64(&result), 1);
    assert_eq!(ids(&mut db), [2]);
}

#[test]
fn delete_without_where_works_on_unpartitioned_tables_and_leaves_them_writable() {
    let mut db = Database::new();
    db.execute("CREATE TABLE events (id BIGINT)");
    db.execute("INSERT INTO events VALUES (1), (2)");
    let error = db
        .try_execute("DELETE FROM events WHERE id < 3")
        .unwrap_err();
    assert!(error.contains("no partition key"), "{error}");

    let result = db.execute("/* once */ DeLeTe FROM events");
    let before = versions(&db);
    let again = db.execute("DELETE FROM events");

    assert_eq!(single_i64(&result), 2);
    assert_eq!(single_i64(&again), 0);
    assert_eq!(versions(&db), before);
    db.execute("INSERT INTO events VALUES (3)");
    assert_eq!(ids(&mut db), [3]);
}

#[test]
fn combine_date_cast_and_identity_keys_with_sql_null_semantics() {
    let mut db = Database::new();
    db.execute("CREATE TABLE events (id BIGINT, ts TIMESTAMP, region VARCHAR) PARTITIONED BY (day(ts), region)");
    db.execute("INSERT INTO events VALUES (1, '2025-01-01 10:00', 'a'), (2, '2025-01-02', 'b'), (3, '2025-01-01', NULL), (4, NULL, 'a'), (5, '2025-01-02', 'c')");

    let result = db.execute(
        "DELETE FROM events AS e WHERE
        (CAST(e.ts AS DATE) IN (DATE '2025-01-01', DATE '2025-01-02') AND NOT (region = 'c'))
        OR ts IS NULL",
    );

    assert_eq!(single_i64(&result), 3);
    assert_eq!(ids(&mut db), [3, 5]);
    assert_eq!(
        single_i64(&db.execute("DELETE FROM events WHERE region NOT IN ('a', NULL)")),
        0
    );
    assert_eq!(
        single_i64(&db.execute("DELETE FROM events WHERE region IS NULL")),
        1
    );
    assert_eq!(ids(&mut db), [5]);
}

#[test]
fn identity_dates_support_inclusive_ranges_and_relative_cutoffs() {
    let mut db = Database::new();
    db.execute("CREATE TABLE events (id BIGINT, dt DATE) PARTITIONED BY (dt)");
    db.execute("INSERT INTO events VALUES (1, '1900-01-01'), (2, '1900-01-02'), (3, '1900-01-03'), (4, NULL)");

    let range =
        db.execute("DELETE FROM events WHERE dt BETWEEN DATE '1900-01-02' AND DATE '1900-01-03'");
    let older = db.execute("DELETE FROM events WHERE dt < CURRENT_DATE - INTERVAL '30 days'");

    assert_eq!(single_i64(&range), 2);
    assert_eq!(single_i64(&older), 1);
    assert_eq!(ids(&mut db), [4]);
}

#[test]
fn an_identity_partition_matches_numeric_and_boolean_keys() {
    let mut db = Database::new();
    db.execute(
        "CREATE TABLE events (id BIGINT, tenant INTEGER, amount DECIMAL(12, 2), ready BOOLEAN)
        PARTITIONED BY (tenant, amount, ready)",
    );
    db.execute(
        "INSERT INTO events VALUES (1, 5, 1.50, true), (2, 3, 2.50, true),
        (3, 7, 1.50, NULL), (4, 9, 2.50, false)",
    );

    let result = db
        .execute("DELETE FROM events WHERE ready AND tenant IN (1, 3, 5, 7, 9) AND amount = 1.50");

    assert_eq!(single_i64(&result), 1);
    assert_eq!(ids(&mut db), [2, 3, 4]);
}

#[test]
fn a_date_cast_selects_all_hours_of_a_day() {
    let mut db = Database::new();
    db.execute("CREATE TABLE events (id BIGINT, ts TIMESTAMP) PARTITIONED BY (hour(ts))");
    db.execute(
        "INSERT INTO events VALUES (1, '2025-02-28 00:09'), (2, '2025-02-28 23:57'),
        (3, '2025-03-01 00:00'), (4, NULL)",
    );

    let result = db.execute("DELETE FROM events WHERE ts::DATE = DATE '2025-02-28'");

    assert_eq!(single_i64(&result), 2);
    assert_eq!(ids(&mut db), [3, 4]);
}

#[test]
fn timestamps_allow_inclusive_last_microsecond_and_utc_hour_boundaries() {
    let mut db = Database::new();
    db.execute("CREATE TABLE events (id BIGINT, ts TIMESTAMPTZ) PARTITIONED BY (hour(ts))");
    db.execute("INSERT INTO events VALUES (1, '2023-12-31 23:59:59.999999+00'), (2, '2024-01-01 00:55+00'), (3, '2024-01-01 01:00+00')");

    let first =
        db.execute("DELETE FROM events WHERE ts <= TIMESTAMPTZ '2024-01-01 01:59:59.999999+02'");
    let second = db.execute("DELETE FROM events WHERE ts < TIMESTAMP '2024-01-01 01:00'");

    assert_eq!(single_i64(&first), 1);
    assert_eq!(single_i64(&second), 1);
    assert_eq!(ids(&mut db), [3]);
}

#[test]
fn month_and_year_boundaries_include_leap_days() {
    let mut db = Database::new();
    db.execute("CREATE TABLE events (id BIGINT, dt DATE, ts TIMESTAMP) PARTITIONED BY (year(dt), month(ts))");
    db.execute("INSERT INTO events VALUES (1, '2024-02-29', '2024-02-29 17:00'), (2, '2025-01-01', '2024-02-01'), (3, '2024-01-01', '2024-03-01')");

    let partial = db.try_execute("DELETE FROM events WHERE dt < DATE '2024-12-31'");
    let result =
        db.execute("DELETE FROM events WHERE dt <= DATE '2024-12-31' AND ts < DATE '2024-03-01'");

    assert!(partial.is_err());
    assert_eq!(single_i64(&result), 1);
    assert_eq!(ids(&mut db), [2, 3]);
}

#[test]
fn fractional_seconds_before_negative_midnight_stay_on_the_earlier_day() {
    let mut db = daily_table();
    db.execute("INSERT INTO events VALUES (1, '1969-12-30 23:59:59.5'), (2, '1969-12-31')");

    let result = db.execute("DELETE FROM events WHERE ts < DATE '1969-12-31'");

    assert_eq!(single_i64(&result), 1);
    assert_eq!(ids(&mut db), [2]);
}

#[test]
fn compiling_or_rolling_back_a_delete_changes_nothing() {
    let mut db = daily_table();
    db.execute("INSERT INTO events VALUES (1, '2024-03-01')");
    let before = versions(&db);

    let (transaction, statement) = db.compile("DELETE FROM events").unwrap();
    drop(statement);
    db.runtime.block_on(transaction.commit()).unwrap();
    let (transaction, statement) = db.compile("DELETE FROM events").unwrap();
    statement.collect().unwrap();
    transaction.rollback();

    assert_eq!(versions(&db), before);
    assert_eq!(ids(&mut db), [1]);
}

#[test]
fn an_insert_into_the_same_partition_after_binding_survives() {
    let mut db = daily_table();
    db.execute("INSERT INTO events VALUES (1, '2024-02-29'), (2, '2024-03-01')");
    let (transaction, statement) = db
        .compile("DELETE FROM events WHERE ts < DATE '2024-03-01'")
        .unwrap();

    db.execute("INSERT INTO events VALUES (3, '2024-02-29')");
    let rows = statement.collect().unwrap();
    db.runtime.block_on(transaction.commit()).unwrap();

    assert_eq!(single_i64(&rows), 1);
    assert_eq!(ids(&mut db), [2, 3]);
}

#[test]
fn disjoint_deletes_from_the_same_manifest_can_both_commit() {
    let mut db = daily_table();
    db.execute("INSERT INTO events VALUES (1, '2024-02-29'), (2, '2024-03-01'), (3, '2024-03-02')");
    let (transaction, statement) = db
        .compile("DELETE FROM events WHERE ts < DATE '2024-03-01'")
        .unwrap();

    db.execute("DELETE FROM events WHERE ts >= DATE '2024-03-02'");
    let rows = statement.collect().unwrap();
    db.runtime.block_on(transaction.commit()).unwrap();

    assert_eq!(single_i64(&rows), 1);
    assert_eq!(ids(&mut db), [2]);
}

#[test]
fn losing_a_selected_file_aborts_the_entire_statement() {
    let mut db = daily_table();
    db.execute("INSERT INTO events VALUES (1, '2024-02-29'), (2, '2024-03-01')");
    let (transaction, statement) = db.compile("DELETE FROM events").unwrap();
    statement.collect().unwrap();
    db.execute("DELETE FROM events WHERE ts < DATE '2024-03-01'");
    let before = versions(&db);

    let error = db.runtime.block_on(transaction.commit()).unwrap_err();

    assert!(error.to_string().contains("DELETE conflict"), "{error}");
    assert_eq!(versions(&db), before);
    assert_eq!(ids(&mut db), [2]);
}

#[test]
fn delta_does_not_accept_delete_even_without_a_predicate() {
    let mut db = Database::in_format(TableFormat::Delta);
    db.execute("CREATE TABLE events (id BIGINT, n BIGINT) PARTITIONED BY (id)");
    db.execute("INSERT INTO events VALUES (1, 10)");

    for sql in ["DELETE FROM events", "DELETE FROM events WHERE id = 1"] {
        let error = db.try_execute(sql).unwrap_err();
        assert!(error.contains("writable Iceberg"), "{error}");
    }

    assert_eq!(ids(&mut db), [1]);
}
