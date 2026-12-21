//! DELETE on a managed Iceberg table, through SQL: the rows a filter is true
//! of go when each file holds only those or none of them, and a filter that
//! splits a file is refused with nothing committed. What is deleted is what
//! the table holds at the commit, whichever writer came first.

mod iceberg_support;

use std::sync::Arc;

use catalog::datastore::DatastoreTransaction as _;
use datastore_pivotlake::test_support::{
    commit_external_replace, hold_commit_lock, live_data_file_names, metadata_versions,
    wait_for_queued_commits,
};
use datastore_pivotlake::{DEFAULT_VACUUM_POLL, TableFormat, Vacuumer};
use iceberg_support::{
    Database, FIVE_HOURS_MS, collect_i64s, insert_rows, int_batch, now_ms, parquet_files_in,
    single_i64,
};
use planner::catalog::SchemaQualifiedTableName;

/// The ids the table `t` of `db` holds, in order.
fn list_ids(db: &mut Database) -> Vec<i64> {
    collect_i64s(&db.execute("SELECT id FROM t ORDER BY id"), 0)
}

fn count_versions(db: &Database) -> usize {
    metadata_versions(&db.root_uri(), &db.table_directory("t"))
        .unwrap()
        .len()
}

/// Create `t`, its columns and layout as `declaration` gives them, holding
/// `rows`.
fn create_filled_table(db: &mut Database, declaration: &str, rows: &str) {
    create_table_by_inserts(db, declaration, &[rows]);
}

/// Create `t` as `declaration`, filled by an INSERT of each of `inserts`: a
/// file holds rows of one of them, and of one partition.
fn create_table_by_inserts(db: &mut Database, declaration: &str, inserts: &[&str]) {
    db.execute(&format!("CREATE TABLE t {declaration}"));
    for rows in inserts {
        db.execute(&format!("INSERT INTO t VALUES {rows}"));
    }
}

/// Check that a DELETE by each of `conditions` removes from `t`, created as
/// `declaration` and filled with `rows`, exactly the rows a SELECT by the
/// same condition returns.
fn check_deletes_what_select_returns(declaration: &str, rows: &str, conditions: &[&str]) {
    check_deletes_from_files_what_select_returns(declaration, &[rows], conditions);
}

/// [`check_deletes_what_select_returns`], of a table filled by several
/// inserts.
fn check_deletes_from_files_what_select_returns(
    declaration: &str,
    inserts: &[&str],
    conditions: &[&str],
) {
    for condition in conditions {
        let mut db = Database::new();
        create_table_by_inserts(&mut db, declaration, inserts);
        let mut expected = list_ids(&mut db);
        let selected = db.execute(&format!("SELECT id FROM t WHERE {condition}"));
        let selected = collect_i64s(&selected, 0);
        expected.retain(|id| !selected.contains(id));

        db.execute(&format!("DELETE FROM t WHERE {condition}"));

        assert_eq!(list_ids(&mut db), expected, "{condition}");
    }
}

/// Check that a DELETE by each of `conditions` is refused as one that may
/// split a file, and commits nothing.
fn check_refuses(declaration: &str, rows: &str, conditions: &[&str]) {
    let mut db = Database::new();
    create_filled_table(&mut db, declaration, rows);
    let ids = list_ids(&mut db);
    let versions = count_versions(&db);

    for condition in conditions {
        let error = db
            .try_execute(&format!("DELETE FROM t WHERE {condition}"))
            .expect_err(condition);

        assert!(
            error.contains("DELETE can only remove whole files for now"),
            "{condition}: {error}"
        );
    }

    assert_eq!(list_ids(&mut db), ids);
    assert_eq!(count_versions(&db), versions);
}

const BY_DAY: &str = "(id BIGINT, ts TIMESTAMP) PARTITIONED BY (day(ts))";
/// Rows around midnight and around the epoch, one of them without a time.
const AROUND_MIDNIGHT: &str = "
    (1, '1969-12-31 12:00:00'), (2, '1970-01-01 12:00:00'),
    (3, '2026-01-01 00:00:00'), (4, '2026-01-01 23:59:59.999999'),
    (5, '2026-01-02 00:00:00'), (6, '2026-01-02 00:00:00.000001'),
    (7, '2026-01-03 08:00:00'), (8, NULL)";

#[test]
fn a_filter_on_whole_days_deletes_the_rows_it_selects() {
    check_deletes_what_select_returns(
        BY_DAY,
        AROUND_MIDNIGHT,
        &[
            "ts < '2026-01-02'",
            "ts >= '2026-01-02'",
            "'2026-01-02' > ts",
            "ts <= '2026-01-01 23:59:59.999999'",
            "ts > '2026-01-01 23:59:59.999999'",
            "ts >= '2026-01-01' AND ts < '2026-01-02'",
            "ts BETWEEN '2026-01-01' AND '2026-01-01 23:59:59.999999'",
            "ts < '2026-01-01' OR ts >= '2026-01-03'",
            "NOT (ts >= '2026-01-01' AND ts < '2026-01-02')",
            "NOT (ts::DATE = '2026-01-01' OR id = 2)",
            "NOT (ts::DATE >= '2026-01-01' AND ts::DATE < '2026-01-02')",
            "ts::DATE = '2026-01-02'",
            "ts::DATE <> '2026-01-02'",
            "ts::DATE <= '2026-01-01'",
            "ts::DATE IN ('2026-01-01', '2026-01-03')",
            "ts::DATE NOT IN ('2026-01-01', '2026-01-03')",
            "ts::DATE IN ('2026-01-01', '2026-01-03', '2026-01-05', '2026-01-07')
                OR ts::DATE IN ('2026-01-02', '2026-01-09')",
            "year(ts) = 2026",
            "ts IS NULL",
            "ts IS NOT NULL",
            "ts < '2026-01-02' OR ts IS NULL",
            "ts < '2026-01-02' OR id = 3",
            "ts < '1970-01-01'",
            "ts >= '1970-01-01'",
            "ts::DATE = '1970-01-01'",
            "ts < 'infinity'::TIMESTAMP",
            "id IS NULL",
        ],
    );
}

#[test]
fn a_filter_on_any_column_deletes_the_files_it_matches_whole() {
    let one_row_a_file = AROUND_MIDNIGHT.split_inclusive("),").collect::<Vec<_>>();
    let one_row_a_file = one_row_a_file.iter().map(|row| row.trim_end_matches(','));

    check_deletes_from_files_what_select_returns(
        "(id BIGINT, ts TIMESTAMP)",
        &one_row_a_file.collect::<Vec<_>>(),
        &[
            "id = 3",
            "id <> 3",
            "id IN (3, 5, 7)",
            "id BETWEEN 3 AND 5 AND ts > '2026-01-01 12:00:00'",
            "ts = '2026-01-02'",
            "ts <> '2026-01-02'",
            "ts <= '2026-01-02'",
            "ts > '2026-01-02'",
            "ts::DATE = '2026-01-01'",
            "ts::DATE <> '2026-01-01'",
            "ts::DATE < '2026-01-02'",
            "ts::DATE <= '2026-01-02'",
            "ts::DATE > '2026-01-01'",
            "ts::DATE >= '1970-01-01'",
            "ts < TIMESTAMPTZ '2026-01-01 12:00:00+00'",
            "ts IS NULL",
            "NOT (ts > '2026-01-01' OR id = 2)",
            "id = 3 OR ts IS NULL",
        ],
    );
}

#[test]
fn a_filter_that_splits_a_file_is_taken_once_its_rows_sit_in_files_of_their_own() {
    let declaration = "(id BIGINT, region VARCHAR)";

    check_refuses(declaration, "(1, 'eu'), (2, 'us')", &["region = 'eu'"]);
    check_deletes_from_files_what_select_returns(
        declaration,
        &["(1, 'eu')", "(2, 'us'), (3, 'us')"],
        &["region = 'eu'", "region = 'us'", "id < 2", "id >= 2"],
    );
}

#[test]
fn a_null_or_a_nan_among_the_values_of_a_file_is_not_deleted_by_a_comparison() {
    check_refuses(
        "(id BIGINT, size BIGINT)",
        "(1, 10), (2, NULL)",
        &["size = 10", "size < 20", "size <> 5", "NOT (size > 20)"],
    );
    check_refuses(
        "(id BIGINT, reading DOUBLE)",
        "(1, 1.5), (2, 'nan'::DOUBLE)",
        &["reading < 2", "reading > 1", "NOT (reading > 2)"],
    );
}

#[test]
fn a_filter_that_splits_a_day_is_refused() {
    check_refuses(
        BY_DAY,
        AROUND_MIDNIGHT,
        &[
            "ts = '2026-01-02'",
            "ts <> '2026-01-02'",
            "ts <= '2026-01-02'",
            "ts > '2026-01-02'",
            "ts < '2026-01-01 12:00:00'",
            "ts >= '2026-01-01' AND ts < '2026-01-02 00:00:00.000001'",
            "ts < '2026-01-02' AND id = 3",
            "ts < '2026-01-02' AND id IN (3, 9)",
            "id = 3",
        ],
    );
}

#[test]
fn a_filter_on_whole_years_months_and_hours_deletes_the_rows_it_selects() {
    let rows = "
        (1, '2025-12-31 23:59:59.999999'), (2, '2026-01-01 00:00:00'),
        (3, '2026-01-31 23:59:59.999999'), (4, '2026-02-01 00:00:00'),
        (5, '2026-02-01 00:59:59.999999'), (6, '2026-02-01 01:00:00')";

    check_deletes_what_select_returns(
        "(id BIGINT, ts TIMESTAMP) PARTITIONED BY (year(ts))",
        rows,
        &["ts < '2026-01-01'", "ts::DATE > '2025-12-31'"],
    );
    check_deletes_what_select_returns(
        "(id BIGINT, ts TIMESTAMP) PARTITIONED BY (month(ts))",
        rows,
        &[
            "ts < '2026-02-01'",
            "ts >= '2026-01-01' AND ts < '2026-02-01'",
        ],
    );
    check_deletes_what_select_returns(
        "(id BIGINT, ts TIMESTAMPTZ) PARTITIONED BY (hour(ts))",
        rows,
        &["ts < '2026-02-01 01:00:00+00'", "ts::DATE = '2026-02-01'"],
    );
    check_refuses(
        "(id BIGINT, ts TIMESTAMP) PARTITIONED BY (month(ts))",
        rows,
        &["ts < '2026-01-02'", "ts::DATE = '2026-01-01'"],
    );
}

#[test]
fn a_date_column_is_deleted_by_its_days_and_by_the_timestamps_that_bound_them() {
    let rows = "(1, '2026-01-01'), (2, '2026-01-02'), (3, '2026-02-01'), (4, NULL)";

    check_deletes_what_select_returns(
        "(id BIGINT, d DATE) PARTITIONED BY (d)",
        rows,
        &[
            "d = '2026-01-02'",
            "d < '2026-01-02'",
            "d < TIMESTAMP '2026-01-01 12:00:00'",
            "d <= TIMESTAMP '2026-01-02 00:00:00'",
        ],
    );
    check_deletes_what_select_returns(
        "(id BIGINT, d DATE) PARTITIONED BY (month(d))",
        rows,
        &["d < '2026-02-01'", "d <= '2026-01-31'", "d = '2026-02-01'"],
    );
    check_refuses(
        "(id BIGINT, d DATE) PARTITIONED BY (month(d))",
        rows,
        &["d < '2026-01-02'", "d = '2026-01-01'"],
    );
}

#[test]
fn a_filter_on_a_partition_column_deletes_the_rows_it_selects() {
    check_deletes_what_select_returns(
        "(id BIGINT, region VARCHAR) PARTITIONED BY (region)",
        "(1, 'eu'), (2, 'us'), (3, 'apac'), (4, ''), (5, NULL)",
        &[
            "region = 'eu'",
            "region <> 'eu'",
            "region IN ('eu', 'us')",
            "region NOT IN ('eu', 'us')",
            "region IN ('eu', NULL)",
            "region NOT IN ('eu', NULL)",
            "region > 'eu'",
            "region BETWEEN 'apac' AND 'eu'",
            "region IS NULL",
            "region IS NOT NULL",
            "NOT (region = 'eu' OR region IS NULL)",
            "region = 'eu' OR NULL",
        ],
    );
    check_deletes_what_select_returns(
        "(id BIGINT, code INTEGER, ok BOOLEAN) PARTITIONED BY (code, ok)",
        "(1, -1, true), (2, 0, false), (3, 1, NULL), (4, NULL, true)",
        &[
            "code < 1",
            "code = 1::BIGINT",
            "code > -1 AND NOT ok",
            "ok",
            "ok = false",
            "ok IS NULL OR code = -1",
        ],
    );
    check_deletes_what_select_returns(
        "(id BIGINT, price DECIMAL(9, 2)) PARTITIONED BY (price)",
        "(1, -0.5), (2, 1.25), (3, 10)",
        &["price < 1.25", "price >= 1.25", "price = 10"],
    );
}

#[test]
fn an_unsigned_column_is_compared_with_the_values_iceberg_can_hold() {
    let declaration = "(id BIGINT, code UBIGINT) PARTITIONED BY (code)";
    let rows = "(1, 1), (2, 9223372036854775807)";

    check_deletes_what_select_returns(declaration, rows, &["code > 1", "code <= 1"]);
    check_refuses(declaration, rows, &["code < 9223372036854775808"]);
}

#[test]
fn every_condition_of_a_filter_on_several_columns_counts() {
    check_deletes_what_select_returns(
        "(id BIGINT, region VARCHAR, ts TIMESTAMP) PARTITIONED BY (day(ts), region)",
        "(1, 'eu', '2026-01-01 08:00:00'), (2, 'us', '2026-01-01 09:00:00'),
         (3, 'apac', '2026-01-01 10:00:00'), (4, 'eu', '2026-01-02 08:00:00'),
         (5, 'apac', '2026-01-03 08:00:00'), (6, NULL, '2026-01-01 11:00:00')",
        &[
            "ts < '2026-01-02' AND region IN ('eu', 'apac')",
            "region IN ('eu', 'apac') AND ts < '2026-01-02'",
            "region = 'eu' AND ts::DATE IN ('2026-01-01', '2026-01-03')",
            "ts < '2026-01-03' AND (region = 'us' OR region IS NULL)",
            "region >= 'b' AND ts >= '2026-01-01' AND ts < '2026-01-02'",
        ],
    );
}

#[test]
fn a_filter_on_partition_columns_deletes_values_longer_than_the_bounds_keep() {
    check_deletes_what_select_returns(
        "(id BIGINT, region VARCHAR, code BIGINT) PARTITIONED BY (region, code)",
        "(1, 'a region with a very long name: east', 10),
         (2, 'a region with a very long name: west', 10),
         (3, 'a region with a very long name: west', 20)",
        &[
            "region = 'a region with a very long name: west'",
            "region = 'a region with a very long name: west' AND code = 10",
        ],
    );
}

#[test]
fn a_condition_the_partition_decides_and_one_the_bounds_decide_delete_a_file_together() {
    check_deletes_what_select_returns(
        "(id BIGINT, region VARCHAR) PARTITIONED BY (region)",
        "(1, 'a region with a very long name: east'),
         (2, 'a region with a very long name: west')",
        &["region = 'a region with a very long name: west' AND id = 2"],
    );
}

#[test]
fn a_list_of_values_deletes_every_one_of_them() {
    check_deletes_what_select_returns(
        "(id BIGINT, code BIGINT) PARTITIONED BY (code)",
        "(1, 10), (2, 20), (3, 30), (4, 40), (5, 50), (6, NULL)",
        &[
            "code IN (10, 20, 40, 50)",
            "code NOT IN (10, 20, 40, 50)",
            "code = 10 OR code = 30",
            "code IN (10, 20, 40, 45) OR code IN (30, 60)",
            "code IN (38, 39, 40, 41, 42, 43, 44)",
        ],
    );
}

#[test]
fn comparisons_metadata_does_not_decide_are_refused() {
    check_refuses(
        "(id BIGINT, reading DOUBLE) PARTITIONED BY (reading)",
        "(1, 1.5), (2, 2.5)",
        &["reading = 1.5", "reading > 1"],
    );
    check_refuses(
        "(id BIGINT, name VARCHAR) PARTITIONED BY (truncate(1, name))",
        "(1, 'ab'), (2, 'ac')",
        &["name = 'ab'", "name LIKE '%b'", "length(name) = 2"],
    );
}

#[test]
fn a_filter_on_the_start_of_a_string_deletes_the_partitions_that_begin_so() {
    check_deletes_what_select_returns(
        "(id BIGINT, name VARCHAR) PARTITIONED BY (truncate(1, name))",
        "(1, 'ab'), (2, 'ac'), (3, 'b'), (4, NULL)",
        &["name < 'b'", "name >= 'b'", "name LIKE 'a%'"],
    );
}

#[test]
fn a_test_for_null_deletes_the_partitions_without_a_value_under_any_transform() {
    check_deletes_what_select_returns(
        "(id BIGINT, name VARCHAR) PARTITIONED BY (truncate(1, name))",
        "(1, 'ab'), (2, NULL)",
        &["name IS NULL", "name IS NOT NULL"],
    );
}

#[test]
fn a_cutoff_counted_back_from_today_deletes_the_days_before_it() {
    for (column_type, cutoff, kept) in [
        ("TIMESTAMP", "CURRENT_DATE - INTERVAL '30 days'", vec![1, 2]),
        ("TIMESTAMP", "DATE_TRUNC('day', NOW())", vec![1]),
        (
            "TIMESTAMP",
            "DATE_TRUNC('day', NOW()) - INTERVAL '30 days'",
            vec![1, 2],
        ),
        ("TIMESTAMPTZ", "DATE_TRUNC('day', NOW())", vec![1]),
        (
            "TIMESTAMPTZ",
            "DATE_TRUNC('day', NOW()) - INTERVAL '30 days'",
            vec![1, 2],
        ),
    ] {
        let mut db = Database::new();
        db.execute(&format!(
            "CREATE TABLE t (id BIGINT, ts {column_type}) PARTITIONED BY (day(ts))"
        ));
        for (id, days_from_now) in [(1, 1), (2, -1), (3, -40)] {
            db.execute(&format!(
                "INSERT INTO t SELECT {id}, now()::{column_type} + INTERVAL '{days_from_now} days'"
            ));
        }

        db.execute(&format!("DELETE FROM t WHERE ts < {cutoff}"));

        assert_eq!(list_ids(&mut db), kept, "{column_type}: {cutoff}");
    }
}

#[test]
fn a_refusal_names_a_file_the_filter_splits_and_suggests_one_that_splits_none() {
    let mut db = Database::new();
    create_filled_table(&mut db, BY_DAY, AROUND_MIDNIGHT);

    let error = db
        .try_execute("DELETE FROM t WHERE ts < '2026-01-01 12:30:00'")
        .unwrap_err();

    assert!(error.contains(".parquet`"), "{error}");
    assert!(
        error.contains("ts < CURRENT_DATE - INTERVAL '30 days'"),
        "{error}"
    );
}

#[test]
fn a_delete_with_no_filter_empties_the_table_however_it_is_laid_out() {
    for declaration in [BY_DAY, "(id BIGINT, ts TIMESTAMP)"] {
        for statement in ["DELETE FROM t", "DELETE FROM t WHERE true", "TRUNCATE t"] {
            let mut db = Database::new();
            create_filled_table(&mut db, declaration, AROUND_MIDNIGHT);

            db.execute(statement);
            let emptied = list_ids(&mut db);
            db.execute("INSERT INTO t VALUES (9, '2026-01-01')");

            assert!(emptied.is_empty(), "{statement} on {declaration}");
            assert_eq!(list_ids(&mut db), [9]);
        }
    }
}

#[test]
fn a_delete_of_nothing_commits_nothing() {
    let mut db = Database::new();
    create_filled_table(&mut db, BY_DAY, AROUND_MIDNIGHT);
    let versions = count_versions(&db);

    db.execute("DELETE FROM t WHERE ts >= '2027-01-01'");

    assert_eq!(count_versions(&db), versions);
    assert_eq!(list_ids(&mut db).len(), 8);
}

#[test]
fn statements_that_need_more_than_the_tables_partitions_are_refused() {
    let mut db = Database::new();
    create_filled_table(&mut db, BY_DAY, AROUND_MIDNIGHT);
    db.execute("CREATE TABLE other (id BIGINT, ts TIMESTAMP)");
    let versions = count_versions(&db);

    for (statement, reason) in [
        ("DELETE FROM t USING other WHERE t.ts = other.ts", "USING"),
        (
            "DELETE FROM t WHERE ts IN (SELECT ts FROM other)",
            "subquery",
        ),
        (
            "DELETE FROM t WHERE ts < (SELECT max(ts) FROM other)",
            "subquery",
        ),
        (
            "DELETE FROM t WHERE ts < '2026-01-02' RETURNING id",
            "RETURNING",
        ),
        ("DELETE FROM t RETURNING *", "RETURNING"),
        (
            "WITH gone AS (DELETE FROM t RETURNING id) SELECT * FROM gone",
            "RETURNING",
        ),
    ] {
        let error = db.try_execute(statement).expect_err(statement);
        assert!(error.contains(reason), "{statement}: {error}");
    }

    assert_eq!(count_versions(&db), versions);
}

#[test]
fn a_long_list_and_a_condition_that_is_never_true_are_refused() {
    let mut db = Database::new();
    create_filled_table(&mut db, BY_DAY, AROUND_MIDNIGHT);
    let versions = count_versions(&db);

    for (condition, reason) in [
        (
            "ts::DATE IN ('2026-01-01', '2026-01-02', '2026-01-03', '2026-01-05', '2026-01-07')",
            "a long IN list",
        ),
        ("false", "never true"),
        ("ts = NULL", "never true"),
        (
            "ts >= '2999-01-01' AND ts < CURRENT_DATE - INTERVAL '30 days'",
            "never true",
        ),
    ] {
        let error = db
            .try_execute(&format!("DELETE FROM t WHERE {condition}"))
            .expect_err(condition);
        assert!(error.contains(reason), "{condition}: {error}");
    }

    assert_eq!(count_versions(&db), versions);
    assert_eq!(list_ids(&mut db).len(), 8);
}

#[test]
fn an_explained_delete_commits_nothing() {
    let mut db = Database::new();
    create_filled_table(&mut db, BY_DAY, AROUND_MIDNIGHT);
    let versions = count_versions(&db);

    db.execute("EXPLAIN DELETE FROM t WHERE ts < '2026-01-02'");

    assert_eq!(count_versions(&db), versions);
}

#[test]
fn a_delta_table_refuses_a_delete() {
    let mut db = Database::in_format(TableFormat::Delta);
    create_filled_table(
        &mut db,
        "(id BIGINT, region VARCHAR) PARTITIONED BY (region)",
        "(1, 'eu')",
    );

    let error = db
        .try_execute("DELETE FROM t WHERE region = 'eu'")
        .unwrap_err();

    assert!(error.contains("Delta"), "{error}");
    assert_eq!(list_ids(&mut db), [1]);
}

#[test]
fn a_delete_removes_the_rows_of_an_insert_that_was_queued_before_it() {
    let mut db = Database::new();
    db.execute("CREATE TABLE t (value BIGINT) PARTITIONED BY (value)");
    let table = db
        .datastore
        .table_handle(&SchemaQualifiedTableName::in_default_schema("t"))
        .unwrap();
    let datastore = Arc::clone(&db.datastore);

    std::thread::scope(|scope| {
        let paused = db.runtime.block_on(hold_commit_lock(&table));
        scope.spawn(|| insert_rows(&datastore, "t", vec![int_batch(&[1, 2])]));
        wait_for_queued_commits(&table, 1);
        let delete = scope.spawn(|| db.execute("DELETE FROM t WHERE value = 1"));
        wait_for_queued_commits(&table, 2);
        drop(paused);
        delete.join().unwrap();
    });

    let rows = db.execute("SELECT value FROM t");
    assert_eq!(collect_i64s(&rows, 0), [2]);
}

/// Replace the one file of `t`, rows of `value = 1`, the way a compaction
/// of another process does, with the file `merged.parquet`.
fn merge_from_another_process(db: &Database) {
    let directory = db.table_directory("t");
    let file = live_data_file_names(&db.root_uri(), &directory).unwrap()[0].clone();
    let bytes = std::fs::read(db.table_path("t").join(&file)).unwrap();
    db.runtime
        .block_on(commit_external_replace(
            &db.root_uri(),
            &directory,
            &[&file],
            "merged.parquet",
            &bytes,
            1,
        ))
        .unwrap();
}

#[test]
fn a_delete_removes_the_file_a_compaction_merged_its_rows_into() {
    let mut db = Database::new();
    db.execute("CREATE TABLE t (value BIGINT)");
    db.execute("INSERT INTO t VALUES (1)");
    let transaction = Arc::clone(&db.datastore).begin_transaction();
    let table = transaction
        .bind_table(
            planner::DEFAULT_DATASTORE_NAME,
            &SchemaQualifiedTableName::in_default_schema("t"),
        )
        .unwrap()
        .unwrap();
    table
        .compile_delete(&[], &iceberg_support::shared_dispatcher())
        .unwrap()
        .collect()
        .unwrap();
    merge_from_another_process(&db);

    let deleted_rows = db.runtime.block_on(transaction.commit()).unwrap();

    assert_eq!(deleted_rows, 1);
    assert_eq!(
        single_i64(&db.execute("SELECT count(*) FROM t")),
        0,
        "the merged file holds only deleted rows"
    );
}

#[test]
fn the_files_of_a_delete_are_reclaimed_once_its_snapshots_expire() {
    let mut db = Database::new();
    create_filled_table(&mut db, BY_DAY, AROUND_MIDNIGHT);
    let table_path = db.table_path("t");
    let vacuum = |db: &Database, at_ms: u64| {
        let vacuumer = Vacuumer::new(DEFAULT_VACUUM_POLL, db.datastore.clone());
        db.runtime
            .block_on(Arc::new(vacuumer).vacuum_all(at_ms))
            .unwrap();
    };

    db.execute("DELETE FROM t WHERE ts < '2026-01-02'");
    vacuum(&db, now_ms());
    let inside_window = parquet_files_in(&table_path).len();
    vacuum(&db, now_ms() + FIVE_HOURS_MS);
    let after_partial_delete = parquet_files_in(&table_path).len();
    let kept_ids = list_ids(&mut db);
    db.execute("DELETE FROM t");
    vacuum(&db, now_ms() + FIVE_HOURS_MS);

    assert_eq!(inside_window, 6);
    assert_eq!(after_partial_delete, 3);
    assert_eq!(kept_ids, [5, 6, 7, 8]);
    assert!(parquet_files_in(&table_path).is_empty());
    assert!(list_ids(&mut db).is_empty());
}
