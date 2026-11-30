//! Concurrent transactions sharing versions without crossing maintenance turns.

mod common;
mod group_commit_support;
mod iceberg_support;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch};
use datastore_pivotlake::{Error, TableFormat, Vacuumer};
use group_commit_support::{
    RejectingStore, commit_together, hold_table, stage_insert, stage_rows, start_commit,
};
use iceberg_support::{Database, FIVE_HOURS_MS, collect_i64s, int_batch, now_ms, parquet_files_in};
use iceberg_tables::iceberg::spec::{Operation, TableMetadata, Transform, UnboundPartitionSpec};
use iceberg_tables::test_support::{Faults, FaultyStore};
use object_storage::{LocalStore, ObjectStore};
use planner::catalog::SchemaQualifiedTableName;
use tempfile::TempDir;

#[test]
fn merge_concurrent_inserts_and_read_every_row_in_both_formats() {
    for format in [TableFormat::Iceberg, TableFormat::Delta] {
        let mut db = Database::in_format(format);
        db.execute("CREATE TABLE events (value BIGINT)");
        let version = hold_table(&db.datastore).version();
        let inserts = (0..16)
            .map(|value| stage_insert(&db.datastore, value))
            .collect();

        let results = commit_together(&db.datastore, inserts);

        assert!(results.iter().all(Result::is_ok), "{results:?}");
        assert_eq!(hold_table(&db.datastore).version(), version + 1);
        let mut reopened = Database::reopen_in_format(db.close(), format);
        let rows = reopened.execute("SELECT value FROM events ORDER BY value");
        assert_eq!(collect_i64s(&rows, 0), (0..16).collect::<Vec<_>>());
    }
}

#[test]
fn commit_a_lone_insert_without_another_writer() {
    for format in [TableFormat::Iceberg, TableFormat::Delta] {
        let mut db = Database::in_format(format);
        db.execute("CREATE TABLE events (value BIGINT)");
        let version = hold_table(&db.datastore).version();
        let insert = stage_insert(&db.datastore, 7);
        let (finished, completion) = std::sync::mpsc::channel();

        std::thread::spawn(move || finished.send(start_commit(insert).join().unwrap()).unwrap());
        let result = completion.recv_timeout(Duration::from_secs(10)).unwrap();

        result.unwrap();
        assert_eq!(hold_table(&db.datastore).version(), version + 1);
        assert_eq!(
            collect_i64s(&db.execute("SELECT value FROM events"), 0),
            [7]
        );
    }
}

#[test]
fn report_a_failed_group_to_every_member_and_delete_its_uploads() {
    let directory = TempDir::new().unwrap();
    let store = Arc::new(RejectingStore {
        inner: Arc::new(LocalStore::new(directory.path()).unwrap()),
        reject_manifests: false.into(),
        rejected_writes: 0.into(),
    });
    let mut db = Database::over_store(
        directory.path().to_string_lossy().into_owned(),
        store.clone(),
    );
    db.execute("CREATE TABLE events (value BIGINT)");
    let inserts = (0..8)
        .map(|value| stage_insert(&db.datastore, value))
        .collect();
    store.reject_manifests.store(true, Ordering::SeqCst);

    let results = commit_together(&db.datastore, inserts);

    for result in results {
        let error = read_commit_error(result.unwrap_err());
        assert!(matches!(error, Error::SharedCommit(_)), "{error:?}");
        assert!(!error.may_have_committed());
        assert!(
            error.to_string().contains("manifest write refused"),
            "{error}"
        );
    }
    assert_eq!(store.rejected_writes.load(Ordering::SeqCst), 1);
    assert_eq!(hold_table(&db.datastore).version(), 1);
    assert!(parquet_files_in(&directory.path().join(db.table_directory("events"))).is_empty());
    store.reject_manifests.store(false, Ordering::SeqCst);
    db.insert_rows("events", vec![int_batch(&[9])]);
    assert_eq!(
        collect_i64s(&db.execute("SELECT value FROM events"), 0),
        [9]
    );
}

#[test]
fn preserve_unknown_commit_outcomes_and_every_members_uploads() {
    let directory = TempDir::new().unwrap();
    let faults = Arc::new(Faults::default());
    let store: Arc<dyn ObjectStore> = Arc::new(FaultyStore {
        inner: Arc::new(LocalStore::new(directory.path()).unwrap()),
        faults: faults.clone(),
    });
    let mut db = Database::over_store(directory.path().to_string_lossy().into_owned(), store);
    db.execute("CREATE TABLE events (value BIGINT)");
    let inserts = (0..8)
        .map(|value| stage_insert(&db.datastore, value))
        .collect();
    faults.fail_metadata_puts.store(true, Ordering::SeqCst);

    let results = commit_together(&db.datastore, inserts);

    for result in results {
        let error = read_commit_error(result.unwrap_err());
        assert!(matches!(error, Error::SharedCommit(_)), "{error:?}");
        assert!(error.may_have_committed());
    }
    assert_eq!(hold_table(&db.datastore).version(), 1);
    assert_eq!(
        parquet_files_in(&directory.path().join(db.table_directory("events"))).len(),
        8
    );
}

#[test]
fn commit_a_queued_compaction_alone_between_append_groups() {
    for format in [TableFormat::Iceberg, TableFormat::Delta] {
        let mut db = Database::in_format(format);
        db.execute("CREATE TABLE events (value BIGINT)");
        db.insert_rows("events", vec![int_batch(&[0])]);
        db.insert_rows("events", vec![int_batch(&[1])]);
        let table = hold_table(&db.datastore);
        let inserts: Vec<_> = (2..6)
            .map(|value| stage_insert(&db.datastore, value))
            .collect();

        let (commits, compaction) = table.with_commit_turn(|| {
            let mut inserts = inserts.into_iter();
            let mut commits: Vec<_> = inserts.by_ref().take(2).map(start_commit).collect();
            table.wait_for_queued_commits(2);
            let datastore = db.datastore.clone();
            let compaction = std::thread::spawn(move || {
                common::run_final_round(
                    &datastore,
                    &SchemaQualifiedTableName::in_default_schema("events"),
                )
            });
            table.wait_for_queued_commits(3);
            commits.extend(inserts.map(start_commit));
            table.wait_for_queued_commits(5);
            (commits, compaction)
        });
        for commit in commits {
            commit.join().unwrap().unwrap();
        }
        compaction.join().unwrap().unwrap();

        assert_file_changes(&db, format, table.version() + 1, 2, 0);
        assert_file_changes(&db, format, table.version() + 2, 1, 2);
        assert_file_changes(&db, format, table.version() + 3, 2, 0);
        let rows = db.execute("SELECT value FROM events ORDER BY value");
        assert_eq!(collect_i64s(&rows, 0), [0, 1, 2, 3, 4, 5]);
    }
}

#[test]
fn give_snapshot_expiry_its_turn_between_append_groups() {
    let mut db = Database::new();
    db.execute("CREATE TABLE events (value BIGINT)");
    db.insert_rows("events", vec![int_batch(&[0])]);
    let table = hold_table(&db.datastore);
    let inserts: Vec<_> = (1..5)
        .map(|value| stage_insert(&db.datastore, value))
        .collect();

    let (commits, expiry) = table.with_commit_turn(|| {
        let mut inserts = inserts.into_iter();
        let mut commits: Vec<_> = inserts.by_ref().take(2).map(start_commit).collect();
        table.wait_for_queued_commits(2);
        let datastore = db.datastore.clone();
        let expiry = std::thread::spawn(move || {
            Vacuumer::new(Duration::from_secs(3600), datastore).vacuum_all(now_ms() + FIVE_HOURS_MS)
        });
        table.wait_for_queued_commits(3);
        commits.extend(inserts.map(start_commit));
        table.wait_for_queued_commits(5);
        (commits, expiry)
    });
    for commit in commits {
        commit.join().unwrap().unwrap();
    }
    expiry.join().unwrap().unwrap();

    assert_eq!(hold_table(&db.datastore).version(), table.version() + 3);
    let expired = read_metadata(&db, table.version() + 2);
    assert_eq!(expired.snapshots().count(), 1);
    assert_eq!(
        expired
            .current_snapshot()
            .unwrap()
            .summary()
            .additional_properties["total-records"],
        "3"
    );
    let rows = db.execute("SELECT value FROM events ORDER BY value");
    assert_eq!(collect_i64s(&rows, 0), [0, 1, 2, 3, 4]);
}

#[test]
fn reject_only_the_member_written_before_partition_evolution() {
    let mut db = Database::new();
    db.execute("CREATE TABLE events (value BIGINT)");
    let stale = stage_insert(&db.datastore, 0);
    repartition_events_by(&db, "value");
    let current_inserts = (1..3).map(|value| stage_insert(&db.datastore, value));
    let inserts = std::iter::once(stale).chain(current_inserts).collect();

    let mut results = commit_together(&db.datastore, inserts).into_iter();

    let error = read_commit_error(results.next().unwrap().unwrap_err());
    assert!(
        matches!(error, Error::PartitionSchemeChanged { .. }),
        "{error:?}"
    );
    assert!(results.all(|result| result.is_ok()));
    assert_eq!(hold_table(&db.datastore).version(), 3);
    assert_eq!(parquet_files_in(&db.table_path("events")).len(), 2);
    assert_eq!(
        collect_i64s(&db.execute("SELECT value FROM events ORDER BY value"), 0),
        [1, 2]
    );
}

#[test]
fn reject_the_member_staged_under_a_replaced_partition_spec_and_commit_the_rest() {
    let mut db = Database::new();
    db.execute("CREATE TABLE events (ts BIGINT, p BIGINT) PARTITIONED BY (p)");
    let stale = stage_rows(&db.datastore, build_ts_p_batch(10, 1));
    repartition_events_by(&db, "ts");
    let current = stage_rows(&db.datastore, build_ts_p_batch(20, 1));

    let mut results = commit_together(&db.datastore, vec![stale, current]).into_iter();

    let error = read_commit_error(results.next().unwrap().unwrap_err());
    assert!(
        matches!(error, Error::PartitionSchemeChanged { .. }),
        "{error:?}"
    );
    results.next().unwrap().unwrap();
    let rows_at_ten = db.execute("SELECT ts FROM events WHERE ts = 10");
    assert_eq!(collect_i64s(&rows_at_ten, 0), [0i64; 0]);
    assert_eq!(collect_i64s(&db.execute("SELECT ts FROM events"), 0), [20]);
    assert_eq!(parquet_files_in(&db.table_path("events")).len(), 1);
}

#[test]
fn reject_a_lone_insert_staged_under_a_replaced_partition_spec() {
    let mut db = Database::new();
    db.execute("CREATE TABLE events (ts BIGINT, p BIGINT) PARTITIONED BY (p)");
    let stale = stage_rows(&db.datastore, build_ts_p_batch(10, 1));
    repartition_events_by(&db, "ts");

    let result = start_commit(stale).join().unwrap();

    let error = read_commit_error(result.unwrap_err());
    assert!(
        matches!(error, Error::PartitionSchemeChanged { .. }),
        "{error:?}"
    );
    assert_eq!(hold_table(&db.datastore).version(), 2);
    assert_eq!(
        collect_i64s(&db.execute("SELECT ts FROM events"), 0),
        [0i64; 0]
    );
    assert!(parquet_files_in(&db.table_path("events")).is_empty());
}

/// One row of a table of the columns `ts BIGINT, p BIGINT`.
fn build_ts_p_batch(ts: i64, p: i64) -> RecordBatch {
    RecordBatch::try_from_iter([
        ("ts", Arc::new(Int64Array::from(vec![ts])) as _),
        ("p", Arc::new(Int64Array::from(vec![p])) as _),
    ])
    .unwrap()
}

/// Make the identity of `column` the partition spec `events` is written
/// under from now on, by publishing its next metadata version the way
/// another tool alters a table, and bring the datastore to that version.
fn repartition_events_by(db: &Database, column: &str) {
    let version = hold_table(&db.datastore).version();
    let current = read_metadata(db, version);
    let source_id = current.current_schema().field_id_by_name(column).unwrap();
    let by_column = UnboundPartitionSpec::builder()
        .add_partition_field(source_id, column, Transform::Identity)
        .unwrap()
        .build();
    let repartitioned = current
        .into_builder(None)
        .add_partition_spec(by_column)
        .unwrap()
        .set_default_partition_spec(-1)
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    let next_file = db
        .table_path("events")
        .join(format!("metadata/v{:020}.metadata.json", version + 1));
    std::fs::write(next_file, serde_json::to_vec(&repartitioned).unwrap()).unwrap();
    db.datastore.refresh_from_store().unwrap();
}

fn read_commit_error(error: planner::catalog::Error) -> Error {
    let planner::catalog::Error::Other(error) = error;
    *error.downcast::<Error>().unwrap()
}

fn read_metadata(db: &Database, version: u64) -> TableMetadata {
    let path = db
        .table_path("events")
        .join(format!("metadata/v{version:020}.metadata.json"));
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

fn assert_file_changes(
    db: &Database,
    format: TableFormat,
    version: u64,
    added: usize,
    removed: usize,
) {
    match format {
        TableFormat::Iceberg => {
            let metadata = read_metadata(db, version);
            let summary = metadata.current_snapshot().unwrap().summary();
            assert_eq!(
                summary.additional_properties["added-data-files"],
                added.to_string()
            );
            if removed > 0 {
                assert_eq!(summary.operation, Operation::Replace);
                assert_eq!(
                    summary.additional_properties["deleted-data-files"],
                    removed.to_string()
                );
            } else {
                assert_eq!(summary.operation, Operation::Append);
            }
        }
        TableFormat::Delta => {
            let log = std::fs::read_to_string(
                db.table_path("events")
                    .join(format!("_delta_log/{version:020}.json")),
            )
            .unwrap();
            let actions: Vec<serde_json::Value> = log
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(
                actions
                    .iter()
                    .filter(|action| action.get("add").is_some())
                    .count(),
                added
            );
            assert_eq!(
                actions
                    .iter()
                    .filter(|action| action.get("remove").is_some())
                    .count(),
                removed
            );
            for action in actions {
                if let Some(file) = action.get("add").or_else(|| action.get("remove")) {
                    assert_eq!(file["dataChange"], removed == 0);
                }
            }
        }
    }
}
