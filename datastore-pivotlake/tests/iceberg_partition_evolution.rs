//! A managed table another tool repartitioned: the files written before
//! keep the partition spec they were written under, so each file's
//! partition values are read by its own spec's fields, compaction leaves
//! the files of an earlier spec as they are, and a commit that replaces
//! one of them is refused.

mod iceberg_support;

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Datum as _, Int64Array, RecordBatch};
use datastore_pivotlake::test_support::{
    commit_external_replace, hold_commit_lock, live_data_file_names, live_data_file_partitions,
    metadata_versions, wait_for_queued_commits,
};
use iceberg_support::{
    Database, collect_i64s, int_parquet_bytes, parquet_files_in, try_insert_rows,
};
use iceberg_tables::iceberg::spec::{TableMetadata, Transform, UnboundPartitionSpec};
use planner::catalog::SchemaQualifiedTableName;

/// Make the identity of `column` the partition spec the table `name` of
/// `db` is written under from now on, by publishing its next metadata
/// version the way another tool alters a table, and bring the datastore to
/// that version.
fn repartition_by(db: &Database, name: &str, column: &str) {
    publish_partition_spec(db, name, column);
    db.runtime
        .block_on(db.datastore.refresh_from_store())
        .unwrap();
}

fn publish_partition_spec(db: &Database, name: &str, column: &str) {
    let metadata_dir = db.table_path(name).join("metadata");
    let versions = metadata_versions(&db.root_uri(), &db.table_directory(name)).unwrap();
    let current_version = *versions.last().unwrap();
    let current_file = metadata_dir.join(format!("v{current_version:020}.metadata.json"));
    let current: TableMetadata =
        serde_json::from_slice(&std::fs::read(&current_file).unwrap()).unwrap();
    let source_id = current.current_schema().field_id_by_name(column).unwrap();
    let by_column = UnboundPartitionSpec::builder()
        .add_partition_field(source_id, column, Transform::Identity)
        .unwrap()
        .build();
    let repartitioned = current
        .into_builder(Some(format!("file://{}", current_file.display())))
        .add_partition_spec(by_column)
        .unwrap()
        .set_default_partition_spec(-1)
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    let next_file = metadata_dir.join(format!("v{:020}.metadata.json", current_version + 1));
    std::fs::write(next_file, serde_json::to_vec(&repartitioned).unwrap()).unwrap();
}

/// The partition values of every live file of the table `name` of `db`,
/// each as its field's name and its `BIGINT` value, sorted.
fn list_partition_values(db: &Database, name: &str) -> Vec<Vec<(String, i64)>> {
    let partitions = live_data_file_partitions(&db.root_uri(), &db.table_directory(name));
    let mut tuples: Vec<Vec<(String, i64)>> = partitions
        .unwrap()
        .into_iter()
        .map(|(_, partition)| {
            let mut values: Vec<(String, i64)> = partition
                .expect("a partitioned table's file has a tuple")
                .iter()
                .map(|(field, value)| {
                    let (value, _) = value.get();
                    (field.clone(), value.as_primitive::<Int64Type>().value(0))
                })
                .collect();
            values.sort();
            values
        })
        .collect();
    tuples.sort();
    tuples
}

#[test]
fn a_file_written_before_a_repartition_keeps_the_partition_values_it_was_written_with() {
    let mut db = Database::new();
    db.execute("CREATE TABLE t (ts BIGINT, p BIGINT) PARTITIONED BY (p)");
    db.execute("INSERT INTO t VALUES (10, 1)");
    repartition_by(&db, "t", "ts");
    db.execute("INSERT INTO t VALUES (20, 2)");

    let tuples = list_partition_values(&db, "t");

    assert_eq!(
        tuples,
        [vec![("p".to_string(), 1)], vec![("ts".to_string(), 20)]]
    );
}

#[test]
fn compaction_leaves_the_files_of_an_earlier_partition_spec_as_they_are() {
    let mut db = Database::new();
    db.execute("CREATE TABLE t (ts BIGINT, p BIGINT) PARTITIONED BY (p)");
    db.execute("INSERT INTO t VALUES (10, 1)");
    db.execute("INSERT INTO t VALUES (11, 1)");
    let directory = db.table_directory("t");
    let written_by_p = live_data_file_names(&db.root_uri(), &directory).unwrap();
    repartition_by(&db, "t", "ts");
    db.execute("INSERT INTO t VALUES (20, 2)");
    db.execute("INSERT INTO t VALUES (20, 3)");

    db.compact("t", true);

    let live = live_data_file_names(&db.root_uri(), &directory).unwrap();
    assert_eq!(live.len(), 3, "{live:?}");
    assert!(written_by_p.iter().all(|name| live.contains(name)));
    let rows = db.execute("SELECT ts, p FROM t ORDER BY ts, p");
    assert_eq!(collect_i64s(&rows, 0), [10, 11, 20, 20]);
    assert_eq!(collect_i64s(&rows, 1), [1, 1, 2, 3]);
}

#[test]
fn a_commit_that_replaces_a_file_of_an_earlier_partition_spec_is_refused() {
    let mut db = Database::new();
    db.execute("CREATE TABLE t (ts BIGINT, p BIGINT) PARTITIONED BY (p)");
    db.execute("INSERT INTO t VALUES (10, 1)");
    let directory = db.table_directory("t");
    let written_by_p = live_data_file_names(&db.root_uri(), &directory).unwrap();
    repartition_by(&db, "t", "ts");

    let refusal = db
        .runtime
        .block_on(commit_external_replace(
            &db.root_uri(),
            &directory,
            &[written_by_p[0].as_str()],
            "replacement.parquet",
            &int_parquet_bytes(&[10]),
            1,
        ))
        .unwrap_err();

    let refusal = refusal.to_string();
    assert!(
        refusal.contains("a file of another partition spec is not replaced"),
        "{refusal}"
    );
    let live = live_data_file_names(&db.root_uri(), &directory).unwrap();
    assert_eq!(live, written_by_p);
}

#[test]
fn incompatible_queued_insert_does_not_fail_the_current_writers() {
    let mut db = Database::new();
    db.execute("CREATE TABLE t (ts BIGINT, p BIGINT) PARTITIONED BY (p)");
    let table = db
        .datastore
        .table_handle(&SchemaQualifiedTableName::in_default_schema("t"))
        .unwrap();
    let insert = |ts: i64| {
        let batch = RecordBatch::try_from_iter([
            ("ts", Arc::new(Int64Array::from(vec![ts])) as _),
            ("p", Arc::new(Int64Array::from(vec![1])) as _),
        ])
        .unwrap();
        try_insert_rows(&db.datastore, "t", vec![batch])
    };

    let error = std::thread::scope(|scope| {
        let paused = db.runtime.block_on(hold_commit_lock(&table));
        let stale = scope.spawn(|| insert(10));
        wait_for_queued_commits(&table, 1);
        repartition_by(&db, "t", "ts");
        scope.spawn(|| insert(20).unwrap());
        scope.spawn(|| insert(30).unwrap());
        wait_for_queued_commits(&table, 3);
        drop(paused);
        stale.join().unwrap().unwrap_err()
    });

    assert!(error.to_string().contains("partition layout"), "{error}");
    assert_eq!(parquet_files_in(&db.table_path("t")).len(), 2);
    assert_eq!(
        metadata_versions(&db.root_uri(), &db.table_directory("t")).unwrap(),
        [1, 2, 3]
    );
    let rows = db.execute("SELECT ts FROM t ORDER BY ts");
    assert_eq!(collect_i64s(&rows, 0), [20, 30]);
}

#[test]
fn losing_a_commit_race_rechecks_the_partition_layout() {
    let mut db = Database::new();
    db.execute("CREATE TABLE t (ts BIGINT, p BIGINT) PARTITIONED BY (p)");
    publish_partition_spec(&db, "t", "ts");

    let error = db.try_execute("INSERT INTO t VALUES (10, 1)").unwrap_err();

    assert!(error.contains("partition layout"), "{error}");
    assert!(parquet_files_in(&db.table_path("t")).is_empty());
    db.execute("INSERT INTO t VALUES (10, 1)");
    let rows = db.execute("SELECT ts FROM t WHERE ts = 10");
    assert_eq!(collect_i64s(&rows, 0), [10]);
}

#[test]
fn a_delete_judges_each_file_whatever_spec_it_was_written_under() {
    let mut db = Database::new();
    db.execute("CREATE TABLE t (ts BIGINT, p BIGINT) PARTITIONED BY (p)");
    db.execute("INSERT INTO t VALUES (10, 1), (20, 2), (30, 2)");
    repartition_by(&db, "t", "ts");
    db.execute("INSERT INTO t VALUES (20, 1), (40, 1), (40, 3)");

    let splitting = db.try_execute("DELETE FROM t WHERE ts = 20");
    let rows_after_refusal = db.execute("SELECT ts FROM t ORDER BY ts");
    db.execute("DELETE FROM t WHERE ts = 10 OR ts = 40");

    assert!(splitting.unwrap_err().contains("whole files"));
    assert_eq!(
        collect_i64s(&rows_after_refusal, 0),
        [10, 20, 20, 30, 40, 40]
    );
    let rows = db.execute("SELECT ts FROM t ORDER BY ts");
    assert_eq!(collect_i64s(&rows, 0), [20, 20, 30]);
}
