//! Several INSERT statements committing to one managed table at once, each
//! through a transaction of its own: every row must land exactly once.

mod iceberg_support;

use std::sync::Arc;

use arrow_array::{RecordBatch, UInt64Array};
use catalog::datastore::DatastoreTransaction as _;
use datastore_pivotlake::test_support::metadata_versions;
use iceberg_support::{
    Database, collect_i64s, insert_rows, int_batch, parquet_files_in, single_i64, try_insert_rows,
};
use planner::catalog::SchemaQualifiedTableName;

#[test]
fn waiting_inserts_share_one_iceberg_snapshot() {
    let mut db = Database::new();
    db.execute("CREATE TABLE events (value BIGINT)");
    let table = db
        .datastore
        .table_handle(&SchemaQualifiedTableName::in_default_schema("events"))
        .unwrap();

    std::thread::scope(|scope| {
        let _paused = table.pause_commits();
        for value in 1..=8 {
            let datastore = &db.datastore;
            scope.spawn(move || insert_rows(datastore, "events", vec![int_batch(&[value])]));
        }
        table.wait_for_queued_commits(8);
    });

    let mut db = Database::reopen(db.close());
    let count = db.execute("SELECT count(*) FROM events");
    let rows = db.execute("SELECT value FROM events ORDER BY value");
    assert_eq!(single_i64(&count), 8);
    assert_eq!(collect_i64s(&rows, 0), (1..=8).collect::<Vec<_>>());
    assert_eq!(
        metadata_versions(&db.root_uri(), &db.table_directory("events")).unwrap(),
        [1, 2],
        "the create and one grouped append"
    );
}

#[test]
fn queued_inserts_clean_up_their_files_if_the_table_is_replaced() {
    let mut db = Database::new();
    db.execute("CREATE TABLE events (value BIGINT)");
    let directory = db.table_path("events");
    let table = db
        .datastore
        .table_handle(&SchemaQualifiedTableName::in_default_schema("events"))
        .unwrap();

    let errors = std::thread::scope(|scope| {
        let paused = table.pause_commits();
        let writers = [1, 2].map(|value| {
            let datastore = Arc::clone(&db.datastore);
            scope.spawn(move || try_insert_rows(&datastore, "events", vec![int_batch(&[value])]))
        });
        table.wait_for_queued_commits(2);
        db.execute("DROP TABLE events");
        db.execute("CREATE TABLE events (value BIGINT)");
        db.execute("INSERT INTO events VALUES (3)");
        drop(paused);
        writers.map(|writer| writer.join().unwrap().unwrap_err().to_string())
    });

    assert_eq!(errors[0], errors[1]);
    assert!(errors[0].contains("does not exist"), "{errors:?}");
    assert!(parquet_files_in(&directory).is_empty());
    assert!(!db.datastore.publish_table(table.clone()));
    assert!(db.datastore.table_handle_by_id(&table.id()).is_none());
    assert_eq!(
        collect_i64s(&db.execute("SELECT value FROM events"), 0),
        [3]
    );
}

#[test]
fn an_insert_appends_onto_a_commit_made_after_its_transaction_began() {
    let mut db = Database::new();
    db.execute("CREATE TABLE events (value BIGINT)");
    let early = Arc::clone(&db.datastore).begin_transaction();

    db.insert_rows("events", vec![int_batch(&[1])]);
    // The transaction opened before that insert still sees the empty
    // table, yet its own insert commits on top of the latest version.
    let table = early
        .bind_table(
            planner::DEFAULT_DATASTORE_NAME,
            &SchemaQualifiedTableName::in_default_schema("events"),
        )
        .unwrap()
        .unwrap();
    let dispatcher = iceberg_support::shared_dispatcher();
    let rows = dispatch::values_input(&dispatcher, vec![int_batch(&[2])]).record_batches();
    table
        .compile_insert(rows, &dispatcher)
        .unwrap()
        .collect()
        .unwrap();
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(early.commit())
        .unwrap();

    let rows = db.execute("SELECT value FROM events ORDER BY value");
    assert_eq!(collect_i64s(&rows, 0), [1, 2]);
}

#[test]
fn maintenance_sees_only_inserts_ahead_of_it_in_the_queue() {
    let mut db = Database::new();
    db.execute("CREATE TABLE events (value BIGINT)");
    let name = SchemaQualifiedTableName::in_default_schema("events");
    let table = db.datastore.table_handle(&name).unwrap();
    let datastore = &db.datastore;

    let during_maintenance = std::thread::scope(|scope| {
        let paused = table.pause_commits();
        scope.spawn(|| insert_rows(datastore, "events", vec![int_batch(&[1])]));
        table.wait_for_queued_commits(1);
        let maintenance = scope.spawn(|| {
            let _exclusive = table.pause_commits();
            datastore
                .table_handle(&name)
                .unwrap()
                .count_stored_rows()
                .unwrap()
        });
        table.wait_for_queued_commits(2);
        scope.spawn(|| insert_rows(datastore, "events", vec![int_batch(&[2])]));
        table.wait_for_queued_commits(3);
        drop(paused);
        maintenance.join().unwrap()
    });

    assert_eq!(during_maintenance, 1);
    assert_eq!(
        datastore.table_handle(&name).unwrap().version(),
        table.version() + 2
    );
}

#[test]
fn an_unrepresentable_partition_value_fails_only_its_writer() {
    let mut db = Database::new();
    db.execute("CREATE TABLE events (value UBIGINT) PARTITIONED BY (value)");
    let table = db
        .datastore
        .table_handle(&SchemaQualifiedTableName::in_default_schema("events"))
        .unwrap();
    let insert = |value| {
        let batch =
            RecordBatch::try_from_iter([("value", Arc::new(UInt64Array::from(vec![value])) as _)])
                .unwrap();
        try_insert_rows(&db.datastore, "events", vec![batch])
    };

    let error = std::thread::scope(|scope| {
        let paused = table.pause_commits();
        scope.spawn(|| insert(1).unwrap());
        table.wait_for_queued_commits(1);
        let (send, receive) = std::sync::mpsc::channel();
        scope.spawn(move || send.send(insert(u64::MAX)).unwrap());
        let error = receive
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("an invalid partition must fail before joining the queue")
            .unwrap_err();
        scope.spawn(|| insert(2).unwrap());
        table.wait_for_queued_commits(2);
        drop(paused);
        error
    });

    assert!(error.to_string().contains("has no Iceberg form"), "{error}");
    assert_eq!(parquet_files_in(&db.table_path("events")).len(), 2);
    assert_eq!(
        metadata_versions(&db.root_uri(), &db.table_directory("events")).unwrap(),
        [1, 2]
    );
    assert_eq!(single_i64(&db.execute("SELECT count(*) FROM events")), 2);
}
