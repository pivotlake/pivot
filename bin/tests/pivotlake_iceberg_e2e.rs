//! End-to-end pgwire tests of a pivot-managed Iceberg datastore: a config
//! file whose `iceberg` datastore names a `location` rather than a catalog,
//! served to a Postgres client that creates, fills and reads a table, which
//! lands in that location as an Iceberg table.

mod common;

use std::net::SocketAddr;
use std::sync::Arc;
use std::thread;

use bin::server::{Config, Server};
use catalog::PivotCatalog;
use catalog::metastore::Metastore;
use common::{
    RawConn, command_tag, connect_client, pick_free_port, select_rows, wait_until_listening,
};
use dispatch::Dispatch;
use metastore_disk::DiskMetastore;
use tempfile::TempDir;

/// Start a server whose entire configuration is `config_yaml`, on a dedicated
/// thread, and return the port once it is listening.
fn start_server_from_config(config_yaml: &str) -> u16 {
    let port = pick_free_port();
    let bind: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let workers = core_affinity::get_core_ids().unwrap().len().clamp(1, 4);
    let directory = TempDir::new().unwrap();
    let config_path = directory.path().join("pivot.yaml");
    std::fs::write(&config_path, config_yaml).unwrap();

    let server_thread = thread::spawn(move || {
        let _directory = directory;
        let dispatch = Dispatch::spin_up(workers, 32, None);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let config = Config::open(&config_path).unwrap();
            let metastore = Arc::new(
                DiskMetastore::open(
                    config.entries,
                    None,
                    config.datastore_refresh_interval.as_duration(),
                )
                .unwrap(),
            );
            let datastores = metastore
                .open_datastores(dispatch.dispatcher())
                .await
                .unwrap();
            let default_name = metastore.default_datastore_name().to_string();
            let catalog = Arc::new(
                PivotCatalog::new(datastores, default_name, metastore.clone())
                    .unwrap()
                    .with_external_parquet_read_context(
                        dispatch.dispatcher(),
                        metastore.external_store_factory(),
                    ),
            );
            let server = Server::new(bind, dispatch, catalog, metastore).unwrap();
            let _ = server.serve(Box::pin(std::future::pending::<()>())).await;
        });
    });

    wait_until_listening(bind, &server_thread);
    port
}

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

#[test]
fn an_iceberg_pivotlake_datastore_serves_writes_and_reads_over_pgwire() {
    let location = TempDir::new().unwrap();
    let config = format!(
        "datastore_refresh_interval: 100ms
datastores:
  events:
    kind: pivotlake
    table_format: iceberg
    location: {}
    default: true
    vacuum: false
",
        location.path().display()
    );

    let (count, total, data_paths) = block_on(async {
        let client = connect_client(start_server_from_config(&config)).await;
        client
            .simple_query("CREATE TABLE events (name VARCHAR, value BIGINT)")
            .await
            .unwrap();
        client
            .simple_query("INSERT INTO events VALUES ('a', 1), ('b', 2), ('c', 3)")
            .await
            .unwrap();
        let count = select_rows(&client, "SELECT count(*) FROM events").await;
        let total = select_rows(
            &client,
            "SELECT CAST(sum(value) AS BIGINT) FROM events WHERE value > 1",
        )
        .await;
        let data_paths = select_rows(&client, "SELECT data_path FROM system.datastores").await;
        (count, total, data_paths)
    });

    assert_eq!(count, vec![vec![Some("3".to_string())]]);
    assert_eq!(total, vec![vec![Some("5".to_string())]]);
    let data_path = data_paths[0][0].clone().unwrap();
    assert!(
        data_path.contains(location.path().to_str().unwrap()),
        "{data_path}"
    );
    let index: serde_json::Value = serde_json::from_slice(
        &std::fs::read(location.path().join("_pivot_manifest.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(index["table_format"], "iceberg");
    let table_directory = index["table_locations"]
        .as_object()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .as_str()
        .unwrap()
        .to_string();
    let metadata_dir = location.path().join(&table_directory).join("metadata");
    assert!(
        metadata_dir
            .join("v00000000000000000002.metadata.json")
            .is_file()
    );
    assert!(!metadata_dir.join("version-hint.text").exists());
}

fn start_iceberg_server(location: &TempDir) -> u16 {
    let config = format!(
        "datastores:
  events:
    kind: pivotlake
    table_format: iceberg
    location: {}
    default: true
    vacuum: false
",
        location.path().display()
    );
    start_server_from_config(&config)
}

/// A COPY writes through the path an INSERT does: its rows land in a file
/// per day, the table shows the term it was created by, and a filter on the
/// timestamp returns the rows of the days it keeps.
#[test]
fn a_copy_into_a_table_partitioned_by_day_lands_a_file_per_day() {
    let location = TempDir::new().unwrap();
    let port = start_iceberg_server(&location);

    let (copied, partition_key, partitions, march) = block_on(async {
        let client = connect_client(port).await;
        client
            .simple_query("CREATE TABLE events (id BIGINT, ts TIMESTAMP) PARTITIONED BY (day(ts))")
            .await
            .unwrap();
        let copied = tokio::task::spawn_blocking(move || {
            let mut raw = RawConn::connect(port);
            raw.query("COPY events FROM STDIN");
            let (kind, _) = raw.read_message();
            assert_eq!(kind, b'G', "expected CopyInResponse");
            raw.copy_data(
                b"1\t2024-02-29 23:59:59\n2\t2024-03-01 00:00:00\n3\t2024-03-01 08:00:00\n",
            );
            raw.copy_done();
            command_tag(&raw.read_until_ready())
        })
        .await
        .unwrap();
        let partition_key = select_rows(
            &client,
            "SELECT partition_key FROM system.tables WHERE name = 'events'",
        )
        .await;
        let partitions = select_rows(
            &client,
            "SELECT f.partition \
             FROM system.table_files f JOIN system.tables t ON f.table_id = t.id \
             WHERE t.name = 'events' ORDER BY f.partition",
        )
        .await;
        let march = select_rows(
            &client,
            "SELECT id FROM events WHERE ts >= TIMESTAMP '2024-03-01 00:00:00' ORDER BY id",
        )
        .await;
        (copied, partition_key, partitions, march)
    });

    assert_eq!(copied.as_deref(), Some("COPY 3"));
    assert_eq!(partition_key, vec![vec![Some("day(ts)".to_string())]]);
    assert_eq!(
        partitions,
        vec![
            vec![Some("ts_day=2024-02-29".to_string())],
            vec![Some("ts_day=2024-03-01".to_string())],
        ]
    );
    assert_eq!(
        march,
        vec![vec![Some("2".to_string())], vec![Some("3".to_string())]]
    );
}

#[test]
fn delete_reports_the_affected_rows_and_explain_only_runs_with_analyze() {
    let location = TempDir::new().unwrap();
    let port = start_iceberg_server(&location);
    let mut connection = RawConn::connect(port);
    let mut run = |sql: &str| {
        connection.query(sql);
        connection.read_until_ready()
    };
    run("CREATE TABLE events (id BIGINT, dt DATE) PARTITIONED BY (dt)");
    run("INSERT INTO events VALUES (1, '2026-01-01'), (2, '2026-01-01'), (3, '2026-01-02')");

    let explained = run("EXPLAIN DELETE FROM events");
    let deleted = run("DELETE FROM events WHERE dt = DATE '2026-01-01'");
    let repeated = run("DELETE FROM events WHERE dt = DATE '2026-01-01'");
    let analyzed = run("EXPLAIN ANALYZE DELETE FROM events");
    let empty = run("DELETE FROM events");

    assert!(
        explained.iter().any(|(kind, _)| *kind == b'D'),
        "{explained:?}"
    );
    assert_eq!(command_tag(&deleted).as_deref(), Some("DELETE 2"));
    assert_eq!(command_tag(&repeated).as_deref(), Some("DELETE 0"));
    assert!(
        analyzed.iter().any(|(kind, _)| *kind == b'D'),
        "{analyzed:?}"
    );
    assert_eq!(command_tag(&empty).as_deref(), Some("DELETE 0"));
}

#[test]
fn a_prepared_delete_binds_each_execution_to_the_current_snapshot() {
    let location = TempDir::new().unwrap();
    let port = start_iceberg_server(&location);
    block_on(async {
        let client = connect_client(port).await;
        client
            .simple_query("CREATE TABLE events (id BIGINT) PARTITIONED BY (id)")
            .await
            .unwrap();
        client
            .simple_query("INSERT INTO events VALUES (1), (2)")
            .await
            .unwrap();
        let statement = client
            .prepare("DELETE FROM events WHERE id = 1")
            .await
            .unwrap();

        let first = client.execute(&statement, &[]).await.unwrap();
        client
            .simple_query("INSERT INTO events VALUES (1), (1)")
            .await
            .unwrap();
        let second = client.execute(&statement, &[]).await.unwrap();

        assert!(statement.columns().is_empty());
        assert_eq!((first, second), (1, 2));
        assert_eq!(
            select_rows(&client, "SELECT id FROM events").await,
            [[Some("2".to_string())]]
        );
    });
}
