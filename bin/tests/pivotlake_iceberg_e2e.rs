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

#[test]
fn a_delete_reports_how_many_rows_it_removed() {
    let location = TempDir::new().unwrap();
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
    let port = start_server_from_config(&config);

    let (deleted_rows, deleted_again, explained, tag, count) = block_on(async {
        let client = connect_client(port).await;
        client
            .simple_query("CREATE TABLE events (id BIGINT, day DATE) PARTITIONED BY (day)")
            .await
            .unwrap();
        client
            .simple_query(
                "INSERT INTO events VALUES \
                 (1, '2024-02-28'), (2, '2024-02-28'), (3, '2024-02-29'), (4, '2024-03-01')",
            )
            .await
            .unwrap();
        let delete = "DELETE FROM events WHERE day < '2024-02-29'";
        let explained = select_rows(&client, &format!("EXPLAIN {delete}")).await;
        let deleted_rows = client.execute(delete, &[]).await.unwrap();
        let deleted_again = client.execute(delete, &[]).await.unwrap();
        let tag = tokio::task::spawn_blocking(move || {
            let mut raw = RawConn::connect(port);
            raw.query("DELETE FROM events WHERE day = '2024-02-29'");
            command_tag(&raw.read_until_ready())
        })
        .await
        .unwrap();
        let count = select_rows(&client, "SELECT count(*) FROM events").await;
        (deleted_rows, deleted_again, explained, tag, count)
    });

    assert!(
        explained
            .iter()
            .flatten()
            .flatten()
            .any(|line| line.contains("Delete")),
        "{explained:?}"
    );
    assert_eq!(deleted_rows, 2);
    assert_eq!(deleted_again, 0);
    assert_eq!(tag.as_deref(), Some("DELETE 1"));
    assert_eq!(count, vec![vec![Some("1".to_string())]]);
}

fn iceberg_server() -> (TempDir, u16) {
    let location = TempDir::new().unwrap();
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
    let port = start_server_from_config(&config);
    (location, port)
}

/// A COPY writes through the path an INSERT does: its rows land in a file
/// per day, the table shows the term it was created by, and a filter on the
/// timestamp returns the rows of the days it keeps.
#[test]
fn a_copy_into_a_table_partitioned_by_day_lands_a_file_per_day() {
    let (_location, port) = iceberg_server();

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

async fn copy_lists(
    client: &tokio_postgres::Client,
    sql: &str,
    data: impl Into<bytes::Bytes>,
) -> Result<u64, tokio_postgres::Error> {
    use futures::SinkExt;
    let mut sink = Box::pin(client.copy_in(sql).await?);
    sink.send(data.into()).await?;
    sink.as_mut().finish().await
}

#[tokio::test]
async fn copy_text_list_columns_accept_one_json_array_per_field() {
    let (_location, port) = iceberg_server();
    let client = connect_client(port).await;
    client
        .simple_query("CREATE TABLE events (n BIGINT, tags VARCHAR[], matrix INTEGER[][])")
        .await
        .unwrap();
    let input = concat!(
        "1\t\\N\t[]\n",
        "2\t[]\t\\N\n",
        "3\t[\"a,b\",null,\"雪\"]\t[[1,null],[],null,[9]]\n",
    );

    let copied = copy_lists(&client, "COPY events FROM STDIN", input)
        .await
        .unwrap();
    let rows = select_rows(&client, "SELECT tags, matrix FROM events ORDER BY n").await;

    assert_eq!(copied, 3);
    assert_eq!(
        rows,
        vec![
            vec![None, Some("[]".into())],
            vec![Some("[]".into()), None],
            vec![
                Some(r#"["a,b",null,"雪"]"#.into()),
                Some("[[1,null],[],null,[9]]".into())
            ],
        ]
    );
}

#[tokio::test]
async fn copy_text_invalid_list_rolls_back() {
    let (_location, port) = iceberg_server();
    let client = connect_client(port).await;
    client
        .simple_query("CREATE TABLE events (tags VARCHAR[])")
        .await
        .unwrap();

    for input in [
        "[\"ok\"]\n[\"one\"][\"two\"]\n",
        "[]\n[\n",
        "\"single\"\n",
        "\n",
    ] {
        let error = copy_lists(&client, "COPY events FROM STDIN", input)
            .await
            .unwrap_err();

        assert!(
            error
                .as_db_error()
                .unwrap()
                .message()
                .contains("column \"tags\""),
            "{error:?}"
        );
    }
    let rows = select_rows(&client, "SELECT count(*) FROM events").await;
    assert_eq!(rows, vec![vec![Some("0".into())]]);
}

#[tokio::test]
async fn copy_arrow_list_elements_are_cast_to_the_target_type() {
    use arrow_array::{ArrayRef, ListArray, RecordBatch, types::Int32Type};
    let (_location, port) = iceberg_server();
    let client = connect_client(port).await;
    client
        .simple_query("CREATE TABLE events (samples BIGINT[])")
        .await
        .unwrap();
    let values = ListArray::from_iter_primitive::<Int32Type, _, _>([
        Some(vec![Some(12), None, Some(-3)]),
        None,
        Some(vec![]),
    ]);
    let batch =
        RecordBatch::try_from_iter([("client_name", Arc::new(values) as ArrayRef)]).unwrap();
    let mut bytes = Vec::new();
    let mut writer =
        arrow::ipc::writer::StreamWriter::try_new(&mut bytes, &batch.schema()).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    drop(writer);

    let copied = copy_lists(&client, "COPY events FROM STDIN WITH (FORMAT arrow)", bytes)
        .await
        .unwrap();
    let mut rows = select_rows(&client, "SELECT samples FROM events").await;

    assert_eq!(copied, 3);
    rows.sort();
    assert_eq!(
        rows,
        vec![
            vec![None],
            vec![Some("[12,null,-3]".into())],
            vec![Some("[]".into())]
        ]
    );
}
