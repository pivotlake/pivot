//! `CREATE FUNCTION` on a server that can check, compile and load functions. Only the `pivot`
//! that `packaging/functions/build.py` builds can:
//!
//!     packaging/functions/build.py --verus <folder> --output <build>
//!     PIVOT_FUNCTIONS_BUILD=<build> cargo test -p bin --test call_function -- --ignored

mod common;

use bytes::Bytes;
use common::{connect_client, pick_free_port, select_rows};
use futures::SinkExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio_postgres::Client;

const COUNT_LOGS: &str = "FUNCTION count_logs(start_time TIMESTAMP, end_time TIMESTAMP) FOR $$
    SELECT service, count(*) FROM logs WHERE time >= ? AND time < ? GROUP BY service
$$ LANGUAGE verus FROM STDIN";

const CALL: &str = "SELECT * FROM count_logs('2026-01-02', '2026-01-03') ORDER BY service";

/// A `pivot` that runs until this is dropped.
struct PivotProcess {
    process: Child,
    port: u16,
}

impl Drop for PivotProcess {
    fn drop(&mut self) {
        self.process.kill().unwrap();
        self.process.wait().unwrap();
    }
}

impl PivotProcess {
    fn start(directory: &Path) -> Self {
        let build = PathBuf::from(std::env::var("PIVOT_FUNCTIONS_BUILD").unwrap());
        let port = pick_free_port();
        let metastore = directory.join("metastore.yaml");
        if !metastore.exists() {
            std::fs::write(&metastore, "{}").unwrap();
        }
        let config = format!(
            "{{memory: 1g, workers: 2, function_tools: {}, server: {{bind: '127.0.0.1:{port}'}}, \
             datastores: {{hot: {{kind: pivotlake, location: {}, default: true}}}}, \
             metastore: {{kind: file, path: {}}}}}",
            build.join("function-tools").display(),
            directory.join("data").display(),
            metastore.display(),
        );
        let config_file = directory.join("config.yaml");
        std::fs::write(&config_file, config).unwrap();
        let mut pivot = Command::new(build.join("pivot"));
        pivot.args(["server", "--config"]).arg(config_file);
        Self {
            process: pivot.stdout(Stdio::null()).spawn().unwrap(),
            port,
        }
    }

    async fn connect(&mut self) -> Client {
        let address = format!("127.0.0.1:{}", self.port);
        while std::net::TcpStream::connect(&address).is_err() {
            assert!(self.process.try_wait().unwrap().is_none(), "pivot ended");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        connect_client(self.port).await
    }
}

fn read_source() -> Vec<u8> {
    let folder = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/functions/count_logs");
    let mut archive = tar::Builder::new(Vec::new());
    archive.append_dir_all(".", folder).unwrap();
    archive.into_inner().unwrap()
}

/// Sends `source` as the code of a function, and returns the error of the server.
async fn send_source(client: &Client, statement: &str, source: Vec<u8>) -> Option<String> {
    let upload = client.copy_in(statement).await.unwrap();
    futures::pin_mut!(upload);
    upload.send(Bytes::from(source)).await.unwrap();
    let error = upload.finish().await.err()?;
    Some(error.as_db_error().unwrap().message().to_string())
}

#[tokio::test]
#[ignore = "needs the pivot and the tools that packaging/functions/build.py builds"]
async fn creates_a_function_and_calls_it() {
    let directory = TempDir::new().unwrap();
    let mut pivot = PivotProcess::start(directory.path());
    let client = pivot.connect().await;
    let setup = "CREATE TABLE logs (id BIGINT, service VARCHAR, time TIMESTAMP);
        INSERT INTO logs VALUES (1, 'a', '2026-01-02'), (2, 'b', '2026-01-02 12:00:00'),
            (3, NULL, '2026-01-02'), (4, 'a', '2026-01-03'), (5, 'a', '2026-01-02'), (6, 'a', NULL);
        INSERT INTO logs SELECT range, 'service ' || (range % 3),
            make_timestamp(1767225600000000 + range * 7000000) FROM range(50000)";
    for statement in setup.split(';') {
        client.simple_query(statement).await.unwrap();
    }
    let source = read_source();
    let other_query = COUNT_LOGS.replace("time < ?", "time <= ?");

    let created = send_source(&client, &format!("CREATE {COUNT_LOGS}"), source.clone()).await;
    let replace = format!("CREATE OR REPLACE {other_query}");
    let replaced = send_source(&client, &replace, source).await;
    let rows = select_rows(&client, CALL).await;
    let in_query = "SELECT sum(\"count_star()\") FROM count_logs('2026-01-02', NULL)";
    let without_end = select_rows(&client, in_query).await;

    assert_eq!(created, None);
    assert!(replaced.unwrap().starts_with("the code is not proved"));
    let expected = select_rows(
        &client,
        "SELECT service, count(*) FROM logs
            WHERE time >= '2026-01-02' AND time < '2026-01-03' GROUP BY service ORDER BY service",
    )
    .await;
    assert_eq!(expected.len(), 6);
    assert_eq!(rows, expected);
    assert_eq!(without_end, [[None]]);

    drop(pivot);
    let mut pivot = PivotProcess::start(directory.path());
    let client = pivot.connect().await;
    let deadline = Instant::now() + Duration::from_secs(60);
    while client.simple_query(CALL).await.is_err() {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    assert_eq!(select_rows(&client, CALL).await, expected);
}
