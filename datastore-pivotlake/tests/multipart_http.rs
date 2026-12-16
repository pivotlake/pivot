//! Exercise GCS's XML multipart API on loopback. The shared fake-gcs-server
//! handles ordinary PUTs but rejects the XML multipart POST with HTTP 405.
mod common;

use object_storage::{GcsStore, ObjectPath, ObjectStore};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet_engine::{TableColumns, writing::compacting::compact_to_object_store};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

const TEST_ENDPOINT: &str = "PIVOT_MULTIPART_TEST_ENDPOINT";

/// Each child gets its own emulator address without mutating the environment
/// of other tests. The parent owns the listener and checks the wire requests.
fn run_compaction(endpoint: &str, test: &str) -> std::process::Child {
    Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test])
        .env(TEST_ENDPOINT, endpoint)
        .env("STORAGE_EMULATOR_HOST", endpoint)
        .spawn()
        .unwrap()
}

fn compact() -> Result<(), String> {
    let dispatcher = common::dispatch_with_buffers(2, 64);
    let rows = arrow_array::RecordBatch::try_from_iter([(
        "key",
        Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3])) as arrow_array::ArrayRef,
    )])
    .unwrap();
    let (_directory, table) = common::parquet_table(&dispatcher, &[rows], false);
    let store = GcsStore::with_default_credentials("gs://lake/root").unwrap();
    assert!(store.supports_multipart());

    compact_to_object_store(
        &dispatcher,
        &table,
        &[],
        Arc::new(store),
        &ObjectPath::new("out"),
        &TableColumns::by_name(Vec::new()),
        usize::MAX,
        usize::MAX,
    )
    .map(|_| ())
    .map_err(|error| error.to_string())
}

/// Read one complete request before choosing how to respond.
fn receive(listener: &TcpListener) -> (std::net::TcpStream, String, Vec<u8>) {
    const TIMEOUT: Duration = Duration::from_secs(10);
    listener.set_nonblocking(true).unwrap();
    let start = Instant::now();
    let stream = loop {
        match listener.accept() {
            Ok((stream, _)) => break stream,
            Err(error)
                if error.kind() == std::io::ErrorKind::WouldBlock && start.elapsed() < TIMEOUT =>
            {
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(error) => panic!("missing multipart request: {error}"),
        }
    };
    stream.set_nonblocking(false).unwrap();
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    let mut input = BufReader::new(&stream);
    let mut line = String::new();
    input.read_line(&mut line).unwrap();
    let mut length = 0;
    for header in input.by_ref().lines().map(Result::unwrap) {
        if header.is_empty() {
            break;
        }
        if let Some(value) = header.to_lowercase().strip_prefix("content-length:") {
            length = value.trim().parse().unwrap();
        }
    }
    let mut data = vec![0; length];
    input.read_exact(&mut data).unwrap();
    (stream, line, data)
}

fn reply(listener: &TcpListener, body: &str) -> (String, Vec<u8>) {
    let (mut stream, line, data) = receive(listener);
    write!(stream, "HTTP/1.1 200 OK\r\nConnection: close\r\nETag: \"part\"\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
    (line, data)
}

fn upload(listener: &TcpListener, result: &str) -> Vec<u8> {
    let (create, _) = reply(
        listener,
        "<InitiateMultipartUploadResult><UploadId>a+b=</UploadId></InitiateMultipartUploadResult>",
    );
    let (part, bytes) = reply(listener, "");
    let (complete, xml) = reply(listener, result);

    assert!(create.starts_with("POST /lake/root/out/pivot-") && create.contains("?uploads="));
    assert!(part.starts_with("PUT ") && part.contains("partNumber=1&uploadId=a%2Bb%3D"));
    assert!(complete.starts_with("POST ") && complete.contains("?uploadId=a%2Bb%3D"));
    assert!(
        String::from_utf8(xml)
            .unwrap()
            .contains("<ETag>&quot;part&quot;</ETag>")
    );
    bytes
}

#[test]
fn gcs_writes_readable_parquet() {
    if std::env::var_os(TEST_ENDPOINT).is_some() {
        return compact().unwrap();
    }
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", server.local_addr().unwrap());

    let mut child = run_compaction(&endpoint, "gcs_writes_readable_parquet");
    let bytes = upload(
        &server,
        "<CompleteMultipartUploadResult><ETag>final</ETag></CompleteMultipartUploadResult>",
    );

    assert!(child.wait().unwrap().success());
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
    assert_eq!(reader.metadata().file_metadata().num_rows(), 3);
}

#[test]
fn failed_completion_aborts_and_removes_the_unpublished_file() {
    if std::env::var_os(TEST_ENDPOINT).is_some() {
        assert!(compact().unwrap_err().contains("InvalidPart"));
        return;
    }
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", server.local_addr().unwrap());

    let mut child = run_compaction(
        &endpoint,
        "failed_completion_aborts_and_removes_the_unpublished_file",
    );
    upload(&server, "<Error><Code>InvalidPart</Code></Error>");
    let (abort, _) = reply(&server, "");
    let (delete, _) = reply(&server, "");

    assert!(child.wait().unwrap().success());
    assert!(abort.starts_with("DELETE ") && abort.contains("uploadId=a%2Bb%3D"));
    assert!(delete.starts_with("DELETE /storage/v1/b/lake/o/"));
}

#[cfg(target_os = "linux")]
#[test]
fn multipart_completion_uses_the_retried_parts_etag() {
    if std::env::var_os(TEST_ENDPOINT).is_some() {
        return compact().unwrap();
    }
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", server.local_addr().unwrap());
    let mut child = run_compaction(
        &endpoint,
        "multipart_completion_uses_the_retried_parts_etag",
    );

    reply(&server, "<Result><UploadId>retry</UploadId></Result>");
    let (mut stream, original, _) = receive(&server);
    stream
        .write_all(b"HTTP/1.1 200 OK\r\nETag: stale\r\nContent-Length: 1\r\n\r\n")
        .unwrap();
    drop(stream);
    let (retry, _) = reply(&server, "");
    let (_, xml) = reply(&server, "<Result><ETag>final</ETag></Result>");

    assert!(child.wait().unwrap().success());
    assert_eq!(original, retry);
    assert!(
        String::from_utf8(xml)
            .unwrap()
            .contains("<ETag>&quot;part&quot;</ETag>")
    );
}
