//! Capture the output of a single-file compaction over the S3 wire protocol.
use super::{ParquetTable, ROW_GROUP_ROWS, TableColumns, test_dispatcher};
use object_storage::{ObjectPath, S3Credentials, S3Keys, S3Store};
use parquet_engine::writing::compactions::{
    CompactionSize, MultipartError, compact_to_object_store,
};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;

pub fn compact(
    table: &Arc<ParquetTable>,
    keys: &[String],
    group_rows: Option<usize>,
) -> Result<bytes::Bytes, MultipartError> {
    compact_with_columns(
        test_dispatcher(),
        table,
        keys,
        group_rows,
        &TableColumns::by_name([]),
    )
}

pub fn compact_with_columns(
    dispatcher: &dispatch::DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    keys: &[String],
    group_rows: Option<usize>,
    columns: &TableColumns,
) -> Result<bytes::Bytes, MultipartError> {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let store = S3Store::with_credentials(
        "s3://test",
        S3Credentials {
            region: Some("eu-central-1".into()),
            endpoint: Some(format!("http://{address}")),
            keys: S3Keys {
                access_key: "test".into(),
                secret_key: "test".into(),
                session_token: None,
            },
        },
    )
    .unwrap();
    let capture = std::thread::spawn(move || receive_parts(listener));
    let result = compact_to_object_store(
        dispatcher,
        table,
        parquet_engine::writing::compactions::InputOrder::Sorted(keys),
        Arc::new(store),
        &ObjectPath::new("output"),
        columns,
        CompactionSize {
            row_group_rows: group_rows.unwrap_or(ROW_GROUP_ROWS),
            target_file_bytes: usize::MAX,
            max_waiting_bytes_in_memory: usize::MAX,
        },
    );
    // An empty connection ends the capture even if planning failed before any PUT.
    drop(TcpStream::connect(address).unwrap());
    let bytes = capture.join().unwrap();
    let files = result?;
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].file.size, bytes.len() as u64);
    Ok(bytes)
}

fn receive_parts(listener: TcpListener) -> bytes::Bytes {
    let mut parts = BTreeMap::new();
    for stream in listener.incoming() {
        let mut stream = stream.unwrap();
        let mut input = BufReader::new(&stream);
        let mut request = String::new();
        if input.read_line(&mut request).unwrap() == 0 {
            break;
        }
        let mut length = 0;
        for header in input.by_ref().lines().map(Result::unwrap) {
            if header.is_empty() {
                break;
            }
            if let Some(value) = header.to_ascii_lowercase().strip_prefix("content-length:") {
                length = value.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; length];
        input.read_exact(&mut body).unwrap();
        let response = if request.contains("?uploads") {
            "<InitiateMultipartUploadResult><UploadId>test</UploadId></InitiateMultipartUploadResult>"
        } else if let Some((_, query)) = request.split_once("partNumber=") {
            let number = query.split('&').next().unwrap().parse::<usize>().unwrap();
            parts.insert(number, body);
            ""
        } else if request.starts_with("POST ") {
            "<CompleteMultipartUploadResult><ETag>done</ETag></CompleteMultipartUploadResult>"
        } else {
            ""
        };
        write!(stream, "HTTP/1.1 200 OK\r\nConnection: close\r\nETag: \"part\"\r\nContent-Length: {}\r\n\r\n{response}", response.len()).unwrap();
    }
    parts.into_values().flatten().collect()
}
