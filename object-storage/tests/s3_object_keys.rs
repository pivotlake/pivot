//! The request path an S3 store sends for an object key.

use std::io::{Read as _, Write as _};
use std::net::TcpListener;
use std::thread::JoinHandle;

use object_storage::{ObjectPath, ObjectStore, S3Store};

/// Answer the first request with `response`, handing back the request text.
fn serve_once(response: String) -> (String, JoinHandle<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut request = [0; 1024];
        let read = stream.read(&mut request).unwrap();
        let request = String::from_utf8_lossy(&request[..read]).into_owned();
        stream.write_all(response.as_bytes()).unwrap();
        request
    });
    (endpoint, handle)
}

#[test]
fn an_object_key_is_requested_with_each_segment_percent_encoded() {
    let (endpoint, request) =
        serve_once("HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string());
    let store =
        S3Store::anonymous_with_options("s3://bucket/root", "eu-west-1", Some(endpoint)).unwrap();

    let _ = store.get(&ObjectPath::new("dt=2026-01-01/part 0?.parquet"));

    let request = request.join().unwrap();
    assert!(
        request.starts_with("GET /bucket/root/dt%3D2026-01-01/part%200%3F.parquet "),
        "{request}"
    );
}
