//! The token a GCS store mints for itself, through the files it hands out:
//! how a token close to expiring is replaced under a file that is only read,
//! and what a read says once a token expired without a replacement.
//!
//! The store is opened with a service-account key of the test's own, whose
//! token endpoint is a service of the test's own, so nothing here depends on
//! the machine's Google identity.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::time::{Duration, Instant};

use aws_lc_rs::encoding::AsDer;
use aws_lc_rs::rsa::{KeyPair, KeySize};
use base64::Engine;
use object_storage::{DataFileLocation, GcsStore, ObjectPath, ObjectStore};

/// A token endpoint that answers the `mint_count`-th exchange with what
/// `respond` makes of it: a status line and a body. Returns its URI.
fn spawn_token_endpoint(
    respond: impl Fn(usize) -> (&'static str, String) + Send + 'static,
) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let uri = format!("http://{}/token", listener.local_addr().unwrap());

    std::thread::spawn(move || {
        for (exchange_index, stream) in listener.incoming().enumerate() {
            let mut stream = stream.unwrap();
            let mut reader = BufReader::new(&stream);
            let head: Vec<String> = reader
                .by_ref()
                .lines()
                .map(Result::unwrap)
                .take_while(|line| !line.is_empty())
                .collect();
            let body_length = head
                .iter()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                .map_or(0, |(_, value)| value.trim().parse::<usize>().unwrap());
            reader.read_exact(&mut vec![0; body_length]).unwrap();

            let (status, response_body) = respond(exchange_index + 1);
            write!(
                stream,
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\n\
                 Content-Length: {}\r\nConnection: close\r\n\r\n{response_body}",
                response_body.len()
            )
            .unwrap();
        }
    });

    uri
}

/// The body a token endpoint issues `token` in, to last `lifetime`.
fn token_document(token: &str, lifetime: Duration) -> String {
    format!(
        r#"{{"access_token": "{token}", "expires_in": {}, "token_type": "Bearer"}}"#,
        lifetime.as_secs()
    )
}

/// A service-account key file with a key of its own, whose tokens `token_uri`
/// issues.
fn write_service_account_key(token_uri: &str) -> tempfile::NamedTempFile {
    let key_pair = KeyPair::generate(KeySize::Rsa2048).unwrap();
    let private_key_der: aws_lc_rs::encoding::Pkcs8V1Der = key_pair.as_der().unwrap();
    let private_key = base64::engine::general_purpose::STANDARD.encode(private_key_der.as_ref());
    let key = serde_json::json!({
        "type": "service_account",
        "project_id": "lake",
        "client_email": "reader@lake.iam.gserviceaccount.com",
        "private_key":
            format!("-----BEGIN PRIVATE KEY-----\n{private_key}\n-----END PRIVATE KEY-----\n"),
        "token_uri": token_uri,
    });
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(key.to_string().as_bytes()).unwrap();
    file
}

/// What authenticates the ring's reads of one of `store`'s files.
fn open_file(store: &GcsStore) -> Arc<dyn dispatch::io::RequestAuth> {
    let DataFileLocation::Remote { auth, .. } =
        store.source(&ObjectPath::new("part.parquet")).unwrap()
    else {
        panic!("a GCS source is remote");
    };
    auth.expect("a store with a token authenticates the ring's requests")
}

/// The `Authorization` header a read of `file` is sent with now.
fn authorize_read(file: &dyn dispatch::io::RequestAuth) -> std::io::Result<String> {
    let headers = file.authenticate("GET", "/part.parquet")?;
    Ok(headers[0].1.clone())
}

#[test]
fn a_token_close_to_expiring_is_replaced_under_a_file_that_is_only_read() {
    // The first token is three seconds away from the point where the store
    // mints the next one, five minutes before it expires.
    let token_uri = spawn_token_endpoint(|mint_count| match mint_count {
        1 => ("200 OK", token_document("first", Duration::from_secs(303))),
        _ => (
            "200 OK",
            token_document("second", Duration::from_secs(3600)),
        ),
    });
    let key_file = write_service_account_key(&token_uri);
    let store =
        GcsStore::with_credentials_file("gs://lake/warehouse", key_file.path().to_str().unwrap())
            .unwrap();
    let file = open_file(&store);
    let first_header = authorize_read(file.as_ref()).unwrap();

    // Nothing is asked of the store meanwhile: only the ring's reads go on.
    let deadline = Instant::now() + Duration::from_secs(20);
    while authorize_read(file.as_ref()).unwrap() == first_header && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
    }

    assert_eq!(first_header, "Bearer first");
    assert_eq!(authorize_read(file.as_ref()).unwrap(), "Bearer second");
}

#[test]
fn a_token_that_expires_unreplaced_fails_a_read_with_why_none_was_minted() {
    // The endpoint issues a token that lasts three seconds, once.
    let token_uri = spawn_token_endpoint(|mint_count| match mint_count {
        1 => ("200 OK", token_document("first", Duration::from_secs(3))),
        _ => ("403 Forbidden", r#"{"error": "invalid_grant"}"#.to_string()),
    });
    let key_file = write_service_account_key(&token_uri);
    let store =
        GcsStore::with_credentials_file("gs://lake/warehouse", key_file.path().to_str().unwrap())
            .unwrap();
    let file = open_file(&store);
    let first_header = authorize_read(file.as_ref()).unwrap();

    let deadline = Instant::now() + Duration::from_secs(20);
    let mut read = authorize_read(file.as_ref());
    while read.is_ok() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
        read = authorize_read(file.as_ref());
    }

    let message = read.unwrap_err().to_string();
    assert_eq!(first_header, "Bearer first");
    assert!(
        message.contains("have expired and were not renewed"),
        "{message}"
    );
    assert!(message.contains("minting a GCS token"), "{message}");
}
