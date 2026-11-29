//! Tests for how an open file says where it is, for a person to read.

use dispatch::io::{LocalFile, OpenFile, RemoteFile};
use std::sync::Arc;
use url::Url;

#[test]
fn a_local_files_location_is_the_path_it_was_opened_at() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.parquet");
    std::fs::write(&path, b"rows").unwrap();

    let file = OpenFile::Local(LocalFile::new(std::fs::File::open(&path).unwrap(), &path).unwrap());

    assert_eq!(file.location(), path.display().to_string());
}

#[test]
fn a_remote_files_location_is_its_host_and_path_without_the_query() {
    let url = Url::parse("https://bucket.example.com/data/file.parquet?signature=secret").unwrap();

    let file = OpenFile::Remote(Arc::new(RemoteFile::open(url, None, 10).unwrap()));

    assert_eq!(file.location(), "bucket.example.com/data/file.parquet");
}
