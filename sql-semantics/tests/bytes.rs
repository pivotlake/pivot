//! Hashes and compares texts.

use sql_semantics::pipeline::bytes::{are_same_bytes, hash_bytes};
use std::collections::HashSet;

#[test]
fn different_texts_rarely_have_the_same_hash() {
    let texts: Vec<String> = (0..10_000).map(|i| format!("instance {i}")).collect();

    let hashes: HashSet<u64> = texts
        .iter()
        .map(|text| hash_bytes(text.as_bytes()))
        .collect();

    assert_eq!(hashes.len(), texts.len());
    assert_eq!(hash_bytes(b"instance 7"), hash_bytes(texts[7].as_bytes()));
}

#[test]
fn texts_are_the_same_if_every_byte_is() {
    assert!(are_same_bytes(b"instance 7", b"instance 7"));
    assert!(!are_same_bytes(b"instance 7", b"instance 8"));
    assert!(!are_same_bytes(b"instance 7", b"instance"));
}
