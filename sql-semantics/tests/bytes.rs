//! Hashes and compares texts, and reads numbers out of bytes.

use sql_semantics::pipeline::bytes::{
    are_same_bytes, hash_bytes, read_reversed_u64, read_reversed_u128, read_u16, read_u32,
    read_u64, write_u64,
};
use sql_semantics::scan::decoding::signed_numbers::read_signed_number_at;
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

#[test]
fn numbers_are_read_from_any_place() {
    let bytes: Vec<u8> = (0..40).map(|i: u8| i.wrapping_mul(77) + 1).collect();

    for start in 0..=bytes.len() - 16 {
        let from_start = &bytes[start..];
        let reversed = u128::from_be_bytes(from_start[..16].try_into().unwrap());
        assert_eq!(read_reversed_u128(&bytes, start), reversed);
        assert_eq!(read_reversed_u64(&bytes, start), (reversed >> 64) as u64);
        let number = u64::from_le_bytes(from_start[..8].try_into().unwrap());
        assert_eq!(read_u64(&bytes, start), number);
        assert_eq!(read_u32(&bytes, start), number as u32);
        assert_eq!(read_u16(&bytes, start), number as u16);
    }
}

#[test]
fn a_number_is_written_to_any_place() {
    let number = 0x0102_0304_0506_0708;

    for start in 0..=8 {
        let mut bytes = [0xff; 16];
        write_u64(&mut bytes, start, number);

        assert_eq!(read_u64(&bytes, start), number);
        let others = bytes[..start].iter().chain(&bytes[start + 8..]);
        assert!(others.copied().all(|byte| byte == 0xff));
    }
}

#[test]
fn signed_numbers_of_each_length_are_read() {
    for len in 1..=16 {
        let largest = i128::MAX >> (128 - 8 * len);
        let numbers = [0, 1, -1, largest, -largest - 1, largest / 3, -largest / 7];
        let bytes: Vec<u8> = numbers
            .iter()
            .flat_map(|number| number.to_be_bytes().into_iter().skip(16 - len))
            .collect();

        for (i, number) in numbers.iter().enumerate() {
            assert_eq!(read_signed_number_at(&bytes, i * len, len), *number);
        }
    }
}
