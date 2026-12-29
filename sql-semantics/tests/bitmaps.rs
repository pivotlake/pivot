//! Checks what the promises say about dispatch's functions on lists of bits.

use arrow_array::BooleanArray;
use dispatch::arrays::{BitmapBuilder, append_bits, count_set, expand_present, set_bit, set_run};
use dispatch::memory::init_test_free_pool;
use sql_semantics::pipeline::new_column::{MAX_NEW_ROWS, create_boolean_column};
use sql_semantics::pipeline::ring_memory::SlabAllocator;

const BIT_COUNT: usize = 320;

/// Parts of a list that start and end at any place in a byte or in eight of them.
const PARTS: [(usize, usize); 9] = [
    (0, BIT_COUNT),
    (0, 0),
    (0, 1),
    (3, 4),
    (5, 64),
    (7, 9),
    (8, 128),
    (63, 200),
    (250, 70),
];

fn is_bit_set(bytes: &[u8], bit: usize) -> bool {
    bytes[bit / 8] >> (bit % 8) & 1 == 1
}

fn list_bits(bytes: &[u8]) -> Vec<bool> {
    (0..8 * bytes.len())
        .map(|bit| is_bit_set(bytes, bit))
        .collect()
}

fn create_bits(seed: usize) -> Vec<u8> {
    (0..BIT_COUNT / 8)
        .map(|i| (((i + seed) * 0x9e37) >> 5) as u8)
        .collect()
}

/// Bits that are zeros in a part of them.
fn create_bits_with_zeros(first: usize, count: usize) -> Vec<u8> {
    let mut bytes = create_bits(9);
    for bit in first..first + count {
        bytes[bit / 8] &= !(1 << (bit % 8));
    }
    bytes
}

fn list_values(builder: BitmapBuilder) -> Vec<bool> {
    let column = create_boolean_column(builder, None);
    let column = column.as_any().downcast_ref::<BooleanArray>().unwrap();
    column.values().iter().collect()
}

#[test]
fn only_the_bits_of_a_part_are_written() {
    let source = create_bits(1);
    for (first, count) in PARTS {
        for source_first in [0, 1, 8, 13].map(|bit| bit.min(BIT_COUNT - count)) {
            let before = create_bits_with_zeros(first, count);
            let (mut copied, mut filled) = (before.clone(), before.clone());

            append_bits(&mut copied, first, &source, source_first, count);
            set_run(&mut filled, first, count);

            let (mut expected_copy, mut expected_run) = (list_bits(&before), list_bits(&before));
            for i in 0..count {
                expected_copy[first + i] = is_bit_set(&source, source_first + i);
                expected_run[first + i] = true;
            }
            assert_eq!(list_bits(&copied), expected_copy);
            assert_eq!(list_bits(&filled), expected_run);
        }
    }
}

#[test]
fn a_single_bit_is_written() {
    for bit in [0, 7, 8, 319] {
        for value in [false, true] {
            let mut bytes = create_bits_with_zeros(bit, 1);
            let mut expected = list_bits(&bytes);

            set_bit(&mut bytes, bit, value);

            expected[bit] = value;
            assert_eq!(list_bits(&bytes), expected);
        }
    }
}

#[test]
fn set_bits_of_a_part_are_counted() {
    let bytes = create_bits(2);

    for (first, count) in PARTS {
        let expected = list_bits(&bytes)[first..first + count]
            .iter()
            .filter(|is_set| **is_set)
            .count();
        assert_eq!(count_set(&bytes, first, count), expected);
    }
}

/// Moves values of `T` to the rows with a bit, for each part of a list of bits.
fn assert_are_moved_to_their_rows<T: Copy + PartialEq + std::fmt::Debug>(
    create_value: impl Fn(usize) -> T,
) {
    let default = create_value(0);
    for presence in [create_bits(3), vec![0; 40], vec![0xff; 40]] {
        for (first, count) in PARTS {
            let present = count_set(&presence, first, count);
            let mut slots: Vec<T> = (1..=count).map(&create_value).collect();

            expand_present(&mut slots, present, &presence, first, default);

            let mut next = 0;
            let expected: Vec<T> = (first..first + count)
                .map(|bit| {
                    let is_present = is_bit_set(&presence, bit);
                    next += usize::from(is_present);
                    if is_present {
                        create_value(next)
                    } else {
                        default
                    }
                })
                .collect();
            assert_eq!(slots, expected);
        }
    }
}

#[test]
fn values_are_moved_to_their_rows() {
    assert_are_moved_to_their_rows(|i| i as u8);
    assert_are_moved_to_their_rows(|i| i as i16);
    assert_are_moved_to_their_rows(|i| i as i32);
    assert_are_moved_to_their_rows(|i| i as u64);
    assert_are_moved_to_their_rows(|i| i as f64);
    assert_are_moved_to_their_rows(|i| i as u128);
}

#[test]
fn a_builder_has_the_bits_that_were_added() {
    init_test_free_pool(16);
    let mut allocator = SlabAllocator::new(false);
    let source = create_bits(4);
    let mut builder = BitmapBuilder::with_capacity(&mut allocator, MAX_NEW_ROWS);
    let mut expected = Vec::new();
    assert!(builder.is_empty());

    for (first, count) in PARTS {
        builder.append_bits(&source, first, count);
        expected.extend(&list_bits(&source)[first..first + count]);
        for value in [true, false] {
            builder.append_run(value, count);
            expected.extend(vec![value; count]);
        }
        assert_eq!(builder.len(), expected.len());
        assert_eq!(builder.is_empty(), expected.is_empty());
    }

    assert_eq!(list_values(builder), expected);
}

#[test]
fn a_buffer_has_the_bits_of_its_builder() {
    init_test_free_pool(16);
    let mut allocator = SlabAllocator::new(false);
    let source = create_bits(4);

    for (first, count) in PARTS {
        let mut builder = BitmapBuilder::with_capacity(&mut allocator, BIT_COUNT);
        builder.append_bits(&source, first, count);

        let buffer = builder.into_buffer();

        let bits = list_bits(buffer.as_slice());
        assert_eq!(bits[..count], list_bits(&source)[first..first + count]);
    }
}

#[test]
fn a_builder_moves_its_last_bits_to_their_rows() {
    init_test_free_pool(64);
    let mut allocator = SlabAllocator::new(false);
    let (source, presence) = (create_bits(5), create_bits(6));

    for (first, rows) in PARTS {
        let present = count_set(&presence, first, rows);
        let mut builder = BitmapBuilder::with_capacity(&mut allocator, 11 + BIT_COUNT);
        builder.append_run(true, 11);
        builder.append_bits(&source, 0, present);

        builder.expand_present(rows, present, &presence, first);

        let mut added = list_bits(&source).into_iter();
        let moved =
            (first..first + rows).map(|bit| is_bit_set(&presence, bit) && added.next().unwrap());
        let expected: Vec<bool> = vec![true; 11].into_iter().chain(moved).collect();
        assert_eq!(list_values(builder), expected);
    }
}
