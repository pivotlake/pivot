//! Keeps values and texts in the memory of the ring.

use dispatch::memory::init_test_free_pool;
use sql_semantics::pipeline::ring_memory::{RingArray, RingTexts, RingVec, SlabAllocator};

#[test]
fn a_list_has_what_was_put_in_after_growing() {
    init_test_free_pool(16);
    let mut allocator = SlabAllocator::new(false);
    let mut list = RingVec::new();
    let values: Vec<u64> = (0..100_000).map(|i| i * 7).collect();

    for value in &values {
        list.push(&mut allocator, *value);
    }
    list.set(70_000, 1);

    let kept: Vec<u64> = (0..list.len()).map(|i| list.get(i)).collect();
    assert_eq!(kept[..70_000], values[..70_000]);
    assert_eq!(kept[70_000], 1);
    assert_eq!(kept[70_001..], values[70_001..]);
}

#[test]
fn a_list_that_repeats_a_value_can_grow() {
    init_test_free_pool(16);
    let mut allocator = SlabAllocator::new(false);

    for len in [0, 1, 33, 16_384, 40_000] {
        let mut list = RingVec::repeat(&mut allocator, 5_u32, len);
        (0..100).for_each(|value| list.push(&mut allocator, value));

        assert_eq!(list.len(), len + 100);
        assert!((0..len).all(|i| list.get(i) == 5));
        assert!((0..100).all(|i| list.get(len + i) == i as u32));
    }
}

#[test]
fn an_emptied_list_starts_over() {
    init_test_free_pool(4);
    let mut allocator = SlabAllocator::new(false);
    let mut list = RingVec::repeat(&mut allocator, 'a', 10);

    list.clear();
    list.push(&mut allocator, 'b');

    assert_eq!((list.len(), list.get(0)), (1, 'b'));
}

/// All values of `list`, read slice by slice.
fn read_slices(list: &RingVec<u64>) -> Vec<u64> {
    let mut values = Vec::new();
    while values.len() < list.len() {
        values.extend_from_slice(list.slice_from(values.len()));
    }
    values
}

#[test]
fn a_list_is_written_and_read_many_values_at_a_time() {
    init_test_free_pool(64);
    let mut allocator = SlabAllocator::new(false);
    let values: Vec<u64> = (0..50_000).map(|i| i * 7).collect();

    for part_len in [1, 31, 32, 33, 8_191, 8_192, 8_193, 50_000] {
        let mut list = RingVec::new();
        for part in values.chunks(part_len) {
            list.extend_from_slice(&mut allocator, part);
            list.extend_from_slice(&mut allocator, &[]);
        }

        assert_eq!(read_slices(&list), values);
        assert!((0..list.len()).all(|i| list.get(i) == values[i]));
    }
}

#[test]
fn a_slice_starts_anywhere_and_ends_with_its_chunk() {
    init_test_free_pool(4);
    let mut allocator = SlabAllocator::new(false);
    let values: Vec<u64> = (0..20_000).collect();
    let mut list = RingVec::new();
    list.extend_from_slice(&mut allocator, &values);

    let slices = [0, 8_191, 8_192, 10_000, 19_999].map(|start| list.slice_from(start));

    let ends = [8_192, 8_192, 16_384, 16_384, 20_000];
    let expected = [0, 8_191, 8_192, 10_000, 19_999].map(|start| start as usize);
    for ((slice, start), end) in slices.into_iter().zip(expected).zip(ends) {
        assert_eq!(slice, &values[start..end]);
    }
}

#[test]
fn many_values_go_after_those_a_list_has() {
    init_test_free_pool(16);
    let mut allocator = SlabAllocator::new(false);
    let values: Vec<u64> = (0..20_000).collect();
    let mut repeated = RingVec::repeat(&mut allocator, 5, 3);
    let mut emptied = RingVec::repeat(&mut allocator, 5, 20_000);

    repeated.extend_from_slice(&mut allocator, &values);
    repeated.push(&mut allocator, 6);
    emptied.clear();
    emptied.extend_from_slice(&mut allocator, &values[..9_000]);

    assert_eq!(
        read_slices(&repeated),
        [&[5, 5, 5], &values[..], &[6]].concat()
    );
    assert_eq!(read_slices(&emptied), values[..9_000]);
}

#[test]
fn an_array_has_its_values_next_to_each_other() {
    init_test_free_pool(4);
    let mut allocator = SlabAllocator::new(false);
    let largest = (2 << 20) / 4;
    let values: Vec<u32> = (0..largest as u32).collect();

    let mut array = RingArray::with_capacity(&mut allocator, largest).unwrap();
    array.push(values[0]);
    array.extend_from_slice(&values[1..]);
    let too_long = RingArray::<u32>::with_capacity(&mut allocator, largest + 1);

    assert_eq!(array.as_slice(), values);
    assert!(too_long.is_err());
}

#[test]
fn texts_of_any_length_are_kept() {
    init_test_free_pool(16);
    let mut allocator = SlabAllocator::new(false);
    let mut texts = RingTexts::new();
    let lengths = (0..2_000).chain([12, 13, 65_535, 65_536, 65_537, 2 << 20, 0]);
    let expected: Vec<Vec<u8>> = lengths
        .enumerate()
        .map(|(i, len)| vec![i as u8; len])
        .collect();

    for text in &expected {
        texts.push(&mut allocator, text).unwrap();
    }
    let too_long = texts.push(&mut allocator, &vec![0; (2 << 20) + 1]);

    assert!(too_long.is_err());
    assert_eq!(texts.len(), expected.len());
    let mut kept = (0..texts.len()).map(|i| texts.get(i));
    assert!(expected.iter().all(|text| kept.next() == Some(&text[..])));
}
