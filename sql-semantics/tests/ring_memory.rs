//! Checks what the promises say about the memory that dispatch gives out.

use dispatch::arrays::SlabColumn;
use dispatch::memory::{MultiSlabBuffer, SlabBuffer, init_test_free_pool};
use sql_semantics::pipeline::ring_memory::{SlabAllocator, clear_slab_column, create_slab_column};

const BUFFER_SIZE: usize = 2 * 1024 * 1024;

/// An allocator whose next memory has other bytes than zeros.
fn create_used_allocator() -> SlabAllocator {
    let mut allocator = SlabAllocator::new(false);
    let mut bytes = SlabColumn::<u8>::with_capacity(&mut allocator, BUFFER_SIZE);
    bytes.spare_mut(BUFFER_SIZE).fill(0xff);
    allocator
}

#[test]
fn a_column_has_what_was_added() {
    init_test_free_pool(4);
    let mut allocator = SlabAllocator::new(false);
    let numbers = Vec::from_iter(0..100_000_u64);

    let mut column = SlabColumn::with_capacity(&mut allocator, numbers.len());
    let was_empty = column.is_empty();
    column.push(numbers[0]);
    let added = column.spare_mut(50_000);
    added.copy_from_slice(&numbers[1..50_001]);
    let nothing_added = column.spare_mut(0).len();
    numbers[50_001..].iter().for_each(|n| column.push(*n));

    assert!(was_empty && !column.is_empty());
    assert_eq!(nothing_added, 0);
    assert_eq!(column.len(), numbers.len());
    assert_eq!(column.as_slice(), numbers);
}

#[test]
fn a_cleared_column_gets_other_values() {
    init_test_free_pool(4);
    let mut allocator = SlabAllocator::new(false);
    let mut column = SlabColumn::with_capacity(&mut allocator, 1_000);
    column.spare_mut(1_000).fill(1_u32);

    clear_slab_column(&mut column);
    let was_empty = column.is_empty();
    column.push(2);
    column.spare_mut(999).fill(3);

    assert!(was_empty);
    assert_eq!(column.len(), 1_000);
    assert_eq!(column.as_slice()[0], 2);
    assert!(column.as_slice()[1..].iter().all(|&number| number == 3));
}

#[test]
fn a_column_can_have_as_many_values_as_a_buffer() {
    init_test_free_pool(4);
    let mut allocator = SlabAllocator::new(false);
    let most = BUFFER_SIZE / 16;

    let mut column = create_slab_column::<(u64, u32)>(&mut allocator, most).unwrap();
    (0..most).for_each(|i| column.push((i as u64, 7)));
    let too_long = create_slab_column::<(u64, u32)>(&mut allocator, most + 1);
    let much_too_long = create_slab_column::<u64>(&mut allocator, usize::MAX);

    assert!((0..most).all(|i| column.as_slice()[i] == (i as u64, 7)));
    assert!(too_long.is_err() && much_too_long.is_err());
}

#[test]
fn new_memory_has_zeros_if_asked() {
    init_test_free_pool(16);
    let mut allocator = create_used_allocator();

    let numbers: SlabBuffer<i64> = allocator.create_slab_buffer(1_000, true);
    let floats: SlabBuffer<f64> = allocator.create_slab_buffer(1_000, true);
    let pairs: SlabBuffer<(u64, i8)> = allocator.create_slab_buffer(1_000, true);
    let arrays: MultiSlabBuffer<[u32; 3]> = allocator.create_multi_slab_buffer(500_000, true);

    assert!((0..1_000).all(|i| numbers[i] == 0));
    assert!((0..1_000).all(|i| floats[i].to_bits() == 0));
    assert!((0..1_000).all(|i| pairs[i] == (0, 0)));
    assert!((0..500_000).all(|i| arrays[i] == [0; 3]));
}

/// Changes some values of a buffer and compares all of them.
macro_rules! assert_keeps_values {
    ($buffer:expr, $len:expr) => {
        let mut buffer = $buffer;
        let mut expected = Vec::from_iter((0..$len as u64).map(|i| [i, i * 7, i * 11]));
        (0..$len).for_each(|i| buffer[i] = expected[i]);

        for i in [0, $len / 2, $len - 1] {
            buffer[i][1] += 5;
            expected[i][1] += 5;
        }

        assert!((0..$len).all(|i| buffer[i] == expected[i]));
    };
}

#[test]
fn a_buffer_has_a_value_at_every_index() {
    init_test_free_pool(16);
    let mut allocator = SlabAllocator::new(false);
    let most = BUFFER_SIZE / size_of::<[u64; 3]>();

    assert_keeps_values!(allocator.create_slab_buffer(most, false), most);
    for len in [1, most, most + 1, 300_000] {
        let buffer: MultiSlabBuffer<[u64; 3]> = allocator.create_multi_slab_buffer(len, false);
        assert_keeps_values!(buffer, len);
    }
}

#[test]
fn a_large_buffer_can_start_over() {
    init_test_free_pool(16);
    let mut allocator = SlabAllocator::new(false);
    let mut buffer: MultiSlabBuffer<u64> = allocator.create_multi_slab_buffer(600_000, false);
    (0..600_000).for_each(|i| buffer[i] = 5);

    buffer.zero_out();

    assert!((0..600_000).all(|i| buffer[i] == 0));
}
