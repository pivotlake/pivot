//! Numbers with as few bits as they need, and the blocks that they are written in.

use sql_semantics::pipeline::blocks::write_block;
use sql_semantics::scan::decoding::packed_numbers::{MAX_WIDTH, unpack_numbers};

/// The numbers one after the other, with the least significant bit first.
fn pack_numbers(numbers: &[u32], width: u32) -> Vec<u8> {
    let mut bytes = vec![0; (numbers.len() * width as usize).div_ceil(8)];
    for (i, number) in numbers.iter().enumerate() {
        for bit in 0..width as usize {
            let place = i * width as usize + bit;
            bytes[place / 8] |= ((number >> bit & 1) as u8) << (place % 8);
        }
    }
    bytes
}

#[test]
fn a_block_only_changes_its_own_places() {
    let mut values = [1u32, 2, 3, 4, 5];

    write_block(&mut values, 1, [20, 30]);

    assert_eq!(values, [1, 20, 30, 4, 5]);
}

#[test]
fn numbers_of_each_width_are_unpacked_from_any_place() {
    for width in 0..=MAX_WIDTH {
        let largest = ((1u64 << width) - 1) as u32;
        let numbers: Vec<u32> = (0..100u32)
            .map(|i| i.wrapping_mul(0x9e37_79b9) & largest)
            .collect();
        let bytes = pack_numbers(&numbers, width);
        for (first, count) in [(0, 100), (0, 3), (5, 80), (8, 92), (99, 1), (40, 0)] {
            let mut unpacked = vec![u32::MAX; count];

            unpack_numbers(&bytes, width, first, &mut unpacked);

            assert_eq!(unpacked, numbers[first..first + count], "{width} bits");
        }
    }
}
