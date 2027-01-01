//! Numbers with as few bits as they need, the values of a dictionary at such positions, and the
//! blocks that values are written in.

use bytes::Bytes;
use dispatch::UnaryError;
use dispatch::arrays::SlabColumn;
use dispatch::memory::{SlabAllocator, init_test_free_pool};
use sql_semantics::pipeline::blocks::write_block;
use sql_semantics::scan::decoding::packed_numbers::{MAX_WIDTH, unpack_numbers};
use sql_semantics::scan::decoding::split_bytes::SplitBytes;
use sql_semantics::scan::decoding::split_runs::SplitRunReader;
use sql_semantics::scan::decoding::value_tables::ValueTable;
use std::iter::repeat_n;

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

/// Runs of up to 63 numbers of `width` bits, which are less than `limit`, and these numbers.
fn create_short_runs(width: u32, limit: u32, seed: u32) -> (Vec<u8>, Vec<u32>) {
    let (mut bytes, mut numbers) = (vec![], vec![]);
    let mix = |number: u32| number.wrapping_mul(0x9e37_79b9).rotate_left(15);
    for run in 0..1_000 {
        let chosen = mix(mix(run) ^ seed);
        if chosen % 2 == 0 {
            let (number, count) = (chosen / 2 % limit, chosen % 63 + 1);
            bytes.push((count << 1) as u8);
            bytes.extend(&number.to_le_bytes()[..width.div_ceil(8) as usize]);
            numbers.extend(repeat_n(number, count as usize));
        } else {
            let group_count = chosen / 2 % 5 + 1;
            let packed = Vec::from_iter((0..group_count * 8).map(|i| mix(chosen ^ i) % limit));
            bytes.push((group_count << 1 | 1) as u8);
            bytes.extend(pack_numbers(&packed, width));
            numbers.extend(packed);
        }
    }
    (bytes, numbers)
}

/// Reads the values of a dictionary at the positions in `runs`. Each of `counts` says how many are
/// read at once.
fn read_values<T: Copy>(
    dictionary: &[T],
    runs: &[u8],
    width: u32,
    counts: &[usize],
) -> Result<Vec<T>, UnaryError> {
    let mut allocator = SlabAllocator::new(false);
    let mut values = SlabColumn::with_capacity(&mut allocator, dictionary.len());
    values
        .spare_mut(dictionary.len())
        .copy_from_slice(dictionary);
    let table = ValueTable::InOneBuffer(values);
    let bytes = SplitBytes::in_one_buffer(Bytes::copy_from_slice(runs));
    let mut reader = SplitRunReader::new(&bytes, 0, width)?;
    let mut read = vec![];
    for &count in counts {
        let mut places = vec![dictionary[0]; count];
        table.read_values(&mut reader, &bytes, &mut places)?;
        read.extend(places);
    }
    Ok(read)
}

#[test]
fn values_are_found_for_short_runs_of_positions() {
    init_test_free_pool(4);
    for width in 1..=16 {
        let limit = (1 << (width - 1)) + 1;
        let small = Vec::from_iter((0..limit).map(|i| u64::from(i) * 7));
        let large = Vec::from_iter((0..limit).map(|i| [i, i + 1, i + 2, i + 3]));
        let (runs, positions) = create_short_runs(width, limit, width);
        let counts = [1, 63, 64, 130, 1_000, positions.len() - 1_258];

        let small_values = read_values(&small, &runs, width, &counts).unwrap();
        let large_values = read_values(&large, &runs, width, &counts).unwrap();

        let expected = Vec::from_iter(positions.iter().map(|&i| small[i as usize]));
        assert!(small_values == expected, "{width} bits");
        let expected = Vec::from_iter(positions.iter().map(|&i| large[i as usize]));
        assert!(large_values == expected, "{width} bits");
    }
}

#[test]
fn positions_that_a_dictionary_does_not_have_are_not_read() {
    init_test_free_pool(4);
    for seed in 0..50 {
        let (runs, positions) = create_short_runs(7, 100, seed);
        let first_missing = positions.iter().position(|&i| i == 99).unwrap();
        let dictionary = Vec::from_iter(0..99_u64);

        let before = read_values(&dictionary, &runs, 7, &[first_missing]);
        let with_missing = read_values(&dictionary, &runs, 7, &[first_missing + 1]);
        let with_all = read_values(&dictionary, &runs, 7, &[positions.len()]);

        assert!(before.is_ok());
        assert!(with_missing.is_err() && with_all.is_err());
    }
}
