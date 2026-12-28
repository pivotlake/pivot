//! Runs the loops that work on several values at once.

use arrow_array::{Array, ArrayRef, Int64Array};
use dispatch::memory::init_test_free_pool;
use sql_semantics::examples::many_at_once::{contains_text, find_in_range, sum_floats};
use sql_semantics::pipeline::column::Column;
use sql_semantics::pipeline::ring_memory::{RingArray, SlabAllocator};
use sql_semantics::simd::marked_rows::MarkedRows;
use std::sync::Arc;

#[test]
fn finds_the_rows_in_a_range() {
    init_test_free_pool(4);
    let mut allocator = SlabAllocator::new(false);
    let marked = MarkedRows::new(&mut allocator).unwrap();

    for (count, has_nulls) in [
        (0, false),
        (7, true),
        (8, true),
        (1_003, true),
        (1_003, false),
    ] {
        let is_null = |row: i64| has_nulls && row % 5 == 2;
        let mut values =
            Vec::from_iter((0..count).map(|row| (!is_null(row)).then(|| row * 7_919 % 101 - 50)));
        values.extend([Some(i64::MIN), Some(i64::MAX), None]);
        // The first bit of the NULLs is inside a byte.
        let values: ArrayRef = Arc::new(Int64Array::from(values).slice(1, count as usize + 2));
        let column = Column::<i64>::new(&values);
        for (low, high) in [(-3, 20), (i64::MIN, -50), (5, 4), (i64::MIN, i64::MAX)] {
            let mut rows = RingArray::with_capacity(&mut allocator, values.len() + 8).unwrap();
            find_in_range(&column, column.as_slice(), low, high, &marked, &mut rows);

            let passes = |row: &u32| {
                column
                    .read(*row)
                    .is_some_and(|value| (low..=high).contains(&value))
            };
            let expected = (0..values.len() as u32).filter(passes);
            assert_eq!(rows.as_slice(), Vec::from_iter(expected));
        }
    }
}

#[test]
fn adds_up_every_float() {
    for count in 0..20 {
        let values = Vec::from_iter((1..=count).map(|value| f64::from(value) * 0.5));

        let sum = sum_floats(&values);

        assert_eq!(sum, f64::from(count * (count + 1)) * 0.25);
    }
}

#[test]
fn finds_a_text_at_any_place() {
    let text = "a needle in a haystack, and nothing but hay around the other needles: ".repeat(3);
    let text = text.as_bytes();

    for start in 0..text.len() {
        for end in start..text.len().min(start + 45) {
            assert!(contains_text(text, &text[start..end]));
        }
    }
    let longer = [text, b"a"].concat();
    for missing in ["needless", "hay stack", "x", "needles:  "] {
        assert!(!contains_text(text, missing.as_bytes()));
    }
    assert!(!contains_text(text, &longer));
}
