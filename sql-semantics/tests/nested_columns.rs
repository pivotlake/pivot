//! Reads structs, lists, maps, and which rows of a column are NULL.

use arrow_array::builder::{Int32Builder, MapBuilder, StringViewBuilder};
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, ArrayRef, Int64Array, ListArray, RecordBatch, StringViewArray, StructArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field};
use dispatch::memory::init_test_free_pool;
use planner::expression::read_struct_field;
use sql_semantics::examples::unnest_lists::unnest_lists;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column::Column;
use sql_semantics::pipeline::column_value::ColumnValue;
use sql_semantics::pipeline::nested_column::{ElementRanges, NullRows, read_lists, read_maps};
use sql_semantics::pipeline::new_column::MAX_NEW_ROWS;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use std::ops::Range;
use std::sync::Arc;

/// The first `count` values of `column`.
fn read_all<'a, T: ColumnValue<'a>>(column: &'a Column<'a, T>, count: usize) -> Vec<Option<T>> {
    (0..count as u32).map(|row| column.read(row)).collect()
}

fn read_ranges(ranges: &ElementRanges, count: u32) -> Vec<Option<Range<u32>>> {
    (0..count).map(|row| ranges.read(row)).collect()
}

/// `[1, 2]`, a NULL that still has the elements 3 and 4, `[]` and `[NULL, 6]`.
fn create_lists() -> ListArray {
    let elements = Int64Array::from(vec![Some(1), Some(2), Some(3), Some(4), None, Some(6)]);
    ListArray::new(
        Arc::new(Field::new("element", DataType::Int64, true)),
        OffsetBuffer::from_lengths([2, 2, 0, 2]),
        Arc::new(elements),
        Some(NullBuffer::from(vec![true, false, true, true])),
    )
}

#[test]
fn a_field_of_a_struct_that_is_null_is_null() {
    let numbers: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), Some(2), None, Some(4)]));
    let names: ArrayRef = Arc::new(StringViewArray::from(vec!["a", "b", "c", "d"]));
    let fields = vec![
        Field::new("number", DataType::Int64, true),
        Field::new("name", DataType::Utf8View, true),
    ];
    let nulls = NullBuffer::from(vec![true, false, true, true]);
    let structs = StructArray::new(fields.into(), vec![numbers, names], Some(nulls));
    let structs: ArrayRef = Arc::new(structs.slice(1, 3));

    let numbers = read_struct_field(&structs, 0);
    let names = read_struct_field(&structs, 1);

    let numbers = Column::<i64>::new(&numbers);
    let names = Column::<&[u8]>::new(&names);
    assert_eq!(read_all(&numbers, 3), [None, None, Some(4)]);
    let expected = [None, Some(b"c".as_slice()), Some(b"d")];
    assert_eq!([names.read(0), names.read(1), names.read(2)], expected);
}

#[test]
fn a_list_has_a_range_of_the_elements() {
    let all: ArrayRef = Arc::new(create_lists());
    let last = all.slice(2, 2);

    let all = read_lists(&all);
    let last = read_lists(&last);

    let ranges = [Some(0..2), None, Some(4..4), Some(4..6)];
    assert_eq!(read_ranges(&all.ranges, 4), ranges);
    assert_eq!(read_ranges(&last.ranges, 2), ranges[2..]);
    for elements in [&all.elements, &last.elements] {
        let elements = Column::<i64>::new(elements);
        let expected = [Some(1), Some(2), Some(3), Some(4), None, Some(6)];
        assert_eq!(read_all(&elements, 6), expected);
    }
}

#[test]
fn a_map_has_a_range_of_the_keys_and_values() {
    let mut maps = MapBuilder::new(None, StringViewBuilder::new(), Int32Builder::new());
    maps.keys().append_value("a");
    maps.values().append_value(1);
    maps.append(true).unwrap();
    maps.append(false).unwrap();
    maps.keys().append_value("b");
    maps.values().append_null();
    maps.keys().append_value("c");
    maps.values().append_value(3);
    maps.append(true).unwrap();
    let maps: ArrayRef = Arc::new(maps.finish());

    let maps = read_maps(&maps);

    let keys = Column::<&[u8]>::new(&maps.keys);
    let values = Column::<i32>::new(&maps.values);
    assert_eq!(read_ranges(&maps.ranges, 3), [Some(0..1), None, Some(1..3)]);
    let expected = [Some(b"a".as_slice()), Some(b"b"), Some(b"c")];
    assert_eq!([keys.read(0), keys.read(1), keys.read(2)], expected);
    assert_eq!(read_all(&values, 3), [Some(1), None, Some(3)]);
}

#[test]
fn finds_the_rows_that_are_null() {
    let lists: ArrayRef = Arc::new(create_lists().slice(1, 3));
    let numbers: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));

    let null_lists = NullRows::new(&lists);
    let null_numbers = NullRows::new(&numbers);

    let has_nulls = [&null_lists, &null_numbers].map(NullRows::contains_any);
    let null_lists = [0, 1, 2].map(|row| null_lists.contains(row));
    assert_eq!(has_nulls, [true, false]);
    assert_eq!(null_lists, [true, false, false]);
    assert!(!null_numbers.contains(0) && !null_numbers.contains(1));
}

#[test]
fn marks_the_rows_that_are_not_null() {
    let numbers = (0..500).map(|row| (row % 3 == 0).then_some(row));
    let numbers: ArrayRef = Arc::new(Int64Array::from_iter(numbers));
    let without_nulls: ArrayRef = Arc::new(Int64Array::from_iter_values(0..500));
    for (first, count) in [(0, 500), (0, 64), (5, 200), (131, 1), (17, 0)] {
        // Some bits are set before, and some are after the last row.
        let mut marks = vec![0b1000_0001; count / 8 + 2];
        let mut marks_of_all = marks.clone();

        NullRows::new(&numbers.slice(first, count)).mark_values(&mut marks);
        NullRows::new(&without_nulls.slice(first, count)).mark_values(&mut marks_of_all);

        for bit in 0..8 * marks.len() {
            let is_set = |marks: &[u8]| marks[bit / 8] >> (bit % 8) & 1 == 1;
            let was_set = bit % 8 == 0 || bit % 8 == 7;
            let has_value = bit < count && (first + bit) % 3 == 0;
            assert_eq!(is_set(&marks), was_set || has_value, "bit {bit}");
            assert_eq!(is_set(&marks_of_all), was_set || bit < count, "bit {bit}");
        }
    }
}

#[test]
fn sends_a_row_for_every_element_of_its_list() {
    init_test_free_pool(16);
    let mut allocator = SlabAllocator::new(false);
    let batch = RecordBatch::try_from_iter_with_nullable([
        (
            "number",
            Arc::new(Int64Array::from(vec![10, 20, 30, 40])) as ArrayRef,
            true,
        ),
        ("list", Arc::new(create_lists()), true),
    ]);
    let too_long: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>([Some(
        vec![Some(1); MAX_NEW_ROWS + 1],
    )]));
    let too_long = RecordBatch::try_from_iter([("list", too_long)]).unwrap();

    let unnested = unnest_lists(&mut allocator, &batch.unwrap(), 1).unwrap();
    let too_many = unnest_lists(&mut allocator, &too_long, 0);

    let numbers = unnested.read_column::<i64>(0);
    let elements = unnested.read_column::<i64>(2);
    let expected = [Some(10), Some(10), Some(40), Some(40)];
    assert_eq!(read_all(&numbers, unnested.num_rows()), expected);
    let expected = [Some(1), Some(2), None, Some(6)];
    assert_eq!(read_all(&elements, unnested.num_rows()), expected);
    assert!(too_many.is_err());
}
