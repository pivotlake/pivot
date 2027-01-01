//! Builds columns of texts whose bytes stay in the buffers that they came from.

use arrow_array::{Array, BinaryViewArray, StringViewArray};
use bytes::Bytes;
use dispatch::arrays::{BitmapBuilder, SlabColumn};
use dispatch::memory::init_test_free_pool;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::pipeline::views::{
    create_binary_column, create_text_column, create_view, create_view_of_any_length,
};
use sql_semantics::scan::stored_pages::{
    create_buffer, is_same_buffer, skip_in_buffer, slice_buffer,
};

const TEXTS: &str = "the texts of this buffer have each length from 0 to 31 bytes, and end at it";

fn create_views(allocator: &mut SlabAllocator, views: &[u128]) -> SlabColumn<u128> {
    let mut column = SlabColumn::with_capacity(allocator, views.len());
    column.spare_mut(views.len()).copy_from_slice(views);
    column
}

/// Marks each row but every third one.
fn create_marks(allocator: &mut SlabAllocator, row_count: usize) -> BitmapBuilder {
    let mut marks = BitmapBuilder::with_capacity(allocator, row_count);
    (0..row_count).for_each(|row| marks.append_run(row % 3 != 2, 1));
    marks
}

/// Where each text starts and how long it is. The last ones end where the buffer does.
fn list_places() -> Vec<(usize, usize)> {
    (0..32)
        .map(|len| (len, len))
        .chain((0..32).map(|len| (TEXTS.len() - len, len)))
        .collect()
}

#[test]
fn texts_of_each_length_are_read_from_their_buffer() {
    init_test_free_pool(16);
    let mut allocator = SlabAllocator::new(false);
    let buffers = vec![Bytes::from("another buffer"), Bytes::from(TEXTS)];
    let places = list_places();
    let views: Vec<u128> = places
        .iter()
        .map(|(start, len)| create_view(TEXTS.as_bytes(), *start, *len as u32, 1))
        .collect();
    let texts = || {
        places
            .iter()
            .map(|(start, len)| &TEXTS[*start..start + len])
    };

    let column = create_views(&mut allocator, &views);
    let all = create_text_column(column, buffers.clone(), None);
    let column = create_views(&mut allocator, &views);
    let marks = create_marks(&mut allocator, views.len());
    let some = create_text_column(column, buffers.clone(), Some(marks));
    let column = create_views(&mut allocator, &views);
    let binary = create_binary_column(column, buffers, None);

    let expected = StringViewArray::from_iter_values(texts());
    assert_eq!(all.as_ref(), &expected as &dyn Array);
    let rows = texts().enumerate();
    let expected =
        StringViewArray::from_iter(rows.map(|(row, text)| (row % 3 != 2).then_some(text)));
    assert_eq!(some.as_ref(), &expected as &dyn Array);
    let expected = BinaryViewArray::from_iter_values(texts());
    assert_eq!(binary.as_ref(), &expected as &dyn Array);
}

#[test]
fn views_of_any_length_are_the_same() {
    for (start, len) in list_places() {
        let view = create_view(TEXTS.as_bytes(), start, len as u32, 1);

        let same = create_view_of_any_length(TEXTS.as_bytes(), start, len as u32, 1);

        assert_eq!(same, view, "{len} bytes from {start} on");
    }
}

#[test]
fn a_short_text_and_zero_need_no_buffer() {
    init_test_free_pool(16);
    let mut allocator = SlabAllocator::new(false);
    let short = create_view(TEXTS.as_bytes(), 4, 12, 700);

    let views = create_views(&mut allocator, &[short, 0]);
    let column = create_text_column(views, vec![], None);

    let expected = StringViewArray::from_iter_values([&TEXTS[4..16], ""]);
    assert_eq!(column.as_ref(), &expected as &dyn Array);
}

#[test]
fn memory_of_the_ring_becomes_a_buffer() {
    init_test_free_pool(16);
    let mut allocator = SlabAllocator::new(false);
    let mut bytes = SlabColumn::with_capacity(&mut allocator, TEXTS.len());
    bytes
        .spare_mut(TEXTS.len())
        .copy_from_slice(TEXTS.as_bytes());

    let buffer = create_buffer(bytes);

    assert_eq!(buffer, TEXTS);
}

#[test]
fn a_part_of_a_buffer_has_its_bytes() {
    let buffer = Bytes::from(TEXTS.as_bytes().to_vec());

    let part = slice_buffer(&buffer, 4, 16);
    let nothing = slice_buffer(&buffer, TEXTS.len(), TEXTS.len());
    let all = slice_buffer(&buffer, 0, TEXTS.len());

    assert_eq!(part, TEXTS[4..16]);
    assert_eq!(nothing, "");
    assert_eq!(all, TEXTS);
}

#[test]
fn only_the_same_part_of_a_buffer_is_the_same() {
    let buffer = Bytes::from(TEXTS);
    let with_equal_bytes = Bytes::from(TEXTS.to_string());

    let rest = skip_in_buffer(&buffer, 10);
    let nothing = skip_in_buffer(&buffer, TEXTS.len());

    assert_eq!(rest, TEXTS[10..]);
    assert_eq!(nothing, "");
    assert!(is_same_buffer(&buffer, &buffer.clone()));
    assert!(is_same_buffer(&rest, &skip_in_buffer(&buffer, 10)));
    assert!(!is_same_buffer(&buffer, &rest));
    assert!(!is_same_buffer(&buffer, &buffer.slice(..10)));
    assert!(!is_same_buffer(&buffer, &with_equal_bytes));
}
