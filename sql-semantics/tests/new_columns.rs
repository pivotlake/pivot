//! Writes columns into the memory of the ring, and selects rows into it.

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::DataType;
use dispatch::memory::init_test_free_pool;
use sql_semantics::pipeline::batch::{
    Batch, ColumnValue, Days, Decimal, Microseconds, Nanoseconds,
};
use sql_semantics::pipeline::column_type::HasColumnType;
use sql_semantics::pipeline::new_column::{ColumnBuilder, MAX_NEW_ROWS, NewColumn};
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::pipeline::verified_operator::OperatorError;
use std::sync::Arc;

/// A batch with one column.
fn create_batch<'a, T: ColumnValue<'a> + HasColumnType>(
    values: impl ExactSizeIterator<Item = Option<T>>,
) -> Result<RecordBatch, OperatorError> {
    let mut allocator = SlabAllocator::new(false);
    let column = ColumnBuilder::new(&mut allocator, values.len());
    write_batch(allocator, column, values)
}

fn create_decimals(values: &[Option<Decimal>], scale: i8) -> Result<RecordBatch, OperatorError> {
    let mut allocator = SlabAllocator::new(false);
    let column = ColumnBuilder::with_scale(&mut allocator, values.len(), scale);
    write_batch(allocator, column, values.iter().copied())
}

fn write_batch<'a, T: ColumnValue<'a>>(
    mut allocator: SlabAllocator,
    mut column: ColumnBuilder<'a, T>,
    values: impl Iterator<Item = Option<T>>,
) -> Result<RecordBatch, OperatorError> {
    for value in values {
        column.push(&mut allocator, value)?;
    }
    let columns: Vec<NewColumn> = vec![column.finish()];
    Ok(Batch::create(columns))
}

/// Writes a value and NULL as a `$type`, and reads both.
macro_rules! assert_is_kept {
    ($value:expr, $type:ty) => {
        let batch = create_batch::<$type>([Some($value), None].into_iter()).unwrap();
        let values = batch.read_column::<$type>(0);
        assert_eq!([values.read(0), values.read(1)], [Some($value), None]);
    };
}

#[test]
fn keeps_values_of_each_type() {
    init_test_free_pool(16);

    assert_is_kept!(true, bool);
    assert_is_kept!(i8::MIN, i8);
    assert_is_kept!(i16::MIN, i16);
    assert_is_kept!(i32::MIN, i32);
    assert_is_kept!(i64::MIN, i64);
    assert_is_kept!(u8::MAX, u8);
    assert_is_kept!(u16::MAX, u16);
    assert_is_kept!(u32::MAX, u32);
    assert_is_kept!(u64::MAX, u64);
    assert_is_kept!(i128::from(i64::MAX) * 1_000, i128);
    assert_is_kept!("é".as_bytes(), &[u8]);
    assert_is_kept!(Microseconds(7), Microseconds);
    assert_is_kept!(Nanoseconds(-7), Nanoseconds);
    assert_is_kept!(f64::INFINITY, f64);
    assert_is_kept!(Days(3), Days);
}

#[test]
fn keeps_the_scale_of_decimals() {
    init_test_free_pool(16);
    let decimal = Decimal {
        digits: -995,
        scale: 2,
    };

    let batch = create_decimals(&[Some(decimal), None], 2).unwrap();

    let decimals = batch.read_column::<Decimal>(0);
    assert_eq!([decimals.read(0), decimals.read(1)], [Some(decimal), None]);
    assert_eq!(batch.column(0).data_type(), &DataType::Decimal128(38, 2));
}

#[test]
fn keeps_as_many_texts_as_a_column_can_have() {
    init_test_free_pool(64);
    let texts: Vec<Option<String>> = (0..MAX_NEW_ROWS)
        .map(|i| (i % 5 != 2).then(|| "text ".repeat(i % 7) + &i.to_string()))
        .collect();

    let batch = create_batch(texts.iter().map(|text| text.as_deref().map(str::as_bytes))).unwrap();

    let expected: ArrayRef = Arc::new(StringViewArray::from_iter(&texts));
    assert_eq!(batch.column(0), &expected);
}

#[test]
fn does_not_create_what_arrow_cannot_hold() {
    init_test_free_pool(16);
    let decimal = Decimal {
        digits: 5,
        scale: 1,
    };

    let broken_text = create_batch([Some(b"\xff".as_slice())].into_iter());
    let too_many_digits = create_batch([Some(i128::MAX)].into_iter());
    let another_scale = create_decimals(&[Some(decimal)], 2);

    assert!(broken_text.is_err());
    assert!(too_many_digits.is_err());
    assert!(another_scale.is_err());
}

#[test]
fn selects_rows_in_any_order() {
    init_test_free_pool(16);
    let mut allocator = SlabAllocator::new(false);
    let texts = [Some("a text that is not short"), None, Some("b")];
    let create = |numbers: Vec<Option<i64>>, texts: Vec<Option<&str>>| {
        RecordBatch::try_from_iter_with_nullable([
            (
                "number",
                Arc::new(Int64Array::from(numbers)) as ArrayRef,
                true,
            ),
            ("text", Arc::new(StringViewArray::from(texts)), true),
        ])
        .unwrap()
    };
    let batch = create(vec![None, Some(1), Some(2)], texts.to_vec());

    let selected = batch.select_rows(&mut allocator, &[2, 0, 0, 1]).unwrap();
    let nothing = batch.select_rows(&mut allocator, &[]).unwrap();
    let too_many = batch.select_rows(&mut allocator, &vec![0; MAX_NEW_ROWS + 1]);

    let expected = create(
        vec![Some(2), None, None, Some(1)],
        vec![texts[2], texts[0], texts[0], texts[1]],
    );
    assert_eq!(selected, expected);
    assert_eq!(nothing.num_rows(), 0);
    assert!(too_many.is_err());
}
