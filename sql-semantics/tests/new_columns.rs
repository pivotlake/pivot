//! Writes columns into the memory of the ring, and selects rows into it.

use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal64Array, Decimal128Array, Int32Array,
    Int64Array, RecordBatch, StringViewArray, new_null_array,
};
use arrow_schema::DataType;
use dispatch::UnaryError;
use dispatch::arrays::{BitmapBuilder, SlabColumn, take};
use dispatch::memory::init_test_free_pool;
use planner::types::{StructField, Type, physical_arrow_type};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column_type::HasColumnType;
use sql_semantics::pipeline::column_value::{
    Bytes, ColumnValue, Days, Decimal, Interval, Microseconds, Nanoseconds, TimeOfDay, Uuid,
};
use sql_semantics::pipeline::new_column::{
    ArrowNumber, ColumnBuilder, MAX_NEW_ROWS, create_boolean_column, create_column,
    create_column_with_nulls, create_decimal_column, create_null_column, reinterpret_values,
};
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use std::sync::Arc;

/// A batch with one column.
fn create_batch<'a, T: ColumnValue<'a> + HasColumnType>(
    values: impl ExactSizeIterator<Item = Option<T>>,
) -> Result<RecordBatch, UnaryError> {
    let mut allocator = SlabAllocator::new(false);
    let column = ColumnBuilder::new(&mut allocator, values.len());
    write_batch(allocator, column, values)
}

fn create_decimals(values: &[Option<Decimal>], scale: i8) -> Result<RecordBatch, UnaryError> {
    let mut allocator = SlabAllocator::new(false);
    let column = ColumnBuilder::with_scale(&mut allocator, values.len(), scale);
    write_batch(allocator, column, values.iter().copied())
}

fn write_batch<'a, T: ColumnValue<'a>>(
    mut allocator: SlabAllocator,
    mut column: ColumnBuilder<'a, T>,
    values: impl Iterator<Item = Option<T>>,
) -> Result<RecordBatch, UnaryError> {
    for value in values {
        column.push(&mut allocator, value)?;
    }
    Ok(RecordBatch::create(vec![column.finish()]))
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
    init_test_free_pool(64);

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
    assert_is_kept!(-0.37, f32);
    assert_is_kept!(f64::INFINITY, f64);
    assert_is_kept!(Days(3), Days);
    assert_is_kept!(TimeOfDay(86_399_999_999), TimeOfDay);
    assert_is_kept!(Bytes(b"\xff"), Bytes);
    assert_is_kept!(Bytes(b"\xff and more than twelve bytes"), Bytes);
    assert_is_kept!(Uuid(std::array::from_fn(|i| i as u8)), Uuid);
    let interval = Interval {
        months: -1,
        days: 40,
        nanoseconds: i64::MIN,
    };
    assert_is_kept!(interval, Interval);
}

fn create_list<T: Copy>(allocator: &mut SlabAllocator, values: &[T]) -> SlabColumn<T> {
    let mut list = SlabColumn::with_capacity(allocator, values.len());
    list.spare_mut(values.len()).copy_from_slice(values);
    list
}

fn create_marks(
    allocator: &mut SlabAllocator,
    row_count: usize,
    is_marked: impl Fn(usize) -> bool,
) -> BitmapBuilder {
    let mut marks = BitmapBuilder::with_capacity(allocator, row_count);
    (0..row_count).for_each(|row| marks.append_run(is_marked(row), 1));
    marks
}

/// Compares the columns that a list of `values` becomes with those that are written one by one.
fn assert_becomes_a_column<T: Copy + ArrowNumber<'static>>(values: &[T]) {
    let mut allocator = SlabAllocator::new(false);
    // The last byte also has a mark for a row that does not exist.
    let marks = create_list(&mut allocator, &[0b1010_0110, 0b0000_0101]);
    let is_marked = |row: usize| [1, 2, 5, 7, 8].contains(&row);
    assert_eq!(values.len(), 10);

    let column = create_column(create_list(&mut allocator, values), None);
    let with_nulls = create_column(create_list(&mut allocator, values), Some(marks));
    let marks = create_marks(&mut allocator, values.len(), is_marked);
    let with_written_marks = create_column_with_nulls(create_list(&mut allocator, values), marks);

    let expected = create_batch(values.iter().map(|value| Some(*value))).unwrap();
    assert_eq!(&column, expected.column(0));
    let rows = values.iter().enumerate();
    let expected = create_batch(rows.map(|(row, value)| is_marked(row).then_some(*value))).unwrap();
    assert_eq!(&with_nulls, expected.column(0));
    assert_eq!(&with_written_marks, expected.column(0));
}

#[test]
fn a_list_becomes_a_column_of_its_type() {
    init_test_free_pool(64);
    let numbers = [0, 1, -2, 3, -4, 5, -6, 7, -8, i64::MIN];

    assert_becomes_a_column(&numbers.map(|number| number as i8));
    assert_becomes_a_column(&numbers.map(|number| number as i16));
    assert_becomes_a_column(&numbers.map(|number| number as i32));
    assert_becomes_a_column(&numbers);
    assert_becomes_a_column(&numbers.map(|number| number as u8));
    assert_becomes_a_column(&numbers.map(|number| number as u16));
    assert_becomes_a_column(&numbers.map(|number| number as u32));
    assert_becomes_a_column(&numbers.map(|number| number as u64));
    assert_becomes_a_column(&numbers.map(|number| number as f32 / 4.0));
    assert_becomes_a_column(&numbers.map(|number| number as f64 / 4.0));
    assert_becomes_a_column(&numbers.map(|number| Days(number as i32)));
    assert_becomes_a_column(&numbers.map(Microseconds));
    assert_becomes_a_column(&numbers.map(Nanoseconds));
    assert_becomes_a_column(&numbers.map(TimeOfDay));
}

#[test]
fn a_list_of_any_length_becomes_a_column() {
    init_test_free_pool(16);
    let mut allocator = SlabAllocator::new(false);
    let numbers = Vec::from_iter(0..MAX_NEW_ROWS as i64);

    let empty = create_column(create_list::<i64>(&mut allocator, &[]), None);
    let longest = create_column(create_list(&mut allocator, &numbers), None);
    let marks = create_list(&mut allocator, &vec![0; MAX_NEW_ROWS / 8]);
    let only_nulls = create_column(create_list(&mut allocator, &numbers), Some(marks));

    assert_eq!(empty.len(), 0);
    assert_eq!(longest.as_ref(), &Int64Array::from(numbers) as &dyn Array);
    assert_eq!(only_nulls.null_count(), MAX_NEW_ROWS);
}

#[test]
fn a_dictionary_and_positions_become_a_column() {
    init_test_free_pool(16);
    let mut allocator = SlabAllocator::new(false);
    let texts = [Some("a text that is not short"), Some("b"), None, Some("")];
    let mut dictionary = ColumnBuilder::<&[u8]>::new(&mut allocator, texts.len());
    for text in texts {
        let text = text.map(str::as_bytes);
        dictionary.push(&mut allocator, text).unwrap();
    }
    let positions = Vec::from_iter((0..MAX_NEW_ROWS as u32).map(|row| (row * 7 + row / 5) % 4));

    let column = take(&mut allocator, &dictionary.finish(), &positions).unwrap();

    let expected = StringViewArray::from_iter(positions.iter().map(|i| texts[*i as usize]));
    assert_eq!(column.as_ref(), &expected as &dyn Array);
}

#[test]
fn a_new_column_has_the_arrow_type_of_its_values() {
    init_test_free_pool(16);

    let batches = [
        (create_batch([Some(TimeOfDay(7))].into_iter()), Type::Time),
        (create_batch([Some(Bytes(b"a"))].into_iter()), Type::Binary),
        (create_batch([Some(Uuid([7; 16]))].into_iter()), Type::Uuid),
        (create_batch([None::<Interval>].into_iter()), Type::Interval),
    ];

    for (batch, column_type) in batches {
        let expected = physical_arrow_type(&column_type);
        assert_eq!(batch.unwrap().column(0).data_type(), &expected);
    }
}

#[test]
fn a_column_without_values_can_have_any_type() {
    init_test_free_pool(16);
    let mut allocator = SlabAllocator::new(false);
    let decimal = |precision| Type::Decimal {
        precision,
        scale: 2,
    };
    let field = StructField {
        name: "field".to_string(),
        field_type: Type::Utf8,
    };
    let map = Type::Map {
        key: Box::new(Type::Utf8),
        value: Box::new(Type::Int8),
    };
    for column_type in [
        Type::Boolean,
        Type::Int8,
        Type::Int64,
        Type::Int128,
        Type::Float64,
        decimal(7),
        decimal(30),
        Type::Utf8,
        Type::Date,
        Type::TimestampTz,
        Type::Interval,
        Type::Variant,
        Type::Binary,
        Type::Time,
        Type::Uuid,
        Type::Struct(vec![field]),
        Type::List(Box::new(Type::Int64)),
        map,
    ] {
        for row_count in [0, 100, MAX_NEW_ROWS] {
            let column = create_null_column(&mut allocator, &column_type, row_count);

            let data_type = physical_arrow_type(&column_type);
            assert_eq!(&column, &new_null_array(&data_type, row_count));
        }
    }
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
fn a_list_of_digits_becomes_decimals() {
    init_test_free_pool(16);
    let mut allocator = SlabAllocator::new(false);
    let most = 10_i128.pow(38) - 1;
    let narrow_type = Type::Decimal {
        precision: 18,
        scale: 2,
    };
    let wide_type = Type::Decimal {
        precision: 38,
        scale: 5,
    };

    let digits = create_list(&mut allocator, &[-995, i64::MAX, 10_i64.pow(18) - 1]);
    let marks = create_marks(&mut allocator, 3, |row| row != 1);
    let narrow = create_decimal_column(digits, Some(marks), &narrow_type).unwrap();
    let digits = create_list(&mut allocator, &[-most, 0, most]);
    let wide = create_decimal_column(digits, None, &wide_type).unwrap();
    let digits = create_list(&mut allocator, &[-most, 0, most]);
    let integers = create_decimal_column(digits, None, &Type::Int128).unwrap();

    let expected = Decimal64Array::from(vec![Some(-995), None, Some(10_i64.pow(18) - 1)]);
    let expected = expected.with_precision_and_scale(18, 2).unwrap();
    assert_eq!(narrow.as_ref(), &expected as &dyn Array);
    let numbers = Decimal128Array::from(vec![-most, 0, most]);
    let expected = numbers.clone().with_precision_and_scale(38, 5).unwrap();
    assert_eq!(wide.as_ref(), &expected as &dyn Array);
    let expected = numbers.with_precision_and_scale(38, 0).unwrap();
    assert_eq!(integers.as_ref(), &expected as &dyn Array);
    for (column, column_type) in [
        (narrow, narrow_type),
        (wide, wide_type),
        (integers, Type::Int128),
    ] {
        assert_eq!(column.data_type(), &physical_arrow_type(&column_type));
    }
}

#[test]
fn the_integers_of_a_column_get_another_type() {
    let days: ArrayRef = Arc::new(Int32Array::from(vec![Some(3), None, Some(-7)]));
    let times: ArrayRef = Arc::new(Int64Array::from(vec![Some(i64::MIN), None]));

    let same = reinterpret_values(&days, &Type::Int32).unwrap();
    let dates = reinterpret_values(&days, &Type::Date).unwrap();
    let timestamps = reinterpret_values(&times, &Type::Timestamp).unwrap();

    assert_eq!(same.as_ref(), days.as_ref());
    let expected = Date32Array::from(vec![Some(3), None, Some(-7)]);
    assert_eq!(dates.as_ref(), &expected as &dyn Array);
    assert_eq!(
        timestamps.data_type(),
        &physical_arrow_type(&Type::Timestamp)
    );
    let integers = reinterpret_values(&timestamps, &Type::Int64).unwrap();
    assert_eq!(integers.as_ref(), times.as_ref());
}

#[test]
fn batches_with_the_same_types_have_the_same_schema() {
    let numbers = |value: i64| -> ArrayRef { Arc::new(Int64Array::from(vec![value; 3])) };
    let days: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
    let mut last_schema = None;

    let first = RecordBatch::create_with_last_schema(vec![numbers(1)], &mut last_schema);
    let second = RecordBatch::create_with_last_schema(vec![numbers(2)], &mut last_schema);
    let other = RecordBatch::create_with_last_schema(vec![days.clone()], &mut last_schema);
    let both = RecordBatch::create_with_last_schema(vec![days, numbers(3)], &mut last_schema);

    assert!(Arc::ptr_eq(&first.schema(), &second.schema()));
    assert_eq!(second, RecordBatch::create(vec![numbers(2)]));
    assert_eq!(other, RecordBatch::create(other.columns().to_vec()));
    assert_eq!(both, RecordBatch::create(both.columns().to_vec()));
    assert_eq!(last_schema, Some(both.schema()));
}

#[test]
fn a_list_of_bits_becomes_booleans() {
    init_test_free_pool(16);
    let mut allocator = SlabAllocator::new(false);
    let is_true = |row: usize| row % 5 < 2;
    let is_marked = |row: usize| row % 7 != 3;

    let bits = create_marks(&mut allocator, 100, is_true);
    let all = create_boolean_column(bits, None);
    let bits = create_marks(&mut allocator, 100, is_true);
    let marks = create_marks(&mut allocator, 100, is_marked);
    let some = create_boolean_column(bits, Some(marks));

    let expected = BooleanArray::from_iter((0..100).map(|row| Some(is_true(row))));
    assert_eq!(all.as_ref(), &expected as &dyn Array);
    let rows = (0..100).map(|row| is_marked(row).then(|| is_true(row)));
    assert_eq!(some.as_ref(), &BooleanArray::from_iter(rows) as &dyn Array);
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
