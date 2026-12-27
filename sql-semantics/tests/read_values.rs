//! Reads values of every type out of an Arrow batch.

use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Decimal64Array, Decimal128Array, Float32Array,
    Float64Array, Int32Array, Int64Array, RecordBatch, StringViewArray, TimestampMicrosecondArray,
    TimestampNanosecondArray, UInt64Array,
};
use sql_semantics::pipeline::batch::{Batch, Days, Decimal, Microseconds, Nanoseconds};
use sql_semantics::pipeline::column_type::ColumnType;
use std::sync::Arc;

/// The values of a column of `batch`, read as a `$type`.
macro_rules! read_all {
    ($batch:expr, $column:expr, $type:ty) => {{
        let values = $batch.read_column::<$type>($column);
        let rows = 0..$batch.count_rows();
        rows.map(|row| values.read(row)).collect::<Vec<_>>()
    }};
}

#[test]
fn reads_each_type_and_null() {
    let batch = RecordBatch::try_from_iter([
        (
            "boolean",
            Arc::new(BooleanArray::from(vec![Some(true), None])) as ArrayRef,
        ),
        ("narrow", Arc::new(Int32Array::from(vec![Some(-5), None]))),
        (
            "wide",
            Arc::new(UInt64Array::from(vec![Some(1 << 40), None])),
        ),
        (
            "text",
            Arc::new(StringViewArray::from(vec![Some("é"), None])),
        ),
    ])
    .unwrap();

    let texts = batch.read_column::<&[u8]>(3);

    assert_eq!(read_all!(batch, 0, bool), [Some(true), None]);
    assert_eq!(read_all!(batch, 1, i32), [Some(-5), None]);
    assert_eq!(read_all!(batch, 2, u64), [Some(1 << 40), None]);
    assert_eq!([texts.read(0), texts.read(1)], [Some("é".as_bytes()), None]);
}

#[test]
fn reads_timestamps_with_and_without_a_time_zone() {
    let microseconds = TimestampMicrosecondArray::from(vec![Some(7), None]);
    let nanoseconds = TimestampNanosecondArray::from(vec![Some(-7), None]);
    let batch = RecordBatch::try_from_iter([
        ("microseconds", Arc::new(microseconds.clone()) as ArrayRef),
        ("in_utc", Arc::new(microseconds.with_timezone_utc())),
        ("nanoseconds", Arc::new(nanoseconds)),
    ])
    .unwrap();

    let microseconds = [Some(Microseconds(7)), None];

    assert_eq!(read_all!(batch, 0, Microseconds), microseconds);
    assert_eq!(read_all!(batch, 1, Microseconds), microseconds);
    assert_eq!(
        read_all!(batch, 2, Nanoseconds),
        [Some(Nanoseconds(-7)), None]
    );
}

#[test]
fn reads_decimals_floats_and_dates() {
    let decimals = Decimal64Array::from(vec![Some(-150)]);
    let wide_decimals = Decimal128Array::from(vec![Some(i128::MAX / 10)]);
    let wide_type = ColumnType::Decimal128 {
        precision: 10,
        scale: 2,
    };
    let batch = RecordBatch::try_from_iter([
        ("float", Arc::new(Float64Array::from(vec![0.5])) as ArrayRef),
        ("double", Arc::new(Float64Array::from(vec![-0.0]))),
        (
            "decimal",
            Arc::new(decimals.with_precision_and_scale(10, 2).unwrap()),
        ),
        (
            "wide_decimal",
            Arc::new(wide_decimals.with_precision_and_scale(38, 4).unwrap()),
        ),
        ("day", Arc::new(Date32Array::from(vec![-1]))),
    ])
    .unwrap();

    let batch = batch.cast_column(2, wide_type).unwrap();
    let double = read_all!(batch, 1, f64)[0].unwrap();
    let wide_decimal = Decimal {
        digits: i128::MAX / 10,
        scale: 4,
    };

    assert_eq!(read_all!(batch, 0, f64)[0], Some(0.5));
    assert_eq!(double.to_bits(), (-0.0_f64).to_bits());
    assert_eq!(
        read_all!(batch, 2, Decimal)[0],
        Some(Decimal {
            digits: -150,
            scale: 2
        })
    );
    assert_eq!(read_all!(batch, 3, Decimal)[0], Some(wide_decimal));
    assert_eq!(read_all!(batch, 4, Days)[0], Some(Days(-1)));
}

#[test]
fn reads_a_column_as_a_slice() {
    let times = TimestampMicrosecondArray::from(vec![Some(7), None, Some(9)]).slice(1, 2);
    let batch = RecordBatch::try_from_iter([
        ("time", Arc::new(times) as ArrayRef),
        ("narrow", Arc::new(Int32Array::from(vec![-5, 6]))),
    ])
    .unwrap();

    let times = batch.read_column::<Microseconds>(0);
    let integers = batch.read_column::<i32>(1);

    assert_eq!(times.as_slice()[1], Microseconds(9));
    assert!(times.has_nulls());
    assert_eq!(integers.as_slice(), [-5, 6]);
    assert!(!integers.has_nulls());
}

#[test]
fn casts_a_column_to_a_type_that_has_its_values() {
    let batch = RecordBatch::try_from_iter([
        ("kept", Arc::new(Int64Array::from(vec![3])) as ArrayRef),
        ("cast", Arc::new(Int64Array::from(vec![1 << 20]))),
        ("time", Arc::new(TimestampMicrosecondArray::from(vec![7]))),
        ("float", Arc::new(Float32Array::from(vec![0.5]))),
    ])
    .unwrap();

    let narrow = batch.cast_column(1, ColumnType::Int32).unwrap();
    let too_narrow = batch.cast_column(1, ColumnType::Int16);
    let nanoseconds = batch.cast_column(2, ColumnType::TimestampNs).unwrap();
    let doubles = batch.cast_column(3, ColumnType::Float64).unwrap();

    assert_eq!(read_all!(narrow, 0, i64), [Some(3)]);
    assert_eq!(read_all!(narrow, 1, i32), [Some(1 << 20)]);
    assert!(too_narrow.is_err());
    let expected = [Some(Nanoseconds(7_000))];
    assert_eq!(read_all!(nanoseconds, 2, Nanoseconds), expected);
    assert_eq!(read_all!(doubles, 3, f64), [Some(0.5)]);
}
