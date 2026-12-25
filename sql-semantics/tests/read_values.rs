//! Reads values of every type out of an Arrow batch.

use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Decimal64Array, Decimal128Array, Float32Array,
    Float64Array, Int32Array, RecordBatch, StringArray, StringViewArray, TimestampMicrosecondArray,
    TimestampNanosecondArray, UInt64Array,
};
use sql_semantics::pipeline::batch::{Batch, Days, Decimal, Microseconds, Nanoseconds, NewColumn};
use std::sync::Arc;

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
        ("text", Arc::new(StringArray::from(vec![Some("é"), None]))),
        (
            "view",
            Arc::new(StringViewArray::from(vec![Some("b"), None])),
        ),
    ])
    .unwrap();

    let first_row = (
        batch.read::<bool>(0, 0),
        [batch.read::<i64>(1, 0), batch.read(2, 0)],
        [batch.read::<&[u8]>(3, 0), batch.read(4, 0)],
    );
    let second_row = (
        batch.read::<bool>(0, 1),
        [batch.read::<i64>(1, 1), batch.read(2, 1)],
        [batch.read::<&[u8]>(3, 1), batch.read(4, 1)],
    );

    let text = [Some("é".as_bytes()), Some(b"b".as_slice())];
    assert_eq!(first_row, (Some(true), [Some(-5), Some(1 << 40)], text));
    assert_eq!(second_row, (None, [None, None], [None, None]));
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

    let read_row = |row| {
        (
            [0, 1].map(|column| batch.read::<Microseconds>(column, row)),
            batch.read::<Nanoseconds>(2, row),
        )
    };

    let seven = Some(Microseconds(7));
    assert_eq!(read_row(0), ([seven, seven], Some(Nanoseconds(-7))));
    assert_eq!(read_row(1), ([None, None], None));
}

#[test]
fn reads_numbers_of_any_width() {
    let decimals = Decimal64Array::from(vec![Some(-150)]);
    let wide_decimals = Decimal128Array::from(vec![Some(i128::MAX / 10)]);
    let batch = RecordBatch::try_from_iter([
        ("float", Arc::new(Float32Array::from(vec![0.5])) as ArrayRef),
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
        ("large", Arc::new(UInt64Array::from(vec![u64::MAX]))),
    ])
    .unwrap();

    let double = batch.read::<f64>(1, 0).unwrap();
    let wide_decimal = Decimal {
        digits: i128::MAX / 10,
        scale: 4,
    };

    assert_eq!(batch.read(0, 0), Some(0.5));
    assert_eq!(double.to_bits(), (-0.0_f64).to_bits());
    assert_eq!(
        batch.read(2, 0),
        Some(Decimal {
            digits: -150,
            scale: 2
        })
    );
    assert_eq!(batch.read(3, 0), Some(wide_decimal));
    assert_eq!(batch.read(4, 0), Some(Days(-1)));
    assert_eq!(batch.read(5, 0), Some(i128::from(u64::MAX)));
}

#[test]
fn reads_what_it_created_for_each_type() {
    let huge = i128::from(i64::MAX) * 1_000;
    let price = Decimal {
        digits: -995,
        scale: 2,
    };
    let columns = vec![
        NewColumn::create(vec![Some(true), None]),
        NewColumn::create(vec![Some(-5_i64), None]),
        NewColumn::create(vec![Some(huge), None]),
        NewColumn::create(vec![Some("é".as_bytes()), None]),
        NewColumn::create(vec![Some(Microseconds(7)), None]),
        NewColumn::create(vec![Some(Nanoseconds(-7)), None]),
        NewColumn::create(vec![Some(f64::INFINITY), None]),
        NewColumn::create(vec![Some(price), None]),
        NewColumn::create(vec![Some(Days(3)), None]),
    ];

    let batch: RecordBatch = Batch::create(columns.into_iter().map(Result::unwrap).collect());

    assert_eq!(batch.read(0, 0), Some(true));
    assert_eq!(batch.read(1, 0), Some(-5_i64));
    assert_eq!([batch.read(1, 0), batch.read(2, 0)], [Some(-5), Some(huge)]);
    assert_eq!(batch.read(3, 0), Some("é".as_bytes()));
    assert_eq!(batch.read(4, 0), Some(Microseconds(7)));
    assert_eq!(batch.read(5, 0), Some(Nanoseconds(-7)));
    assert_eq!(batch.read(6, 0), Some(f64::INFINITY));
    assert_eq!(batch.read(7, 0), Some(price));
    assert_eq!(batch.read(8, 0), Some(Days(3)));
    assert!(batch.columns().iter().all(|column| column.is_null(1)));
}

#[test]
fn does_not_create_what_arrow_cannot_hold() {
    let broken_text = NewColumn::create(vec![Some(b"\xff".as_slice())]);
    let too_many_digits = NewColumn::create(vec![Some(i128::MAX)]);
    let two_scales = [1, 2].map(|scale| Some(Decimal { digits: 5, scale }));
    let two_scales = NewColumn::create(two_scales.to_vec());

    assert!(broken_text.is_err());
    assert!(too_many_digits.is_err());
    assert!(two_scales.is_err());
}
