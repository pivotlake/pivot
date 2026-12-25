//! Reads values of every type out of an Arrow batch.

use arrow_array::{
    ArrayRef, BooleanArray, Int32Array, RecordBatch, StringArray, StringViewArray,
    TimestampMicrosecondArray, TimestampNanosecondArray, UInt64Array,
};
use sql_semantics::batch::{Batch, Microseconds, Nanoseconds};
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
