//! Reads values of every type out of an Arrow batch.

use arrow_array::{
    ArrayRef, BooleanArray, Int32Array, RecordBatch, StringArray, StringViewArray, UInt64Array,
};
use sql_semantics::batch::Batch;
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
