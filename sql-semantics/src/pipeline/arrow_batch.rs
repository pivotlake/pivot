//! A batch of pivot as an operator sees it.
//!
//! Verus does not read this file. It has to do what `batch` says.

use crate::pipeline::batch::{Batch, ColumnValue, Microseconds, Nanoseconds, NewColumn};
use crate::pipeline::verified_operator::OperatorError;
use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal128Type, TimestampMicrosecondType, TimestampNanosecondType};
use arrow_array::{
    Array, ArrayRef, Decimal128Array, RecordBatch, RecordBatchOptions, StringViewArray,
    UInt32Array, downcast_integer_array,
};
use arrow_buffer::ArrowNativeType;
use arrow_schema::{DECIMAL128_MAX_PRECISION, DataType, Schema};
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use std::sync::Arc;

impl Batch for RecordBatch {
    fn count_rows(&self) -> u32 {
        u32::try_from(self.num_rows()).expect("a batch has less than 2^32 rows")
    }

    fn read<'a, T: ColumnValue<'a>>(&'a self, column: usize, row: u32) -> Option<T> {
        let values = self.column(column);
        let row = row as usize;
        values.is_valid(row).then(|| T::read_from(values, row))
    }

    fn select_rows(&self, positions: &[u32]) -> Self {
        take_record_batch(self, &UInt32Array::from(positions.to_vec()))
            .expect("the batch has every position")
    }

    fn select_columns(&self, columns: &[usize]) -> Self {
        self.project(columns).expect("the batch has every column")
    }

    fn join_columns(&self, other: &Self) -> Self {
        let (left, right) = (self.schema(), other.schema());
        let fields: Vec<_> = left
            .fields()
            .iter()
            .chain(right.fields())
            .cloned()
            .collect();
        let columns = [self.columns(), other.columns()].concat();
        // A batch without columns still has rows.
        let options = RecordBatchOptions::new().with_row_count(Some(self.num_rows()));
        RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options)
            .expect("both batches have as many rows")
    }

    fn create(columns: Vec<NewColumn>) -> Self {
        let columns = columns
            .into_iter()
            .enumerate()
            .map(|(i, column)| (i.to_string(), column.array, true));
        RecordBatch::try_from_iter_with_nullable(columns).expect("the columns have as many values")
    }

    fn concat(batches: Vec<Self>) -> Self {
        concat_batches(&batches[0].schema(), &batches).expect("the batches have the same columns")
    }
}

pub(crate) fn create_large_integers(values: Vec<Option<i128>>) -> Result<ArrayRef, OperatorError> {
    let digits = DECIMAL128_MAX_PRECISION;
    let integers = Decimal128Array::from(values).with_data_type(DataType::Decimal128(digits, 0));
    integers
        .validate_decimal_precision(digits)
        .map_err(|error| OperatorError::Operator(error.into()))?;
    Ok(Arc::new(integers))
}

pub(crate) fn create_texts(texts: Vec<Option<&[u8]>>) -> Result<ArrayRef, OperatorError> {
    let texts = texts
        .into_iter()
        .map(|text| text.map(str::from_utf8).transpose())
        .collect::<Result<StringViewArray, _>>()
        .map_err(|error| OperatorError::Operator(error.into()))?;
    Ok(Arc::new(texts))
}

pub(crate) fn read_boolean(values: &dyn Array, row: usize) -> bool {
    values.as_boolean().value(row)
}

pub(crate) fn read_integer(values: &dyn Array, row: usize) -> i64 {
    downcast_integer_array!(
        values => values.value(row).to_i64().expect("the integer has at most 64 bits"),
        other => panic!("a column of {other} has no integers")
    )
}

pub(crate) fn read_large_integer(values: &dyn Array, row: usize) -> i128 {
    match values.data_type() {
        DataType::Decimal128(_, 0) => values.as_primitive::<Decimal128Type>().value(row),
        _ => i128::from(read_integer(values, row)),
    }
}

pub(crate) fn read_text(values: &dyn Array, row: usize) -> &[u8] {
    let text = match values.data_type() {
        DataType::Utf8 => values.as_string::<i32>().value(row),
        DataType::LargeUtf8 => values.as_string::<i64>().value(row),
        DataType::Utf8View => values.as_string_view().value(row),
        other => panic!("a column of {other} has no text"),
    };
    text.as_bytes()
}

pub(crate) fn read_microseconds(values: &dyn Array, row: usize) -> Microseconds {
    Microseconds(values.as_primitive::<TimestampMicrosecondType>().value(row))
}

pub(crate) fn read_nanoseconds(values: &dyn Array, row: usize) -> Nanoseconds {
    Nanoseconds(values.as_primitive::<TimestampNanosecondType>().value(row))
}
