//! A batch of pivot as an operator sees it.
//!
//! Verus does not read this file. It has to do what `batch` says.

use crate::batch::{Batch, ColumnValue, Microseconds, Nanoseconds, NewColumn};
use crate::step::StepError;
use arrow_array::cast::AsArray;
use arrow_array::types::{TimestampMicrosecondType, TimestampNanosecondType};
use arrow_array::{
    Array, ArrayRef, Decimal128Array, Int64Array, RecordBatch, RecordBatchOptions, StringViewArray,
    TimestampMicrosecondArray, UInt32Array, downcast_integer_array,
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

    fn create(columns: Vec<NewColumn>) -> Result<Self, StepError> {
        let columns = columns
            .into_iter()
            .map(create_column)
            .collect::<Result<Vec<_>, StepError>>()?;
        let columns = columns
            .into_iter()
            .enumerate()
            .map(|(i, column)| (i.to_string(), column, true));
        Ok(RecordBatch::try_from_iter_with_nullable(columns)
            .expect("the columns have as many values"))
    }

    fn concat(batches: Vec<Self>) -> Self {
        concat_batches(&batches[0].schema(), &batches).expect("the batches have the same columns")
    }
}

fn create_column(column: NewColumn) -> Result<ArrayRef, StepError> {
    match column {
        NewColumn::Integers(values) => Ok(Arc::new(Int64Array::from(values))),
        NewColumn::LargeIntegers(values) => {
            let digits = DECIMAL128_MAX_PRECISION;
            let integers = Decimal128Array::from(values).with_precision_and_scale(digits, 0);
            let integers = integers.map_err(|error| StepError::Operator(error.into()))?;
            integers
                .validate_decimal_precision(digits)
                .map_err(|error| StepError::Operator(error.into()))?;
            Ok(Arc::new(integers))
        }
        NewColumn::Microseconds(values) => {
            let times = values.into_iter().map(|time| time.map(|time| time.0));
            Ok(Arc::new(TimestampMicrosecondArray::from_iter(times)))
        }
        NewColumn::Texts(values) => {
            let texts = values
                .iter()
                .map(|text| text.as_deref().map(str::from_utf8).transpose())
                .collect::<Result<StringViewArray, _>>();
            let texts = texts.map_err(|error| StepError::Operator(error.into()))?;
            Ok(Arc::new(texts))
        }
    }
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
