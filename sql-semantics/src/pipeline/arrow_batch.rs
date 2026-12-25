//! A batch of pivot as an operator sees it.
//!
//! Verus does not read this file. It has to do what `batch` says.

use crate::pipeline::batch::{
    Batch, ColumnValue, Days, Decimal, Microseconds, Nanoseconds, NewColumn,
};
use crate::pipeline::verified_operator::OperatorError;
use crate::sql::function::FunctionEvaluator;
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal64Type, Decimal128Type, Float32Type, Float64Type, TimestampMicrosecondType,
    TimestampNanosecondType, UInt64Type,
};
use arrow_array::{
    Array, ArrayRef, Decimal128Array, RecordBatch, RecordBatchOptions, StringViewArray,
    UInt32Array, downcast_integer_array,
};
use arrow_buffer::ArrowNativeType;
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{ArrowError, DECIMAL128_MAX_PRECISION, DataType, Field, Schema};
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

    fn call_function(&self, evaluator: &mut FunctionEvaluator) -> Result<NewColumn, OperatorError> {
        assert_eq!(self.num_columns(), evaluator.argument_types.len());
        // The same value can be held in several ways: an integer with more bits than the
        // function takes, for one.
        let options = CastOptions {
            safe: false,
            ..CastOptions::default()
        };
        let arguments = self
            .columns()
            .iter()
            .zip(evaluator.argument_types.iter())
            .map(|(column, argument_type)| match argument_type {
                Some(argument_type) => cast_with_options(column, argument_type, &options),
                None => Ok(column.clone()),
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| OperatorError::Operator(error.into()))?;
        let fields = arguments.iter().enumerate();
        let fields: Vec<_> = fields
            .map(|(i, argument)| Field::new(i.to_string(), argument.data_type().clone(), true))
            .collect();
        let row_count = RecordBatchOptions::new().with_row_count(Some(self.num_rows()));
        let schema = Arc::new(Schema::new(fields));
        let arguments = RecordBatch::try_new_with_options(schema, arguments, &row_count)
            .expect("every argument has a value for each row");
        let results = (evaluator.evaluate)(&arguments);
        Ok(NewColumn {
            array: results.into_array(self.num_rows()),
        })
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
    create_decimals_with_scale(values, 0)
}

pub(crate) fn create_decimals(values: Vec<Option<Decimal>>) -> Result<ArrayRef, OperatorError> {
    let scale = values
        .iter()
        .flatten()
        .next()
        .map_or(0, |value| value.scale);
    if values.iter().flatten().any(|value| value.scale != scale) {
        let message = "the decimals of a column have different scales".to_string();
        let error = ArrowError::InvalidArgumentError(message);
        return Err(OperatorError::Operator(error.into()));
    }
    let digits = values.iter().map(|value| value.map(|value| value.digits));
    create_decimals_with_scale(digits.collect(), scale)
}

fn create_decimals_with_scale(
    digits: Vec<Option<i128>>,
    scale: i8,
) -> Result<ArrayRef, OperatorError> {
    let precision = DECIMAL128_MAX_PRECISION;
    let decimals = Decimal128Array::from(digits)
        .with_precision_and_scale(precision, scale)
        .and_then(|decimals| {
            decimals.validate_decimal_precision(precision)?;
            Ok(decimals)
        })
        .map_err(|error| OperatorError::Operator(error.into()))?;
    Ok(Arc::new(decimals))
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
        DataType::UInt64 => i128::from(values.as_primitive::<UInt64Type>().value(row)),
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

pub(crate) fn read_date(values: &dyn Array, row: usize) -> Days {
    Days(values.as_primitive::<Date32Type>().value(row))
}

pub(crate) fn read_decimal(values: &dyn Array, row: usize) -> Decimal {
    let (digits, scale) = match values.data_type() {
        DataType::Decimal64(_, scale) => {
            let digits = values.as_primitive::<Decimal64Type>().value(row);
            (i128::from(digits), *scale)
        }
        DataType::Decimal128(_, scale) => {
            (values.as_primitive::<Decimal128Type>().value(row), *scale)
        }
        other => panic!("a column of {other} has no decimals"),
    };
    Decimal { digits, scale }
}

pub(crate) fn read_float(values: &dyn Array, row: usize) -> f64 {
    match values.data_type() {
        DataType::Float32 => f64::from(values.as_primitive::<Float32Type>().value(row)),
        DataType::Float64 => values.as_primitive::<Float64Type>().value(row),
        other => panic!("a column of {other} has no floats"),
    }
}
