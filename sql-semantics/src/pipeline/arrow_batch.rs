//! A batch of pivot as an operator sees it.
//!
//! Verus does not read this file. It has to do what `batch` says.

use crate::pipeline::batch::{
    Batch, ColumnValue, Days, Decimal, Microseconds, Nanoseconds, NewColumn,
};
use crate::pipeline::column::Column;
use crate::pipeline::verified_operator::OperatorError;
use crate::sql::function::FunctionEvaluator;
use arrow_array::{
    Array, ArrayRef, Decimal128Array, RecordBatch, RecordBatchOptions, StringViewArray, UInt32Array,
};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{ArrowError, DECIMAL128_MAX_PRECISION, DataType, Field, Schema};
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use std::slice;
use std::sync::Arc;

impl Batch for RecordBatch {
    fn count_rows(&self) -> u32 {
        u32::try_from(self.num_rows()).expect("a batch has less than 2^32 rows")
    }

    fn read_column<'a, T: ColumnValue<'a>>(&self, column: usize) -> Column<'a, T> {
        let values = T::read_all(self.column(column));
        Column { values }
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

/// The values of `column`, held as an `A`, whose type is `data_type`. The definition of a plan
/// says which values a column has, but not how many bits it uses for them.
pub(crate) fn convert_column<A: Array + Clone + 'static>(
    column: &ArrayRef,
    data_type: &DataType,
) -> A {
    if let Some(values) = column.as_any().downcast_ref::<A>() {
        return values.clone();
    }
    let options = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    let converted = cast_with_options(column, data_type, &options)
        .expect("a column is read as a type that has all its values");
    let values = converted.as_any().downcast_ref::<A>();
    values
        .expect("a conversion returns the type it was asked for")
        .clone()
}

pub(crate) fn convert_to_large_integers(column: &ArrayRef) -> Decimal128Array {
    convert_to_scale(column, 0)
}

pub(crate) fn convert_to_decimals(column: &ArrayRef) -> Decimal128Array {
    match column.data_type() {
        DataType::Decimal64(_, scale) | DataType::Decimal128(_, scale) => {
            convert_to_scale(column, *scale)
        }
        other => panic!("a column of {other} has no decimals"),
    }
}

fn convert_to_scale(column: &ArrayRef, scale: i8) -> Decimal128Array {
    let decimals = convert_column::<Decimal128Array>(
        column,
        &DataType::Decimal128(DECIMAL128_MAX_PRECISION, scale),
    );
    assert_eq!(decimals.scale(), scale, "the column has another scale");
    decimals
}

/// `integers` as the type that says what they count.
pub(crate) fn wrap_integers<N, W: WrapsInteger<N>>(integers: &[N]) -> &[W] {
    // SAFETY: a `W` is an `N` and nothing else.
    unsafe { slice::from_raw_parts(integers.as_ptr().cast(), integers.len()) }
}

/// A type that only has a field of type `N`, and is marked as `repr(transparent)`.
///
/// # Safety
///
/// This has to be true.
pub(crate) unsafe trait WrapsInteger<N> {}

unsafe impl WrapsInteger<i64> for Microseconds {}
unsafe impl WrapsInteger<i64> for Nanoseconds {}
unsafe impl WrapsInteger<i32> for Days {}
