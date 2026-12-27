//! A batch of pivot as an operator sees it.
//!
//! Verus does not read this file. It has to do what `batch` says.

use crate::pipeline::batch::{Batch, ColumnValue, Days, Microseconds, Nanoseconds};
use crate::pipeline::chain::Chain;
use crate::pipeline::column::Column;
use crate::pipeline::new_column::{MAX_NEW_ROWS, NewColumn};
use crate::pipeline::ring_memory::SlabAllocator;
use crate::pipeline::verified_operator::{OperatorError, create_error};
use crate::sql::function::FunctionEvaluator;
use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal64Type, Decimal128Type};
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{ArrowError, DataType, Schema};
use arrow_select::concat::concat_batches;
use dispatch::arrays::take;
use dispatch::{OperatorSpec, RecordBatchOperatorSpec};
use planner::types::{Type, physical_arrow_type};
use std::slice;
use std::sync::Arc;

impl Batch for RecordBatch {
    fn count_rows(&self) -> u32 {
        u32::try_from(self.num_rows()).expect("a batch has less than 2^32 rows")
    }

    fn read_column<'a, T: ColumnValue<'a>>(&self, column: usize) -> Column<'a, T> {
        let values = self.column(column).as_any().downcast_ref::<T::Values>();
        let values = values.expect("a column is only read as its own type");
        Column {
            values: values.clone(),
        }
    }

    fn cast_column(&self, column: usize, column_type: Type) -> Result<Self, OperatorError> {
        let data_type = physical_arrow_type(&column_type);
        let mut columns = self.columns().to_vec();
        columns[column] = convert_to_type(&columns[column], &data_type)
            .map_err(|error| OperatorError::Operator(error.into()))?;
        let schema = self.schema();
        let fields = schema.fields().iter().enumerate().map(|(i, field)| {
            if i == column {
                Arc::new(field.as_ref().clone().with_data_type(data_type.clone()))
            } else {
                field.clone()
            }
        });
        let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
        RecordBatch::try_new(schema, columns).map_err(|error| OperatorError::Operator(error.into()))
    }

    fn select_rows(
        &self,
        allocator: &mut SlabAllocator,
        positions: &[u32],
    ) -> Result<Self, OperatorError> {
        if positions.len() > MAX_NEW_ROWS {
            return Err(create_error(
                "more rows are selected than a new batch can have",
            ));
        }
        let columns = self.columns().iter();
        let columns = columns
            .map(|column| take(allocator, column, positions))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| OperatorError::Operator(error.into()))?;
        // A batch without columns still has rows.
        let options = RecordBatchOptions::new().with_row_count(Some(positions.len()));
        RecordBatch::try_new_with_options(self.schema(), columns, &options)
            .map_err(|error| OperatorError::Operator(error.into()))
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
        let results = (evaluator.evaluate)(self);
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

    fn into_dispatch(chain: Chain<Self>) -> RecordBatchOperatorSpec {
        RecordBatchOperatorSpec::from_spec(chain.into_spec())
    }

    fn from_dispatch(batches: RecordBatchOperatorSpec) -> Chain<Self> {
        Chain::from_batches(batches)
    }

    fn from_record_batch(batch: &RecordBatch) -> &Self {
        batch
    }
}

impl Chain<RecordBatch> {
    pub(crate) fn from_batches(batches: RecordBatchOperatorSpec) -> Self {
        let (dispatcher, factories) = batches.into_parts();
        Chain::from_spec(OperatorSpec::new(dispatcher, factories))
    }
}

/// The same values, held as a `data_type`. Fails if that does not have one of them.
pub(crate) fn convert_to_type(
    column: &ArrayRef,
    data_type: &DataType,
) -> Result<ArrayRef, ArrowError> {
    match (column.data_type(), data_type) {
        (own_type, data_type) if own_type == data_type => return Ok(column.clone()),
        // More digits only change the type.
        (DataType::Decimal64(digits, own_scale), DataType::Decimal64(most_digits, scale))
            if own_scale == scale && digits <= most_digits =>
        {
            let decimals = column.as_primitive::<Decimal64Type>().clone();
            return Ok(Arc::new(
                decimals.with_precision_and_scale(*most_digits, *scale)?,
            ));
        }
        (DataType::Decimal128(digits, own_scale), DataType::Decimal128(most_digits, scale))
            if own_scale == scale && digits <= most_digits =>
        {
            let decimals = column.as_primitive::<Decimal128Type>().clone();
            return Ok(Arc::new(
                decimals.with_precision_and_scale(*most_digits, *scale)?,
            ));
        }
        _ => {}
    }
    let options = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    cast_with_options(column, data_type, &options)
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
