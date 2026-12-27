//! Builds the one record batch a specialized query returns.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, Date32Array, Decimal64Array, Decimal128Array, Float64Array, Int32Array, Int64Array,
    RecordBatch, StringArray, StringViewArray,
};
use arrow_schema::{DataType, Field, Schema};

use super::Error;

/// One column of the result, in the form the query computed it.
pub enum ResultValues {
    Text(Vec<String>),
    Int64(Vec<i64>),
    Float64(Vec<f64>),
    /// Unscaled decimal values; the scale is the result column's.
    Decimal(Vec<i128>),
    /// Days since the epoch.
    Date(Vec<i32>),
}

impl ResultValues {
    /// A batch of `values` typed and named as `columns`, the result columns the
    /// statement's plan declares.
    pub fn build_batch(
        columns: &[(String, DataType)],
        values: Vec<ResultValues>,
    ) -> Result<RecordBatch, Error> {
        if columns.len() != values.len() {
            return Err(Error::Unsupported(format!(
                "the statement returns {} columns, the specialized query {}",
                columns.len(),
                values.len()
            )));
        }
        let mut fields = Vec::with_capacity(columns.len());
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(columns.len());
        for ((name, data_type), values) in columns.iter().zip(values) {
            let array: ArrayRef = match (data_type, values) {
                (DataType::Utf8, ResultValues::Text(texts)) => Arc::new(StringArray::from(texts)),
                (DataType::Utf8View, ResultValues::Text(texts)) => {
                    Arc::new(StringViewArray::from_iter_values(texts))
                }
                (DataType::Int64, ResultValues::Int64(integers)) => {
                    Arc::new(Int64Array::from(integers))
                }
                (DataType::Int32, ResultValues::Int64(integers)) => {
                    Arc::new(Int32Array::from_iter_values(
                        integers.into_iter().map(|integer| integer as i32),
                    ))
                }
                (DataType::Float64, ResultValues::Float64(floats)) => {
                    Arc::new(Float64Array::from(floats))
                }
                (DataType::Decimal128(precision, scale), ResultValues::Decimal(decimals)) => {
                    Arc::new(
                        Decimal128Array::from(decimals)
                            .with_precision_and_scale(*precision, *scale)
                            .map_err(|error| Error::Unsupported(error.to_string()))?,
                    )
                }
                (DataType::Decimal64(precision, scale), ResultValues::Decimal(decimals)) => {
                    let narrowed: Vec<i64> = decimals
                        .into_iter()
                        .map(i64::try_from)
                        .collect::<Result<_, _>>()
                        .map_err(|_| {
                            Error::Unsupported(format!("result column {name} does not fit 64 bits"))
                        })?;
                    Arc::new(
                        Decimal64Array::from(narrowed)
                            .with_precision_and_scale(*precision, *scale)
                            .map_err(|error| Error::Unsupported(error.to_string()))?,
                    )
                }
                (DataType::Date32, ResultValues::Date(days)) => Arc::new(Date32Array::from(days)),
                (data_type, _) => {
                    return Err(Error::Unsupported(format!(
                        "result column {name} of type {data_type} is not what the specialized query computes"
                    )));
                }
            };
            fields.push(Field::new(name, data_type.clone(), true));
            arrays.push(array);
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
            .map_err(|error| Error::Unsupported(error.to_string()))
    }
}
