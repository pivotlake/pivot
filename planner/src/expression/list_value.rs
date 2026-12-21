//! SQL list constructors whose elements depend on the input row.

use super::Expression;
use crate::compile::{self, ExprEvalFn, ExprFn, ExprResult};
use crate::types::{Type, physical_arrow_type};
use arrow::compute::kernels::interleave::interleave;
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, ListArray, RecordBatch, new_empty_array};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{ArrowError, DataType, Field};
use std::fmt::{self, Display};
use std::sync::Arc;

/// Read one JSON array per cell, using the target type for all element
/// conversions. Arrow's generic cast from a string to a list wraps the
/// entire string in a singleton list, losing the intended boundaries.
pub(crate) fn json_to_list(text: &dyn Array, target: &DataType) -> Result<ArrayRef, ArrowError> {
    let text = arrow::compute::cast(text, &DataType::Utf8View)?;
    let field = Field::new("list", target.clone(), true);
    let mut decoder = arrow::json::ReaderBuilder::new_with_field(field)
        .with_batch_size(text.len().max(1))
        .build_decoder()?;
    for (i, cell) in text.as_string_view().iter().enumerate() {
        let input = cell.unwrap_or("null").trim().as_bytes();
        if decoder.decode(input)? != input.len()
            || decoder.has_partial_record()
            || decoder.len() != i + 1
        {
            return Err(ArrowError::JsonError(
                "expected one JSON array per list".into(),
            ));
        }
    }
    Ok(match decoder.flush()? {
        Some(batch) => batch.column(0).clone(),
        None => new_empty_array(target),
    })
}

/// One list per row, with all elements coerced to the bound element type.
#[derive(Debug, Clone)]
pub struct ListValue {
    pub elements: Vec<Expression>,
    pub return_type: Type,
}

impl Display for ListValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let elements: Vec<_> = self.elements.iter().map(ToString::to_string).collect();
        write!(f, "[{}]", elements.join(", "))
    }
}

impl ListValue {
    pub fn compile(&self) -> Result<ExprFn, compile::Error> {
        let DataType::List(element) = physical_arrow_type(&self.return_type) else {
            return Err(compile::Error::UnsupportedExpression(Expression::Function(
                super::Function::ListValue(self.clone()),
            )));
        };
        let builders = self
            .elements
            .iter()
            .map(Expression::compile)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Box::new(move || {
            let mut evals: Vec<_> = builders.iter().map(|builder| builder()).collect();
            let element = element.clone();
            Box::new(move |batch: &RecordBatch| {
                let rows = batch.num_rows();
                let width = evals.len();
                let values = if width == 0 {
                    new_empty_array(element.data_type())
                } else {
                    // Each expression gives one column. The child array of a
                    // list holds one row of those columns after another.
                    let columns: Vec<_> = evals
                        .iter_mut()
                        .map(|eval| eval(batch).into_array(rows))
                        .collect();
                    let columns: Vec<_> = columns.iter().map(AsRef::as_ref).collect();
                    let indices: Vec<_> = (0..rows)
                        .flat_map(|row| (0..width).map(move |index| (index, row)))
                        .collect();
                    interleave(&columns, &indices).expect("list elements have a common bound type")
                };
                ExprResult::Array(Arc::new(ListArray::new(
                    element.clone(),
                    OffsetBuffer::from_repeated_length(width, rows),
                    values,
                    None,
                )))
            }) as ExprEvalFn
        }))
    }
}
