//! [`EmptyResult`]: no rows, in place of a subtree the optimizer proved to
//! produce none (a filter no row can pass, an inner join no pair can match).

use std::fmt;

use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec, values_input};
use duckdb_planner::handle::EmptyResult as EmptyResultView;

use super::Error as OperatorError;
use crate::compile::Error;
use crate::types::{Type, type_from_logical};

/// No rows, with the columns of the subtree it replaced.
#[derive(Debug)]
pub struct EmptyResult {
    pub types: Vec<Type>,
}

impl fmt::Display for EmptyResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "EmptyResult")
    }
}

impl EmptyResult {
    pub(crate) fn from_handle(view: EmptyResultView<'_>) -> Result<Self, OperatorError> {
        let types = view
            .column_types()?
            .into_iter()
            .map(type_from_logical)
            .collect::<Result<_, _>>()?;
        Ok(Self { types })
    }

    pub(crate) fn compile(
        &self,
        dispatcher: &DataFlowDispatcher,
    ) -> Result<RecordBatchOperatorSpec, Error> {
        Ok(values_input(dispatcher, std::iter::empty::<RecordBatch>()).record_batches())
    }
}
