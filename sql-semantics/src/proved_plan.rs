//! Runs a proved chain in place of a plan of pivot.
//!
//! Verus does not read this file.

use crate::chain::Chain;
use crate::parquet_scan::ParquetScan;
use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{ArrowError, Field, Schema};
use dispatch::RecordBatchOperatorSpec;
use planner::Plan;
use planner::compile::stamp_output_names;
use planner::output_definition::{self, OutputDefinition};
use std::sync::Arc;

/// Why a proved chain cannot run in place of a plan.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    UndefinedOutput(#[from] output_definition::Error),
    #[error("the chain is proved for a plan that returns other rows")]
    OtherOutput,
    #[error(transparent)]
    Constants(#[from] ArrowError),
}

/// A chain that Verus proved to return the rows of a plan.
pub struct ProvedPlan {
    /// The module the proof is about, as pivot wrote it for the plan.
    pub output_definition: &'static str,
    /// Creates the chain for a batch with one row, which holds the constants.
    pub create_chain: fn(&RecordBatch, &ParquetScan) -> Chain<RecordBatch>,
}

impl ProvedPlan {
    /// The chain, to run in place of `plan`. `scan` has to read the table of `plan`, in
    /// the version that `plan` reads.
    pub fn replace(
        &self,
        plan: &Plan,
        scan: &ParquetScan,
    ) -> Result<RecordBatchOperatorSpec, Error> {
        let OutputDefinition { module, constants } = plan.define_output()?;
        if module != self.output_definition {
            return Err(Error::OtherOutput);
        }
        let constants = constants.into_iter().map(|constant| constant.into_inner());
        let constants = create_row(constants.collect())?;
        let chain = (self.create_chain)(&constants, scan).into_spec();
        let batches = RecordBatchOperatorSpec::from_spec(chain);
        Ok(stamp_output_names(batches, &plan.output_names))
    }
}

/// A batch with one row, which has the only value of each of `columns`.
fn create_row(columns: Vec<ArrayRef>) -> Result<RecordBatch, ArrowError> {
    let fields: Vec<Field> = columns
        .iter()
        .map(|column| Field::new("constant", column.data_type().clone(), false))
        .collect();
    let options = RecordBatchOptions::new().with_row_count(Some(1));
    RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options)
}
