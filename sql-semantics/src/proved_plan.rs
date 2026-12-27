//! Runs a proved chain in place of a plan of pivot.
//!
//! Verus does not read this file.

use crate::pipeline::chain::BoxedChain;
use crate::sql::function::PivotFunction;
use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{ArrowError, DataType, Field, Schema};
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec};
use parquet_engine::{ParquetTable, load_scanned_row_groups};
use planner::Plan;
use planner::catalog::{self, TableReference};
use planner::compile::stamp_output_names;
use planner::output_definition::{self, OutputDefinition};
use planner::types::{Type, physical_arrow_type};
use std::sync::Arc;

/// Why a proved chain cannot run in place of a plan.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    UndefinedOutput(#[from] output_definition::Error),
    #[error("the chain is proved for a plan that returns other rows")]
    OtherOutput,
    #[error("the table {0:?} is not kept in Parquet files")]
    NotParquet(TableReference),
    #[error(transparent)]
    Table(#[from] catalog::Error),
    /// The decoder gathers what is left of several requests into one batch then, so a batch
    /// would not be for one request.
    #[error("the table {0:?} has deleted rows")]
    DeletedRows(TableReference),
    #[error(transparent)]
    Constants(#[from] ArrowError),
}

/// A chain that Verus proved to return the rows of a plan.
pub struct ProvedPlan {
    /// The module the proof is about, as pivot wrote it for the plan.
    pub output_definition: &'static str,
    /// Creates the chain for a batch with one row, which holds the constants, and for the
    /// tables and functions that the definition takes.
    pub create_chain: CreateChain,
}

type CreateChain = fn(
    &DataFlowDispatcher,
    &RecordBatch,
    &[Arc<ParquetTable>],
    &[PivotFunction],
) -> BoxedChain<RecordBatch>;

impl ProvedPlan {
    /// The chain, to run in place of `plan`. It reads the same row groups as `plan`: those
    /// that the statistics of the files do not rule out.
    pub fn create_chain_for(
        &self,
        plan: &Plan,
        dispatcher: &DataFlowDispatcher,
    ) -> Result<RecordBatchOperatorSpec, Error> {
        let OutputDefinition {
            module,
            tables,
            constants,
            functions,
            is_ordered,
        } = plan.define_output()?;
        if module != self.output_definition {
            return Err(Error::OtherOutput);
        }
        let tables = tables
            .iter()
            .map(|table| {
                let row_groups = load_scanned_row_groups(table.as_ref())?
                    .ok_or_else(|| Error::NotParquet(table.table_reference()))?;
                let mut deleted_rows = row_groups
                    .row_groups()
                    .iter()
                    .map(|row_group| &row_group.deleted_rows);
                if deleted_rows.any(Option::is_some) {
                    return Err(Error::DeletedRows(table.table_reference()));
                }
                Ok(row_groups)
            })
            .collect::<Result<Vec<_>, Error>>()?;
        let constants = constants.into_iter().map(|constant| constant.into_inner());
        let constants = create_row(constants.collect())?;
        let functions = functions
            .iter()
            .map(PivotFunction::compile)
            .collect::<Result<Vec<_>, _>>()
            .map_err(output_definition::Error::from)?;
        let chain = (self.create_chain)(dispatcher, &constants, &tables, &functions);
        let types = plan
            .root
            .output_types()
            .map_err(output_definition::Error::from)?;
        let batches = RecordBatchOperatorSpec::from_spec(chain);
        let batches = if is_ordered {
            batches.keep_order()
        } else {
            batches
        };
        let batches = cast_columns(batches, &types);
        Ok(stamp_output_names(batches, &plan.output_names))
    }
}

/// Gives the columns of all batches the types that the plan returns them as. The
/// proof is about the values that the chain returns, and they can be of another type: a sum
/// can be one of 64 bits where the plan has one of 128. Fails if a value does not fit.
fn cast_columns(batches: RecordBatchOperatorSpec, types: &[Type]) -> RecordBatchOperatorSpec {
    let types: Arc<[DataType]> = types.iter().map(physical_arrow_type).collect();
    batches.project(move || {
        let types = types.clone();
        move |batch: RecordBatch| {
            let options = CastOptions {
                safe: false,
                ..CastOptions::default()
            };
            let (schema, columns, row_count) = batch.into_parts();
            let columns = columns
                .iter()
                .zip(types.iter())
                .map(|(column, data_type)| cast_with_options(column, data_type, &options))
                .collect::<Result<Vec<_>, _>>()?;
            let fields = schema.fields().iter().zip(types.iter());
            let fields = fields
                .map(|(field, data_type)| field.as_ref().clone().with_data_type(data_type.clone()));
            let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
            let options = RecordBatchOptions::new().with_row_count(Some(row_count));
            Ok(RecordBatch::try_new_with_options(
                schema, columns, &options,
            )?)
        }
    })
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
