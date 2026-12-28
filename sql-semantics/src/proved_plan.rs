//! Runs a proved chain in place of a plan of pivot.
//!
//! Verus does not read this file.

use crate::pipeline::chain::BoxedChain;
use crate::sql::function::PivotFunction;
use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, Scalar};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{ArrowError, DataType, Field, Schema};
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec};
use parquet_engine::{ParquetTable, load_scanned_row_groups};
use planner::Plan;
use planner::catalog::{self, BoundTable, TableReference};
use planner::compile::stamp_output_names;
use planner::output_definition::{self, OutputDefinition, ReturnedRows};
use planner::types::{Type, physical_arrow_type};
use std::convert::Infallible;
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
    pub create_chain: CreateChain,
}

/// Creates a chain for a batch with one row, which holds the constants, and for the tables
/// and functions that a definition takes.
pub type CreateChain = fn(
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
        let definition = plan.define_output()?;
        if definition.module != self.output_definition {
            return Err(Error::OtherOutput);
        }
        let tables = definition.tables.iter();
        let tables: Vec<_> = tables.map(|scanned| scanned.table.clone_box()).collect();
        let proved_query = ProvedQuery {
            definition,
            create_chain: self.create_chain,
        };
        proved_query.create_chain_for(&tables, &[], dispatcher)
    }
}

/// A query and a chain that Verus proved to return its rows.
pub struct ProvedQuery {
    pub definition: OutputDefinition,
    pub create_chain: CreateChain,
}

impl ProvedQuery {
    /// The chain for `tables`, which are the ones of the definition, and for the values
    /// `arguments` of the query's parameters. It reads the row groups that `tables` select.
    pub fn create_chain_for(
        &self,
        tables: &[Box<dyn BoundTable>],
        arguments: &[Scalar<ArrayRef>],
        dispatcher: &DataFlowDispatcher,
    ) -> Result<RecordBatchOperatorSpec, Error> {
        let definition = &self.definition;
        let tables = tables.iter().map(|table| load_row_groups(table.as_ref()));
        let tables = tables.collect::<Result<Vec<_>, _>>()?;
        let constants = arguments.iter().chain(&definition.constants);
        let constants = constants.map(|constant| constant.clone().into_inner());
        let constants = create_row(constants.collect())?;
        let functions = definition.functions.iter().map(PivotFunction::compile);
        let functions = functions
            .collect::<Result<Vec<_>, _>>()
            .map_err(output_definition::Error::from)?;
        let chain = (self.create_chain)(dispatcher, &constants, &tables, &functions);
        let batches = RecordBatchOperatorSpec::from_spec(chain);
        let batches = if definition.returned_rows == ReturnedRows::Answers {
            batches.keep_order()
        } else {
            batches
        };
        let columns = definition.columns.iter().cloned();
        let (names, types): (Vec<_>, Vec<_>) =
            columns.map(|column| (column.name, column.col_type)).unzip();
        Ok(stamp_output_names(cast_columns(batches, &types), &names))
    }
}

fn load_row_groups(table: &dyn BoundTable) -> Result<Arc<ParquetTable>, Error> {
    let row_groups = load_scanned_row_groups(table)?
        .ok_or_else(|| Error::NotParquet(table.table_reference()))?;
    let mut deleted_rows = row_groups
        .row_groups()
        .iter()
        .map(|row_group| &row_group.deleted_rows);
    if deleted_rows.any(Option::is_some) {
        return Err(Error::DeletedRows(table.table_reference()));
    }
    Ok(row_groups)
}

/// What the compiler finds in place of a name that only proofs use, and that a build without
/// them does not have. The name stays taken, so that code cannot use something else that has it.
/// Nothing can create this type.
pub struct ProofOnly {
    never: Infallible,
}

/// Takes the name as well where a function can have it. Nothing can call this.
#[allow(non_snake_case)]
pub fn ProofOnly(proof_only: ProofOnly) {
    match proof_only.never {}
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
        .map(|column| Field::new("constant", column.data_type().clone(), true))
        .collect();
    let options = RecordBatchOptions::new().with_row_count(Some(1));
    RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options)
}
