//! A function whose code is proved to return the rows of its query.

use crate::definition::FunctionDefinition;
use crate::statement::FunctionDeclaration;
use arrow_array::{ArrayRef, RecordBatch, Scalar};
use dispatch::{DataFlowDispatcher, Projection, RecordBatchOperatorSpec};
use planner::catalog::{
    BoundTable, CatalogTransaction, Column, DynamicScanPredicate, Error, Result, TableReference,
    TableRevision,
};
use planner::types::build_scalar_value;
use planner::{DEFAULT_SCHEMA_NAME, ScalarValue, TableFunction, TableFunctionSignature};
use sql_semantics::proved_plan::{CreateChain, ProvedQuery};
use std::fmt::{self, Debug};
use std::sync::Arc;

/// Runs its code where a query calls the function.
#[derive(Clone)]
pub struct VerifiedFunction {
    declaration: Arc<FunctionDeclaration>,
    query: Arc<ProvedQuery>,
}

impl VerifiedFunction {
    /// `create_chain` has to be the code that Verus checked against `definition`.
    pub(crate) fn new(definition: FunctionDefinition, create_chain: CreateChain) -> Self {
        Self {
            declaration: Arc::new(definition.declaration),
            query: Arc::new(ProvedQuery {
                definition: definition.output,
                create_chain,
            }),
        }
    }
}

impl TableFunction for VerifiedFunction {
    fn name(&self) -> &str {
        &self.declaration.name
    }

    fn signatures(&self) -> Vec<TableFunctionSignature> {
        vec![TableFunctionSignature {
            arguments: self.query.definition.parameter_types.clone(),
        }]
    }

    fn bind(
        &self,
        arguments: &[ScalarValue],
        transaction: &dyn CatalogTransaction,
    ) -> Result<Box<dyn BoundTable>> {
        let arguments = arguments.iter().cloned().map(build_scalar_value);
        let arguments = arguments
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(into_catalog_error)?;
        let tables = self.query.definition.bind_tables(transaction, &arguments);
        Ok(Box::new(FunctionCall {
            function: self.clone(),
            tables: tables.map_err(into_catalog_error)?,
            arguments,
        }))
    }
}

/// A call of a function with values for its arguments. Its rows are the ones that the
/// function returns.
struct FunctionCall {
    function: VerifiedFunction,
    /// The tables that the function reads, as they are for the query that calls it: one for
    /// each scan of the definition, as [`OutputDefinition::bind_tables`] binds them.
    ///
    /// [`OutputDefinition::bind_tables`]: planner::output_definition::OutputDefinition::bind_tables
    tables: Vec<Box<dyn BoundTable>>,
    arguments: Vec<Scalar<ArrayRef>>,
}

impl Debug for FunctionCall {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FunctionCall")
            .field("function", &self.function.declaration.name)
            .field("tables", &self.tables)
            .finish_non_exhaustive()
    }
}

impl BoundTable for FunctionCall {
    fn table_reference(&self) -> TableReference {
        TableReference {
            datastore: "system".to_string(),
            schema: DEFAULT_SCHEMA_NAME.to_string(),
            table: self.function.declaration.name.clone(),
        }
    }

    fn table_revision(&self) -> TableRevision {
        let tables = self.tables.iter().map(|table| table.table_revision());
        let tables: Vec<String> = tables
            .map(|table| format!("{} {}", table.identity, table.version))
            .collect();
        TableRevision {
            identity: self.function.declaration.name.clone(),
            version: tables.join(", "),
        }
    }

    fn is_plan_cacheable(&self) -> bool {
        false
    }

    fn compile_scan(
        &self,
        dispatcher: &DataFlowDispatcher,
        projection: Projection,
        _dynamic_filters: Vec<DynamicScanPredicate>,
        _emit_row_group_metadata: bool,
    ) -> Result<RecordBatchOperatorSpec> {
        let query = &self.function.query;
        let rows = query.create_chain_for(&self.tables, &self.arguments, dispatcher);
        let column_indices: Arc<[usize]> = projection.column_indices.into();
        Ok(rows.map_err(into_catalog_error)?.project(move || {
            let column_indices = column_indices.clone();
            move |batch: RecordBatch| Ok(batch.project(&column_indices)?)
        }))
    }

    fn columns(&self) -> Vec<Column> {
        self.function.query.definition.columns.clone()
    }

    fn clone_box(&self) -> Box<dyn BoundTable> {
        Box::new(Self {
            function: self.function.clone(),
            tables: self.tables.iter().map(|table| table.clone_box()).collect(),
            arguments: self.arguments.clone(),
        })
    }
}

fn into_catalog_error(error: impl std::error::Error + Send + Sync + 'static) -> Error {
    Error::Other(Box::new(error))
}
