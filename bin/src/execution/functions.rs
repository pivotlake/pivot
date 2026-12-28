//! The statements about functions whose code is proved to return the rows of their SQL.

use super::dataflow::{StatementHandle, StatementResults, collect_handle};
use super::{Error, Execution, ExecutionStats, Executor, Result, ResultColumn, StatementOutput};
use arrow_array::{ArrayRef, RecordBatch, StringViewArray};
use arrow_schema::DataType;
use dispatch::RecordBatchOperatorSpec;
use std::sync::Arc;
use verified_functions::{FunctionDeclaration, FunctionDefinition, FunctionStatement};

/// The name of the only column that `SHOW DEFINITION` returns.
const DEFINITION_COLUMN: &str = "definition";

/// The columns that `statement` returns, if it returns rows.
pub(super) fn describe(statement: &FunctionStatement) -> Option<Vec<ResultColumn>> {
    match statement {
        FunctionStatement::ShowDefinition(_) => Some(vec![ResultColumn {
            name: DEFINITION_COLUMN.to_string(),
            data_type: DataType::Utf8View,
        }]),
        FunctionStatement::Create { .. } | FunctionStatement::Drop { .. } => None,
    }
}

impl Executor {
    pub(super) async fn execute_function_statement<T, F>(
        &self,
        statement: FunctionStatement,
        transaction: Arc<dyn planner::catalog::CatalogTransaction>,
        convert: F,
    ) -> Result<Execution<T>>
    where
        T: Send + 'static,
        F: dispatch::OutputConvert<T>,
    {
        let columns = describe(&statement);
        match statement {
            FunctionStatement::ShowDefinition(function) => {
                let definition = self.define_function(function, transaction).await?;
                let library: ArrayRef =
                    Arc::new(StringViewArray::from(vec![definition.write_library()]));
                let rows = RecordBatch::try_from_iter([(DEFINITION_COLUMN, library)])
                    .expect("a batch of one column");
                let rows = dispatch::values_input(&self.dispatcher, [rows]);
                let handle = RecordBatchOperatorSpec::from_spec(rows).execute(convert);
                let (results, ..) = collect_handle(StatementHandle::Batches(handle)).await?;
                let StatementResults::Batches(batches) = results else {
                    unreachable!("the definition is returned as rows");
                };
                Ok(Execution {
                    output: StatementOutput::Rows {
                        columns: columns.expect("a definition is returned as rows"),
                        batches,
                    },
                    stats: ExecutionStats::default(),
                })
            }
            FunctionStatement::Create { .. } | FunctionStatement::Drop { .. } => {
                Err(Error::UnsupportedFunctionStatement)
            }
        }
    }

    /// Plans the query of `function`, and writes down which rows it returns.
    async fn define_function(
        &self,
        function: FunctionDeclaration,
        transaction: Arc<dyn planner::catalog::CatalogTransaction>,
    ) -> Result<FunctionDefinition> {
        let planner_pool = self.planner_pool.clone();
        let definition = tokio::task::spawn_blocking(move || {
            planner_pool
                .plan_with(|planner| FunctionDefinition::plan(function, planner, transaction))
        });
        Ok(definition.await.map_err(Error::PlannerPanic)???)
    }
}
