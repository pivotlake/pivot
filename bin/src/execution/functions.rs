//! The statements about functions whose code is proved to return the rows of their SQL.

use super::dataflow::{StatementHandle, StatementResults, collect_handle};
use super::{
    Command, Error, Execution, ExecutionStats, Executor, Result, ResultColumn, StatementOutput,
};
use arrow_array::{ArrayRef, RecordBatch, StringViewArray};
use arrow_schema::DataType;
use bytes::Bytes;
use catalog::PivotCatalog;
use catalog::functions::UserFunction;
use catalog::metastore::SavedFunction;
use dispatch::RecordBatchOperatorSpec;
use std::fmt;
use std::sync::Arc;
use verified_functions::{
    FunctionDeclaration, FunctionDefinition, FunctionSource, FunctionStatement, FunctionTools,
    MAX_ARCHIVE_BYTES, SourceError, VerifiedFunction,
};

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

/// A running `CREATE FUNCTION`: its source arrives as a tar archive. Dropping it creates
/// nothing.
pub struct FunctionUpload {
    definition: FunctionDefinition,
    statement: String,
    or_replace: bool,
    archive: Vec<u8>,
    tools: Arc<FunctionTools>,
    catalog: Arc<PivotCatalog>,
}

impl fmt::Debug for FunctionUpload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FunctionUpload")
            .field("statement", &self.statement)
            .finish_non_exhaustive()
    }
}

impl FunctionUpload {
    /// Takes the next bytes of the archive.
    pub fn push(&mut self, bytes: Bytes) -> Result<()> {
        if self.archive.len() + bytes.len() > MAX_ARCHIVE_BYTES {
            return Err(SourceError::TooLarge.into());
        }
        self.archive.extend_from_slice(&bytes);
        Ok(())
    }

    /// Checks, compiles and saves the function. If one of them fails, nothing has changed.
    pub async fn finish(self) -> Result<()> {
        let source = FunctionSource::from_archive(&self.archive)?;
        let function = self.tools.create_function(self.definition, &source).await?;
        let saved = SavedFunction {
            statement: self.statement,
            files: source.files().clone(),
        };
        self.catalog
            .create_function(Arc::new(function), saved, self.or_replace)?;
        Ok(())
    }
}

impl Executor {
    pub(super) async fn execute_function_statement<T, F>(
        &self,
        statement: FunctionStatement,
        sql: String,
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
            FunctionStatement::Create {
                function,
                or_replace,
            } => {
                let tools = self.function_tools.clone().ok_or(Error::NoFunctionTools)?;
                if !or_replace && self.catalog.has_function(&function.name) {
                    return Err(catalog::Error::FunctionExists(function.name).into());
                }
                let upload = FunctionUpload {
                    definition: self.define_function(function, transaction).await?,
                    statement: sql,
                    or_replace,
                    archive: Vec::new(),
                    tools,
                    catalog: self.catalog.clone(),
                };
                Ok(Execution {
                    output: StatementOutput::CreateFunction(Box::new(upload)),
                    stats: ExecutionStats::default(),
                })
            }
            FunctionStatement::Drop { name, if_exists } => {
                match self.catalog.drop_function(&name) {
                    Err(catalog::Error::UnknownFunction(_)) if if_exists => {}
                    result => result?,
                }
                Ok(Execution {
                    output: StatementOutput::Command(Command::DropFunction),
                    stats: ExecutionStats::default(),
                })
            }
        }
    }

    /// Checks and compiles the functions again that were saved before the server started, one
    /// after the other. A call of one that is not ready fails, and says why.
    pub async fn restore_functions(&self) {
        for (name, saved) in self.catalog.saved_functions() {
            let function = match self.restore_function(&saved).await {
                Ok(function) => {
                    tracing::info!(function = %name, "function is ready");
                    UserFunction::Ready(Arc::new(function))
                }
                Err(error) => {
                    tracing::error!(function = %name, %error, "cannot restore the function");
                    UserFunction::Unavailable(error.to_string())
                }
            };
            self.catalog.restore_function(&name, &saved, function);
        }
    }

    async fn restore_function(&self, saved: &SavedFunction) -> Result<VerifiedFunction> {
        let tools = self.function_tools.as_ref().ok_or(Error::NoFunctionTools)?;
        let statement = FunctionStatement::parse(&saved.statement)?;
        let Some(FunctionStatement::Create { function, .. }) = statement else {
            return Err(Error::NotACreateFunction(saved.statement.clone()));
        };
        let source = FunctionSource::from_files(saved.files.clone())?;
        let transaction = self.catalog.begin_transaction();
        let definition = self.define_function(function, transaction.clone()).await;
        transaction.rollback();
        Ok(tools.create_function(definition?, &source).await?)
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
