//! Which rows a function has to return, and the promise that its code is checked against.

use crate::statement::FunctionDeclaration;
use planner::catalog::CatalogTransaction;
use planner::output_definition::{self, OutputDefinition, ReturnedRows};
use planner::{Planner, built_in_table_function};
use std::sync::Arc;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum DefinitionError {
    #[error(transparent)]
    Planning(#[from] planner::Error),
    #[error("the name `{0}` belongs to a function that pivot has built in")]
    BuiltInName(String),
    #[error("cannot define the rows of the function: {0}")]
    Undefined(#[from] output_definition::Error),
}

/// Which rows a function has to return.
#[derive(Debug)]
pub struct FunctionDefinition {
    pub declaration: FunctionDeclaration,
    pub output: OutputDefinition,
}

impl FunctionDefinition {
    /// Plans the query of the function with `planner`, for the tables in `transaction`.
    pub fn plan(
        declaration: FunctionDeclaration,
        planner: &mut Planner,
        transaction: Arc<dyn CatalogTransaction>,
    ) -> Result<Self, DefinitionError> {
        if built_in_table_function(&declaration.name).is_some() {
            return Err(DefinitionError::BuiltInName(declaration.name));
        }
        let arguments = declaration.arguments.iter();
        let argument_types: Vec<_> = arguments
            .map(|argument| argument.sql_type.clone())
            .collect();
        let plan = planner.plan_function(&declaration.sql, &argument_types, transaction)?;
        Ok(Self {
            declaration,
            output: plan.define_output()?,
        })
    }

    /// The file `lib.rs` of the function's source. It has the definition, and the function
    /// `create_chain`, whose promise is checked. All code besides it is in the module
    /// `answer_plan`, which the author of the function writes.
    pub fn write_library(&self) -> String {
        let (defined_rows, promise) = match self.output.returned_rows {
            ReturnedRows::Rows => (
                "plan_output",
                "rows_of_workers(sent) == plan_output(
                rows_of_tables(tables@),
                constants.rows()[0],
                functions@,
            )",
            ),
            ReturnedRows::PossibleRows => (
                "plan_outputs",
                "plan_outputs(rows_of_tables(tables@), constants.rows()[0], functions@)(
                rows_of_workers(sent),
            )",
            ),
            ReturnedRows::Answers => (
                "plan_answers",
                "is_an_answer(
                sent,
                plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
            )",
            ),
        };
        let arguments = self.declaration.arguments.iter().enumerate();
        let arguments: String = arguments
            .map(|(i, argument)| {
                format!(
                    "/// - `constants[{i}]` is `{}`.\n",
                    argument.name.escape_debug()
                )
            })
            .collect();
        // What the code may assume about tables that are scans of one table: as a note for its
        // author, and as what `create_chain` requires.
        let mut table_notes = String::new();
        let mut table_facts = String::new();
        let first_scans = self.output.find_first_scan_of_each_table();
        for (later, first) in first_scans.into_iter().enumerate() {
            if first < later {
                table_notes += &format!(
                    "/// - `tables[{later}]` is the same table as `tables[{first}]`. It has the row \
                     groups that can\n///   have a row which passes the conditions that every scan \
                     of this table has.\n"
                );
                table_facts += &format!("        tables[{later}] == tables[{first}],\n");
            }
        }
        let module = &self.output.module;
        format!(
            "\
{module}
// What follows is the promise that is checked.

mod answer_plan;

use arrow_array::RecordBatch;
use dispatch::DataFlowDispatcher;
use parquet_engine::ParquetTable;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain::*;
use sql_semantics::query::*;
use sql_semantics::scan::parquet_table::Table;
use std::sync::Arc;

verus! {{

/// Creates the chain that runs when the function is called. `answer_plan::answer_plan` has to
/// have the same arguments, and has to ensure that the chain returns the rows of
/// `{defined_rows}`.
///
/// `constants` has one row, with the arguments of the function and then the constants of its
/// query. `tables` has the row groups that can have a row for the arguments.
{arguments}{table_notes}pub fn create_chain(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    functions: &[PivotFunction],
) -> (answer: BoxedChain<RecordBatch>)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        accepts_functions(functions@),
        tables.len() == table_count(),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].rows_by_row_group().len() && 0
                <= row < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].rows_by_row_group()[row_group][row],
            ),
        forall|table: int|
            0 <= table < tables.len() ==> accepts_table_types(
                table,
                (#[trigger] tables[table]).column_types(),
            ),
{table_facts}    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> {promise},
{{
    answer_plan::answer_plan(dispatcher, constants, tables, functions)
}}

}} // verus!

/// What pivot looks for when it loads the function.
#[cfg(not(verus_only))]
#[unsafe(no_mangle)]
pub static CREATE_CHAIN: sql_semantics::proved_plan::CreateChain = create_chain;
"
        )
    }
}
