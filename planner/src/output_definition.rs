//! Writes down which rows a [`Plan`] returns, as a definition for the Verus verifier.
//!
//! Code that runs in place of a plan is proved to return the rows of this definition.
//! Like [`compile`], this is a walk over the plan: each operator and
//! expression writes its own definition, next to its `compile`. What the names in the
//! definition mean is said in the `sql-semantics` crate.
//!
//! An operator, expression or type without a definition is an error.

use crate::catalog::BoundTable;
use crate::compile;
use crate::expression::Expression;
use crate::types::Type;
use crate::{Operator, Plan, PlanNode};
use arrow_array::{ArrayRef, Scalar};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    #[error("no definition for the operator {0}")]
    UndefinedOperator(String),
    #[error("no definition for the expression {0}")]
    UndefinedExpression(Expression),
    #[error("no definition for values of type {0}")]
    UndefinedType(Type),
    #[error("the rows of the scan {0} depend on another part of the plan")]
    DependentScan(String),
    #[error(transparent)]
    ExpressionType(#[from] compile::Error),
}

/// The rows a plan returns.
#[derive(Debug)]
pub struct OutputDefinition {
    /// The definition, as a Verus module. Two plans with the same module return the same
    /// rows for the same tables and constants.
    pub module: String,
    /// The tables of the plan, in the order in which the definition takes them. A table
    /// that the plan scans twice is here twice, as each scan has its own filters.
    pub tables: Vec<Box<dyn BoundTable>>,
    /// The constants of the plan. The definition takes them as an argument, so it does
    /// not depend on them.
    pub constants: Vec<Scalar<ArrayRef>>,
}

/// What the walk over a plan finds out about its tables and constants.
#[derive(Default)]
pub(crate) struct DefinitionParameters {
    tables: Vec<Box<dyn BoundTable>>,
    /// What is known about each row of a table.
    row_facts: Vec<String>,
    constant_facts: Vec<String>,
    constants: Vec<Scalar<ArrayRef>>,
}

impl DefinitionParameters {
    /// Makes the rows of `table` an argument of the definition. `facts` hold for each
    /// `row` of it. Returns how the definition names the rows.
    pub(crate) fn add_table(&mut self, table: Box<dyn BoundTable>, facts: &[String]) -> String {
        let index = self.tables.len();
        let facts = indent(&join_facts(facts));
        self.row_facts
            .push(format!("table == {index} ==> {{\n{facts}\n}}"));
        self.tables.push(table);
        format!("tables[{index}]")
    }

    /// Makes `value`, which is not NULL, an argument of the definition. Returns how the
    /// definition names it.
    pub(crate) fn add_constant(
        &mut self,
        value: &Scalar<ArrayRef>,
        value_type: &Type,
    ) -> Result<String, Error> {
        let index = self.constants.len();
        let name = format!("constants[{index}]");
        self.constant_facts
            .push(define_type("constants", index, value_type)?);
        self.constant_facts.push(format!("{name} != Value::Null"));
        self.constants.push(value.clone());
        Ok(name)
    }

    /// Adds something that is known about constants the definition already has.
    pub(crate) fn add_constant_fact(&mut self, fact: String) {
        self.constant_facts.push(fact);
    }
}

impl Plan {
    pub fn define_output(&self) -> Result<OutputDefinition, Error> {
        let mut parameters = DefinitionParameters::default();
        let output = self.root.define_output(&mut parameters)?;
        let mut constant_facts = vec![format!("constants.len() == {}", parameters.constants.len())];
        constant_facts.append(&mut parameters.constant_facts);
        let module = format!(
            "\
//! Which rows a plan of pivot returns. Written by pivot, and not to be changed.

use sql_semantics::batch::*;
use sql_semantics::expression::*;
use sql_semantics::operator::*;
use sql_semantics::value::*;
use vstd::prelude::*;

verus! {{

/// How many tables the plan scans.
pub open spec fn table_count() -> nat {{
    {}
}}

/// What pivot knows about each row of a table, which is given by its number.
pub open spec fn accepts_row(table: int, row: Row) -> bool {{
{}
}}

/// What pivot knows about the constants of the query.
pub open spec fn accepts_constants(constants: Row) -> bool {{
{}
}}

pub open spec fn plan_output(tables: Seq<Rows>, constants: Row) -> Rows {{
{}
}}

}} // verus!
",
            parameters.tables.len(),
            indent(&join_facts(&parameters.row_facts)),
            indent(&join_facts(&constant_facts)),
            indent(&output),
        );
        Ok(OutputDefinition {
            module,
            tables: parameters.tables,
            constants: parameters.constants,
        })
    }
}

impl PlanNode {
    fn define_output(&self, parameters: &mut DefinitionParameters) -> Result<String, Error> {
        match &self.operator {
            Operator::Input(input) => input.define_output(parameters),
            Operator::Filter(filter) => {
                let input = self.inputs[0].define_output(parameters)?;
                filter.define_output(input, parameters)
            }
            Operator::Projection(projection) => {
                let input = self.inputs[0].define_output(parameters)?;
                projection.define_output(input, parameters)
            }
            Operator::Aggregate(aggregate) => {
                let input = self.inputs[0].define_output(parameters)?;
                aggregate.define_output(input, parameters)
            }
            other => Err(Error::UndefinedOperator(other.to_string())),
        }
    }
}

/// That column `column` of the row called `row` is NULL or a value of `value_type`.
pub(crate) fn define_type(row: &str, column: usize, value_type: &Type) -> Result<String, Error> {
    let read_as = match value_type {
        Type::Boolean => "bool",
        Type::Int8
        | Type::Int16
        | Type::Int32
        | Type::Int64
        | Type::UInt8
        | Type::UInt16
        | Type::UInt32 => "i64",
        Type::Utf8 => "&[u8]",
        Type::Timestamp | Type::TimestampTz => "Microseconds",
        Type::TimestampNs | Type::TimestampTzNs => "Nanoseconds",
        other => return Err(Error::UndefinedType(other.clone())),
    };
    Ok(format!("is_null_or::<{read_as}>({row}, {column})"))
}

pub(crate) fn define_expressions(
    expressions: &[Expression],
    parameters: &mut DefinitionParameters,
) -> Result<String, Error> {
    let expressions = expressions
        .iter()
        .map(|expression| expression.define_value(parameters))
        .collect::<Result<Vec<_>, Error>>()?;
    Ok(write_sequence(&expressions))
}

pub(crate) fn write_sequence(items: &[String]) -> String {
    if items.is_empty() {
        return "seq![]".to_string();
    }
    let items: Vec<String> = items.iter().map(|item| format!("{item},")).collect();
    format!("seq![\n{}\n]", indent(&items.join("\n")))
}

fn join_facts(facts: &[String]) -> String {
    let facts: Vec<String> = facts.iter().map(|fact| format!("&&& {fact}")).collect();
    facts.join("\n")
}

pub(crate) fn indent(text: &str) -> String {
    let lines: Vec<String> = text.lines().map(|line| format!("    {line}")).collect();
    lines.join("\n")
}
