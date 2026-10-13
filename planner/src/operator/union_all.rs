//! [`UnionAll`] — the rows of every input, concatenated.
//!
//! Lowered from DuckDB's `UNION` set operation, whose children all emit the
//! union's column list (the binder casts each side to the common types). A
//! plain `UNION` arrives as a [`Distinct`](super::Distinct) above this node,
//! so the node itself always keeps every row. Rows come out in whatever order
//! the inputs produce them.

use crate::compile::Error;
use crate::operator::Error as OperatorError;
use crate::plan::PlanNode;
use crate::types::Type;
use dispatch::RecordBatchOperatorSpec;
use std::fmt;

/// Concatenation of its inputs' rows, column for column.
#[derive(Debug)]
pub struct UnionAll;

impl fmt::Display for UnionAll {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("UnionAll")
    }
}

impl UnionAll {
    /// Build the union of `inputs`, after checking that every input emits the
    /// same column types as the first.
    ///
    /// DuckDB's binder casts each side of a set operation to the common types,
    /// so a mismatch here means a side was shaped in a way the planner doesn't
    /// expect, and the union would concatenate columns of different types.
    pub(crate) fn from_inputs(inputs: &[PlanNode]) -> Result<Self, OperatorError> {
        let first_types = inputs[0].output_types()?;
        for input in &inputs[1..] {
            let types = input.output_types()?;
            if types != first_types {
                let describe = |types: &[Type]| {
                    types
                        .iter()
                        .map(Type::to_string)
                        .collect::<Vec<_>>()
                        .join(", ")
                };
                return Err(OperatorError::Unsupported(format!(
                    "UNION inputs emit different column types: [{}] and [{}]",
                    describe(&first_types),
                    describe(&types)
                )));
            }
        }
        Ok(Self)
    }

    /// Lower onto the compiled inputs, in input order. `nullable` says, for
    /// each output column, whether any input can hold a NULL there.
    pub(crate) fn compile(
        &self,
        mut inputs: Vec<RecordBatchOperatorSpec>,
        nullable: Vec<bool>,
    ) -> Result<RecordBatchOperatorSpec, Error> {
        let first = inputs.remove(0);
        Ok(first.union_all(inputs, nullable))
    }
}
