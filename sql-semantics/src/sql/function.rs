//! The functions of pivot that a definition does not spell out.

#[cfg(verus_only)]
use crate::pipeline::column_type::ColumnType;
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
#[cfg(not(verus_only))]
use planner::compile::{self, ExprEvalFn, ExprFn};
#[cfg(not(verus_only))]
use planner::expression::Expression;
use vstd::prelude::*;

verus! {

/// A function that pivot has the code for, like a regular expression or the read of a path in a
/// variant. What does not change from row to row, like the pattern, is part of the function.
///
/// Its result on a row is whatever that code returns. All a proof knows is that it returns the
/// same for the same arguments. So to get the result, an operator has to call the function.
#[verifier::external_body]
pub struct PivotFunction {
    #[cfg(not(verus_only))]
    create_evaluator: ExprFn,
}

impl PivotFunction {
    pub uninterp spec fn call(&self, arguments: Row) -> Value;

    pub uninterp spec fn argument_types(&self) -> Seq<ColumnType>;

    pub uninterp spec fn result_type(&self) -> ColumnType;

    /// Creates what one worker calls the function with.
    #[verifier::external_body]
    pub fn create_evaluator(&self) -> (evaluator: FunctionEvaluator)
        ensures
            evaluator.function() == *self,
    {
        trusted_body!(FunctionEvaluator {
            evaluate: (self.create_evaluator)(),
        })
    }
}

/// Calls a [`PivotFunction`] for the rows of a batch.
#[verifier::external_body]
pub struct FunctionEvaluator {
    #[cfg(not(verus_only))]
    pub(crate) evaluate: ExprEvalFn,
}

impl FunctionEvaluator {
    pub uninterp spec fn function(&self) -> PivotFunction;
}

} // verus!

#[cfg(not(verus_only))]
impl PivotFunction {
    /// The function that `call` calls. The columns of `call` are the arguments.
    pub fn compile(call: &Expression) -> Result<Self, compile::Error> {
        Ok(PivotFunction {
            create_evaluator: call.compile()?,
        })
    }
}
