//! The functions of pivot that a definition does not spell out.

#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
#[cfg(not(verus_only))]
use arrow_schema::DataType;
#[cfg(not(verus_only))]
use planner::compile::{self, ExprEvalFn, ExprFn};
#[cfg(not(verus_only))]
use planner::output_definition::DefinedFunction;
#[cfg(not(verus_only))]
use planner::types::{Type, physical_arrow_type};
#[cfg(not(verus_only))]
use std::sync::Arc;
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
    /// `None` for a variant, which has another Arrow type in each file.
    #[cfg(not(verus_only))]
    argument_types: Arc<[Option<DataType>]>,
}

impl PivotFunction {
    pub uninterp spec fn call(&self, arguments: Row) -> Value;

    /// Creates what one worker calls the function with.
    #[verifier::external_body]
    pub fn create_evaluator(&self) -> (evaluator: FunctionEvaluator)
        ensures
            evaluator.function() == *self,
    {
        trusted_body!(FunctionEvaluator {
            evaluate: (self.create_evaluator)(),
            argument_types: self.argument_types.clone(),
        })
    }
}

/// Calls a [`PivotFunction`] for the rows of a batch.
#[verifier::external_body]
pub struct FunctionEvaluator {
    #[cfg(not(verus_only))]
    pub(crate) evaluate: ExprEvalFn,
    #[cfg(not(verus_only))]
    pub(crate) argument_types: Arc<[Option<DataType>]>,
}

impl FunctionEvaluator {
    pub uninterp spec fn function(&self) -> PivotFunction;
}

} // verus!

#[cfg(not(verus_only))]
impl PivotFunction {
    pub fn compile(function: &DefinedFunction) -> Result<Self, compile::Error> {
        let argument_types = function.argument_types.iter().map(|argument_type| {
            let is_variant = *argument_type == Type::Variant;
            (!is_variant).then(|| physical_arrow_type(argument_type))
        });
        Ok(PivotFunction {
            create_evaluator: function.expression.compile()?,
            argument_types: argument_types.collect(),
        })
    }
}
