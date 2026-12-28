//! The functions of pivot that a definition does not spell out.
//!
//! To get the result of one of these, an operator has to call pivot's code:
//!
//! - Text: `upper`, `lower`, `length`, `strlen`, `||`, `substring`, `format_bytes`, `~`, and the
//!   functions with a regular expression.
//! - Time: `extract` and `date_part`, adding an interval to a date or a timestamp or taking it away,
//!   the days between two dates, adding days to a date or taking them away, `make_date`,
//!   `make_timestamp`, and `date_trunc` and `time_bucket` for weeks, months and years or of a date.
//! - Numbers: `log2`, and with floats, `round` to more than 22 places and casts from and to decimals
//!   with more than 22 digits after the point.
//! - Casts from or to anything but numbers, like text, booleans and dates. One between `TIMESTAMP` and
//!   `TIMESTAMPTZ` is spelled out.
//! - Structs: creating one, and reading a field.
//! - Variants: reading a path as a type with fields.
//!
//! A plan has a definition, but nothing can be proved about a comparison of intervals, UUIDs,
//! variants, structs, lists or maps, or about how a variant is cast to a type that it does not have.
//!
//! These have no definition at all, so a plan with one of them cannot be replaced: table functions
//! like `generate_series`, and `drop_cache()`.

#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
use planner::compile::{self, ExprEvalFn, ExprFn};
use planner::expression::Expression;
#[cfg(verus_only)]
use planner::types::Type;
use vstd::prelude::*;

verus! {

/// A function that pivot has the code for, like a regular expression or the read of a path in a
/// variant. What does not change from row to row, like the pattern, is part of the function.
///
/// Its result on a row is whatever that code returns. All a proof knows is that it returns the
/// same for the same arguments. So to get the result, an operator has to call the function.
#[verifier::external_body]
pub struct PivotFunction {
    create_evaluator: ExprFn,
}

impl PivotFunction {
    pub uninterp spec fn call(&self, arguments: Row) -> Value;

    pub uninterp spec fn argument_types(&self) -> Seq<Type>;

    pub uninterp spec fn result_type(&self) -> Type;

    /// Creates what one worker calls the function with.
    #[verifier::external_body]
    pub fn create_evaluator(&self) -> (evaluator: FunctionEvaluator)
        ensures
            evaluator.function() == *self,
    {
        FunctionEvaluator {
            evaluate: (self.create_evaluator)(),
        }
    }
}

/// Calls a [`PivotFunction`] for the rows of a batch.
#[verifier::external_body]
pub struct FunctionEvaluator {
    pub(crate) evaluate: ExprEvalFn,
}

impl FunctionEvaluator {
    pub uninterp spec fn function(&self) -> PivotFunction;
}

} // verus!

impl PivotFunction {
    /// The function that `call` calls. The columns of `call` are the arguments.
    pub fn compile(call: &Expression) -> Result<Self, compile::Error> {
        Ok(PivotFunction {
            create_evaluator: call.compile()?,
        })
    }
}
