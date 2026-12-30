//! Short names for the expressions of the plan.

use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::value::Row;
use vstd::prelude::*;

verus! {

/// Column `index` of a row.
pub open spec fn c(index: int) -> Expression {
    Expression::Column(index)
}

/// Constant `index` of the query.
pub open spec fn k(constants: Row, index: int) -> Expression {
    Expression::Constant(constants[index])
}

/// Whether column `column` has the value of `other`.
pub open spec fn is_equal(column: int, other: Expression) -> Expression {
    Expression::Compare {
        left: Box::new(c(column)),
        compare_type: CompareType::Equal,
        right: Box::new(other),
    }
}

} // verus!
