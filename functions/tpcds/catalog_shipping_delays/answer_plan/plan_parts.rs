//! Short names for the expressions that the steps of the chain use.

use sql_semantics::sql::expression::{CompareType, Expression};
use vstd::prelude::*;

verus! {

/// The value of a column.
pub open spec fn c(column: int) -> Expression {
    Expression::Column(column)
}

/// Whether the column is equal to `other`.
pub open spec fn is_equal(column: int, other: Expression) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(column)),
        compare_type: CompareType::Equal,
        right: Box::new(other),
    }
}

} // verus!
