//! The columns that are read of a sale by catalog.

use sql_semantics::sql::expression::Expression;
use vstd::prelude::*;

verus! {

/// The day, item, kind of shopper and promotion of a sale, and then its four amounts: quantity,
/// list price, coupon amount and sales price.
pub open spec fn keys_and_amounts() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(15),
        Expression::Column(4),
        Expression::Column(16),
        Expression::Column(18),
        Expression::Column(20),
        Expression::Column(27),
        Expression::Column(21),
    ]
}

/// The same columns, as a list.
pub fn list_sale_columns() -> (columns: Vec<usize>)
    ensures
        columns@ == seq![0usize, 15, 4, 16, 18, 20, 27, 21],
{
    let columns = vec![0, 15, 4, 16, 18, 20, 27, 21];
    assert(columns@ =~= seq![0usize, 15, 4, 16, 18, 20, 27, 21]);
    columns
}

} // verus!
