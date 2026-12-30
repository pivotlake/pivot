//! The columns that are read of a sale in stores.

use sql_semantics::sql::expression::Expression;
use vstd::prelude::*;

verus! {

/// The day, item, kind of shopper and promotion of a sale, and then its four amounts: quantity,
/// list price, coupon amount and sales price.
pub open spec fn keys_and_amounts() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(4),
        Expression::Column(8),
        Expression::Column(10),
        Expression::Column(12),
        Expression::Column(19),
        Expression::Column(13),
    ]
}

/// The same columns, as a list.
pub fn list_sale_columns() -> (columns: Vec<usize>)
    ensures
        columns@ == seq![0usize, 2, 4, 8, 10, 12, 19, 13],
{
    let columns = vec![0, 2, 4, 8, 10, 12, 19, 13];
    assert(columns@ =~= seq![0usize, 2, 4, 8, 10, 12, 19, 13]);
    columns
}

} // verus!
