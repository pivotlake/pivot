//! Where the sales by catalog have their item.

use sql_semantics::sql::expression::Expression;
use vstd::prelude::*;

verus! {

/// The column of a sale that has its item.
pub const ITEM_COLUMN_OF_SALES: usize = 15;

/// The item of a sale.
pub open spec fn item_of_sale() -> Seq<Expression> {
    seq![Expression::Column(15)]
}

} // verus!
