//! The columns that the function reads of a sale.

use planner::types::Type;
use vstd::prelude::*;

verus! {

/// The columns that are read of a sale: its ship date, its warehouse, its ship mode, its call
/// center and its date.
pub open spec fn sale_columns() -> Seq<usize> {
    seq![2, 14, 13, 11, 0]
}

/// The types of the columns that are read of the sales.
pub open spec fn sale_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32, Type::Int32, Type::Int32]
}

} // verus!
