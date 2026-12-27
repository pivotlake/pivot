//! What a query over one table returns, for proofs that hold for any such query.

#[cfg(verus_only)]
use crate::pipeline::column_type::ColumnType;
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

/// What a query over one table returns.
pub trait QueryDefinition: Sized {
    /// What pivot has to know about every row of the table before it may run the
    /// query, for example that a column holds integers.
    spec fn accepts(&self, row: Row) -> bool;

    /// What pivot has to know about the types of the columns of the table.
    spec fn accepts_types(&self, column_types: Seq<ColumnType>) -> bool;

    /// The rows to return for a table with the rows `table`.
    spec fn expected_output(&self, table: Rows) -> Rows;
}

pub open spec fn accepts_table<Q: QueryDefinition>(query: Q, table: Seq<Seq<Row>>) -> bool {
    forall|row_group: int, row: int|
        0 <= row_group < table.len() && 0 <= row < table[row_group].len() ==> query.accepts(
            #[trigger] table[row_group][row],
        )
}

} // verus!
