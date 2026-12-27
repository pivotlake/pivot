//! Facts about the rows of a table, which are in row groups.

use crate::query::table_rows;
use crate::sql::value::Row;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// What holds for the rows of each row group holds for all rows of the table.
pub proof fn each_row_is_in_a_row_group(table: Seq<Seq<Row>>, holds: spec_fn(Row) -> bool)
    requires
        forall|row_group: int, i: int|
            0 <= row_group < table.len() && 0 <= i < table[row_group].len() ==> holds(
                #[trigger] table[row_group][i],
            ),
    ensures
        forall|row: Row| #[trigger] table_rows(table).count(row) > 0 ==> holds(row),
    decreases table.len(),
{
    if table.len() > 0 {
        let others = table.drop_last();
        assert forall|row_group: int, i: int|
            0 <= row_group < others.len() && 0 <= i < others[row_group].len() implies holds(
            #[trigger] others[row_group][i],
        ) by {
            assert(holds(table[row_group][i]));
        }
        each_row_is_in_a_row_group(others, holds);
        let last = table.last();
        assert forall|row: Row| #[trigger] table_rows(table).count(row) > 0 implies holds(row) by {
            if last.to_multiset().count(row) > 0 {
                assert(last.contains(row));
                assert(holds(table[table.len() - 1][last.index_of(row)]));
            } else {
                assert(table_rows(others).count(row) > 0);
            }
        }
    }
}

} // verus!
