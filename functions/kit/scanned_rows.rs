//! What is known of the rows that a scan reads, given what pivot knows of the rows of the table.

use sql_semantics::examples::scan_table::{rows_with_columns, scanned_rows_are_from_the_table};
use sql_semantics::pipeline::batch::pick_columns;
use sql_semantics::sql::value::Row;
use vstd::prelude::*;

verus! {

/// Whether pivot knows of every row of the table that the columns have what is read of them.
pub open spec fn has_rows_of(
    table: Seq<Seq<Row>>,
    columns: Seq<usize>,
    is_read_row: spec_fn(Row) -> bool,
) -> bool {
    forall|row_group: int, i: int|
        0 <= row_group < table.len() && 0 <= i < table[row_group].len() ==> is_read_row(
            pick_columns(#[trigger] table[row_group][i], columns),
        )
}

pub proof fn scanned_rows_are_read_rows(
    table: Seq<Seq<Row>>,
    columns: Seq<usize>,
    is_read_row: spec_fn(Row) -> bool,
)
    requires
        has_rows_of(table, columns, is_read_row),
    ensures
        forall|row: Row| #[trigger]
            rows_with_columns(table, columns).count(row) > 0 ==> is_read_row(row),
{
    assert forall|row: Row| #[trigger]
        rows_with_columns(table, columns).count(row) > 0 implies is_read_row(row) by {
        scanned_rows_are_from_the_table(table, columns, row);
    }
}

} // verus!
