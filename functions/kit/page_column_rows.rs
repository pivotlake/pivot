//! Reads one column of a range of rows with the reader of the spec library, at the rows that
//! the function chooses, and says of each value which row of the table it is from.
//!
//! A function that needs only some rows of a range reads the column that decides which ones
//! for all rows of the range (`find_rows_of_range`), collects the positions of the rows that
//! it keeps, and reads the other columns with `RowsToRead::At` those positions. `KeptColumn`
//! keeps the page and the dictionary of its column between the ranges of a row group, so a
//! function has one for each column that it reads.

use super::page_ranges::has_positions_from;
use arrow_array::ArrayRef;
use dispatch::UnaryError;
use parquet_engine::DecodeRange;
use planner::types::Type;
use sql_semantics::examples::read_pages::column_readers::{DecoderMemory, KeptColumn};
use sql_semantics::examples::read_pages::columns::RowsToRead;
use sql_semantics::pipeline::batch::ColumnValues;
use sql_semantics::pipeline::new_column::MAX_NEW_ROWS;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::scan::scan_operators::RowsToDecode;
use sql_semantics::scan::stored_pages::{type_in_range, value_in_table};
use vstd::prelude::*;

verus! {

/// Whether `values` are what the table has for `column` of the request of `range` in `rows`,
/// which are positions in the row group.
pub open spec fn are_values_in_rows(
    range: DecodeRange,
    column: int,
    rows: RowsToRead<'_>,
    values: ArrayRef,
) -> bool {
    &&& values.values().len() == rows.len()
    &&& values.column_type() == type_in_range(range, column)
    &&& forall|i: int|
        0 <= i < rows.len() ==> #[trigger] value_in_table(range, column, rows.position(i))
            == values.values()[i]
}

/// Whether all of `rows` are rows of the row group of `range`.
pub open spec fn are_in_row_group(range: DecodeRange, rows: RowsToRead<'_>) -> bool {
    forall|i: int|
        0 <= i < rows.len() ==> 0 <= #[trigger] rows.position(i)
            < range.request().row_group_rows().len()
}

/// All rows of a range whose rows follow each other from `first` on. Fails if the row group
/// has more rows than a position can count.
pub fn find_rows_of_range(range: Ghost<DecodeRange>, first: usize, count: usize) -> (result: Result<
    RowsToRead<'static>,
    UnaryError,
>)
    requires
        has_positions_from(range@, first as int, count as int),
    ensures
        result matches Ok(rows) ==> {
            &&& rows.len() == count
            &&& are_in_row_group(range@, rows)
            &&& rows.are_in_order()
            &&& forall|i: int| 0 <= i < count ==> #[trigger] rows.position(i) == first + i
        },
{
    if first > u32::MAX as usize {
        return Err(create_error("a row group has more rows than can be counted"));
    }
    Ok(RowsToRead::From { first_row: first as u32, count })
}

/// Reads what `column` of the request of `range` has in `rows`. Fails if the file does not
/// store the values of the column one by one, or if the library does not read its type.
pub fn read_column_rows(
    memory: &mut DecoderMemory,
    kept: &mut KeptColumn,
    range: &DecodeRange,
    column: usize,
    column_type: &Type,
    rows: RowsToRead<'_>,
) -> (result: Result<ArrayRef, UnaryError>)
    requires
        old(kept).is_valid(),
        column < range.request().columns.len(),
        *column_type == type_in_range(*range, column as int),
        0 < rows.len() <= MAX_NEW_ROWS,
        are_in_row_group(*range, rows),
        rows.are_in_order(),
    ensures
        result matches Ok(values) ==> {
            &&& final(kept).is_valid()
            &&& are_values_in_rows(*range, column as int, rows, values)
        },
{
    let Some(stored) = range.stored_column(column) else {
        return Err(create_error("the values of a column are not stored one by one"));
    };
    let values = kept.read(memory, stored, column_type, rows)?;
    proof {
        assert forall|i: int| 0 <= i < rows.len() implies #[trigger] value_in_table(
            *range,
            column as int,
            rows.position(i),
        ) == values.values()[i] by {
            assert(0 <= rows.position(i) < range.request().row_group_rows().len());
        }
    }
    Ok(values)
}

} // verus!
