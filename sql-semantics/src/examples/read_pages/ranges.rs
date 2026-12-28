//! Decodes all columns of a range.

use super::columns::ColumnToRead;
#[cfg(verus_only)]
use super::plain_values::{held_type, read_held};
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
#[cfg(verus_only)]
use crate::pipeline::column_type::is_null_or_value;
use crate::pipeline::new_column::MAX_NEW_ROWS;
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::scan::parquet_table::{Table, read_types};
#[cfg(verus_only)]
use crate::scan::scan_operators::RowsToDecode;
#[cfg(verus_only)]
use crate::scan::stored_pages::{range_is_from_table, value_in_table};
#[cfg(verus_only)]
use crate::scan::table_reads::{ReadRequest, RequestedRow, is_from_table};
#[cfg(verus_only)]
use crate::sql::value::Value;
use arrow_array::{ArrayRef, RecordBatch};
use dispatch::UnaryError;
use parquet_engine::{DecodeRange, RowSelection};
use planner::types::Type;
use vstd::prelude::*;

verus! {

/// The types of the columns of `range`.
pub open spec fn types_of(range: DecodeRange) -> Seq<Type> {
    read_types(range.request().columns, range.request().table.column_types())
}

/// Reads the rows of `range`. Returns `None` if that takes pivot's decoder.
pub fn read_range(
    allocator: &mut SlabAllocator,
    range: &DecodeRange,
    column_types: &Vec<Type>,
) -> (result: Result<Option<RecordBatch>, UnaryError>)
    requires
        types_of(*range) == column_types@,
    ensures
        result matches Ok(Some(batch)) ==> {
            &&& batch.rows() == range.requested_rows()
            &&& batch.column_types() == column_types@
        },
{
    proof {
        range_is_from_table(range);
    }
    let rows = range.rows_of_request();
    let row_count = (rows.end - rows.start) as usize;
    let first_row = match range.metadata().selection() {
        RowSelection::All => Some(rows.start),
        RowSelection::Range(selected) => selected.start.checked_add(rows.start),
        RowSelection::Indices(_) => None,
    };
    let Some(first_row) = first_row else {
        return Ok(None);
    };
    if row_count == 0 || row_count > MAX_NEW_ROWS {
        return Ok(None);
    }
    let ghost request = range.request();
    proof {
        assert forall|i: int| 0 <= i < row_count implies #[trigger] request.positions[
            range.first_row() + i
        ] == first_row + i by {}
    }
    let mut columns: Vec<ArrayRef> = Vec::new();
    for column in 0..column_types.len()
        invariant
            types_of(*range) == column_types@,
            row_count <= MAX_NEW_ROWS,
            columns.len() == column,
            forall|c: int|
                0 <= c < columns.len() ==> is_column_of(
                    *range,
                    c,
                    first_row as int,
                    row_count as nat,
                    #[trigger] columns[c],
                ),
    {
        let Some(stored) = range.stored_column(column) else {
            return Ok(None);
        };
        let to_read = ColumnToRead {
            range: Ghost(*range),
            column: Ghost(column as int),
            stored,
            column_type: &column_types[column],
            first_row,
            row_count,
        };
        if !to_read.has_known_encodings() {
            return Ok(None);
        }
        let Some(values) = to_read.read(allocator)? else {
            return Ok(None);
        };
        proof {
            assert forall|i: int| 0 <= i < row_count implies is_value_in_table(
                *range,
                column as int,
                first_row + i,
                #[trigger] values.values()[i],
            ) by {
                assert(to_read.is_table_value(first_row + i, values.values()[i]));
            }
        }
        columns.push(values);
    }
    let ghost read = columns@;
    let mut batch = RecordBatch::create(columns);
    proof {
        assert forall|c: int| 0 <= c < read.len() implies #[trigger] batch.column_types()[c]
            == held_type(column_types[c]) by {
            assert(is_column_of(*range, c, first_row as int, row_count as nat, read[c]));
        }
        assert(is_partly_reinterpreted(batch, read, column_types@, 0, row_count as nat));
    }
    for column in 0..column_types.len()
        invariant
            types_of(*range) == column_types@,
            read.len() == column_types.len(),
            forall|c: int|
                0 <= c < read.len() ==> is_column_of(
                    *range,
                    c,
                    first_row as int,
                    row_count as nat,
                    #[trigger] read[c],
                ),
            is_partly_reinterpreted(batch, read, column_types@, column as int, row_count as nat),
    {
        let ghost earlier = batch;
        batch = batch.reinterpret_column(column, column_types[column].clone())?;
        proof {
            let count = column + 1;
            assert forall|i: int, c: int| 0 <= i < row_count && 0 <= c < column_types.len() implies
                #[trigger] batch.rows()[i][c] == if c < count {
                read_held(read[c].values()[i], column_types[c])
            } else {
                read[c].values()[i]
            } by {
                assert(earlier.rows()[i].len() == column_types.len());
                assert(earlier.rows()[i][c] == if c < column {
                    read_held(read[c].values()[i], column_types[c])
                } else {
                    read[c].values()[i]
                });
            }
        }
    }
    proof {
        batch.values_have_their_types();
        assert(batch.column_types() =~= column_types@);
        assert forall|i: int| 0 <= i < row_count implies #[trigger] batch.rows()[i]
            == range.requested_rows()[i] by {
            let index = range.first_row() + i;
            let requested = RequestedRow { request, index, row: range.requested_rows()[i] };
            assert(is_from_table(requested));
            assert forall|c: int| 0 <= c < column_types.len() implies #[trigger] batch.rows()[i][c]
                == value_in_table(*range, c, first_row + i) by {
                assert(is_column_of(*range, c, first_row as int, row_count as nat, read[c]));
                assert(is_value_in_table(*range, c, first_row + i, read[c].values()[i]));
                assert(is_null_or_value(batch.rows()[i], c, batch.column_types()[c]));
                let value = batch.rows()[i][c];
                assert(is_null_or_value(seq![value], 0, column_types[c]));
            }
            assert(batch.rows()[i] =~= range.requested_rows()[i]);
        }
        assert(batch.rows() =~= range.requested_rows());
    }
    Ok(Some(batch))
}

/// Whether `held` stands for what the table has there.
spec fn is_value_in_table(
    range: DecodeRange,
    column: int,
    position: int,
    held: Value,
) -> bool {
    let column_type = types_of(range)[column];
    let value = read_held(held, column_type);
    is_null_or_value(seq![value], 0, column_type) ==> value == value_in_table(
        range,
        column,
        position,
    )
}

/// Whether `values` stand for the values of `column` in the rows from `first_row` on.
spec fn is_column_of(
    range: DecodeRange,
    column: int,
    first_row: int,
    row_count: nat,
    values: ArrayRef,
) -> bool {
    &&& values.values().len() == row_count
    &&& values.column_type() == held_type(types_of(range)[column])
    &&& forall|i: int|
        0 <= i < row_count ==> is_value_in_table(
            range,
            column,
            first_row + i,
            #[trigger] values.values()[i],
        )
}

/// Whether `batch` has the columns `read`, of which the first `count` have their own types.
spec fn is_partly_reinterpreted(
    batch: RecordBatch,
    read: Seq<ArrayRef>,
    types: Seq<Type>,
    count: int,
    row_count: nat,
) -> bool {
    &&& batch.rows().len() == row_count
    &&& batch.column_types() =~= Seq::new(
        types.len(),
        |c: int|
            if c < count {
                types[c]
            } else {
                held_type(types[c])
            },
    )
    &&& forall|i: int, c: int|
        0 <= i < row_count && 0 <= c < types.len() ==> #[trigger] batch.rows()[i][c] == if c
            < count {
            read_held(read[c].values()[i], types[c])
        } else {
            read[c].values()[i]
        }
    &&& forall|i: int| 0 <= i < row_count ==> (#[trigger] batch.rows()[i]).len() == types.len()
}

} // verus!
