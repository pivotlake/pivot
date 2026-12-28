//! Decodes all columns of a range.

use super::columns::{ColumnToRead, RowsToRead};
#[cfg(verus_only)]
use super::page_values::{held_type, read_held};
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
#[cfg(verus_only)]
use crate::pipeline::column_type::is_null_or_value;
#[cfg(verus_only)]
use crate::pipeline::new_column::MAX_NEW_ROWS;
use crate::pipeline::operator::create_error;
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
use vstd::slice::slice_subrange;

verus! {

/// The types of the columns of `range`.
pub open spec fn types_of(range: DecodeRange) -> Seq<Type> {
    read_types(range.request().columns, range.request().table.column_types())
}

/// Reads `count` rows of `range`, from the one at `start` on.
pub fn read_rows(
    allocator: &mut SlabAllocator,
    range: &DecodeRange,
    column_types: &Vec<Type>,
    start: usize,
    count: usize,
) -> (result: Result<RecordBatch, UnaryError>)
    requires
        types_of(*range) == column_types@,
        0 < count <= MAX_NEW_ROWS,
        start + count <= range.requested_rows().len(),
    ensures
        result matches Ok(batch) ==> {
            &&& batch.rows() == range.requested_rows().subrange(start as int, start + count)
            &&& batch.column_types() == column_types@
        },
{
    proof {
        range_is_from_table(range);
    }
    let first_row = range.rows_of_request().start as usize + start;
    let rows = match range.metadata().selection() {
        RowSelection::All => RowsToRead::From { first_row: first_row as u32, count },
        RowSelection::Range(selected) => {
            let Some(first_row) = selected.start.checked_add(first_row as u32) else {
                return Err(create_error("a row is not in its row group"));
            };
            RowsToRead::From { first_row, count }
        },
        RowSelection::Indices(positions) => RowsToRead::At(
            slice_subrange(positions, first_row, first_row + count),
        ),
    };
    let ghost request = range.request();
    proof {
        assert forall|i: int| 0 <= i < count implies #[trigger] request.positions[
            first_row + i
        ] == rows.position(i) by {}
    }
    let mut columns: Vec<ArrayRef> = Vec::new();
    for column in 0..column_types.len()
        invariant
            types_of(*range) == column_types@,
            count <= MAX_NEW_ROWS,
            rows.len() == count,
            columns.len() == column,
            forall|c: int|
                0 <= c < columns.len() ==> is_column_of(
                    *range,
                    c,
                    rows,
                    #[trigger] columns[c],
                ),
    {
        let Some(stored) = range.stored_column(column) else {
            return Err(create_error("a column is not stored one value at a time"));
        };
        let to_read = ColumnToRead {
            range: Ghost(*range),
            column: Ghost(column as int),
            stored,
            column_type: &column_types[column],
            rows,
        };
        let values = to_read.read(allocator)?;
        proof {
            assert forall|i: int| 0 <= i < count implies is_value_in_table(
                *range,
                column as int,
                rows.position(i),
                #[trigger] values.values()[i],
            ) by {
                assert(to_read.is_table_value(rows.position(i), values.values()[i]));
            }
        }
        columns.push(values);
    }
    let ghost read = columns@;
    let mut batch = RecordBatch::create(columns);
    proof {
        assert forall|c: int| 0 <= c < read.len() implies #[trigger] batch.column_types()[c]
            == held_type(column_types[c]) by {
            assert(is_column_of(*range, c, rows, read[c]));
        }
        assert(is_partly_reinterpreted(batch, read, column_types@, 0, count as nat));
    }
    for column in 0..column_types.len()
        invariant
            types_of(*range) == column_types@,
            read.len() == column_types.len(),
            forall|c: int|
                0 <= c < read.len() ==> is_column_of(
                    *range,
                    c,
                    rows,
                    #[trigger] read[c],
                ),
            is_partly_reinterpreted(batch, read, column_types@, column as int, count as nat),
    {
        let ghost earlier = batch;
        batch = batch.reinterpret_column(column, column_types[column].clone())?;
        proof {
            assert forall|i: int, c: int| 0 <= i < count && 0 <= c < column_types.len() implies
                #[trigger] batch.rows()[i][c] == if c < column + 1 {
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
        let requested_rows = range.requested_rows().subrange(start as int, start + count);
        assert forall|i: int| 0 <= i < count implies #[trigger] batch.rows()[i]
            == requested_rows[i] by {
            let index = range.first_row() + (start + i);
            let requested = RequestedRow { request, index, row: requested_rows[i] };
            assert(is_from_table(requested));
            assert forall|c: int| 0 <= c < column_types.len() implies #[trigger] batch.rows()[i][c]
                == value_in_table(*range, c, rows.position(i)) by {
                assert(is_column_of(*range, c, rows, read[c]));
                assert(is_value_in_table(*range, c, rows.position(i), read[c].values()[i]));
                assert(is_null_or_value(batch.rows()[i], c, batch.column_types()[c]));
                let value = batch.rows()[i][c];
                assert(is_null_or_value(seq![value], 0, column_types[c]));
            }
            assert(batch.rows()[i] =~= requested_rows[i]);
        }
        assert(batch.rows() =~= requested_rows);
    }
    Ok(batch)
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

/// Whether `values` stand for the values of `column` in `rows`.
spec fn is_column_of(
    range: DecodeRange,
    column: int,
    rows: RowsToRead<'_>,
    values: ArrayRef,
) -> bool {
    &&& values.values().len() == rows.len()
    &&& values.column_type() == held_type(types_of(range)[column])
    &&& forall|i: int|
        0 <= i < rows.len() ==> is_value_in_table(
            range,
            column,
            rows.position(i),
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
