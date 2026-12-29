//! Decodes all columns of a range.

use super::column_readers::{DecoderMemory, KeptColumn};
use super::columns::RowsToRead;
#[cfg(verus_only)]
use super::columns::has_stored_values;
use super::variants::{KeptVariant, VariantToRead};
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
#[cfg(verus_only)]
use crate::pipeline::new_column::MAX_NEW_ROWS;
use crate::pipeline::new_column::create_null_column;
use crate::pipeline::operator::create_error;
#[cfg(verus_only)]
use crate::scan::parquet_table::{Table, read_types};
#[cfg(verus_only)]
use crate::scan::scan_operators::RowsToDecode;
#[cfg(verus_only)]
use crate::scan::stored_pages::{range_is_from_table, value_in_table};
#[cfg(verus_only)]
use crate::scan::table_reads::{ReadRequest, RequestedRow, is_from_table};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::SchemaRef;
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

/// What is kept of a column of the last range.
pub struct KeptParts {
    column: KeptColumn,
    variant: KeptVariant,
}

impl KeptParts {
    pub closed spec fn is_valid(&self) -> bool {
        &&& self.column.is_valid()
        &&& self.variant.is_valid()
    }

    pub fn create() -> (kept: Self)
        ensures
            kept.is_valid(),
    {
        KeptParts { column: KeptColumn::create(), variant: KeptVariant::create() }
    }
}

pub open spec fn are_all_valid(kept: Seq<KeptParts>) -> bool {
    forall|column: int| 0 <= column < kept.len() ==> (#[trigger] kept[column]).is_valid()
}

/// Reads `count` rows of `range`, from the one at `start` on. `kept` has something for each column.
pub fn read_rows(
    memory: &mut DecoderMemory,
    kept: &mut Vec<KeptParts>,
    last_schema: &mut Option<SchemaRef>,
    range: &DecodeRange,
    column_types: &Vec<Type>,
    start: usize,
    count: usize,
) -> (result: Result<RecordBatch, UnaryError>)
    requires
        types_of(*range) == column_types@,
        0 < count <= MAX_NEW_ROWS,
        start + count <= range.requested_rows().len(),
        old(kept).len() == column_types.len(),
        are_all_valid(old(kept)@),
    ensures
        result matches Ok(batch) ==> {
            &&& final(kept).len() == old(kept).len()
            &&& are_all_valid(final(kept)@)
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
        RowSelection::Indices(positions) => {
            let picked = slice_subrange(positions, first_row, first_row + count);
            proof {
                let requested = range.request().positions;
                assert forall|i: int, j: int| 0 <= i < j < count implies picked[i] < picked[j] by {
                    assert(requested[first_row + i] < requested[first_row + j]);
                }
            }
            RowsToRead::At(picked)
        },
    };
    let ghost request = range.request();
    proof {
        assert forall|i: int| 0 <= i < count implies #[trigger] rows.position(i)
            == request.positions[first_row + i] by {}
    }
    let mut columns: Vec<ArrayRef> = Vec::new();
    for column in 0..column_types.len()
        invariant
            types_of(*range) == column_types@,
            0 < count <= MAX_NEW_ROWS,
            rows.len() == count,
            rows.are_in_order(),
            kept.len() == column_types.len() == old(kept).len(),
            are_all_valid(kept@),
            forall|i: int|
                0 <= i < count ==> 0 <= #[trigger] rows.position(i)
                    < range.request().row_group_rows().len(),
            columns.len() == column,
            forall|c: int|
                0 <= c < columns.len() ==> is_column_of(*range, c, rows, #[trigger] columns[c]),
    {
        let column_type = &column_types[column];
        let values = read_column(memory, &mut kept[column], range, column, column_type, rows)?;
        columns.push(values);
    }
    let ghost read = columns@;
    let batch = RecordBatch::create_with_last_schema(columns, last_schema);
    proof {
        assert forall|c: int| 0 <= c < read.len() implies #[trigger] batch.column_types()[c]
            == column_types[c] by {
            assert(is_column_of(*range, c, rows, read[c]));
        }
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
            }
            assert(batch.rows()[i] =~= requested_rows[i]);
        }
        assert(batch.rows() =~= requested_rows);
    }
    Ok(batch)
}

/// Reads the values that `column` of `range` has in `rows`.
fn read_column(
    memory: &mut DecoderMemory,
    kept: &mut KeptParts,
    range: &DecodeRange,
    column: usize,
    column_type: &Type,
    rows: RowsToRead<'_>,
) -> (result: Result<ArrayRef, UnaryError>)
    requires
        column < types_of(*range).len(),
        *column_type == types_of(*range)[column as int],
        0 < rows.len() <= MAX_NEW_ROWS,
        rows.are_in_order(),
        forall|i: int|
            0 <= i < rows.len() ==> 0 <= #[trigger] rows.position(i)
                < range.request().row_group_rows().len(),
        old(kept).is_valid(),
    ensures
        result matches Ok(values) ==> {
            &&& final(kept).is_valid()
            &&& is_column_of(*range, column as int, rows, values)
        },
{
    if let Some(stored) = range.stored_column(column) {
        kept.column.read(memory, stored, column_type, rows)
    } else if let Some(stored) = range.stored_variant(column) {
        let to_read = VariantToRead { stored, column_type, rows };
        let values = to_read.read(memory, &mut kept.variant)?;
        proof {
            assert forall|i: int| 0 <= i < rows.len() implies #[trigger] value_in_table(
                *range,
                column as int,
                rows.position(i),
            ) == values.values()[i] by {
                assert(to_read.value(i) == Some(values.values()[i]));
            }
        }
        Ok(values)
    } else if range.is_column_absent(column) {
        Ok(create_null_column(&mut memory.batches, column_type, rows.count()))
    } else {
        Err(create_error("a column is stored in a way that is not read here"))
    }
}

/// Whether `values` are what the table has for `column` in `rows`.
spec fn is_column_of(
    range: DecodeRange,
    column: int,
    rows: RowsToRead<'_>,
    values: ArrayRef,
) -> bool {
    &&& values.values().len() == rows.len()
    &&& values.column_type() == types_of(range)[column]
    &&& forall|i: int|
        0 <= i < rows.len() ==> #[trigger] value_in_table(range, column, rows.position(i))
            == values.values()[i]
}

} // verus!
