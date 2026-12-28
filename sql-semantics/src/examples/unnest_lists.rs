//! Sends the rows of a batch once for every element of a list, which can have any length.

use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
use crate::pipeline::nested_column::read_lists;
use crate::pipeline::new_column::MAX_NEW_ROWS;
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
use arrow_array::RecordBatch;
use dispatch::UnaryError;
use dispatch::arrays::take;
use vstd::prelude::*;

verus! {

/// The elements of a list. One that is NULL has none.
pub open spec fn elements_of(list: Value) -> Seq<Value> {
    match list {
        Value::List(elements) => elements,
        _ => Seq::empty(),
    }
}

/// `row` once for every element of the list in `column`, with the element after its own values.
pub open spec fn unnest_row(row: Row, column: int) -> Seq<Row> {
    elements_of(row[column]).map_values(|element: Value| row.push(element))
}

pub open spec fn unnest_rows(rows: Seq<Row>, column: int) -> Seq<Row> {
    rows.map_values(|row: Row| unnest_row(row, column)).flatten_alt()
}

/// The rows at `positions` of `rows`, each with one of `elements`.
spec fn pair_rows(
    rows: Seq<Row>,
    positions: Seq<u32>,
    elements: Seq<Value>,
    places: Seq<u32>,
) -> Seq<Row> {
    Seq::new(
        positions.len(),
        |i: int| rows[positions[i] as int].push(elements[places[i] as int]),
    )
}

/// The rows of `batch` once for every element of the lists in `column`.
pub fn unnest_lists(allocator: &mut SlabAllocator, batch: &RecordBatch, column: usize) -> (result:
    Result<RecordBatch, UnaryError>)
    requires
        column < batch.column_types().len(),
        batch.column_types()[column as int] is List,
    ensures
        result matches Ok(unnested) ==> unnested.rows() == unnest_rows(
            batch.rows(),
            column as int,
        ),
{
    let lists = read_lists(batch.column(column));
    let row_count = batch.count_rows();
    let mut positions: Vec<u32> = Vec::new();
    let mut places: Vec<u32> = Vec::new();
    let ghost rows = batch.rows();
    let ghost elements = lists.elements.values();
    proof {
        assert(rows.take(0).map_values(|row: Row| unnest_row(row, column as int)) =~= seq![]);
        assert(pair_rows(rows, seq![], elements, seq![]) =~= seq![]);
    }
    for row in 0..row_count
        invariant
            row_count == rows.len(),
            rows == batch.rows(),
            elements == lists.elements.values(),
            lists.ranges@.len() == rows.len(),
            forall|row: int|
                0 <= row < rows.len() ==> (#[trigger] lists.ranges@[row] matches Some(range)
                    ==> range.start <= range.end <= elements.len()),
            forall|row: int|
                0 <= row < rows.len() ==> #[trigger] rows[row][column as int]
                    == match lists.ranges@[row] {
                    Some(range) => Value::List(
                        elements.subrange(range.start as int, range.end as int),
                    ),
                    None => Value::Null,
                },
            positions.len() == places.len(),
            forall|i: int| 0 <= i < positions.len() ==> positions[i] < rows.len(),
            forall|i: int| 0 <= i < places.len() ==> places[i] < elements.len(),
            pair_rows(rows, positions@, elements, places@) == unnest_rows(
                rows.take(row as int),
                column as int,
            ),
    {
        let ghost earlier = pair_rows(rows, positions@, elements, places@);
        let ghost list = rows[row as int][column as int];
        if let Some(range) = lists.ranges.read(row) {
            let ghost new_rows = unnest_row(rows[row as int], column as int);
            for place in range.start..range.end
                invariant
                    range.start <= range.end <= elements.len(),
                    row < rows.len(),
                    list == Value::List(
                        elements.subrange(range.start as int, range.end as int),
                    ),
                    list == rows[row as int][column as int],
                    new_rows == unnest_row(rows[row as int], column as int),
                    positions.len() == places.len(),
                    forall|i: int| 0 <= i < positions.len() ==> positions[i] < rows.len(),
                    forall|i: int| 0 <= i < places.len() ==> places[i] < elements.len(),
                    pair_rows(rows, positions@, elements, places@) == earlier + new_rows.take(
                        place - range.start,
                    ),
            {
                let ghost now = pair_rows(rows, positions@, elements, places@);
                positions.push(row);
                places.push(place);
                proof {
                    let new_row = rows[row as int].push(elements[place as int]);
                    assert(new_rows[place - range.start] == new_row);
                    assert(pair_rows(rows, positions@, elements, places@) =~= now.push(new_row));
                    assert(new_rows.take(place - range.start + 1) =~= new_rows.take(
                        place - range.start,
                    ).push(new_row));
                }
            }
            proof {
                assert(new_rows.take(range.end - range.start) =~= new_rows);
            }
        }
        proof {
            let new_rows = unnest_row(rows[row as int], column as int);
            assert(pair_rows(rows, positions@, elements, places@) =~= earlier + new_rows);
            unnest_one_more(rows, column as int, row as int);
        }
    }
    proof {
        assert(rows.take(row_count as int) =~= rows);
    }
    if positions.len() > MAX_NEW_ROWS {
        return Err(create_error("the lists have more elements than a new batch can have"));
    }
    let repeated = batch.select_rows(allocator, &positions)?;
    let elements = match take(allocator, &lists.elements, &places) {
        Ok(elements) => elements,
        Err(_) => return Err(create_error("Arrow cannot take the elements")),
    };
    let added = RecordBatch::create(vec![elements]);
    let unnested = repeated.join_columns(&added);
    proof {
        let paired = pair_rows(rows, positions@, lists.elements.values(), places@);
        assert forall|i: int| 0 <= i < paired.len() implies #[trigger] unnested.rows()[i]
            == paired[i] by {
            assert(added.rows()[i] =~= seq![elements.values()[i]]);
            assert(unnested.rows()[i] =~= paired[i]);
        }
        assert(unnested.rows() =~= paired);
    }
    Ok(unnested)
}

proof fn unnest_one_more(rows: Seq<Row>, column: int, row: int)
    requires
        0 <= row < rows.len(),
    ensures
        unnest_rows(rows.take(row + 1), column) == unnest_rows(rows.take(row), column)
            + unnest_row(rows[row], column),
{
    let unnest = |row: Row| unnest_row(row, column);
    let lists = rows.take(row + 1).map_values(unnest);
    assert(lists.drop_last() =~= rows.take(row).map_values(unnest));
    assert(lists.last() == unnest_row(rows[row], column));
}

} // verus!
