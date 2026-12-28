//! Selects the rows with a value in a range.

use crate::examples::many_at_once::processor::mark_in_range;
use crate::pipeline::column::Column;
#[cfg(verus_only)]
use crate::pipeline::column::is_marked;
use crate::pipeline::column_value::ColumnValue;
use crate::pipeline::ring_memory::RingArray;
use crate::simd::marked_rows::MarkedRows;
#[cfg(verus_only)]
use crate::simd::marked_rows::{both_mark, list_passing, passing_of_two_parts};
use vstd::prelude::*;

verus! {

pub open spec fn is_in_range<T>(
    column: Seq<Option<T>>,
    integers: Seq<i64>,
    low: i64,
    high: i64,
) -> spec_fn(int) -> bool {
    |row: int| column[row] is Some && low <= integers[row] <= high
}

/// Adds the numbers of the rows whose integer is from `low` up to `high` to `rows`, in ascending
/// order. `integers` are those of `column`, which can also be a column of times. NULL is in no
/// range.
pub fn find_in_range<'a, T: ColumnValue<'a>>(
    column: &'a Column<'a, T>,
    integers: &[i64],
    low: i64,
    high: i64,
    marked: &MarkedRows,
    rows: &mut RingArray<u32>,
)
    requires
        marked.is_complete(),
        integers.len() == column@.len() <= u32::MAX,
        old(rows)@.len() + integers.len() + 8 <= old(rows).capacity(),
    ensures
        final(rows)@ == old(rows)@ + list_passing(
            is_in_range(column@, integers@, low, high),
            0,
            integers.len() as int,
        ),
        final(rows).capacity() == old(rows).capacity(),
{
    let row_count = integers.len();
    let ghost passes = is_in_range(column@, integers@, low, high);
    let mut row: usize = 0;
    assert(rows@ + list_passing(passes, 0, 0) =~= rows@);
    while row_count - row >= 8
        invariant
            marked.is_complete(),
            row <= row_count == column@.len() == integers.len() <= u32::MAX,
            passes == is_in_range(column@, integers@, low, high),
            old(rows)@.len() + row_count + 8 <= old(rows).capacity() == rows.capacity(),
            rows@ == old(rows)@ + list_passing(passes, 0, row as int),
        decreases row_count - row,
    {
        proof {
            passing_are_not_more(passes, 0, row as int);
            passing_of_two_parts(passes, 0, row as int, row + 8);
        }
        let (in_range, present) = (mark_in_range(integers, row, low, high), column.mark_values(row));
        let marks = in_range & present;
        proof {
            both_mark(in_range, present);
            assert forall|i: int| 0 <= i < 8 implies #[trigger] is_marked(marks, i) == passes(row + i) by {
                assert(is_marked(in_range, i) == (low <= integers[row + i] <= high));
            }
        }
        marked.append(rows, row as u32, marks, Ghost(passes));
        assert(rows@ =~= old(rows)@ + list_passing(passes, 0, row + 8));
        row += 8;
    }
    while row < row_count
        invariant
            row <= row_count == column@.len() == integers.len() <= u32::MAX,
            passes == is_in_range(column@, integers@, low, high),
            old(rows)@.len() + row_count + 8 <= old(rows).capacity() == rows.capacity(),
            rows@ == old(rows)@ + list_passing(passes, 0, row as int),
        decreases row_count - row,
    {
        proof {
            passing_are_not_more(passes, 0, row as int);
        }
        let integer = integers[row];
        if low <= integer && integer <= high && column.read(row as u32).is_some() {
            rows.push(row as u32);
        }
        assert(rows@ =~= old(rows)@ + list_passing(passes, 0, row + 1));
        row += 1;
    }
}

proof fn passing_are_not_more(passes: spec_fn(int) -> bool, start: int, end: int)
    requires
        start <= end,
    ensures
        list_passing(passes, start, end).len() <= end - start,
    decreases end - start,
{
    if start < end {
        passing_are_not_more(passes, start, end - 1);
    }
}

} // verus!
