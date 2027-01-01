//! Writes only the selected rows of a page. Where many of them are close to each other, this reads
//! all rows of a block, and picks the selected ones from these.

use super::columns::ColumnWriter;
#[cfg(verus_only)]
use super::columns::{has_picked_rows, is_past_picked_rows};
use super::open_page::OpenPage;
use super::picked_rows::BLOCK_LEN;
#[cfg(verus_only)]
use crate::facts::row_bags::{is_ascending, positions_are_apart};
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::sql::value::Value;
use dispatch::UnaryError;
#[cfg(verus_only)]
use planner::types::Type;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

/// So many rows that follow each other are read without a block.
const LONG_STRETCH: usize = 64;

/// Stretches of rows are long if so many of these follow each other on average.
const MANY_NEIGHBORS: usize = 32;

/// The fewest selected rows that are worth a block have to be this close to each other.
const ROWS_OF_FEWEST: usize = 1024;

/// The rows of a block with at most so many are all looked at to find those that are selected.
const SHORT_BLOCK: usize = 16;

/// So many rows are looked at together to find the end of a stretch.
const FIRST_STEP: usize = 16;

/// Twice as many are looked at after each step, up to this.
const LARGEST_STEP: usize = 4096;

/// The distance between the rows that are looked at becomes so many times smaller each time.
const LOOKED_AT_ONCE: usize = 8;

/// Where `are_mostly_in_stretches` looks.
const PLACES_LOOKED_AT: usize = 16;

/// For less rows than this, it is not worth it.
const FEWEST_LOOKED_AT: usize = 1024;

/// If there is no room for other rows between two of them, all between them are selected.
pub proof fn rows_are_neighbors(positions: Seq<u32>, i: int, j: int)
    requires
        is_ascending(positions),
        0 <= i <= j < positions.len(),
        positions[j] - positions[i] == j - i,
    ensures
        forall|k: int| i <= k <= j ==> #[trigger] positions[k] == positions[i] + (k - i),
{
    assert forall|k: int| i <= k <= j implies #[trigger] positions[k] == positions[i] + (k - i) by {
        positions_are_apart(positions, i, k);
        positions_are_apart(positions, k, j);
    }
}

/// Whether `count` rows from the one at `start` on follow each other.
pub open spec fn are_neighbors(positions: Seq<u32>, start: int, count: int) -> bool {
    forall|i: int| 0 <= i < count ==> #[trigger] positions[start + i] == positions[start] + i
}

/// How to read the next of the selected rows.
pub enum NextRows {
    /// So many rows follow each other.
    Neighbors(usize),
    /// So many rows are in a block.
    Block(usize),
}

/// Finds out how to read the selected rows from the one at `start` on, where the page has
/// `rows_left` from that on. A block has at least `fewest_in_block` of them, in its first
/// `ROWS_OF_FEWEST` rows.
#[inline(always)]
pub fn find_next_rows(
    positions: &[u32],
    start: usize,
    rows_left: usize,
    fewest_in_block: usize,
) -> (next: NextRows)
    requires
        is_ascending(positions@),
        start < positions.len(),
        0 < rows_left,
        0 < fewest_in_block,
    ensures
        match next {
            NextRows::Neighbors(count) => {
                &&& 0 < count <= rows_left
                &&& start + count <= positions.len()
                &&& forall|i: int|
                    0 <= i < count ==> #[trigger] positions[start + i] == positions[start as int]
                        + i
            },
            NextRows::Block(count) => {
                &&& 0 < count
                &&& start + count <= positions.len()
                &&& positions[start + count - 1] - positions[start as int] < rows_left
                &&& positions[start + count - 1] - positions[start as int] < BLOCK_LEN
            },
        },
{
    let first = positions[start];
    let left = positions.len() - start;
    let block_len = if rows_left < BLOCK_LEN {
        rows_left
    } else {
        BLOCK_LEN
    };
    let is_long = LONG_STRETCH <= left && positions[start + (LONG_STRETCH - 1)] - first
        == LONG_STRETCH as u32 - 1;
    proof {
        if fewest_in_block <= left {
            positions_are_apart(positions@, start as int, start + fewest_in_block - 1);
        }
        if LONG_STRETCH <= left {
            positions_are_apart(positions@, start as int, start + LONG_STRETCH - 1);
        }
    }
    let rows_of_fewest = if block_len < ROWS_OF_FEWEST {
        block_len
    } else {
        ROWS_OF_FEWEST
    };
    if !is_long && fewest_in_block <= left && ((positions[start + (fewest_in_block - 1)]
        - first) as usize) < rows_of_fewest {
        NextRows::Block(count_in_block(positions, start, block_len))
    } else {
        let most = if rows_left < left {
            rows_left
        } else {
            left
        };
        NextRows::Neighbors(count_neighbors(positions, start, most))
    }
}

/// How many of the next `most` rows from the one at `start` on follow each other.
#[inline(always)]
pub fn count_neighbors(positions: &[u32], start: usize, most: usize) -> (count: usize)
    requires
        is_ascending(positions@),
        0 < most,
        start + most <= positions.len(),
    ensures
        0 < count <= most,
        are_neighbors(positions@, start as int, count as int),
{
    let first = positions[start];
    if most == 1 || positions[start + 1] - first != 1 {
        return 1;
    }
    let next = slice_subrange(positions, start, start + most);
    let mut count = 2;
    let mut step = FIRST_STEP;
    while step <= next.len() - count && (next[count + (step - 1)] - first) as usize == count + (step
        - 1)
        invariant
            0 < step <= LARGEST_STEP,
            is_ascending(next@),
            0 < count <= next.len(),
            first == next[0],
            are_neighbors(next@, 0, count as int),
        decreases next.len() - count,
    {
        proof {
            rows_are_neighbors(next@, 0, count + step - 1);
        }
        count += step;
        if step <= LARGEST_STEP / 2 {
            step *= 2;
        }
    }
    // The first row that does not follow the others is one of the next `step` ones.
    let mut distance = step / LOOKED_AT_ONCE;
    while distance > 0
        invariant
            distance <= LARGEST_STEP,
            is_ascending(next@),
            0 < count <= next.len(),
            are_neighbors(next@, 0, count as int),
        decreases distance,
    {
        count = count_more_neighbors(next, count, distance);
        distance = if distance > LOOKED_AT_ONCE {
            distance / LOOKED_AT_ONCE
        } else if distance > 1 {
            1
        } else {
            0
        };
    }
    proof {
        assert forall|i: int| 0 <= i < count implies #[trigger] positions[start + i]
            == positions[start as int] + i by {
            assert(next[0 + i] == positions[start + i]);
        }
    }
    count
}

/// Looks at a few of the rows after the first `count` ones, which follow each other, at this
/// `distance`. Returns how many follow each other up to the last one of these that still does.
/// Which one that is cannot be predicted, so there is no branch that depends on it, and the
/// processor can load all of them at the same time.
#[inline(always)]
fn count_more_neighbors(positions: &[u32], count: usize, distance: usize) -> (more: usize)
    requires
        is_ascending(positions@),
        0 < count <= positions.len(),
        are_neighbors(positions@, 0, count as int),
        0 < distance <= LARGEST_STEP,
    ensures
        0 < more <= positions.len(),
        are_neighbors(positions@, 0, more as int),
{
    let first = positions[0];
    let len = positions.len();
    let mut found = count;
    proof {
        positions_are_apart(positions@, 0, len - 1);
    }
    for i in 1..LOOKED_AT_ONCE
        invariant
            is_ascending(positions@),
            0 < count <= len == positions.len() <= 0x1_0000_0000,
            first == positions[0],
            0 < distance <= LARGEST_STEP,
            0 < found <= len,
            are_neighbors(positions@, 0, found as int),
    {
        proof {
            assert(0 < i * distance <= LOOKED_AT_ONCE * LARGEST_STEP) by (nonlinear_arith)
                requires
                    0 < i <= LOOKED_AT_ONCE,
                    0 < distance <= LARGEST_STEP,
            ;
        }
        let next = count + i * distance - 1;
        let last = if next < len {
            next
        } else {
            len - 1
        };
        proof {
            positions_are_apart(positions@, 0, last as int);
            if positions[last as int] - first == last {
                rows_are_neighbors(positions@, 0, last as int);
            }
        }
        found = if (positions[last] - first) as usize == last {
            last + 1
        } else {
            found
        };
    }
    found
}

/// How many of the rows from the one at `start` on are in the block of `block_len` rows that starts
/// with it.
pub fn count_in_block(positions: &[u32], start: usize, block_len: usize) -> (count: usize)
    requires
        is_ascending(positions@),
        start < positions.len(),
        0 < block_len,
    ensures
        0 < count,
        start + count <= positions.len(),
        positions[start + count - 1] - positions[start as int] < block_len,
        start + count < positions.len() ==> positions[start + count] - positions[start as int]
            >= block_len,
{
    let first = positions[start];
    let left = positions.len() - start;
    let mut rest = if left < block_len {
        left
    } else {
        block_len
    };
    proof {
        positions_are_apart(positions@, start as int, start + rest - 1);
        if rest < left {
            positions_are_apart(positions@, start as int, start + rest);
        }
    }
    // Often all rows of the block are selected.
    if ((positions[start + (rest - 1)] - first) as usize) < block_len {
        return rest;
    }
    if block_len <= SHORT_BLOCK && SHORT_BLOCK <= left {
        let next = slice_subrange(positions, start, start + SHORT_BLOCK);
        let count = count_in_short_block(next, block_len);
        proof {
            assert(next[count - 1] == positions[start + count - 1]);
            if count < SHORT_BLOCK {
                assert(next[count as int] == positions[start + count]);
            } else {
                assert(start + (count - 1) < start + (rest - 1) || count == rest);
                positions_are_apart(positions@, start + rest - 1, start + count - 1);
            }
        }
        return count;
    }
    // The last row that is known to be in the block.
    let mut last = 0;
    while rest > 1
        invariant
            is_ascending(positions@),
            0 < rest,
            start + last + rest <= positions.len(),
            first == positions[start as int],
            positions[start + last] - first < block_len,
            start + last + rest < positions.len() ==> positions[start + last + rest] - first
                >= block_len,
        decreases rest,
    {
        let half = rest / 2;
        let middle = last + half;
        proof {
            positions_are_apart(positions@, start as int, start + middle);
        }
        last += if ((positions[start + middle] - first) as usize) < block_len {
            half
        } else {
            0
        };
        rest -= half;
    }
    last + 1
}

/// Whether the rows at `positions` are in stretches of at least `MANY_NEIGHBORS` rows that follow
/// each other, on average. There is at most one more stretch than there are rows left out.
pub fn have_long_stretches(positions: &[u32]) -> bool
    requires
        0 < positions.len(),
        is_ascending(positions@),
{
    let last = positions.len() - 1;
    proof {
        positions_are_apart(positions@, 0, last as int);
    }
    let left_out = (positions[last] - positions[0]) as usize - last;
    left_out < positions.len() / MANY_NEIGHBORS
}

/// Whether most of the rows at `positions` are in stretches of at least `LONG_STRETCH` rows that
/// follow each other. This only looks at a few of them.
pub fn are_mostly_in_stretches(positions: &[u32]) -> bool
    requires
        is_ascending(positions@),
{
    if positions.len() < FEWEST_LOOKED_AT {
        return false;
    }
    let distance = (positions.len() - LONG_STRETCH) / (PLACES_LOOKED_AT - 1);
    let mut found: usize = 0;
    for i in 0..PLACES_LOOKED_AT
        invariant
            is_ascending(positions@),
            FEWEST_LOOKED_AT <= positions.len(),
            distance * (PLACES_LOOKED_AT - 1) <= positions.len() - LONG_STRETCH,
            found <= i,
    {
        proof {
            assert(i * distance <= distance * (PLACES_LOOKED_AT - 1)) by (nonlinear_arith)
                requires
                    i <= PLACES_LOOKED_AT - 1,
            ;
        }
        let start = i * distance;
        if positions[start + (LONG_STRETCH - 1)] - positions[start] == LONG_STRETCH as u32 - 1 {
            found += 1;
        }
    }
    found >= PLACES_LOOKED_AT - PLACES_LOOKED_AT / 4
}

/// Does the same for a block with at most as many rows as `positions` has. This looks at all of
/// them, so there is no branch that depends on the rows.
#[inline(always)]
fn count_in_short_block(positions: &[u32], block_len: usize) -> (count: usize)
    requires
        is_ascending(positions@),
        positions.len() == SHORT_BLOCK,
        0 < block_len <= SHORT_BLOCK,
    ensures
        0 < count <= positions.len(),
        positions[count - 1] - positions[0] < block_len,
        count < positions.len() ==> positions[count as int] - positions[0] >= block_len,
{
    let first = positions[0];
    let mut count: u32 = 0;
    for i in 0..SHORT_BLOCK
        invariant
            is_ascending(positions@),
            positions.len() == SHORT_BLOCK,
            first == positions[0],
            0 < block_len <= SHORT_BLOCK,
            i > 0 ==> count > 0,
            count <= i,
            count > 0 ==> positions[count - 1] - first < block_len,
            count < i ==> positions[count as int] - first >= block_len,
    {
        proof {
            positions_are_apart(positions@, 0, i as int);
            positions_are_apart(positions@, count as int, i as int);
        }
        count += if positions[i] - first < block_len as u32 {
            1
        } else {
            0
        };
    }
    count as usize
}

/// The selected rows of a row group, and the first row that a page of it has.
#[derive(Clone, Copy)]
pub struct SelectedRows<'a> {
    pub positions: &'a [u32],
    pub page_start: u32,
}

impl SelectedRows<'_> {
    /// Which row of the page the selected one at `i` is.
    pub open spec fn row(&self, i: int) -> int {
        self.positions[i] - self.page_start
    }
}

/// Whether `writer` got those selected rows of `page` that are from `start` to `end`, after what it
/// had `before`.
pub open spec fn has_selected_rows<W: ColumnWriter>(
    writer: W,
    before: W,
    page: OpenPage,
    rows: SelectedRows<'_>,
    start: int,
    end: int,
) -> bool {
    &&& writer.is_valid()
    &&& writer.row_count() == before.row_count() + (end - start)
    &&& writer.capacity() == before.capacity()
    &&& writer.column_type() == before.column_type()
    &&& forall|other: OpenPage| #[trigger] before.can_write(other) ==> writer.can_write(other)
    &&& forall|i: int, value: Option<Value>|
        0 <= i < before.row_count() && before.has_row(i, value) ==> #[trigger] writer.has_row(
            i,
            value,
        )
    &&& forall|i: int|
        start <= i < end ==> writer.has_row(
            before.row_count() + (i - start),
            page.value(before.column_type(), #[trigger] rows.row(i)),
        )
}

proof fn has_more_selected_rows<W: ColumnWriter>(
    writer: W,
    between: W,
    before: W,
    page: OpenPage,
    rows: SelectedRows<'_>,
    start: int,
    middle: int,
    end: int,
)
    requires
        start <= middle <= end,
        has_selected_rows(between, before, page, rows, start, middle),
        has_selected_rows(writer, between, page, rows, middle, end),
    ensures
        has_selected_rows(writer, before, page, rows, start, end),
{
    assert forall|i: int| start <= i < end implies writer.has_row(
        before.row_count() + (i - start),
        page.value(before.column_type(), #[trigger] rows.row(i)),
    ) by {
        let value = page.value(before.column_type(), rows.row(i));
        if i < middle {
            assert(between.has_row(before.row_count() + (i - start), value));
        } else {
            assert(writer.has_row(between.row_count() + (i - middle), value));
        }
    }
}

/// Writes those rows of `open` that are selected, where the next one is at `start` of them. Returns
/// how many of the selected rows are done then.
pub fn write_selected_rows<W: ColumnWriter>(
    allocator: &mut SlabAllocator,
    open: &mut OpenPage,
    rows: SelectedRows<'_>,
    start: usize,
    writer: &mut W,
) -> (result: Result<usize, UnaryError>)
    requires
        old(open).is_valid(),
        is_ascending(rows.positions@),
        start < rows.positions.len(),
        old(open).done() <= rows.row(start as int) < old(open).page().row_count(),
        old(writer).is_valid(),
        forall|page: OpenPage|
            page.is_valid() && #[trigger] page.has_same_page(*old(open)) ==> old(writer).can_write(
                page,
            ),
        old(writer).row_count() + (rows.positions.len() - start) <= old(writer).capacity(),
    ensures
        result matches Ok(end) ==> {
            &&& start < end <= rows.positions.len()
            &&& final(open).is_valid()
            &&& final(open).has_same_page(*old(open))
            &&& forall|i: int|
                start <= i < end ==> 0 <= #[trigger] rows.row(i) < old(open).page().row_count()
            &&& has_selected_rows(
                *final(writer),
                *old(writer),
                *old(open),
                rows,
                start as int,
                end as int,
            )
        },
{
    let ghost page = *open;
    let ghost before = *writer;
    let row_count = open.count_rows();
    let row = (rows.positions[start] - rows.page_start) as usize;
    let count = count_in_block(rows.positions, start, row_count - row);
    let picked = slice_subrange(rows.positions, start, start + count);
    let fewest_in_block = open.find_fewest_in_block();
    if writer.can_pick_rows(open, picked) {
        go_to_row(open, row)?;
        let ghost first = *open;
        proof {
            assert(first.has_same_page(page));
        }
        let end = pick_next_rows(allocator, open, rows, start, picked, writer)?;
        proof {
            assert(page.page() == first.page());
            assert(forall|column_type: Type, row: int| #[trigger]
                page.value(column_type, row) == first.value(column_type, row));
        }
        return Ok(end);
    }
    let mut block: Option<W::Block> = None;
    let mut done = write_next_rows(
        allocator,
        open,
        rows,
        start,
        fewest_in_block,
        &mut block,
        writer,
    )?;
    while done < rows.positions.len() && ((rows.positions[done] - rows.page_start) as usize)
        < row_count
        invariant
            is_ascending(rows.positions@),
            start < done <= rows.positions.len(),
            row_count == page.page().row_count(),
            0 < fewest_in_block,
            open.is_valid(),
            open.has_same_page(page),
            forall|other: OpenPage|
                other.is_valid() && #[trigger] other.has_same_page(page) ==> before.can_write(
                    other,
                ),
            before.row_count() + (rows.positions.len() - start) <= before.capacity(),
            open.done() == rows.row(done - 1) + 1,
            forall|i: int| start <= i < done ==> 0 <= #[trigger] rows.row(i) < row_count,
            has_selected_rows(*writer, before, page, rows, start as int, done as int),
        decreases rows.positions.len() - done,
    {
        let ghost between = *writer;
        let ghost middle = done as int;
        proof {
            assert(rows.positions[done - 1] < rows.positions[done as int]);
            assert forall|other: OpenPage|
                other.is_valid() && #[trigger] other.has_same_page(*open) implies writer.can_write(
                other,
            ) by {
                assert(other.has_same_page(page));
            }
        }
        done = write_next_rows(allocator, open, rows, done, fewest_in_block, &mut block, writer)?;
        proof {
            has_more_selected_rows(
                *writer,
                between,
                before,
                page,
                rows,
                start as int,
                middle,
                done as int,
            );
        }
    }
    Ok(done)
}

/// Writes the next of the selected rows, which is the one at `start` of them, and those after it
/// that can be read together with it. Returns how many are done then.
#[inline(always)]
fn write_next_rows<W: ColumnWriter>(
    allocator: &mut SlabAllocator,
    open: &mut OpenPage,
    rows: SelectedRows<'_>,
    start: usize,
    fewest_in_block: usize,
    block: &mut Option<W::Block>,
    writer: &mut W,
) -> (result: Result<usize, UnaryError>)
    requires
        old(open).is_valid(),
        is_ascending(rows.positions@),
        start < rows.positions.len(),
        old(open).done() <= rows.row(start as int) < old(open).page().row_count(),
        0 < fewest_in_block,
        old(writer).is_valid(),
        forall|page: OpenPage|
            page.is_valid() && #[trigger] page.has_same_page(*old(open)) ==> old(writer).can_write(
                page,
            ),
        old(writer).row_count() + (rows.positions.len() - start) <= old(writer).capacity(),
    ensures
        result matches Ok(end) ==> {
            &&& start < end <= rows.positions.len()
            &&& are_next_rows_done(*final(open), *old(open), rows, start as int, end as int)
            &&& has_selected_rows(
                *final(writer),
                *old(writer),
                *old(open),
                rows,
                start as int,
                end as int,
            )
        },
{
    let ghost page = *open;
    let row = (rows.positions[start] - rows.page_start) as usize;
    go_to_row(open, row)?;
    let ghost first = *open;
    let rows_left = open.count_rows() - row;
    proof {
        assert forall|other: OpenPage|
            other.is_valid() && #[trigger] other.has_same_page(first) implies writer.can_write(
            other,
        ) by {
            assert(other.has_same_page(page));
        }
        assert(first.has_same_page(first));
    }
    let end = match find_next_rows(rows.positions, start, rows_left, fewest_in_block) {
        NextRows::Neighbors(count) => write_neighbors(open, rows, start, count, writer)?,
        NextRows::Block(count) => write_block(allocator, open, rows, start, count, block, writer)?,
    };
    proof {
        assert(page.page() == first.page());
        assert(forall|column_type: Type, row: int| #[trigger]
            page.value(column_type, row) == first.value(column_type, row));
    }
    Ok(end)
}

/// Leaves out the rows before the one at `row`.
#[inline(always)]
fn go_to_row(open: &mut OpenPage, row: usize) -> (result: Result<(), UnaryError>)
    requires
        old(open).is_valid(),
        old(open).done() <= row <= old(open).page().row_count(),
    ensures
        result is Ok ==> {
            &&& final(open).is_valid()
            &&& final(open).has_same_page(*old(open))
            &&& final(open).done() == row
        },
{
    let left_out = row - open.count_done();
    if left_out > 0 {
        open.skip(left_out)?;
    }
    Ok(())
}

/// Writes the selected rows from the one at `start` of them on that are at `picked`, without
/// reading those between them. `open` is at the first of them, and has all of them.
fn pick_next_rows<W: ColumnWriter>(
    allocator: &mut SlabAllocator,
    open: &mut OpenPage,
    rows: SelectedRows<'_>,
    start: usize,
    picked: &[u32],
    writer: &mut W,
) -> (result: Result<usize, UnaryError>)
    requires
        old(open).is_valid(),
        is_ascending(rows.positions@),
        0 < picked.len(),
        start + picked.len() <= rows.positions.len(),
        picked@ == rows.positions@.subrange(start as int, start + picked.len()),
        old(open).done() == rows.row(start as int),
        rows.row(start + picked.len() - 1) < old(open).page().row_count(),
        old(writer).is_valid(),
        old(writer).can_write(*old(open)),
        old(writer).row_count() + (rows.positions.len() - start) <= old(writer).capacity(),
    ensures
        result matches Ok(end) ==> {
            &&& start < end <= rows.positions.len()
            &&& are_next_rows_done(*final(open), *old(open), rows, start as int, end as int)
            &&& has_selected_rows(
                *final(writer),
                *old(writer),
                *old(open),
                rows,
                start as int,
                end as int,
            )
        },
{
    let ghost page = *open;
    let ghost before = *writer;
    writer.pick_rows(allocator, open, picked)?;
    proof {
        picked_rows_are_selected(*writer, before, *open, page, rows, start as int, picked@);
    }
    Ok(start + picked.len())
}

/// If the rows at `picked` were written, those are the next of the selected ones.
proof fn picked_rows_are_selected<W: ColumnWriter>(
    writer: W,
    before: W,
    page: OpenPage,
    page_before: OpenPage,
    rows: SelectedRows<'_>,
    start: int,
    picked: Seq<u32>,
)
    requires
        is_ascending(rows.positions@),
        0 <= start,
        0 < picked.len(),
        start + picked.len() <= rows.positions.len(),
        picked == rows.positions@.subrange(start, start + picked.len()),
        page_before.done() == rows.row(start),
        rows.row(start + picked.len() - 1) < page_before.page().row_count(),
        is_past_picked_rows(page, page_before, picked),
        has_picked_rows(writer, before, page_before, picked),
    ensures
        are_next_rows_done(page, page_before, rows, start, start + picked.len()),
        has_selected_rows(writer, before, page_before, rows, start, start + picked.len()),
{
    let end = start + picked.len();
    assert forall|i: int| start <= i < end implies {
        &&& 0 <= #[trigger] rows.row(i) < page_before.page().row_count()
        &&& writer.has_row(
            before.row_count() + (i - start),
            page_before.value(before.column_type(), rows.row(i)),
        )
    } by {
        let next = i - start;
        positions_are_apart(rows.positions@, start, i);
        positions_are_apart(rows.positions@, i, end - 1);
        assert(picked[next] == rows.positions[i]);
        assert(rows.row(i) == page_before.done() + (picked[next] - picked[0]));
    }
    assert(picked[picked.len() - 1] == rows.positions[end - 1]);
}

/// Whether `writer` got the next `count` rows of `page`, after what it had `before`.
spec fn has_next_rows<W: ColumnWriter>(writer: W, before: W, page: OpenPage, count: int) -> bool {
    &&& writer.is_valid()
    &&& writer.row_count() == before.row_count() + count
    &&& writer.capacity() == before.capacity()
    &&& writer.column_type() == before.column_type()
    &&& forall|other: OpenPage| #[trigger] before.can_write(other) ==> writer.can_write(other)
    &&& forall|i: int, value: Option<Value>|
        0 <= i < before.row_count() && before.has_row(i, value) ==> #[trigger] writer.has_row(
            i,
            value,
        )
    &&& forall|i: int|
        0 <= i < count ==> writer.has_row(
            before.row_count() + i,
            #[trigger] page.value(before.column_type(), page.done() + i),
        )
}

/// If the next `count` rows were written, and the selected ones from `start` on follow each other,
/// these are the next of the selected ones.
proof fn neighbors_are_selected<W: ColumnWriter>(
    writer: W,
    before: W,
    page: OpenPage,
    page_before: OpenPage,
    rows: SelectedRows<'_>,
    start: int,
    count: int,
)
    requires
        0 <= start,
        0 < count,
        start + count <= rows.positions.len(),
        are_neighbors(rows.positions@, start, count),
        page_before.done() == rows.row(start),
        page_before.done() + count <= page_before.page().row_count(),
        page.is_valid(),
        page.has_same_page(page_before),
        page.done() == page_before.done() + count,
        has_next_rows(writer, before, page_before, count),
    ensures
        are_next_rows_done(page, page_before, rows, start, start + count),
        has_selected_rows(writer, before, page_before, rows, start, start + count),
{
    assert(rows.positions[start + (count - 1)] == rows.positions[start] + (count - 1));
    assert forall|i: int| start <= i < start + count implies {
        &&& 0 <= #[trigger] rows.row(i) < page_before.page().row_count()
        &&& writer.has_row(
            before.row_count() + (i - start),
            page_before.value(before.column_type(), rows.row(i)),
        )
    } by {
        let next = i - start;
        assert(rows.positions[start + next] == rows.positions[start] + next);
        assert(rows.row(i) == page_before.done() + next);
    }
}

/// Writes `count` selected rows that follow each other, where `open` is at the first of them.
#[inline(always)]
fn write_neighbors<W: ColumnWriter>(
    open: &mut OpenPage,
    rows: SelectedRows<'_>,
    start: usize,
    count: usize,
    writer: &mut W,
) -> (result: Result<usize, UnaryError>)
    requires
        old(open).is_valid(),
        0 < count,
        start + count <= rows.positions.len(),
        old(open).done() == rows.row(start as int),
        old(open).done() + count <= old(open).page().row_count(),
        forall|i: int|
            0 <= i < count ==> #[trigger] rows.positions[start + i] == rows.positions[start as int]
                + i,
        old(writer).is_valid(),
        old(writer).can_write(*old(open)),
        old(writer).row_count() + count <= old(writer).capacity(),
    ensures
        result matches Ok(end) ==> {
            &&& end == start + count
            &&& are_next_rows_done(*final(open), *old(open), rows, start as int, end as int)
            &&& has_selected_rows(
                *final(writer),
                *old(writer),
                *old(open),
                rows,
                start as int,
                end as int,
            )
        },
{
    let ghost page = *open;
    let ghost before = *writer;
    writer.write_rows(open, count)?;
    proof {
        neighbors_are_selected(*writer, before, *open, page, rows, start as int, count as int);
    }
    Ok(start + count)
}

/// Reads a block that has `count` of the selected rows, and writes these. `open` is at the first of
/// them.
#[inline(always)]
fn write_block<W: ColumnWriter>(
    allocator: &mut SlabAllocator,
    open: &mut OpenPage,
    rows: SelectedRows<'_>,
    start: usize,
    count: usize,
    block: &mut Option<W::Block>,
    writer: &mut W,
) -> (result: Result<usize, UnaryError>)
    requires
        old(open).is_valid(),
        0 < count,
        start + count <= rows.positions.len(),
        is_ascending(rows.positions@),
        old(open).done() == rows.row(start as int),
        rows.row(start + count - 1) < old(open).page().row_count(),
        rows.row(start + count - 1) - rows.row(start as int) < BLOCK_LEN,
        old(writer).is_valid(),
        old(writer).can_write(*old(open)),
        old(writer).row_count() + count <= old(writer).capacity(),
    ensures
        result matches Ok(end) ==> {
            &&& end == start + count
            &&& are_next_rows_done(*final(open), *old(open), rows, start as int, end as int)
            &&& has_selected_rows(
                *final(writer),
                *old(writer),
                *old(open),
                rows,
                start as int,
                end as int,
            )
        },
{
    let ghost page = *open;
    let ghost before = *writer;
    if block.is_none() {
        *block = Some(W::create_block());
    }
    let Some(block) = block else {
        return Err(create_error("a block was not created"));
    };
    let picked = slice_subrange(rows.positions, start, start + count);
    writer.write_picked_rows(allocator, open, picked, block)?;
    proof {
        picked_rows_are_selected(*writer, before, *open, page, rows, start as int, picked@);
    }
    Ok(start + count)
}

/// Whether `page` is the same as `before`, but went past the selected rows from `start` to `end`,
/// which it has.
spec fn are_next_rows_done(
    page: OpenPage,
    before: OpenPage,
    rows: SelectedRows<'_>,
    start: int,
    end: int,
) -> bool {
    &&& page.is_valid()
    &&& page.has_same_page(before)
    &&& page.done() == rows.row(end - 1) + 1
    &&& forall|i: int| start <= i < end ==> 0 <= #[trigger] rows.row(i) < before.page().row_count()
}

} // verus!
