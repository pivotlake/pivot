//! Finds the pages that have the rows to read of a column, and reads each of them.

use super::open_page::OpenPage;
#[cfg(verus_only)]
use super::picked_rows::BLOCK_LEN;
use super::selected_rows::{SelectedRows, write_selected_rows};
#[cfg(verus_only)]
use crate::facts::row_bags::is_ascending;
#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::scan::page_encoding::{ValueEncoding, value_in_page};
#[cfg(verus_only)]
use crate::scan::stored_pages::{
    are_in_order, has_page_with, has_position, joined, page_with, stored_at,
};
#[cfg(verus_only)]
use crate::sql::value::Value;
#[cfg(verus_only)]
use arrow_array::ArrayRef;
use dispatch::UnaryError;
use parquet_engine::{PageBytes, StoredColumn};
#[cfg(verus_only)]
use planner::types::Type;
use vstd::prelude::*;

verus! {

/// Rows of a row group.
#[derive(Clone, Copy)]
pub enum RowsToRead<'a> {
    /// `count` rows from `first_row` on.
    From { first_row: u32, count: usize },
    /// The rows at these positions.
    At(&'a [u32]),
}

impl RowsToRead<'_> {
    pub open spec fn len(&self) -> nat {
        match self {
            RowsToRead::From { count, .. } => *count as nat,
            RowsToRead::At(positions) => positions.len() as nat,
        }
    }

    pub open spec fn position(&self, i: int) -> int {
        match self {
            RowsToRead::From { first_row, .. } => first_row + i,
            RowsToRead::At(positions) => positions[i] as int,
        }
    }

    /// Whether each row comes after those before it.
    pub open spec fn are_in_order(&self) -> bool {
        match self {
            RowsToRead::From { .. } => true,
            RowsToRead::At(positions) => is_ascending(positions@),
        }
    }

    pub fn count(&self) -> (count: usize)
        ensures
            count == self.len(),
    {
        match self {
            RowsToRead::From { count, .. } => *count,
            RowsToRead::At(positions) => positions.len(),
        }
    }

    pub fn find_position(&self, i: usize) -> (position: u64)
        requires
            i < self.len(),
            i <= u32::MAX,
        ensures
            position == self.position(i as int),
    {
        match self {
            RowsToRead::From { first_row, .. } => *first_row as u64 + i as u64,
            RowsToRead::At(positions) => positions[i] as u64,
        }
    }
}

/// Writes the rows of a new column, one part of a page after the other.
pub trait ColumnWriter {
    spec fn is_valid(&self) -> bool;

    spec fn row_count(&self) -> nat;

    /// How many rows there is room for.
    spec fn capacity(&self) -> nat;

    spec fn column_type(&self) -> Type;

    /// Whether it can write rows of this page.
    spec fn can_write(&self, page: OpenPage) -> bool;

    /// Whether the row at `i` that was written has this value.
    spec fn has_row(&self, i: int, value: Option<Value>) -> bool;

    /// Writes the next `count` rows of `page`.
    fn write_rows(&mut self, page: &mut OpenPage, count: usize) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_valid(),
            old(page).is_valid(),
            old(self).can_write(*old(page)),
            old(page).done() + count <= old(page).page().row_count(),
            old(self).row_count() + count <= old(self).capacity(),
        ensures
            result is Ok ==> {
                &&& final(page).is_valid()
                &&& final(page).has_same_page(*old(page))
                &&& final(page).done() == old(page).done() + count
                &&& final(self).is_valid()
                &&& final(self).row_count() == old(self).row_count() + count
                &&& final(self).capacity() == old(self).capacity()
                &&& final(self).column_type() == old(self).column_type()
                &&& forall|other: OpenPage| #[trigger]
                    old(self).can_write(other) ==> final(self).can_write(other)
                &&& forall|i: int, value: Option<Value>|
                    0 <= i < old(self).row_count() && old(self).has_row(i, value)
                        ==> #[trigger] final(self).has_row(i, value)
                &&& forall|i: int|
                    0 <= i < count ==> final(self).has_row(
                        old(self).row_count() + i,
                        #[trigger] old(page).value(old(self).column_type(), old(page).done() + i),
                    )
            },
    ;

    /// Whether `pick_rows` can find the rows of `page` that are at `picked` in the row group, and
    /// takes less time for them than reading a block after the other.
    fn can_pick_rows(&self, page: &OpenPage, picked: &[u32]) -> bool
        requires
            self.is_valid(),
            page.is_valid(),
            0 < picked.len(),
            is_ascending(picked@),
    ;

    /// Writes the rows of `page` that are at `picked` in the row group, without going through blocks
    /// of rows. The next row is the first of these. Fails if `can_pick_rows` is false.
    fn pick_rows(
        &mut self,
        allocator: &mut SlabAllocator,
        page: &mut OpenPage,
        picked: &[u32],
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_valid(),
            old(page).is_valid(),
            old(self).can_write(*old(page)),
            0 < picked.len(),
            is_ascending(picked@),
            old(page).done() + (picked[picked.len() - 1] - picked[0]) < old(
                page,
            ).page().row_count(),
            old(self).row_count() + picked.len() <= old(self).capacity(),
        ensures
            result is Ok ==> {
                &&& is_past_picked_rows(*final(page), *old(page), picked@)
                &&& final(self).is_valid()
                &&& final(self).row_count() == old(self).row_count() + picked.len()
                &&& final(self).capacity() == old(self).capacity()
                &&& final(self).column_type() == old(self).column_type()
                &&& forall|other: OpenPage| #[trigger]
                    old(self).can_write(other) ==> final(self).can_write(other)
                &&& forall|i: int, value: Option<Value>|
                    0 <= i < old(self).row_count() && old(self).has_row(i, value)
                        ==> #[trigger] final(self).has_row(i, value)
                &&& forall|i: int|
                    0 <= i < picked.len() ==> final(self).has_row(
                        old(self).row_count() + i,
                        old(page).value(
                            old(self).column_type(),
                            old(page).done() + (#[trigger] picked[i] - picked[0]),
                        ),
                    )
            },
    ;

    /// Memory that holds the values of a block while some of them are picked.
    type Block;

    fn create_block() -> Self::Block;

    /// Reads the block of rows of `page` that starts with the next one, and writes those that are
    /// at `picked` in the row group. The next one is the first of these.
    fn write_picked_rows(
        &mut self,
        allocator: &mut SlabAllocator,
        page: &mut OpenPage,
        picked: &[u32],
        block: &mut Self::Block,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_valid(),
            old(page).is_valid(),
            old(self).can_write(*old(page)),
            0 < picked.len(),
            is_ascending(picked@),
            picked[picked.len() - 1] - picked[0] < BLOCK_LEN,
            old(page).done() + (picked[picked.len() - 1] - picked[0]) < old(
                page,
            ).page().row_count(),
            old(self).row_count() + picked.len() <= old(self).capacity(),
        ensures
            result is Ok ==> {
                &&& is_past_picked_rows(*final(page), *old(page), picked@)
                &&& final(self).is_valid()
                &&& final(self).row_count() == old(self).row_count() + picked.len()
                &&& final(self).capacity() == old(self).capacity()
                &&& final(self).column_type() == old(self).column_type()
                &&& forall|other: OpenPage| #[trigger]
                    old(self).can_write(other) ==> final(self).can_write(other)
                &&& forall|i: int, value: Option<Value>|
                    0 <= i < old(self).row_count() && old(self).has_row(i, value)
                        ==> #[trigger] final(self).has_row(i, value)
                &&& forall|i: int|
                    0 <= i < picked.len() ==> final(self).has_row(
                        old(self).row_count() + i,
                        old(page).value(
                            old(self).column_type(),
                            old(page).done() + (#[trigger] picked[i] - picked[0]),
                        ),
                    )
            },
    ;
}

/// Whether `page` went past the last of the rows at `picked`. It was at the first one before.
pub open spec fn is_past_picked_rows(page: OpenPage, before: OpenPage, picked: Seq<u32>) -> bool {
    &&& page.is_valid()
    &&& page.has_same_page(before)
    &&& page.done() == before.done() + (picked[picked.len() - 1] - picked[0]) + 1
}

/// Whether `writer` got the rows of `page` that are at `picked`, after what it had `before`. The
/// page was at the first one.
pub open spec fn has_picked_rows<W: ColumnWriter>(
    writer: W,
    before: W,
    page: OpenPage,
    picked: Seq<u32>,
) -> bool {
    &&& writer.is_valid()
    &&& writer.row_count() == before.row_count() + picked.len()
    &&& writer.capacity() == before.capacity()
    &&& writer.column_type() == before.column_type()
    &&& forall|other: OpenPage| #[trigger] before.can_write(other) ==> writer.can_write(other)
    &&& forall|i: int, value: Option<Value>|
        0 <= i < before.row_count() && before.has_row(i, value) ==> #[trigger] writer.has_row(
            i,
            value,
        )
    &&& forall|i: int|
        0 <= i < picked.len() ==> writer.has_row(
            before.row_count() + i,
            page.value(
                before.column_type(),
                page.done() + (#[trigger] picked[i] - picked[0]),
            ),
        )
}

/// The page of a column that was read last. The next range often has the rows after those.
pub struct LastPage {
    open: Option<OpenPage>,
}

impl LastPage {
    pub closed spec fn is_closed(&self) -> bool {
        self.open is None
    }

    pub proof fn a_closed_page_is_valid(&self, dictionary: Option<Seq<u8>>)
        requires
            self.is_closed(),
        ensures
            self.is_valid(dictionary),
    {
    }

    /// Whether the page belongs to a column whose dictionary has these bytes.
    pub closed spec fn is_valid(&self, dictionary: Option<Seq<u8>>) -> bool {
        self.open matches Some(open) ==> {
            &&& open.is_valid()
            &&& open.encoding() matches ValueEncoding::Dictionary(bytes) ==> dictionary == Some(
                bytes,
            )
        }
    }

    pub fn create() -> (page: Self)
        ensures
            page.is_closed(),
    {
        LastPage { open: None }
    }

    /// Goes to the row at `row` of the page at `i`.
    fn go_to(
        &mut self,
        allocator: &mut SlabAllocator,
        stored: StoredColumn<'_>,
        i: usize,
        row: usize,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_valid(dictionary_bytes_of(stored)),
            i < stored.pages().len(),
            row < stored.pages()[i as int].row_count(),
        ensures
            result is Ok ==> {
                &&& final(self).is_valid(dictionary_bytes_of(stored))
                &&& final(self).open matches Some(open) && is_page_at(open, stored, i as int)
                    && open.done() == row
            },
    {
        let pages = stored.pages();
        let page = &pages[i];
        let max_level = stored.max_definition_level();
        let physical_type = stored.physical_type();
        let can_go_on = match &self.open {
            Some(open) => open.can_go_on(page, max_level, physical_type, row),
            None => false,
        };
        if !can_go_on {
            if matches!(page.bytes(), PageBytes::Dictionary(_))
                && stored.dictionary_page().is_none() {
                return Err(create_error("a dictionary is missing"));
            }
            let ghost dictionary = match stored.dictionary_page() {
                Some(page) => joined(page.buffers@),
                None => Seq::empty(),
            };
            let open = OpenPage::new(
                allocator,
                page,
                max_level,
                physical_type,
                Ghost(dictionary),
            )?;
            self.open = Some(open);
        }
        let Some(open) = &mut self.open else {
            return Err(create_error("a page was not opened"));
        };
        proof {
            open.is_encoded_as_page();
        }
        let done = open.count_done();
        open.skip(row - done)?;
        Ok(())
    }

    /// Writes the rows with `writer`. Fails if `rows` go back to an earlier page, or if a page is
    /// missing.
    pub fn read_rows<W: ColumnWriter>(
        &mut self,
        allocator: &mut SlabAllocator,
        stored: StoredColumn<'_>,
        rows: RowsToRead<'_>,
        writer: &mut W,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_valid(dictionary_bytes_of(stored)),
            rows.len() <= u32::MAX,
            rows.are_in_order(),
            old(writer).is_valid(),
            old(writer).row_count() == 0,
            old(writer).capacity() == rows.len(),
            forall|page: OpenPage, i: int|
                0 <= i < stored.pages().len() && #[trigger] is_page_at(page, stored, i)
                    ==> old(writer).can_write(page),
        ensures
            result is Ok ==> {
                &&& final(self).is_valid(dictionary_bytes_of(stored))
                &&& final(writer).is_valid()
                &&& final(writer).column_type() == old(writer).column_type()
                &&& final(writer).row_count() == rows.len()
                &&& forall|i: int|
                    0 <= i < rows.len() ==> final(writer).has_row(
                        i,
                        stored_at(
                            stored,
                            old(writer).column_type(),
                            #[trigger] rows.position(i),
                        ),
                    )
            },
    {
        hide(stored_at);
        let ghost column_type = writer.column_type();
        let pages = stored.pages();
        let row_count = rows.count();
        let mut done = 0;
        let mut i = 0;
        while done < row_count
            invariant
                self.is_valid(dictionary_bytes_of(stored)),
                pages == stored.pages(),
                are_in_order(pages@),
                i <= pages.len(),
                done <= row_count == rows.len() <= u32::MAX,
                rows.are_in_order(),
                writer.is_valid(),
                writer.row_count() == done,
                writer.capacity() == row_count,
                writer.column_type() == column_type,
                column_type == old(writer).column_type(),
                forall|page: OpenPage, i: int|
                    0 <= i < stored.pages().len() && #[trigger] is_page_at(page, stored, i)
                        ==> writer.can_write(page),
                forall|k: int|
                    0 <= k < done ==> writer.has_row(
                        k,
                        stored_at(stored, column_type, #[trigger] rows.position(k)),
                    ),
            decreases row_count - done, pages.len() - i,
        {
            if i == pages.len() {
                return Err(create_error("a page is missing"));
            }
            let position = rows.find_position(done);
            let page_start = pages[i].first_row() as u64;
            let page_rows = pages[i].row_count() as u64;
            if position < page_start {
                return Err(create_error("a page is missing"));
            }
            if position - page_start >= page_rows {
                i += 1;
                continue ;
            }
            let ghost before = done;
            let ghost written = *writer;
            done = self.write_rows_of_page(allocator, stored, i, rows, done, writer)?;
            proof {
                assert forall|k: int| 0 <= k < done implies writer.has_row(
                    k,
                    stored_at(stored, column_type, #[trigger] rows.position(k)),
                ) by {
                    let value = stored_at(stored, column_type, rows.position(k));
                    if k < before {
                        assert(written.has_row(k, value));
                    } else {
                        assert(writer.has_row(written.row_count() + (k - before), value));
                    }
                }
            }
        }
        Ok(())
    }

    /// Writes those of `rows` that the page at `i` has, from the one at `start` on, which it has.
    /// Returns how many of the rows are done then.
    fn write_rows_of_page<W: ColumnWriter>(
        &mut self,
        allocator: &mut SlabAllocator,
        stored: StoredColumn<'_>,
        i: usize,
        rows: RowsToRead<'_>,
        start: usize,
        writer: &mut W,
    ) -> (result: Result<usize, UnaryError>)
        requires
            old(self).is_valid(dictionary_bytes_of(stored)),
            i < stored.pages().len(),
            are_in_order(stored.pages()@),
            start < rows.len() <= u32::MAX,
            rows.are_in_order(),
            stored.pages()[i as int].first_row() <= rows.position(start as int),
            rows.position(start as int) < stored.pages()[i as int].first_row()
                + stored.pages()[i as int].row_count(),
            old(writer).is_valid(),
            old(writer).row_count() + (rows.len() - start) <= old(writer).capacity(),
            forall|page: OpenPage, i: int|
                0 <= i < stored.pages().len() && #[trigger] is_page_at(page, stored, i)
                    ==> old(writer).can_write(page),
        ensures
            result matches Ok(done) ==> {
                &&& start < done <= rows.len()
                &&& final(self).is_valid(dictionary_bytes_of(stored))
                &&& final(writer).is_valid()
                &&& final(writer).column_type() == old(writer).column_type()
                &&& final(writer).row_count() == old(writer).row_count() + (done - start)
                &&& final(writer).capacity() == old(writer).capacity()
                &&& forall|page: OpenPage| #[trigger]
                    old(writer).can_write(page) ==> final(writer).can_write(page)
                &&& forall|k: int, value: Option<Value>|
                    0 <= k < old(writer).row_count() && old(writer).has_row(k, value)
                        ==> #[trigger] final(writer).has_row(k, value)
                &&& forall|k: int|
                    start <= k < done ==> final(writer).has_row(
                        old(writer).row_count() + (k - start),
                        stored_at(stored, old(writer).column_type(), #[trigger] rows.position(k)),
                    )
            },
    {
        hide(stored_at);
        let page_start = stored.pages()[i].first_row();
        let row = (rows.find_position(start) - page_start as u64) as usize;
        self.go_to(allocator, stored, i, row)?;
        let Some(open) = &mut self.open else {
            return Err(create_error("a page was not opened"));
        };
        let ghost page = *open;
        let ghost column_type = writer.column_type();
        proof {
            assert forall|other: OpenPage|
                other.is_valid() && #[trigger] other.has_same_page(page) implies writer.can_write(
                other,
            ) by {
                assert(is_page_at(other, stored, i as int));
            }
        }
        let done = write_rows_of_open_page(allocator, open, page_start, rows, start, writer)?;
        proof {
            assert forall|k: int| start <= k < done implies #[trigger] stored_at(
                stored,
                column_type,
                rows.position(k),
            ) == page.value(column_type, rows.position(k) - page_start) by {
                a_page_has_its_values(
                    page,
                    stored,
                    i as int,
                    column_type,
                    rows.position(k) - page_start,
                );
            }
        }
        Ok(done)
    }

    /// Gives the memory of a page back that has no more rows to read.
    pub fn close_finished(&mut self)
        ensures
            forall|dictionary: Option<Seq<u8>>| #[trigger]
                old(self).is_valid(dictionary) ==> final(self).is_valid(dictionary),
    {
        let has_rows_left = match &self.open {
            Some(open) => open.has_rows_left(),
            None => false,
        };
        if !has_rows_left {
            self.open = None;
        }
    }
}

/// Writes those of `rows` that `open` has, from the one at `start` on, which is the next one of the
/// page. The page starts with the row at `page_start`. Returns how many of the rows are done then.
fn write_rows_of_open_page<W: ColumnWriter>(
    allocator: &mut SlabAllocator,
    open: &mut OpenPage,
    page_start: u32,
    rows: RowsToRead<'_>,
    start: usize,
    writer: &mut W,
) -> (result: Result<usize, UnaryError>)
    requires
        old(open).is_valid(),
        start < rows.len(),
        rows.are_in_order(),
        rows.position(start as int) == page_start + old(open).done(),
        old(open).done() < old(open).page().row_count(),
        old(writer).is_valid(),
        old(writer).row_count() + (rows.len() - start) <= old(writer).capacity(),
        forall|page: OpenPage|
            page.is_valid() && #[trigger] page.has_same_page(*old(open)) ==> old(writer).can_write(
                page,
            ),
    ensures
        result matches Ok(done) ==> {
            &&& start < done <= rows.len()
            &&& final(open).is_valid()
            &&& final(open).has_same_page(*old(open))
            &&& final(writer).is_valid()
            &&& final(writer).column_type() == old(writer).column_type()
            &&& final(writer).row_count() == old(writer).row_count() + (done - start)
            &&& final(writer).capacity() == old(writer).capacity()
            &&& forall|page: OpenPage| #[trigger]
                old(writer).can_write(page) ==> final(writer).can_write(page)
            &&& forall|k: int, value: Option<Value>|
                0 <= k < old(writer).row_count() && old(writer).has_row(k, value)
                    ==> #[trigger] final(writer).has_row(k, value)
            &&& forall|k: int|
                start <= k < done ==> {
                    let row = #[trigger] rows.position(k) - page_start;
                    &&& 0 <= row < old(open).page().row_count()
                    &&& final(writer).has_row(
                        old(writer).row_count() + (k - start),
                        old(open).value(old(writer).column_type(), row),
                    )
                }
        },
{
    let ghost page = *open;
    let ghost written = *writer;
    let ghost column_type = writer.column_type();
    match rows {
        RowsToRead::From { count, .. } => {
            let rows_left = open.count_rows() - open.count_done();
            let next = if count - start < rows_left {
                count - start
            } else {
                rows_left
            };
            proof {
                assert(page.has_same_page(page));
            }
            writer.write_rows(open, next)?;
            proof {
                assert forall|k: int| start <= k < start + next implies writer.has_row(
                    written.row_count() + (k - start),
                    page.value(column_type, #[trigger] rows.position(k) - page_start),
                ) by {
                    let row = page.done() + (k - start);
                    assert(rows.position(k) - page_start == row);
                    assert(writer.has_row(
                        written.row_count() + (k - start),
                        page.value(column_type, row),
                    ));
                }
            }
            Ok(start + next)
        },
        RowsToRead::At(positions) => {
            let selected = SelectedRows { positions, page_start };
            let done = write_selected_rows(allocator, open, selected, start, writer)?;
            proof {
                assert forall|k: int| start <= k < done implies {
                    let row = #[trigger] rows.position(k) - page_start;
                    &&& 0 <= row < page.page().row_count()
                    &&& writer.has_row(
                        written.row_count() + (k - start),
                        page.value(column_type, row),
                    )
                } by {
                    assert(selected.row(k) == rows.position(k) - page_start);
                }
            }
            Ok(done)
        },
    }
}

/// Whether `page` is the one at `i` of the column.
pub open spec fn is_page_at(page: OpenPage, stored: StoredColumn<'_>, i: int) -> bool {
    &&& page.is_valid()
    &&& page.page() == *stored.pages()[i]
    &&& page.max_level() == stored.max_definition_level()
    &&& page.physical_type() == stored.physical_type()
    &&& page.encoding() matches ValueEncoding::Dictionary(bytes) ==> dictionary_bytes_of(stored)
        == Some(bytes)
}

/// The bytes of the dictionary of the column, if it has one.
pub open spec fn dictionary_bytes_of(stored: StoredColumn<'_>) -> Option<Seq<u8>> {
    match stored.dictionary_page() {
        Some(page) => Some(joined(page.buffers@)),
        None => None,
    }
}

proof fn a_page_has_its_values(
    page: OpenPage,
    stored: StoredColumn<'_>,
    i: int,
    column_type: Type,
    row: int,
)
    requires
        are_in_order(stored.pages()@),
        0 <= i < stored.pages().len(),
        0 <= row < stored.pages()[i].row_count(),
        is_page_at(page, stored, i),
    ensures
        page.value(column_type, row) == stored_at(
            stored,
            column_type,
            stored.pages()[i].first_row() + row,
        ),
{
    hide(value_in_page);
    page.is_encoded_as_page();
    let position = stored.pages()[i].first_row() + row;
    assert(has_position(*stored.pages()[i], position));
    no_other_page_has(stored, i, position);
}

/// Whether `values` are what `stored` has in `rows`.
pub open spec fn has_stored_values(
    values: ArrayRef,
    stored: StoredColumn<'_>,
    column_type: Type,
    rows: RowsToRead<'_>,
) -> bool {
    &&& values.values().len() == rows.len()
    &&& values.column_type() == column_type
    &&& forall|i: int|
        0 <= i < rows.len() ==> stored_at(stored, column_type, #[trigger] rows.position(i)) == Some(
            values.values()[i],
        )
}

/// No other page has the row.
pub proof fn no_other_page_has(stored: StoredColumn<'_>, i: int, position: int)
    requires
        are_in_order(stored.pages()@),
        0 <= i < stored.pages().len(),
        has_position(*stored.pages()[i], position),
    ensures
        has_page_with(stored, position),
        page_with(stored, position) == *stored.pages()[i],
{
    let found = choose|i: int|
        0 <= i < stored.pages().len() && #[trigger] has_position(*stored.pages()[i], position);
    assert(found == i);
}

} // verus!
