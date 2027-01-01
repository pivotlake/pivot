//! Finds out which rows have an object whose fields are stored apart. A row can have one even if
//! none of these fields has a value in it. The levels of a column inside of the object say that.

use super::column_readers::DecoderMemory;
use super::columns::RowsToRead;
#[cfg(verus_only)]
use super::columns::no_other_page_has;
#[cfg(verus_only)]
use super::open_page::joined_bytes_of;
use super::open_page::split_levels;
#[cfg(verus_only)]
use super::picked_rows::BLOCK_LEN;
use super::picked_rows::append_picked_bits;
use super::selected_rows::{NextRows, find_next_rows};
#[cfg(verus_only)]
use crate::facts::row_bags::positions_are_apart;
#[cfg(verus_only)]
use crate::pipeline::bitmaps::is_bit_set;
#[cfg(verus_only)]
use crate::pipeline::new_column::MAX_NEW_ROWS;
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::{SlabAllocator, create_slab_column};
#[cfg(verus_only)]
use crate::pipeline::ring_memory::{SlabValues, group_ring_memory};
#[cfg(verus_only)]
use crate::scan::decoding::marks::zero_has_no_marks;
use crate::scan::decoding::marks::{MarkedLevels, read_marks};
use crate::scan::decoding::page_parts::count_bits;
use crate::scan::decoding::runs::{RunReader, fill_places};
use crate::scan::decoding::split_bytes::SplitBytes;
#[cfg(verus_only)]
use crate::scan::page_encoding::{after, level_in_page, page_levels};
use crate::scan::stored_pages::is_same_page;
#[cfg(verus_only)]
use crate::scan::stored_pages::{are_in_order, has_position, joined};
#[cfg(verus_only)]
use crate::scan::stored_variants::has_object;
use dispatch::UnaryError;
use dispatch::arrays::{BitmapBuilder, SlabColumn};
use parquet_engine::{ObjectPresence, PageBytes, StoredPage};
use std::sync::Arc;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

broadcast use group_ring_memory;

/// A page of a column inside of an object, with a bit for each row that is set if the row has the
/// object.
struct MarkedPage {
    page: Arc<StoredPage>,
    max_level: u16,
    /// A row with the object has at least this level.
    object_level: u16,
    marks: SlabColumn<u8>,
}

impl MarkedPage {
    /// Whether the row has the object. `None` if the page does not say.
    spec fn has_object(&self, row: int) -> Option<bool> {
        match joined_bytes_of(self.page.bytes()) {
            Some(bytes) => match level_in_page(bytes, self.max_level as nat, row as nat) {
                Some(level) => Some(level >= self.object_level),
                None => None,
            },
            None => None,
        }
    }

    spec fn is_valid(&self) -> bool {
        &&& self.page.row_count() <= 8 * self.marks.values().len()
        &&& forall|row: int|
            0 <= row < self.page.row_count() ==> self.has_object(row) == Some(
                #[trigger] is_bit_set(self.marks.values(), row),
            )
    }

    fn new(
        allocator: &mut SlabAllocator,
        page: &Arc<StoredPage>,
        max_level: u16,
        object_level: u16,
    ) -> (result: Result<Self, UnaryError>)
        ensures
            result matches Ok(marked) ==> {
                &&& marked.is_valid()
                &&& *marked.page == **page
                &&& marked.max_level == max_level
                &&& marked.object_level == object_level
            },
    {
        if max_level == 0 {
            return Err(create_error("a column inside of an object has no levels"));
        }
        let buffers = match page.bytes() {
            PageBytes::Plain(buffers)
            | PageBytes::Dictionary(buffers)
            | PageBytes::DeltaBinaryPacked(buffers)
            | PageBytes::DeltaLengthByteArray(buffers)
            | PageBytes::Rle(buffers) => buffers,
            PageBytes::OtherEncoding | PageBytes::Skipped => {
                return Err(create_error("the levels of a page cannot be read"));
            },
        };
        proof {
            assert(after(joined(buffers@), 0) =~= joined(buffers@));
        }
        let (level_bytes, _) = split_levels(&SplitBytes::new(buffers, 0), max_level)?;
        let row_count = page.row_count() as usize;
        let byte_count = row_count / 8 + 1;
        let mut column = create_slab_column(allocator, byte_count)?;
        let marks = column.spare_mut(byte_count);
        fill_places(marks, 0);
        proof {
            assert forall|bit: int| 0 <= bit < 8 * marks@.len() implies !#[trigger] is_bit_set(
                marks@,
                bit,
            ) by {
                assert(marks@[bit / 8] == 0);
                zero_has_no_marks(bit % 8);
            }
        }
        let mut reader = RunReader::new(&level_bytes, count_bits(max_level));
        let marked = MarkedLevels::AtLeast(object_level as u32);
        read_marks(&mut reader, &level_bytes, marked, marks, 0, row_count)?;
        let ghost marks = marks@;
        proof {
            assert(column.values() =~= marks);
        }
        Ok(MarkedPage { page: page.clone(), max_level, object_level, marks: column })
    }

    /// Adds the bits of those of `rows` that the page has, from the one at `start` on, which it
    /// has. Some that it has can be left out. Returns how many of the rows are done then.
    fn append_marks(&self, rows: RowsToRead<'_>, start: usize, bits: &mut BitmapBuilder) -> (done:
        usize)
        requires
            self.is_valid(),
            start < rows.len() <= u32::MAX,
            rows.are_in_order(),
            has_position(*self.page, rows.position(start as int)),
            old(bits).values().len() + (rows.len() - start) <= old(bits).capacity(),
        ensures
            start < done <= rows.len(),
            final(bits).capacity() == old(bits).capacity(),
            final(bits).values().len() == old(bits).values().len() + (done - start),
            forall|k: int|
                0 <= k < old(bits).values().len() ==> #[trigger] final(bits).values()[k] == old(
                    bits,
                ).values()[k],
            forall|k: int|
                start <= k < done ==> {
                    &&& has_position(*self.page, #[trigger] rows.position(k))
                    &&& final(bits).values()[old(bits).values().len() + (k - start)] == is_bit_set(
                        self.marks.values(),
                        rows.position(k) - self.page.first_row(),
                    )
                },
    {
        let first = (rows.find_position(start) - self.page.first_row() as u64) as usize;
        let rows_left = self.page.row_count() as usize - first;
        let marks = self.marks.as_slice();
        match rows {
            RowsToRead::From { count, .. } => {
                let next = if count - start < rows_left {
                    count - start
                } else {
                    rows_left
                };
                bits.append_bits(marks, first, next);
                start + next
            },
            RowsToRead::At(positions) => match find_next_rows(positions, start, rows_left, 1) {
                NextRows::Neighbors(next) => {
                    bits.append_bits(marks, first, next);
                    proof {
                        assert forall|k: int| start <= k < start + next implies #[trigger]
                            rows.position(k) == rows.position(start as int) + (k - start) by {
                            assert(positions[start + (k - start)] == positions[k]);
                        }
                    }
                    start + next
                },
                NextRows::Block(next) => {
                    let picked = slice_subrange(positions, start, start + next);
                    proof {
                        positions_are_apart(positions@, start as int, start + next - 1);
                        assert forall|k: int| start <= k < start + next implies {
                            &&& #[trigger] rows.position(k) == picked[k - start]
                            &&& rows.position(start as int) <= rows.position(k)
                            &&& rows.position(k) <= rows.position(start + next - 1)
                        } by {
                            positions_are_apart(positions@, start as int, k);
                            positions_are_apart(positions@, k, start + next - 1);
                        }
                        assert(picked[next - 1] == positions[start + next - 1]);
                    }
                    append_picked_bits(bits, marks, first, picked);
                    start + next
                },
            },
        }
    }
}

/// The page that was used last. The next range often has the rows after those.
pub struct KeptObjectRows {
    last: Option<MarkedPage>,
}

impl KeptObjectRows {
    pub closed spec fn is_valid(&self) -> bool {
        self.last matches Some(page) ==> page.is_valid()
    }

    pub fn create() -> (kept: Self)
        ensures
            kept.is_valid(),
    {
        KeptObjectRows { last: None }
    }

    /// The page at `i` of the column.
    fn open_page(
        &mut self,
        allocator: &mut SlabAllocator,
        presence: &ObjectPresence<'_>,
        i: usize,
    ) -> (result: Result<&MarkedPage, UnaryError>)
        requires
            old(self).is_valid(),
            i < presence.column.pages().len(),
        ensures
            result matches Ok(marked) ==> {
                &&& final(self).is_valid()
                &&& marked.is_valid()
                &&& *marked.page == *presence.column.pages()[i as int]
                &&& marked.max_level == presence.column.max_definition_level()
                &&& marked.object_level == presence.level
            },
    {
        let page = &presence.column.pages()[i];
        let max_level = presence.column.max_definition_level();
        let is_open = match &self.last {
            Some(last) => is_same_page(&last.page, page) && last.max_level == max_level
                && last.object_level == presence.level,
            None => false,
        };
        if !is_open {
            self.last = Some(MarkedPage::new(allocator, page, max_level, presence.level)?);
        }
        match &self.last {
            Some(last) => Ok(last),
            None => Err(create_error("a page was not opened")),
        }
    }

    /// A bit for each of `rows`, which is set if the row has an object. Fails if a page is missing.
    pub fn read(
        &mut self,
        memory: &mut DecoderMemory,
        presence: &ObjectPresence<'_>,
        rows: RowsToRead<'_>,
    ) -> (result: Result<BitmapBuilder, UnaryError>)
        requires
            old(self).is_valid(),
            rows.len() <= MAX_NEW_ROWS,
            rows.are_in_order(),
        ensures
            result matches Ok(bits) ==> {
                &&& final(self).is_valid()
                &&& bits.values().len() == rows.len()
                &&& forall|k: int|
                    0 <= k < rows.len() ==> has_object(*presence, #[trigger] rows.position(k))
                        == Some(bits.values()[k])
            },
    {
        let pages = presence.column.pages();
        let row_count = rows.count();
        if presence.column.dictionary_page().is_none() {
            check_no_page_needs_dictionary(pages)?;
        }
        let mut bits = BitmapBuilder::with_capacity(&mut memory.batches, row_count);
        let mut done = 0;
        let mut i = 0;
        while done < row_count
            invariant
                self.is_valid(),
                pages == presence.column.pages(),
                are_in_order(pages@),
                presence.column.dictionary_page() is None ==> forall|i: int|
                    0 <= i < pages.len() ==> !((#[trigger] pages[i]).bytes() is Dictionary),
                i <= pages.len(),
                done <= row_count == rows.len() <= MAX_NEW_ROWS,
                rows.are_in_order(),
                bits.values().len() == done,
                bits.capacity() == row_count,
                forall|k: int|
                    0 <= k < done ==> has_object(*presence, #[trigger] rows.position(k)) == Some(
                        bits.values()[k],
                    ),
            decreases row_count - done, pages.len() - i,
        {
            if i == pages.len() {
                return Err(create_error("a page is missing"));
            }
            let position = rows.find_position(done);
            let page_start = pages[i].first_row() as u64;
            if position < page_start {
                return Err(create_error("a page is missing"));
            }
            if position - page_start >= pages[i].row_count() as u64 {
                i += 1;
                continue ;
            }
            let ghost earlier = bits.values();
            let start = done;
            let page = self.open_page(&mut memory.pages, presence, i)?;
            done = page.append_marks(rows, start, &mut bits);
            proof {
                assert forall|k: int| 0 <= k < done implies has_object(
                    *presence,
                    #[trigger] rows.position(k),
                ) == Some(bits.values()[k]) by {
                    if k < start {
                        assert(bits.values()[k] == earlier[k]);
                    } else {
                        no_other_page_has(presence.column, i as int, rows.position(k));
                        assert(bits.values()[earlier.len() + (k - start)] == bits.values()[k]);
                    }
                }
            }
        }
        self.close_finished(rows);
        Ok(bits)
    }

    /// Gives the memory of a page back that has no rows after those of `rows`.
    fn close_finished(&mut self, rows: RowsToRead<'_>)
        requires
            rows.len() <= u32::MAX,
        ensures
            old(self).is_valid() ==> final(self).is_valid(),
    {
        let row_count = rows.count();
        let is_finished = match &self.last {
            Some(last) => {
                let page_end = last.page.first_row() as u64 + last.page.row_count() as u64;
                row_count > 0 && rows.find_position(row_count - 1) + 1 >= page_end
            },
            None => false,
        };
        if is_finished {
            self.last = None;
        }
    }
}

/// Fails if the values of a page are in a dictionary.
fn check_no_page_needs_dictionary(pages: &[Arc<StoredPage>]) -> (result: Result<(), UnaryError>)
    ensures
        result is Ok ==> forall|i: int|
            0 <= i < pages.len() ==> !((#[trigger] pages[i]).bytes() is Dictionary),
{
    for i in 0..pages.len()
        invariant
            forall|k: int| 0 <= k < i ==> !((#[trigger] pages[k]).bytes() is Dictionary),
    {
        if matches!(pages[i].bytes(), PageBytes::Dictionary(_)) {
            return Err(create_error("a dictionary is missing"));
        }
    }
    Ok(())
}

} // verus!
