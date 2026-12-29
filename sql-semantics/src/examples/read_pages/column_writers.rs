//! Writes what the pages of a column have into the memory of a new one.

use super::columns::ColumnWriter;
#[cfg(verus_only)]
use super::columns::is_past_picked_rows;
use super::dictionaries::OpenDictionary;
#[cfg(verus_only)]
use super::held_values::ValueInColumn;
use super::open_page::OpenPage;
#[cfg(verus_only)]
use super::open_page::is_row;
use super::page_values::HeldValue;
#[cfg(verus_only)]
use super::page_values::StoredAs;
use super::picked_rows::{BLOCK_LEN, FEW_IN_BLOCK, append_picked_bits, pick_from_block};
use super::row_marks::RowMarks;
use super::selected_rows::count_in_block;
#[cfg(verus_only)]
use super::selected_rows::positions_are_apart;
#[cfg(verus_only)]
use super::value_reader::is_dictionary_of;
#[cfg(verus_only)]
use crate::facts::row_bags::is_ascending;
#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
use crate::pipeline::new_column::create_boolean_column;
#[cfg(verus_only)]
use crate::pipeline::new_column::{MAX_NEW_ROWS, has_mark};
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::{SlabAllocator, create_slab_column};
#[cfg(verus_only)]
use crate::pipeline::ring_memory::{SlabValues, group_ring_memory};
#[cfg(verus_only)]
use crate::pipeline::views::bytes_of_buffers;
#[cfg(verus_only)]
use crate::scan::decoding::texts::{has_buffers_of, keeps_buffers};
use crate::scan::decoding::value_tables::ValueTable;
#[cfg(verus_only)]
use crate::scan::page_encoding::ValueEncoding;
use crate::sql::value::Value;
use arrow_array::ArrayRef;
use bytes::Bytes;
use dispatch::UnaryError;
use dispatch::arrays::{BitmapBuilder, SlabColumn};
use parquet_engine::PhysicalType;
use planner::types::Type;
use vstd::prelude::*;
use vstd::slice::slice_subrange;
#[cfg(verus_only)]
use vstd::utf8::valid_utf8;

verus! {

broadcast use group_ring_memory;

/// Writes a column of numbers or texts.
#[verifier::reject_recursive_types(T)]
pub struct ValueWriter<'a, T: HeldValue> {
    column_type: &'a Type,
    dictionary: Option<&'a ValueTable<T>>,
    values: SlabColumn<T>,
    marks: RowMarks,
    /// The pages that have the longer texts.
    buffers: Vec<Bytes>,
    physical_type: Ghost<PhysicalType>,
    /// The bytes that the dictionary was read from.
    dictionary_bytes: Ghost<Seq<u8>>,
}

impl<'a, T: HeldValue> ColumnWriter for ValueWriter<'a, T> {
    closed spec fn is_valid(&self) -> bool {
        &&& T::is_for(*self.column_type)
        &&& self.marks.is_valid()
        &&& self.marks.row_count() == self.values.values().len()
        &&& self.marks.capacity() == self.values.capacity()
        &&& self.dictionary matches Some(dictionary) ==> {
            &&& dictionary.is_valid()
            &&& is_dictionary_of(
                dictionary.values(),
                self.dictionary_bytes@,
                StoredAs { physical_type: self.physical_type@, column_type: self.column_type },
                bytes_of_buffers(self.buffers@),
            )
        }
    }

    closed spec fn row_count(&self) -> nat {
        self.values.values().len()
    }

    closed spec fn capacity(&self) -> nat {
        self.marks.capacity()
    }

    closed spec fn column_type(&self) -> Type {
        *self.column_type
    }

    closed spec fn can_write(&self, page: OpenPage) -> bool {
        &&& page.max_level() == self.marks.max_level()
        &&& page.physical_type() == self.physical_type@
        &&& page.encoding() matches ValueEncoding::Dictionary(bytes) ==> bytes
            == self.dictionary_bytes@
    }

    closed spec fn has_row(&self, i: int, value: Option<Value>) -> bool {
        is_row(
            self.values.values()[i],
            self.marks.has_value(i),
            value,
            *self.column_type,
            bytes_of_buffers(self.buffers@),
        )
    }

    fn write_rows(&mut self, page: &mut OpenPage, count: usize) -> Result<(), UnaryError> {
        let first = page.count_done();
        let ghost before = *self;
        let ghost buffers_before = bytes_of_buffers(self.buffers@);
        let ghost page_before = *page;
        proof {
            T::can_be_any_bits();
        }
        let places = self.values.spare_mut(count);
        page.read(self.column_type, self.dictionary, places, &mut self.buffers)?;
        let ghost read = places@;
        self.marks.append(page, first, count);
        proof {
            let buffers = bytes_of_buffers(self.buffers@);
            let more = buffers.skip(buffers_before.len() as int);
            assert(buffers =~= buffers_before + more);
            assert(self.values.values() == before.values.values() + read);
            assert forall|i: int, value: Option<Value>|
                0 <= i < before.row_count() && before.has_row(i, value) implies
                #[trigger] self.has_row(i, value) by {
                before.values.values()[i].stays_with_more_buffers(buffers_before, more);
            }
            assert forall|i: int| 0 <= i < count implies self.has_row(
                before.row_count() + i,
                #[trigger] page_before.value(*self.column_type, page_before.done() + i),
            ) by {
                assert(self.values.values()[before.row_count() + i] == read[i]);
                assert(self.marks.has_value(before.row_count() + i) == page_before.has_value(
                    page_before.done() + i,
                ));
            }
            self.keeps_dictionary(before, more);
        }
        Ok(())
    }

    fn can_pick_rows(&self, page: &OpenPage, picked: &[u32]) -> bool {
        page.can_pick::<T>(self.column_type, picked)
    }

    fn pick_rows(
        &mut self,
        _allocator: &mut SlabAllocator,
        page: &mut OpenPage,
        picked: &[u32],
    ) -> Result<(), UnaryError> {
        let ghost before = *self;
        let ghost buffers_before = bytes_of_buffers(self.buffers@);
        let ghost page_before = *page;
        proof {
            T::can_be_any_bits();
        }
        let places = self.values.spare_mut(picked.len());
        page.read_picked(self.column_type, self.dictionary, picked, places, &mut self.buffers)?;
        let ghost read = places@;
        self.marks.append_with_values(picked.len());
        proof {
            let buffers = bytes_of_buffers(self.buffers@);
            let more = buffers.skip(buffers_before.len() as int);
            assert(buffers =~= buffers_before + more);
            self.has_picked_rows(before, page_before, picked@, read, more);
        }
        Ok(())
    }

    type Block = [T; BLOCK_LEN];

    fn create_block() -> [T; BLOCK_LEN] {
        [T::create_zero();BLOCK_LEN]
    }

    fn write_picked_rows(
        &mut self,
        _allocator: &mut SlabAllocator,
        page: &mut OpenPage,
        picked: &[u32],
        block: &mut [T; BLOCK_LEN],
    ) -> Result<(), UnaryError> {
        let first = page.count_done();
        let ghost before = *self;
        let ghost buffers_before = bytes_of_buffers(self.buffers@);
        let ghost page_before = *page;
        proof {
            T::can_be_any_bits();
            positions_are_apart(picked@, 0, picked.len() - 1);
        }
        let places = self.values.spare_mut(picked.len());
        let block_len = (picked[picked.len() - 1] - picked[0]) as usize + 1;
        let (read, _) = block.split_at_mut(block_len);
        read_and_pick(
            page,
            self.column_type,
            self.dictionary,
            picked,
            read,
            places,
            &mut self.buffers,
        )?;
        self.marks.append_picked(page, first, picked);
        proof {
            let buffers = bytes_of_buffers(self.buffers@);
            let more = buffers.skip(buffers_before.len() as int);
            assert(buffers =~= buffers_before + more);
            self.has_picked_rows(before, page_before, picked@, places@, more);
        }
        Ok(())
    }
}

impl<'a, T: HeldValue> ValueWriter<'a, T> {
    /// If the values `read` were added for the rows of `page` at `picked`, the column has these
    /// rows, and those that it had `before`.
    proof fn has_picked_rows(
        &self,
        before: Self,
        page: OpenPage,
        picked: Seq<u32>,
        read: Seq<T>,
        more: Seq<Seq<u8>>,
    )
        requires
            before.is_valid(),
            self.dictionary == before.dictionary,
            self.column_type == before.column_type,
            self.physical_type == before.physical_type,
            self.dictionary_bytes == before.dictionary_bytes,
            bytes_of_buffers(self.buffers@) == bytes_of_buffers(before.buffers@) + more,
            self.values.values() == before.values.values() + read,
            self.values.capacity() == before.values.capacity(),
            self.marks.is_valid(),
            self.marks.capacity() == before.marks.capacity(),
            self.marks.max_level() == before.marks.max_level(),
            self.marks.row_count() == before.marks.row_count() + picked.len(),
            read.len() == picked.len(),
            page.has_picked_rows(
                read,
                *self.column_type,
                picked,
                bytes_of_buffers(self.buffers@),
            ),
            forall|row: int|
                0 <= row < before.marks.row_count() ==> #[trigger] self.marks.has_value(row)
                    == before.marks.has_value(row),
            forall|i: int|
                0 <= i < picked.len() ==> #[trigger] self.marks.has_value(
                    before.marks.row_count() + i,
                ) == page.has_value(page.done() + (picked[i] - picked[0])),
        ensures
            self.is_valid(),
            self.row_count() == before.row_count() + picked.len(),
            forall|other: OpenPage| #[trigger] before.can_write(other) ==> self.can_write(other),
            forall|i: int, value: Option<Value>|
                0 <= i < before.row_count() && before.has_row(i, value) ==> #[trigger] self.has_row(
                    i,
                    value,
                ),
            forall|i: int|
                0 <= i < picked.len() ==> self.has_row(
                    before.row_count() + i,
                    page.value(
                        *self.column_type,
                        page.done() + (#[trigger] picked[i] - picked[0]),
                    ),
                ),
    {
        let buffers = bytes_of_buffers(self.buffers@);
        assert forall|i: int, value: Option<Value>|
            0 <= i < before.row_count() && before.has_row(i, value) implies #[trigger] self.has_row(
            i,
            value,
        ) by {
            before.values.values()[i].stays_with_more_buffers(
                bytes_of_buffers(before.buffers@),
                more,
            );
        }
        assert forall|i: int| 0 <= i < picked.len() implies self.has_row(
            before.row_count() + i,
            page.value(*self.column_type, page.done() + (#[trigger] picked[i] - picked[0])),
        ) by {
            let row = page.done() + (picked[i] - picked[0]);
            assert(self.values.values()[before.row_count() + i] == read[i]);
            assert(is_row(
                read[i],
                page.has_value(row),
                page.value(*self.column_type, row),
                *self.column_type,
                buffers,
            ));
            assert(self.marks.has_value(before.row_count() + i) == page.has_value(row));
        }
        self.keeps_dictionary(before, more);
    }

    /// The texts of the dictionary are still there when the column has more buffers.
    proof fn keeps_dictionary(&self, before: Self, more: Seq<Seq<u8>>)
        requires
            before.is_valid(),
            self.dictionary == before.dictionary,
            self.column_type == before.column_type,
            self.physical_type == before.physical_type,
            self.dictionary_bytes == before.dictionary_bytes,
            bytes_of_buffers(self.buffers@) == bytes_of_buffers(before.buffers@) + more,
        ensures
            self.dictionary matches Some(dictionary) ==> is_dictionary_of(
                dictionary.values(),
                self.dictionary_bytes@,
                StoredAs { physical_type: self.physical_type@, column_type: self.column_type },
                bytes_of_buffers(self.buffers@),
            ),
    {
        if let Some(dictionary) = self.dictionary {
            let (buffers_before, buffers) = (
                bytes_of_buffers(before.buffers@),
                bytes_of_buffers(self.buffers@),
            );
            let values = dictionary.values();
            assert forall|i: int| 0 <= i < values.len() implies (#[trigger] values[i]).value_in(
                *self.column_type,
                buffers,
            ) == values[i].value_in(*self.column_type, buffers_before) by {
                values[i].stays_with_more_buffers(buffers_before, more);
            }
        }
    }

    pub closed spec fn is_for(
        &self,
        max_level: u16,
        physical_type: PhysicalType,
        dictionary: Seq<u8>,
    ) -> bool {
        &&& self.marks.max_level() == max_level
        &&& self.physical_type@ == physical_type
        &&& self.dictionary_bytes@ == dictionary
    }

    pub proof fn can_write_pages_of(
        &self,
        page: OpenPage,
        max_level: u16,
        physical_type: PhysicalType,
        dictionary: Seq<u8>,
    )
        requires
            self.is_for(max_level, physical_type, dictionary),
            page.max_level() == max_level,
            page.physical_type() == physical_type,
            page.encoding() matches ValueEncoding::Dictionary(bytes) ==> bytes == dictionary,
        ensures
            self.can_write(page),
    {
    }

    /// What was written for a row is a value.
    pub proof fn a_row_has_a_value(&self, i: int, value: Option<Value>)
        requires
            self.has_row(i, value),
        ensures
            value is Some,
    {
    }

    /// Starts a column with room for `capacity` rows.
    pub fn new(
        allocator: &mut SlabAllocator,
        capacity: usize,
        max_level: u16,
        column_type: &'a Type,
        dictionary: Option<&'a OpenDictionary<T>>,
        physical_type: Ghost<PhysicalType>,
        dictionary_bytes: Ghost<Seq<u8>>,
    ) -> (result: Result<Self, UnaryError>)
        requires
            T::is_for(*column_type),
            capacity <= MAX_NEW_ROWS,
            dictionary matches Some(dictionary) ==> {
                &&& dictionary.is_valid(*column_type)
                &&& dictionary.bytes() == dictionary_bytes@
                &&& dictionary.physical_type() == physical_type@
            },
        ensures
            result matches Ok(writer) ==> {
                &&& writer.is_valid()
                &&& writer.row_count() == 0
                &&& writer.capacity() == capacity
                &&& writer.column_type() == *column_type
                &&& writer.is_for(max_level, physical_type@, dictionary_bytes@)
            },
    {
        let values = create_slab_column(allocator, capacity)?;
        let marks = RowMarks::new(allocator, capacity, max_level);
        let (values_of_dictionary, buffers) = match dictionary {
            Some(dictionary) => (Some(dictionary.get_values()), dictionary.create_buffers()),
            None => (None, Vec::new()),
        };
        Ok(
            ValueWriter {
                column_type,
                dictionary: values_of_dictionary,
                values,
                marks,
                buffers,
                physical_type,
                dictionary_bytes,
            },
        )
    }

    /// The column, whose rows have the values `rows`.
    pub fn finish(self, rows: Ghost<Seq<Value>>) -> (result: Result<ArrayRef, UnaryError>)
        requires
            self.is_valid(),
            0 < self.row_count() <= u32::MAX,
            self.row_count() == rows@.len(),
            forall|i: int|
                0 <= i < rows@.len() ==> {
                    &&& self.has_row(i, Some(#[trigger] rows@[i]))
                    &&& rows@[i] matches Value::Text(text) ==> valid_utf8(text)
                },
        ensures
            result matches Ok(column) ==> {
                &&& column.values() == rows@
                &&& column.column_type() == self.column_type()
            },
    {
        let ghost values = self.values.values();
        let ghost buffers = bytes_of_buffers(self.buffers@);
        proof {
            assert forall|row: int|
                #![trigger values[row]]
                0 <= row < values.len() implies {
                &&& self.marks.has_value(row) ==> values[row].value_in(*self.column_type, buffers)
                    == Some(rows@[row])
                &&& !self.marks.has_value(row) ==> {
                    &&& values[row].can_be_unmarked(buffers)
                    &&& rows@[row] == Value::Null
                }
            } by {
                assert(self.has_row(row, Some(rows@[row])));
            }
        }
        let marks = self.marks.finish();
        let column = T::create_column(self.values, self.buffers, marks, self.column_type)?;
        proof {
            assert forall|row: int| 0 <= row < rows@.len() implies #[trigger] column.values()[row]
                == rows@[row] by {
                assert(has_mark(marks, row) == self.marks.has_value(row));
            }
            assert(column.values() =~= rows@);
        }
        Ok(column)
    }
}

/// Reads the values of the next rows of `page`, one for each of `block`, and writes those of the
/// rows at `picked` to `places`. The first and the last of these are the first and the last of the
/// block.
fn read_and_pick<T: HeldValue>(
    page: &mut OpenPage,
    column_type: &Type,
    dictionary: Option<&ValueTable<T>>,
    picked: &[u32],
    block: &mut [T],
    places: &mut [T],
    buffers: &mut Vec<Bytes>,
) -> (result: Result<(), UnaryError>)
    requires
        old(page).is_valid(),
        old(page).done() + old(block).len() <= old(page).page().row_count(),
        T::is_for(*column_type),
        0 < picked.len() == old(places).len(),
        is_ascending(picked@),
        picked[picked.len() - 1] - picked[0] + 1 == old(block).len(),
        dictionary matches Some(dictionary) ==> {
            &&& dictionary.is_valid()
            &&& old(page).encoding() matches ValueEncoding::Dictionary(bytes) ==> is_dictionary_of(
                dictionary.values(),
                bytes,
                StoredAs { physical_type: old(page).physical_type(), column_type },
                bytes_of_buffers(old(buffers)@),
            )
        },
    ensures
        final(places).len() == old(places).len(),
        result is Ok ==> {
            let buffers_after = bytes_of_buffers(final(buffers)@);
            &&& has_buffers_of(buffers_after, bytes_of_buffers(old(buffers)@))
            &&& final(page).is_valid()
            &&& final(page).has_same_page(*old(page))
            &&& final(page).done() == old(page).done() + old(block).len()
            &&& old(page).has_picked_rows(final(places)@, *column_type, picked@, buffers_after)
        },
{
    if !page.have_all_values() && picked.len() <= block.len() / FEW_IN_BLOCK {
        return page.read_few_of_block(column_type, dictionary, picked, block, places, buffers);
    }
    page.read(column_type, dictionary, block, buffers)?;
    pick_from_block(block, picked, places);
    proof {
        assert forall|i: int| 0 <= i < picked.len() implies {
            let row = old(page).done() + (picked[i] - picked[0]);
            is_row(
                #[trigger] places[i],
                old(page).has_value(row),
                old(page).value(*column_type, row),
                *column_type,
                bytes_of_buffers(buffers@),
            )
        } by {
            positions_are_apart(picked@, 0, i);
            positions_are_apart(picked@, i, picked.len() - 1);
            assert(places[i] == block[picked[i] - picked[0]]);
        }
    }
    Ok(())
}

/// So many booleans are read at once if some of them are picked.
const BOOLEANS_AT_ONCE: usize = 65_536;

/// Whether `booleans` ends with those of `page` for the rows at `picked`, after what it had
/// `before`. The first of these rows is at `first` in the page.
spec fn has_booleans_of(
    booleans: Seq<bool>,
    before: Seq<bool>,
    page: OpenPage,
    first: int,
    picked: Seq<u32>,
) -> bool {
    &&& booleans.len() == before.len() + picked.len()
    &&& booleans.take(before.len() as int) == before
    &&& forall|i: int|
        0 <= i < picked.len() ==> page.value(
            Type::Boolean,
            first + (#[trigger] picked[i] - picked[0]),
        ) == Some(Value::Boolean(booleans[before.len() + i]))
}

/// Adds the booleans of `page` for the rows at `picked`, of which the first one is the next. Fails
/// if some rows of the page have no value.
fn append_picked_booleans(
    allocator: &mut SlabAllocator,
    page: &mut OpenPage,
    picked: &[u32],
    booleans: &mut BitmapBuilder,
) -> (result: Result<(), UnaryError>)
    requires
        old(page).is_valid(),
        0 < picked.len(),
        is_ascending(picked@),
        old(page).done() + (picked[picked.len() - 1] - picked[0]) < old(page).page().row_count(),
        old(booleans).values().len() + picked.len() <= old(booleans).capacity(),
    ensures
        final(booleans).capacity() == old(booleans).capacity(),
        result is Ok ==> {
            &&& is_past_picked_rows(*final(page), *old(page), picked@)
            &&& has_booleans_of(
                final(booleans).values(),
                old(booleans).values(),
                *old(page),
                old(page).done() as int,
                picked@,
            )
        },
{
    let page_start = page.count_done();
    let mut done = 0;
    proof {
        let before = booleans.values();
        assert(before.take(before.len() as int) =~= before);
    }
    while done < picked.len()
        invariant
            done <= picked.len(),
            is_ascending(picked@),
            page_start == old(page).done(),
            page_start + (picked[picked.len() - 1] - picked[0]) < old(page).page().row_count(),
            page.is_valid(),
            page.has_same_page(*old(page)),
            page.done() == if done == 0 {
                page_start as int
            } else {
                page_start + (picked[done - 1] - picked[0]) + 1
            },
            booleans.capacity() == old(booleans).capacity(),
            old(booleans).values().len() + picked.len() <= booleans.capacity(),
            has_booleans_of(
                booleans.values(),
                old(booleans).values(),
                *old(page),
                page_start as int,
                picked@.take(done as int),
            ),
        decreases picked.len() - done,
    {
        let count = count_in_block(picked, done, BOOLEANS_AT_ONCE);
        let next = slice_subrange(picked, done, done + count);
        proof {
            positions_are_apart(picked@, 0, done as int);
            positions_are_apart(picked@, done as int, done + count - 1);
            positions_are_apart(picked@, done + count - 1, picked.len() - 1);
            assert(next[count - 1] == picked[done + count - 1]);
        }
        let row = page_start + (picked[done] - picked[0]) as usize;
        let left_out = row - page.count_done();
        if left_out > 0 {
            page.skip(left_out)?;
        }
        let ghost page_here = *page;
        let ghost earlier = booleans.values();
        append_next_booleans(allocator, page, next, booleans)?;
        proof {
            has_more_booleans(
                booleans.values(),
                earlier,
                old(booleans).values(),
                page_here,
                *old(page),
                picked@,
                done as int,
                count as int,
            );
        }
        done += count;
    }
    proof {
        assert(picked@.take(done as int) =~= picked@);
    }
    Ok(())
}

/// If the `earlier` booleans are those for the first `done` rows at `picked`, and `booleans` also
/// has those of the next `count`, it has those of all these rows. `page_here` is the same page, and
/// the row at `done` is its next one.
proof fn has_more_booleans(
    booleans: Seq<bool>,
    earlier: Seq<bool>,
    before: Seq<bool>,
    page_here: OpenPage,
    page: OpenPage,
    picked: Seq<u32>,
    done: int,
    count: int,
)
    requires
        0 <= done,
        0 < count,
        done + count <= picked.len(),
        page_here.has_same_page(page),
        page_here.done() == page.done() + (picked[done] - picked[0]),
        has_booleans_of(earlier, before, page, page.done() as int, picked.take(done)),
        has_booleans_of(
            booleans,
            earlier,
            page_here,
            page_here.done() as int,
            picked.subrange(done, done + count),
        ),
    ensures
        has_booleans_of(booleans, before, page, page.done() as int, picked.take(done + count)),
{
    let all = picked.take(done + count);
    let next = picked.subrange(done, done + count);
    assert(booleans.take(before.len() as int) =~= before) by {
        assert(booleans.take(before.len() as int) =~= earlier.take(before.len() as int));
    }
    assert forall|i: int| 0 <= i < all.len() implies page.value(
        Type::Boolean,
        page.done() + (#[trigger] all[i] - all[0]),
    ) == Some(Value::Boolean(booleans[before.len() + i])) by {
        if i < done {
            assert(picked.take(done)[i] == all[i]);
            assert(earlier[before.len() + i] == booleans.take(earlier.len() as int)[before.len()
                + i]);
        } else {
            assert(next[i - done] == all[i]);
            assert(page_here.done() + (next[i - done] - next[0]) == page.done() + (all[i]
                - all[0]));
        }
    }
}

/// Does what `append_picked_booleans` does for rows of which the last one is less than
/// `BOOLEANS_AT_ONCE` after the first one.
fn append_next_booleans(
    allocator: &mut SlabAllocator,
    page: &mut OpenPage,
    picked: &[u32],
    booleans: &mut BitmapBuilder,
) -> (result: Result<(), UnaryError>)
    requires
        old(page).is_valid(),
        0 < picked.len(),
        is_ascending(picked@),
        picked[picked.len() - 1] - picked[0] < BOOLEANS_AT_ONCE,
        old(page).done() + (picked[picked.len() - 1] - picked[0]) < old(page).page().row_count(),
        old(booleans).values().len() + picked.len() <= old(booleans).capacity(),
    ensures
        final(booleans).capacity() == old(booleans).capacity(),
        result is Ok ==> {
            &&& is_past_picked_rows(*final(page), *old(page), picked@)
            &&& has_booleans_of(
                final(booleans).values(),
                old(booleans).values(),
                *old(page),
                old(page).done() as int,
                picked@,
            )
        },
{
    if !page.have_all_values() {
        return Err(create_error("the rows of a page are not at the places of their values"));
    }
    proof {
        positions_are_apart(picked@, 0, picked.len() - 1);
    }
    let row_count = (picked[picked.len() - 1] - picked[0]) as usize + 1;
    let mut read = BitmapBuilder::with_capacity(allocator, row_count);
    page.append_booleans(&mut read, row_count)?;
    let ghost bits = read.values();
    let read = read.into_buffer();
    append_picked_bits(booleans, read.as_slice(), 0, picked);
    proof {
        let before = old(booleans).values();
        let values = booleans.values();
        assert(values.take(before.len() as int) =~= before);
        assert forall|i: int| 0 <= i < picked.len() implies old(page).value(
            Type::Boolean,
            old(page).done() + (#[trigger] picked[i] - picked[0]),
        ) == Some(Value::Boolean(values[before.len() + i])) by {
            let row = picked[i] - picked[0];
            positions_are_apart(picked@, 0, i);
            positions_are_apart(picked@, i, picked.len() - 1);
            assert(values[before.len() + i] == bits[row]);
            assert(old(page).has_value(old(page).done() + row));
            assert(bits[0 + row] == bits[row]);
        }
    }
    Ok(())
}

/// Writes a column of booleans.
pub struct BooleanWriter {
    values: BitmapBuilder,
    marks: RowMarks,
}

impl ColumnWriter for BooleanWriter {
    closed spec fn is_valid(&self) -> bool {
        &&& self.marks.is_valid()
        &&& self.marks.row_count() == self.values.values().len()
        &&& self.marks.capacity() == self.values.capacity()
    }

    closed spec fn row_count(&self) -> nat {
        self.values.values().len()
    }

    closed spec fn capacity(&self) -> nat {
        self.marks.capacity()
    }

    closed spec fn column_type(&self) -> Type {
        Type::Boolean
    }

    closed spec fn can_write(&self, page: OpenPage) -> bool {
        page.max_level() == self.marks.max_level()
    }

    closed spec fn has_row(&self, i: int, value: Option<Value>) -> bool {
        value == Some(
            if self.marks.has_value(i) {
                Value::Boolean(self.values.values()[i])
            } else {
                Value::Null
            },
        )
    }

    fn write_rows(&mut self, page: &mut OpenPage, count: usize) -> Result<(), UnaryError> {
        let first = page.count_done();
        let ghost before = *self;
        let ghost page_before = *page;
        page.append_booleans(&mut self.values, count)?;
        self.marks.append(page, first, count);
        proof {
            let values = self.values.values();
            assert forall|i: int, value: Option<Value>|
                0 <= i < before.row_count() && before.has_row(i, value) implies
                #[trigger] self.has_row(i, value) by {
                assert(values.take(before.row_count() as int)[i] == values[i]);
            }
            assert forall|i: int| 0 <= i < count implies self.has_row(
                before.row_count() + i,
                #[trigger] page_before.value(Type::Boolean, page_before.done() + i),
            ) by {
                assert(self.marks.has_value(before.row_count() + i) == page_before.has_value(
                    page_before.done() + i,
                ));
            }
        }
        Ok(())
    }

    /// Copying all bits takes little time compared with picking some of them.
    fn can_pick_rows(&self, page: &OpenPage, picked: &[u32]) -> bool {
        page.have_all_values()
    }

    fn pick_rows(
        &mut self,
        allocator: &mut SlabAllocator,
        page: &mut OpenPage,
        picked: &[u32],
    ) -> Result<(), UnaryError> {
        let ghost before = *self;
        let ghost page_before = *page;
        append_picked_booleans(allocator, page, picked, &mut self.values)?;
        self.marks.append_with_values(picked.len());
        proof {
            let values = self.values.values();
            assert forall|i: int, value: Option<Value>|
                0 <= i < before.row_count() && before.has_row(i, value) implies
                #[trigger] self.has_row(i, value) by {
                assert(values.take(before.row_count() as int)[i] == values[i]);
            }
            assert forall|i: int| 0 <= i < picked.len() implies self.has_row(
                before.row_count() + i,
                page_before.value(
                    Type::Boolean,
                    page_before.done() + (#[trigger] picked[i] - picked[0]),
                ),
            ) by {
                assert(self.marks.has_value(before.row_count() + i));
            }
        }
        Ok(())
    }

    type Block = ();

    fn create_block() {
    }

    fn write_picked_rows(
        &mut self,
        allocator: &mut SlabAllocator,
        page: &mut OpenPage,
        picked: &[u32],
        _block: &mut (),
    ) -> Result<(), UnaryError> {
        let first = page.count_done();
        let ghost before = *self;
        let ghost page_before = *page;
        proof {
            positions_are_apart(picked@, 0, picked.len() - 1);
        }
        let block_len = (picked[picked.len() - 1] - picked[0]) as usize + 1;
        let mut read = BitmapBuilder::with_capacity(allocator, block_len);
        page.append_booleans(&mut read, block_len)?;
        let ghost bits = read.values();
        let read = read.into_buffer();
        append_picked_bits(&mut self.values, read.as_slice(), 0, picked);
        self.marks.append_picked(page, first, picked);
        proof {
            let values = self.values.values();
            assert forall|i: int, value: Option<Value>|
                0 <= i < before.row_count() && before.has_row(i, value) implies
                #[trigger] self.has_row(i, value) by {
                assert(values[i] == before.values.values()[i]);
            }
            assert forall|i: int| 0 <= i < picked.len() implies self.has_row(
                before.row_count() + i,
                page_before.value(
                    Type::Boolean,
                    page_before.done() + (#[trigger] picked[i] - picked[0]),
                ),
            ) by {
                let row = picked[i] - picked[0];
                positions_are_apart(picked@, 0, i);
                positions_are_apart(picked@, i, picked.len() - 1);
                assert(values[before.row_count() + i] == bits[row]);
                assert(Seq::<bool>::empty().len() + row == row);
                assert(page_before.value(Type::Boolean, page_before.done() + row) == Some(
                    if page_before.has_value(page_before.done() + row) {
                        Value::Boolean(bits[0 + row])
                    } else {
                        Value::Null
                    },
                ));
                assert(self.marks.has_value(before.row_count() + i) == page_before.has_value(
                    page_before.done() + row,
                ));
            }
        }
        Ok(())
    }
}

impl BooleanWriter {
    pub closed spec fn is_for(&self, max_level: u16) -> bool {
        self.marks.max_level() == max_level
    }

    pub proof fn can_write_pages_of(&self, page: OpenPage, max_level: u16)
        requires
            self.is_for(max_level),
            page.max_level() == max_level,
        ensures
            self.can_write(page),
    {
    }

    /// What was written for a row is a value.
    pub proof fn a_row_has_a_value(&self, i: int, value: Option<Value>)
        requires
            self.has_row(i, value),
        ensures
            value is Some,
    {
    }

    /// Starts a column with room for `capacity` rows.
    pub fn new(allocator: &mut SlabAllocator, capacity: usize, max_level: u16) -> (writer: Self)
        requires
            capacity <= MAX_NEW_ROWS,
        ensures
            writer.is_valid(),
            writer.row_count() == 0,
            writer.capacity() == capacity,
            writer.column_type() == Type::Boolean,
            writer.is_for(max_level),
    {
        BooleanWriter {
            values: BitmapBuilder::with_capacity(allocator, capacity),
            marks: RowMarks::new(allocator, capacity, max_level),
        }
    }

    /// The column, whose rows have the values `rows`.
    pub fn finish(self, rows: Ghost<Seq<Value>>) -> (column: ArrayRef)
        requires
            self.is_valid(),
            self.row_count() == rows@.len(),
            forall|i: int| 0 <= i < rows@.len() ==> self.has_row(i, Some(#[trigger] rows@[i])),
        ensures
            column.values() == rows@,
            column.column_type() == Type::Boolean,
    {
        let marks = self.marks.finish();
        let column = create_boolean_column(self.values, marks);
        proof {
            assert forall|i: int| 0 <= i < rows@.len() implies #[trigger] column.values()[i]
                == rows@[i] by {
                assert(self.has_row(i, Some(rows@[i])));
                assert(has_mark(marks, i) == self.marks.has_value(i));
            }
            assert(column.values() =~= rows@);
        }
        column
    }
}

} // verus!
