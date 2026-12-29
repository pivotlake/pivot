//! A page that is being decoded. The rows of a page are often in several ranges, and an operator
//! that keeps the page goes on where the last range ended.

#[cfg(verus_only)]
use super::held_values::ValueInColumn;
use super::page_values::HeldValue;
#[cfg(verus_only)]
use super::page_values::{StoredAs, value_of_page};
#[cfg(verus_only)]
use super::picked_rows::BLOCK_LEN;
use super::picked_rows::{append_picked_bits, pick_marked};
#[cfg(verus_only)]
use super::selected_rows::positions_are_apart;
use super::value_reader::ValueReader;
#[cfg(verus_only)]
use super::value_reader::{encoding_with, is_dictionary_of};
#[cfg(verus_only)]
use crate::facts::row_bags::is_ascending;
#[cfg(verus_only)]
use crate::pipeline::bitmaps::{count_set_bits, is_bit_set};
use crate::pipeline::bytes::read_u32;
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::{SlabAllocator, create_slab_column};
#[cfg(verus_only)]
use crate::pipeline::ring_memory::{SlabValues, group_ring_memory};
#[cfg(verus_only)]
use crate::pipeline::views::bytes_of_buffers;
use crate::scan::decoding::joined_buffers::join_buffers;
use crate::scan::decoding::marks::{MarkedLevels, read_marks};
#[cfg(verus_only)]
use crate::scan::decoding::marks::{marks_count_values, values_of_two_parts, zero_has_no_marks};
use crate::scan::decoding::one_bit_levels::read_one_bit_marks;
use crate::scan::decoding::page_parts::count_bits;
use crate::scan::decoding::runs::{Run, RunReader, fill_places};
use crate::scan::decoding::split_bytes::SplitBytes;
#[cfg(verus_only)]
use crate::scan::decoding::texts::has_buffers_of;
use crate::scan::decoding::value_tables::ValueTable;
#[cfg(verus_only)]
use crate::scan::page_encoding::{
    ValueEncoding, after, bits_for, count_values, encoded_value, page_levels, split_page,
    value_in_page,
};
use crate::scan::stored_pages::is_same_page;
#[cfg(verus_only)]
use crate::scan::stored_pages::{buffer_bytes, joined};
#[cfg(verus_only)]
use crate::sql::value::Value;
use bytes::Bytes;
use dispatch::UnaryError;
use dispatch::arrays::{BitmapBuilder, SlabColumn, count_set, expand_present};
use parquet_engine::{PageBytes, PhysicalType, StoredPage};
use planner::types::Type;
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use group_ring_memory;

/// See `find_fewest_in_block`.
const FEWEST_IN_BLOCK: usize = 16;

/// The same for a page with rows that have no value. These have to be counted for each step to a
/// later row, which takes longer than leaving out values.
const FEWEST_IN_BLOCK_WITH_MARKS: usize = 5;

pub struct OpenPage {
    page: Arc<StoredPage>,
    row_count: usize,
    /// The level that a row with a value has. It is 0 if no value can be missing.
    max_level: u16,
    levels: Ghost<Seq<nat>>,
    /// Has a bit for each row, which is set if the row has a value. `None` if all rows have one.
    marks: Option<SlabColumn<u8>>,
    value_bytes: SplitBytes,
    values: ValueReader,
    /// How many rows were read or left out.
    done: usize,
}

/// Whether a column has `held` for a row with this value.
pub open spec fn is_row<T: ValueInColumn>(
    held: T,
    has_value: bool,
    value: Option<Value>,
    column_type: Type,
    buffers: Seq<Seq<u8>>,
) -> bool {
    &&& value is Some
    &&& if has_value {
        held.value_in(column_type, buffers) == value
    } else {
        held.can_be_unmarked(buffers) && value == Some(Value::Null)
    }
}

impl OpenPage {
    pub closed spec fn is_valid(&self) -> bool {
        let max_level = self.max_level as nat;
        &&& self.done <= self.row_count == self.page.row_count()
        &&& joined_bytes_of(self.page.bytes()) matches Some(bytes) && split_page(bytes, max_level)
            matches Some((level_bytes, value_bytes)) && {
            &&& self.levels@ == page_levels(level_bytes, max_level)
            &&& self.value_bytes.bytes() == value_bytes
        }
        &&& self.has_encoding_of(self.page.bytes())
        &&& self.values.is_in(self.value_bytes.bytes())
        &&& self.values.done() == count_values(self.levels@, max_level, self.done as nat)
        &&& max_level == 0 ==> self.marks is None
        &&& max_level > 0 ==> are_marks_of(
            self.marks,
            self.levels@,
            max_level,
            self.row_count as nat,
        )
    }

    /// If the page has positions in a dictionary, the encoding has the bytes of that.
    pub open spec fn has_encoding_of(&self, page: PageBytes<'_>) -> bool {
        let dictionary = match self.encoding() {
            ValueEncoding::Dictionary(bytes) => bytes,
            _ => Seq::empty(),
        };
        encoding_with(page, dictionary) == Some(self.encoding())
    }

    pub proof fn is_encoded_as_page(&self)
        requires
            self.is_valid(),
        ensures
            self.has_encoding_of(self.page().bytes()),
            joined_bytes_of(self.page().bytes()) is Some,
            self.done() <= self.page().row_count(),
    {
    }

    pub proof fn all_have_values_without_levels(&self)
        requires
            self.is_valid(),
        ensures
            self.max_level() == 0 ==> forall|row: int| #[trigger] self.has_value(row),
    {
    }

    pub closed spec fn page(&self) -> StoredPage {
        *self.page
    }

    pub closed spec fn max_level(&self) -> u16 {
        self.max_level
    }

    pub closed spec fn physical_type(&self) -> PhysicalType {
        self.values.physical_type()
    }

    pub closed spec fn encoding(&self) -> ValueEncoding {
        self.values.encoding()
    }

    pub closed spec fn done(&self) -> nat {
        self.done as nat
    }

    pub closed spec fn value_bytes(&self) -> Seq<u8> {
        self.value_bytes.bytes()
    }

    pub closed spec fn has_value(&self, row: int) -> bool {
        self.marks matches Some(marks) ==> is_bit_set(marks.values(), row)
    }

    /// The value of the page's row at `row`.
    pub open spec fn value(&self, column_type: Type, row: int) -> Option<Value> {
        value_in_page(
            joined_bytes_of(self.page().bytes())->0,
            self.max_level() as nat,
            row as nat,
            self.encoding(),
            self.physical_type(),
            column_type,
        )
    }

    /// Whether `places` have the rows at `picked`, where the first of them is the next one.
    pub open spec fn has_picked_rows<T: HeldValue>(
        &self,
        places: Seq<T>,
        column_type: Type,
        picked: Seq<u32>,
        buffers: Seq<Seq<u8>>,
    ) -> bool {
        forall|i: int|
            0 <= i < places.len() ==> {
                let row = self.done() + (picked[i] - picked[0]);
                is_row(
                    #[trigger] places[i],
                    self.has_value(row),
                    self.value(column_type, row),
                    column_type,
                    buffers,
                )
            }
    }

    /// Whether this is the same page, but maybe with other rows read.
    pub open spec fn has_same_page(&self, other: Self) -> bool {
        &&& self.page() == other.page()
        &&& self.max_level() == other.max_level()
        &&& self.physical_type() == other.physical_type()
        &&& self.encoding() == other.encoding()
        &&& self.value_bytes() == other.value_bytes()
        &&& forall|row: int| #[trigger] self.has_value(row) == other.has_value(row)
    }

    /// Starts with the first row of a page. If it has positions in a dictionary, that has the bytes
    /// `dictionary`.
    pub fn new(
        allocator: &mut SlabAllocator,
        page: &Arc<StoredPage>,
        max_level: u16,
        physical_type: PhysicalType,
        dictionary: Ghost<Seq<u8>>,
    ) -> (result: Result<Self, UnaryError>)
        ensures
            result matches Ok(open) ==> {
                &&& open.is_valid()
                &&& open.page() == **page
                &&& open.done() == 0
                &&& open.max_level() == max_level
                &&& open.physical_type() == physical_type
                &&& encoding_with(page.bytes(), dictionary@) == Some(open.encoding())
            },
    {
        let row_count = page.row_count() as usize;
        let encoded = page.bytes();
        let buffers = match encoded {
            PageBytes::Plain(buffers)
            | PageBytes::Dictionary(buffers)
            | PageBytes::DeltaBinaryPacked(buffers)
            | PageBytes::DeltaLengthByteArray(buffers)
            | PageBytes::Rle(buffers) => buffers,
            PageBytes::OtherEncoding | PageBytes::Skipped => {
                return Err(create_error("the values of a page cannot be read"));
            },
        };
        let bytes = open_bytes(allocator, buffers, physical_type)?;
        let (levels, value_bytes) = split_levels(&bytes, max_level)?;
        let marks = if max_level == 0 {
            None
        } else {
            mark_values(allocator, &levels, max_level, row_count)?
        };
        let values = ValueReader::new(
            allocator,
            encoded,
            &value_bytes,
            physical_type,
            row_count,
            dictionary,
        )?;
        Ok(
            OpenPage {
                page: page.clone(),
                row_count,
                max_level,
                levels: Ghost(page_levels(buffer_bytes(levels), max_level as nat)),
                marks,
                value_bytes,
                values,
                done: 0,
            },
        )
    }

    /// Whether this is a page of a column with these properties, and the row at `row` was not left
    /// behind.
    pub fn can_go_on(
        &self,
        page: &Arc<StoredPage>,
        max_level: u16,
        physical_type: PhysicalType,
        row: usize,
    ) -> (can_go_on: bool)
        ensures
            can_go_on ==> {
                &&& self.page() == **page
                &&& self.max_level() == max_level
                &&& self.physical_type() == physical_type
                &&& self.done() <= row
            },
    {
        is_same_page(&self.page, page) && self.max_level == max_level
            && self.values.get_physical_type() == physical_type && self.done <= row
    }

    pub fn count_done(&self) -> (count: usize)
        ensures
            count == self.done(),
    {
        self.done
    }

    pub fn count_rows(&self) -> (count: usize)
        requires
            self.is_valid(),
        ensures
            count == self.page().row_count(),
    {
        self.row_count
    }

    pub fn has_rows_left(&self) -> bool {
        self.done < self.row_count
    }

    /// A block takes less time than going to each selected row if at least so many of its rows are
    /// selected.
    pub fn find_fewest_in_block(&self) -> (fewest: usize)
        ensures
            fewest > 0,
    {
        if matches!(self.page.bytes(), PageBytes::DeltaBinaryPacked(_)) {
            // All differences have to be added up anyway.
            1
        } else if self.marks.is_some() && self.values.can_find_each() {
            FEWEST_IN_BLOCK_WITH_MARKS
        } else {
            FEWEST_IN_BLOCK
        }
    }

    /// Whether each long stretch of selected rows should be read on its own. It takes longer to go
    /// on after a stretch if rows without a value have to be counted for this.
    pub fn is_fast_in_stretches(&self) -> bool {
        self.marks.is_none() && self.values.is_fast_in_stretches()
    }

    /// Whether `read_picked` can find each row without reading those before it, and takes less time
    /// for the rows at `picked` than reading all between them.
    pub fn can_pick<T: HeldValue>(&self, column_type: &Type, picked: &[u32]) -> bool
        requires
            self.is_valid(),
            T::is_for(*column_type),
            0 < picked.len(),
            is_ascending(picked@),
    {
        self.marks.is_none() && self.values.can_pick::<T>(&self.value_bytes, column_type, picked)
    }

    /// Whether it is known without looking at each row that all of them have a value.
    pub fn have_all_values(&self) -> (have_all: bool)
        ensures
            have_all ==> forall|row: int| #[trigger] self.has_value(row),
            !have_all && self.is_valid() ==> self.max_level() > 0,
    {
        self.marks.is_none()
    }

    /// How many of the next `count` rows have a value.
    fn count_next_values(&self, count: usize) -> (value_count: usize)
        requires
            self.is_valid(),
            self.done() + count <= self.page().row_count(),
        ensures
            value_count <= count,
            self.values.done() + value_count == count_values(
                self.levels@,
                self.max_level as nat,
                (self.done + count) as nat,
            ),
            value_count == self.count_marked(count as nat),
    {
        let Some(marks) = &self.marks else {
            proof {
                let max_level = self.max_level as nat;
                all_rows_are_counted(self.levels@, max_level, self.done as nat);
                all_rows_are_counted(self.levels@, max_level, (self.done + count) as nat);
            }
            return count;
        };
        proof {
            let max_level = self.max_level as nat;
            let left = self.levels@.skip(self.done as int);
            marks_count_values(
                marks.values(),
                self.done as int,
                left,
                max_level,
                count as nat,
            );
            values_of_two_parts(self.levels@, max_level, self.done as nat, count as nat);
        }
        count_set(marks.as_slice(), self.done, count)
    }

    /// Which value the row after the next `i` has.
    proof fn next_row_has_value(&self, column_type: Type, i: int, count: int)
        requires
            self.is_valid(),
            0 <= i < count,
            self.done() + count <= self.page().row_count(),
        ensures
            self.has_value(self.done + i) ==> {
                let earlier = self.count_marked(i as nat);
                let all = self.count_marked(count as nat);
                &&& earlier < all
                &&& all == count ==> earlier == i
                &&& self.value(column_type, self.done + i) == encoded_value(
                    self.value_bytes(),
                    self.encoding(),
                    self.physical_type(),
                    column_type,
                    (self.values.done() + earlier) as nat,
                )
            },
            !self.has_value(self.done + i) ==> {
                &&& self.value(column_type, self.done + i) == Some(Value::Null)
                &&& self.count_marked(count as nat) < count
            },
    {
        hide(encoded_value);
        let max_level = self.max_level as nat;
        if let Some(marks) = self.marks {
            let left = self.levels@.skip(self.done as int);
            let marks = marks.values();
            marks_count_values(marks, self.done as int, left, max_level, i as nat);
            values_of_two_parts(self.levels@, max_level, self.done as nat, i as nat);
            assert(is_bit_set(marks, self.done + i) == (self.levels@[self.done + i] == max_level));
            if self.has_value(self.done + i) {
                marked_rows_are_counted(marks, self.done as int, i, count);
            } else {
                other_rows_are_not_counted(marks, self.done as int, i, count);
            }
        } else {
            all_rows_are_counted(self.levels@, max_level, self.done as nat);
            all_rows_are_counted(self.levels@, max_level, (self.done + i) as nat);
        }
    }

    /// How many of the next `count` rows have a value.
    closed spec fn count_marked(&self, count: nat) -> nat {
        match self.marks {
            Some(marks) => count_set_bits(marks.values(), self.done as int, count),
            None => count,
        }
    }

    /// Leaves out the next `count` rows.
    pub fn skip(&mut self, count: usize) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_valid(),
            old(self).done() + count <= old(self).page().row_count(),
        ensures
            result is Ok ==> {
                &&& final(self).is_valid()
                &&& final(self).has_same_page(*old(self))
                &&& final(self).done() == old(self).done() + count
            },
    {
        let value_count = self.count_next_values(count);
        self.values.skip(&self.value_bytes, value_count)?;
        self.done += count;
        Ok(())
    }

    /// Reads the next rows, one for each of `places`. The column also gets the `buffers` that it
    /// needs for their values.
    pub fn read<T: HeldValue>(
        &mut self,
        column_type: &Type,
        dictionary: Option<&ValueTable<T>>,
        places: &mut [T],
        buffers: &mut Vec<Bytes>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_valid(),
            old(self).done() + old(places).len() <= old(self).page().row_count(),
            T::is_for(*column_type),
            dictionary matches Some(dictionary) ==> {
                &&& dictionary.is_valid()
                &&& old(self).encoding() matches ValueEncoding::Dictionary(bytes)
                    ==> is_dictionary_of(
                    dictionary.values(),
                    bytes,
                    StoredAs { physical_type: old(self).physical_type(), column_type },
                    bytes_of_buffers(old(buffers)@),
                )
            },
        ensures
            final(places).len() == old(places).len(),
            result is Ok ==> {
                let buffers_after = bytes_of_buffers(final(buffers)@);
                &&& has_buffers_of(buffers_after, bytes_of_buffers(old(buffers)@))
                &&& final(self).is_valid()
                &&& final(self).has_same_page(*old(self))
                &&& final(self).done() == old(self).done() + final(places).len()
                &&& forall|i: int|
                    0 <= i < final(places).len() ==> is_row(
                        #[trigger] final(places)[i],
                        old(self).has_value(old(self).done() + i),
                        old(self).value(*column_type, old(self).done() + i),
                        *column_type,
                        buffers_after,
                    )
            },
    {
        hide(value_in_page);
        let len = places.len();
        let value_count = self.count_next_values(len);
        let ghost first_value = self.values.done() as int;
        let (dense, _) = places.split_at_mut(value_count);
        self.values.read(&self.value_bytes, column_type, dictionary, dense, buffers)?;
        let ghost read = places@;
        let zero = T::create_zero();
        match &self.marks {
            Some(marks) if value_count < len => {
                expand_present(places, value_count, marks.as_slice(), self.done, zero);
            },
            _ => {},
        }
        proof {
            let stored_as = StoredAs { physical_type: self.values.physical_type(), column_type };
            let buffers = bytes_of_buffers(buffers@);
            assert forall|i: int| 0 <= i < len implies is_row(
                #[trigger] places[i],
                old(self).has_value(self.done + i),
                old(self).value(*column_type, self.done + i),
                *column_type,
                buffers,
            ) by {
                old(self).next_row_has_value(*column_type, i, len as int);
                let has_value = old(self).has_value(self.done + i);
                if has_value {
                    let earlier = old(self).count_marked(i as nat) as int;
                    assert(places[i] == read[earlier]);
                    assert(read.take(value_count as int)[earlier] == read[earlier]);
                    assert(read[earlier].value_in(*column_type, buffers) == value_of_page(
                        self.value_bytes(),
                        self.encoding(),
                        stored_as,
                        first_value + earlier,
                    ));
                    reveal(value_of_page);
                } else {
                    assert(places[i] == zero);
                    assert(zero.can_be_unmarked(buffers));
                }
            }
        }
        self.done += len;
        Ok(())
    }

    /// Reads the values of the next rows, one for each of `block`, and writes those of the rows at
    /// `picked` to `places`. The first and the last of these are the first and the last of the
    /// block. This does not go through the other rows, so it takes less time than `read` if some
    /// rows of the page have no value and few are picked. Fails if all rows have one.
    pub fn read_few_of_block<T: HeldValue>(
        &mut self,
        column_type: &Type,
        dictionary: Option<&ValueTable<T>>,
        picked: &[u32],
        block: &mut [T],
        places: &mut [T],
        buffers: &mut Vec<Bytes>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_valid(),
            old(self).done() + old(block).len() <= old(self).page().row_count(),
            T::is_for(*column_type),
            0 < picked.len() == old(places).len(),
            is_ascending(picked@),
            picked[picked.len() - 1] - picked[0] + 1 == old(block).len(),
            dictionary matches Some(dictionary) ==> {
                &&& dictionary.is_valid()
                &&& old(self).encoding() matches ValueEncoding::Dictionary(bytes)
                    ==> is_dictionary_of(
                    dictionary.values(),
                    bytes,
                    StoredAs { physical_type: old(self).physical_type(), column_type },
                    bytes_of_buffers(old(buffers)@),
                )
            },
        ensures
            final(places).len() == old(places).len(),
            result is Ok ==> {
                let buffers_after = bytes_of_buffers(final(buffers)@);
                &&& has_buffers_of(buffers_after, bytes_of_buffers(old(buffers)@))
                &&& final(self).is_valid()
                &&& final(self).has_same_page(*old(self))
                &&& final(self).done() == old(self).done() + old(block).len()
                &&& old(self).has_picked_rows(final(places)@, *column_type, picked@, buffers_after)
            },
    {
        hide(value_in_page);
        let len = block.len();
        let value_count = self.count_next_values(len);
        let ghost first_value = self.values.done() as int;
        let (values, _) = block.split_at_mut(value_count);
        self.values.read(&self.value_bytes, column_type, dictionary, values, buffers)?;
        let zero = T::create_zero();
        let Some(marks) = &self.marks else {
            return Err(create_error("all rows of a page have a value"));
        };
        pick_marked(values, marks.as_slice(), self.done, picked, zero, places);
        proof {
            let stored_as = StoredAs { physical_type: self.values.physical_type(), column_type };
            let buffers = bytes_of_buffers(buffers@);
            assert forall|i: int| 0 <= i < places.len() implies {
                let row = self.done + (picked[i] - picked[0]);
                is_row(
                    #[trigger] places[i],
                    old(self).has_value(row),
                    old(self).value(*column_type, row),
                    *column_type,
                    buffers,
                )
            } by {
                let row = picked[i] - picked[0];
                positions_are_apart(picked@, 0, i);
                positions_are_apart(picked@, i, picked.len() - 1);
                old(self).next_row_has_value(*column_type, row, len as int);
                let has_value = old(self).has_value(self.done + row);
                if has_value {
                    let earlier = old(self).count_marked(row as nat) as int;
                    assert(places[i] == values[earlier]);
                    assert(values[earlier].value_in(*column_type, buffers) == value_of_page(
                        self.value_bytes(),
                        self.encoding(),
                        stored_as,
                        first_value + earlier,
                    ));
                    reveal(value_of_page);
                } else {
                    assert(places[i] == zero);
                    assert(zero.can_be_unmarked(buffers));
                }
            }
        }
        self.done += len;
        Ok(())
    }

    /// Reads the rows at `picked`, of which the first one is the next, and leaves out those between
    /// them. If the page has positions, `dictionary` has the values, whose texts are in `buffers`.
    /// The column also gets the `buffers` that it needs for other texts. Fails if `can_pick` is
    /// false. All rows of the page have a value if not.
    pub fn read_picked<T: HeldValue>(
        &mut self,
        column_type: &Type,
        dictionary: Option<&ValueTable<T>>,
        picked: &[u32],
        places: &mut [T],
        buffers: &mut Vec<Bytes>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_valid(),
            T::is_for(*column_type),
            0 < picked.len() == old(places).len(),
            is_ascending(picked@),
            old(self).done() + (picked[picked.len() - 1] - picked[0]) < old(
                self,
            ).page().row_count(),
            dictionary matches Some(dictionary) ==> {
                &&& dictionary.is_valid()
                &&& old(self).encoding() matches ValueEncoding::Dictionary(bytes)
                    ==> is_dictionary_of(
                    dictionary.values(),
                    bytes,
                    StoredAs { physical_type: old(self).physical_type(), column_type },
                    bytes_of_buffers(old(buffers)@),
                )
            },
        ensures
            final(places).len() == old(places).len(),
            result is Ok ==> {
                let buffers_after = bytes_of_buffers(final(buffers)@);
                &&& has_buffers_of(buffers_after, bytes_of_buffers(old(buffers)@))
                &&& final(self).is_valid()
                &&& final(self).has_same_page(*old(self))
                &&& final(self).done() == old(self).done() + (picked[picked.len() - 1] - picked[0])
                    + 1
                &&& forall|row: int| #[trigger] old(self).has_value(row)
                &&& old(self).has_picked_rows(final(places)@, *column_type, picked@, buffers_after)
            },
    {
        hide(value_in_page);
        if self.marks.is_some() {
            return Err(create_error("a page that has rows without a value is read in its order"));
        }
        proof {
            positions_are_apart(picked@, 0, picked.len() - 1);
        }
        let row_count = (picked[picked.len() - 1] - picked[0]) as usize + 1;
        self.values.read_picked(
            &self.value_bytes,
            column_type,
            dictionary,
            picked,
            places,
            buffers,
        )?;
        self.done += row_count;
        proof {
            let max_level = self.max_level as nat;
            all_rows_are_counted(self.levels@, max_level, old(self).done as nat);
            all_rows_are_counted(self.levels@, max_level, self.done as nat);
            assert forall|i: int| 0 <= i < places.len() implies {
                let row = old(self).done() + (picked[i] - picked[0]);
                is_row(
                    #[trigger] places[i],
                    old(self).has_value(row),
                    old(self).value(*column_type, row),
                    *column_type,
                    bytes_of_buffers(buffers@),
                )
            } by {
                let row = picked[i] - picked[0];
                positions_are_apart(picked@, 0, i);
                positions_are_apart(picked@, i, picked.len() - 1);
                old(self).next_row_has_value(*column_type, row, row_count as int);
                reveal(value_of_page);
            }
        }
        Ok(())
    }

    /// Adds the next `count` rows to `booleans`, where one without a value is false.
    pub fn append_booleans(&mut self, booleans: &mut BitmapBuilder, count: usize) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            old(self).is_valid(),
            old(self).done() + count <= old(self).page().row_count(),
            old(booleans).values().len() + count <= old(booleans).capacity(),
        ensures
            final(booleans).capacity() == old(booleans).capacity(),
            result is Ok ==> {
                let before = old(booleans).values();
                &&& final(self).is_valid()
                &&& final(self).has_same_page(*old(self))
                &&& final(self).done() == old(self).done() + count
                &&& final(booleans).values().len() == before.len() + count
                &&& final(booleans).values().take(before.len() as int) == before
                &&& forall|i: int|
                    0 <= i < count ==> #[trigger] old(self).value(
                        Type::Boolean,
                        old(self).done() + i,
                    ) == Some(
                        if old(self).has_value(old(self).done() + i) {
                            Value::Boolean(final(booleans).values()[before.len() + i])
                        } else {
                            Value::Null
                        },
                    )
            },
    {
        hide(value_in_page);
        hide(encoded_value);
        let ghost before = booleans.values();
        let value_count = self.count_next_values(count);
        self.values.append_booleans(&self.value_bytes, booleans, value_count)?;
        let ghost dense = booleans.values();
        match &self.marks {
            Some(marks) if value_count < count => {
                booleans.expand_present(count, value_count, marks.as_slice(), self.done);
            },
            _ => {},
        }
        proof {
            assert(dense.take(before.len() as int) =~= before);
            assert(booleans.values().take(before.len() as int) =~= before);
            assert forall|i: int| 0 <= i < count implies #[trigger] old(self).value(
                Type::Boolean,
                self.done + i,
            ) == Some(
                if old(self).has_value(self.done + i) {
                    Value::Boolean(booleans.values()[before.len() + i])
                } else {
                    Value::Null
                },
            ) by {
                old(self).next_row_has_value(Type::Boolean, i, count as int);
                if old(self).has_value(self.done + i) {
                    let earlier = old(self).count_marked(i as nat) as int;
                    assert(booleans.values()[before.len() + i] == dense[before.len() + earlier]);
                }
            }
        }
        self.done += count;
        Ok(())
    }

    /// Adds whether each of the rows at `picked` has a value, where the first of them is at
    /// `first`.
    pub fn append_picked_marks(&self, first: usize, picked: &[u32], marks: &mut BitmapBuilder)
        requires
            self.is_valid(),
            0 < picked.len() <= BLOCK_LEN,
            is_ascending(picked@),
            picked[picked.len() - 1] - picked[0] < BLOCK_LEN,
            first + (picked[picked.len() - 1] - picked[0]) < self.page().row_count(),
            old(marks).values().len() + picked.len() <= old(marks).capacity(),
        ensures
            final(marks).capacity() == old(marks).capacity(),
            final(marks).values() == old(marks).values() + Seq::new(
                picked.len() as nat,
                |i: int| self.has_value(first + (picked[i] - picked[0])),
            ),
    {
        let ghost expected = marks.values() + Seq::new(
            picked.len() as nat,
            |i: int| self.has_value(first + (picked[i] - picked[0])),
        );
        proof {
            assert(first <= u32::MAX);
        }
        match &self.marks {
            Some(of_page) => append_picked_bits(marks, of_page.as_slice(), first, picked),
            None => marks.append_run(true, picked.len()),
        }
        proof {
            assert(marks.values() =~= expected);
        }
    }

    /// Adds whether each of `count` rows has a value, from the one at `first` on.
    pub fn append_marks(&self, first: usize, count: usize, marks: &mut BitmapBuilder)
        requires
            self.is_valid(),
            first + count <= self.page().row_count(),
            old(marks).values().len() + count <= old(marks).capacity(),
        ensures
            final(marks).capacity() == old(marks).capacity(),
            final(marks).values() == old(marks).values() + Seq::new(
                count as nat,
                |i: int| self.has_value(first + i),
            ),
    {
        let ghost expected = marks.values() + Seq::new(
            count as nat,
            |i: int| self.has_value(first + i),
        );
        match &self.marks {
            Some(of_page) => marks.append_bits(of_page.as_slice(), first, count),
            None => marks.append_run(true, count),
        }
        proof {
            assert(marks.values() =~= expected);
        }
    }
}

/// The bytes of a page, which has these `buffers`. Booleans are read from a single one, so the page
/// is copied if it has several. All others are read where they are.
pub fn open_bytes(
    allocator: &mut SlabAllocator,
    buffers: &[Bytes],
    physical_type: PhysicalType,
) -> (result: Result<SplitBytes, UnaryError>)
    ensures
        result matches Ok(bytes) ==> bytes.bytes() == joined(buffers@),
{
    if !matches!(physical_type, PhysicalType::Boolean) {
        proof {
            assert(after(joined(buffers@), 0) =~= joined(buffers@));
        }
        return Ok(SplitBytes::new(buffers, 0));
    }
    Ok(SplitBytes::in_one_buffer(join_buffers(allocator, buffers)?))
}

/// Splits a page into its levels and its values. Fails if it ends before the values start.
pub fn split_levels(page: &SplitBytes, max_level: u16) -> (result: Result<
    (Bytes, SplitBytes),
    UnaryError,
>)
    ensures
        result matches Ok((levels, values)) ==> split_page(page.bytes(), max_level as nat) == Some(
            (buffer_bytes(levels), values.bytes()),
        ),
{
    if max_level == 0 {
        let levels = page.get(0, 0)?;
        proof {
            assert(buffer_bytes(levels) =~= Seq::empty());
            assert(after(page.bytes(), 0) =~= page.bytes());
        }
        return Ok((levels, page.skip(0)));
    }
    let header = page.get(0, 4)?;
    let len = read_u32(&header, 0) as usize;
    proof {
        assert(buffer_bytes(header).subrange(0, 4) =~= page.bytes().take(4));
    }
    let levels = page.get(4, len)?;
    Ok((levels, page.skip(4 + len)))
}

/// Whether `marks` say which of the first `row_count` rows have a value.
spec fn are_marks_of(
    marks: Option<SlabColumn<u8>>,
    levels: Seq<nat>,
    max_level: nat,
    row_count: nat,
) -> bool {
    &&& row_count <= levels.len()
    &&& match marks {
        Some(marks) => {
            &&& row_count <= 8 * marks.values().len()
            &&& forall|row: int|
                0 <= row < row_count ==> #[trigger] is_bit_set(marks.values(), row) == (levels[row]
                    == max_level)
        },
        None => forall|row: int| 0 <= row < row_count ==> #[trigger] levels[row] == max_level,
    }
}

proof fn all_rows_are_counted(levels: Seq<nat>, max_level: nat, row_count: nat)
    requires
        max_level > 0 ==> forall|row: int|
            0 <= row < row_count ==> #[trigger] levels[row] == max_level,
    ensures
        count_values(levels, max_level, row_count) == row_count,
    decreases row_count,
{
    if row_count > 0 {
        all_rows_are_counted(levels, max_level, (row_count - 1) as nat);
    }
}

/// Whether one run says that all of the first `row_count` rows have a value.
fn do_levels_have_all_values(
    level_bytes: &[u8],
    max_level: u16,
    row_count: usize,
) -> (result: Result<bool, UnaryError>)
    requires
        max_level > 0,
    ensures
        result matches Ok(have_all) && have_all ==> are_marks_of(
            None,
            page_levels(level_bytes@, max_level as nat),
            max_level as nat,
            row_count as nat,
        ),
{
    if row_count == 0 {
        return Ok(true);
    }
    let mut reader = RunReader::new(level_bytes, count_bits(max_level));
    let first_run = reader.read_run(level_bytes, row_count)?;
    Ok(
        matches!(first_run, Some(Run::Repeated { number, count })
            if number == max_level as u32 && count == row_count),
    )
}

/// Marks each of the first `row_count` rows that has a value, if not all of them have one. Fails if
/// there are less levels.
fn mark_values(
    allocator: &mut SlabAllocator,
    level_bytes: &[u8],
    max_level: u16,
    row_count: usize,
) -> (result: Result<Option<SlabColumn<u8>>, UnaryError>)
    requires
        max_level > 0,
        row_count <= u32::MAX,
    ensures
        result matches Ok(marks) ==> are_marks_of(
            marks,
            page_levels(level_bytes@, max_level as nat),
            max_level as nat,
            row_count as nat,
        ),
{
    if do_levels_have_all_values(level_bytes, max_level, row_count)? {
        return Ok(None);
    }
    // There is room for one more word than the marks need.
    let byte_count = row_count / 8 + 16;
    let mut column = create_slab_column(allocator, byte_count)?;
    let marks = column.spare_mut(byte_count);
    let mut reader = RunReader::new(level_bytes, count_bits(max_level));
    if max_level == 1 {
        proof {
            reveal_with_fuel(bits_for, 2);
        }
        read_one_bit_marks(&mut reader, level_bytes, marks, row_count)?;
        return Ok(Some(column));
    }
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
    let marked = MarkedLevels::Only(max_level as u32);
    read_marks(&mut reader, level_bytes, marked, marks, 0, row_count)?;
    let ghost marked = marks@;
    proof {
        assert(column.values() =~= marked);
    }
    Ok(Some(column))
}

/// The bytes of a page that can be read here.
pub open spec fn joined_bytes_of(page: PageBytes<'_>) -> Option<Seq<u8>> {
    match page {
        PageBytes::Plain(buffers)
        | PageBytes::Dictionary(buffers)
        | PageBytes::DeltaBinaryPacked(buffers)
        | PageBytes::DeltaLengthByteArray(buffers)
        | PageBytes::Rle(buffers) => Some(joined(buffers@)),
        PageBytes::OtherEncoding | PageBytes::Skipped => None,
    }
}

/// If a bit is set, there are less before it than in total. If all are, each has all before it.
pub proof fn marked_rows_are_counted(marks: Seq<u8>, first: int, i: int, count: int)
    requires
        0 <= i < count,
        is_bit_set(marks, first + i),
    ensures
        count_set_bits(marks, first, i as nat) < count_set_bits(marks, first, count as nat),
        count_set_bits(marks, first, count as nat) == count ==> count_set_bits(
            marks,
            first,
            i as nat,
        ) == i,
    decreases count,
{
    set_bits_are_bounded(marks, first, i as nat);
    if i + 1 < count {
        marked_rows_are_counted(marks, first, i, count - 1);
        set_bits_are_bounded(marks, first, (count - 1) as nat);
    }
}

proof fn other_rows_are_not_counted(marks: Seq<u8>, first: int, i: int, count: int)
    requires
        0 <= i < count,
        !is_bit_set(marks, first + i),
    ensures
        count_set_bits(marks, first, count as nat) < count,
    decreases count,
{
    if i + 1 < count {
        other_rows_are_not_counted(marks, first, i, count - 1);
    } else {
        set_bits_are_bounded(marks, first, i as nat);
    }
}

proof fn set_bits_are_bounded(marks: Seq<u8>, first: int, count: nat)
    ensures
        count_set_bits(marks, first, count) <= count,
    decreases count,
{
    if count > 0 {
        set_bits_are_bounded(marks, first, (count - 1) as nat);
    }
}

} // verus!
