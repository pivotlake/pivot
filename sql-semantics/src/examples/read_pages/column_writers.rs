//! Writes what the pages of a column have into the memory of a new one.

use super::columns::ColumnWriter;
use super::dictionaries::OpenDictionary;
#[cfg(verus_only)]
use super::held_values::ValueInColumn;
use super::open_page::OpenPage;
#[cfg(verus_only)]
use super::open_page::is_row;
#[cfg(verus_only)]
use super::page_values::StoredAs;
use super::page_values::{HeldValue, PageBuffer};
#[cfg(verus_only)]
use super::value_reader::is_dictionary_of;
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
use crate::scan::decoding::value_tables::ValueTable;
#[cfg(verus_only)]
use crate::scan::page_encoding::ValueEncoding;
#[cfg(verus_only)]
use crate::scan::stored_pages::buffer_bytes;
use crate::scan::stored_pages::is_same_buffer;
use crate::sql::value::Value;
use arrow_array::ArrayRef;
use bytes::Bytes;
use dispatch::UnaryError;
use dispatch::arrays::{BitmapBuilder, SlabColumn};
use parquet_engine::PhysicalType;
use planner::types::Type;
use vstd::prelude::*;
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
    /// Which rows are not NULL, if some can be.
    marks: Option<BitmapBuilder>,
    /// The pages that have the longer texts.
    buffers: Vec<Bytes>,
    capacity: Ghost<nat>,
    max_level: Ghost<u16>,
    physical_type: Ghost<PhysicalType>,
    /// The bytes that the dictionary was read from.
    dictionary_bytes: Ghost<Seq<u8>>,
}

/// Whether there is a mark for each of the rows, if one can be NULL.
spec fn are_marks_for(marks: Option<BitmapBuilder>, max_level: u16, row_count: nat, capacity: nat) -> bool {
    match marks {
        Some(marks) => {
            &&& max_level > 0
            &&& marks.values().len() == row_count
            &&& marks.capacity() == capacity
        },
        None => max_level == 0,
    }
}

impl<'a, T: HeldValue> ColumnWriter for ValueWriter<'a, T> {
    closed spec fn is_valid(&self) -> bool {
        &&& T::is_for(*self.column_type)
        &&& self.values.values().len() <= self.capacity@ == self.values.capacity()
        &&& are_marks_for(
            self.marks,
            self.max_level@,
            self.values.values().len(),
            self.capacity@,
        )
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
        self.capacity@
    }

    closed spec fn column_type(&self) -> Type {
        *self.column_type
    }

    closed spec fn can_write(&self, page: OpenPage) -> bool {
        &&& page.max_level() == self.max_level@
        &&& page.physical_type() == self.physical_type@
        &&& page.encoding() matches ValueEncoding::Dictionary(bytes) ==> bytes
            == self.dictionary_bytes@
    }

    closed spec fn has_row(&self, i: int, value: Option<Value>) -> bool {
        is_row(
            self.values.values()[i],
            has_mark(self.marks, i),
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
        let buffer_count = self.buffers.len();
        let has_buffer = buffer_count > 0 && is_same_buffer(
            &self.buffers[buffer_count - 1],
            page.get_value_bytes(),
        );
        let number = if has_buffer {
            buffer_count - 1
        } else {
            buffer_count
        };
        if number > u32::MAX as usize {
            return Err(create_error("a column has more buffers than it can have"));
        }
        let buffer = PageBuffer { number: number as u32, earlier: Ghost(buffers_before) };
        proof {
            T::can_be_any_bits();
        }
        let places = self.values.spare_mut(count);
        let is_needed = page.read(self.column_type, self.dictionary, places, buffer)?;
        let ghost read = places@;
        if is_needed && !has_buffer {
            self.buffers.push(page.get_value_bytes().clone());
        }
        if let Some(marks) = &mut self.marks {
            page.append_marks(first, count, marks);
        }
        proof {
            let buffers = bytes_of_buffers(self.buffers@);
            let more = if is_needed && !has_buffer {
                seq![page_before.value_bytes()]
            } else {
                Seq::empty()
            };
            assert(buffers =~= buffers_before + more);
            assert(buffers =~= buffer.buffers(page_before.value_bytes(), is_needed));
            assert(self.values.values() == before.values.values() + read);
            assert forall|i: int, value: Option<Value>|
                0 <= i < before.row_count() && before.has_row(i, value) implies #[trigger] self.has_row(
                i,
                value,
            ) by {
                before.values.values()[i].stays_with_more_buffers(buffers_before, more);
            }
            assert forall|i: int| 0 <= i < count implies self.has_row(
                before.row_count() + i,
                #[trigger] page_before.value(*self.column_type, page_before.done() + i),
            ) by {
                assert(self.values.values()[before.row_count() + i] == read[i]);
                assert(has_mark(self.marks, before.row_count() + i) == page_before.has_value(
                    page_before.done() + i,
                )) by {
                    if self.marks is None {
                        page_before.all_have_values_without_levels();
                    }
                }
            }
            if let Some(dictionary) = self.dictionary {
                let stored_as = StoredAs {
                    physical_type: self.physical_type@,
                    column_type: self.column_type,
                };
                let values = dictionary.values();
                assert(is_dictionary_of(values, self.dictionary_bytes@, stored_as, buffers)) by {
                    assert forall|i: int| 0 <= i < values.len() implies (#[trigger] values[i]).value_in(
                        *self.column_type,
                        buffers,
                    ) == values[i].value_in(*self.column_type, buffers_before) by {
                        values[i].stays_with_more_buffers(buffers_before, more);
                    }
                }
            }
        }
        Ok(())
    }
}

impl<'a, T: HeldValue> ValueWriter<'a, T> {
    pub closed spec fn is_for(
        &self,
        max_level: u16,
        physical_type: PhysicalType,
        dictionary: Seq<u8>,
    ) -> bool {
        &&& self.max_level@ == max_level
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
        let marks = create_marks(allocator, capacity, max_level);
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
                capacity: Ghost(capacity as nat),
                max_level: Ghost(max_level),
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
                &&& has_mark(self.marks, row) ==> values[row].value_in(*self.column_type, buffers)
                    == Some(rows@[row])
                &&& !has_mark(self.marks, row) ==> values[row].can_be_unmarked(buffers) && rows@[row]
                    == Value::Null
            } by {
                assert(self.has_row(row, Some(rows@[row])));
            }
        }
        let column = T::create_column(self.values, self.buffers, self.marks, self.column_type)?;
        proof {
            assert(column.values() =~= rows@);
        }
        Ok(column)
    }
}

/// Writes a column of booleans.
pub struct BooleanWriter {
    values: BitmapBuilder,
    /// Which rows are not NULL, if some can be.
    marks: Option<BitmapBuilder>,
    capacity: Ghost<nat>,
    max_level: Ghost<u16>,
}

impl ColumnWriter for BooleanWriter {
    closed spec fn is_valid(&self) -> bool {
        &&& self.values.values().len() <= self.capacity@ == self.values.capacity()
        &&& are_marks_for(
            self.marks,
            self.max_level@,
            self.values.values().len(),
            self.capacity@,
        )
    }

    closed spec fn row_count(&self) -> nat {
        self.values.values().len()
    }

    closed spec fn capacity(&self) -> nat {
        self.capacity@
    }

    closed spec fn column_type(&self) -> Type {
        Type::Boolean
    }

    closed spec fn can_write(&self, page: OpenPage) -> bool {
        page.max_level() == self.max_level@
    }

    closed spec fn has_row(&self, i: int, value: Option<Value>) -> bool {
        value == Some(
            if has_mark(self.marks, i) {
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
        if let Some(marks) = &mut self.marks {
            page.append_marks(first, count, marks);
        }
        proof {
            let values = self.values.values();
            assert forall|i: int, value: Option<Value>|
                0 <= i < before.row_count() && before.has_row(i, value) implies #[trigger] self.has_row(
                i,
                value,
            ) by {
                assert(values.take(before.row_count() as int)[i] == values[i]);
            }
            assert forall|i: int| 0 <= i < count implies self.has_row(
                before.row_count() + i,
                #[trigger] page_before.value(Type::Boolean, page_before.done() + i),
            ) by {
                assert(has_mark(self.marks, before.row_count() + i) == page_before.has_value(
                    page_before.done() + i,
                )) by {
                    if self.marks is None {
                        page_before.all_have_values_without_levels();
                    }
                }
            }
        }
        Ok(())
    }
}

impl BooleanWriter {
    pub closed spec fn is_for(&self, max_level: u16) -> bool {
        self.max_level@ == max_level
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
            marks: create_marks(allocator, capacity, max_level),
            capacity: Ghost(capacity as nat),
            max_level: Ghost(max_level),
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
        let column = create_boolean_column(self.values, self.marks);
        proof {
            assert forall|i: int| 0 <= i < rows@.len() implies #[trigger] column.values()[i]
                == rows@[i] by {
                assert(self.has_row(i, Some(rows@[i])));
            }
            assert(column.values() =~= rows@);
        }
        column
    }
}

fn create_marks(allocator: &mut SlabAllocator, capacity: usize, max_level: u16) -> (marks: Option<
    BitmapBuilder,
>)
    requires
        capacity <= MAX_NEW_ROWS,
    ensures
        are_marks_for(marks, max_level, 0, capacity as nat),
{
    if max_level == 0 {
        None
    } else {
        Some(BitmapBuilder::with_capacity(allocator, capacity))
    }
}

} // verus!
