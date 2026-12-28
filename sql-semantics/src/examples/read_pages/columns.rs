//! Decodes the pages of one column.

use super::plain_values::{HeldValue, PlainValues};
#[cfg(verus_only)]
use super::plain_values::{held_type, read_held};
#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
#[cfg(verus_only)]
use crate::pipeline::column_type::is_null_or_value;
#[cfg(verus_only)]
use crate::pipeline::column_value::value_or_null;
use crate::pipeline::new_column::ColumnBuilder;
#[cfg(verus_only)]
use crate::pipeline::new_column::MAX_NEW_ROWS;
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::{RingVec, SlabAllocator};
use crate::scan::decoding::joined_buffers::{JoinedBytes, join_buffers};
use crate::scan::decoding::page_parts::{find_page_parts, read_levels, read_positions};
#[cfg(verus_only)]
use crate::scan::decoding::runs::are_first_numbers;
#[cfg(verus_only)]
use crate::scan::page_encoding::{count_values, page_levels, page_positions, split_page};
#[cfg(verus_only)]
use crate::scan::stored_pages::{
    has_values_of, joined, stored_value_of, type_in_range, value_in_table,
};
#[cfg(verus_only)]
use crate::sql::value::Value;
use arrow_array::ArrayRef;
use dispatch::UnaryError;
use parquet_engine::{DecodeRange, PageBytes, StoredColumn};
use planner::types::Type;
use vstd::prelude::*;

verus! {

/// Which values of a range to decode.
pub struct ColumnToRead<'a> {
    pub range: Ghost<DecodeRange>,
    pub column: Ghost<int>,
    pub stored: StoredColumn<'a>,
    pub column_type: &'a Type,
    /// The first row, as the row group counts them.
    pub first_row: u32,
    pub row_count: usize,
}

impl ColumnToRead<'_> {
    pub open spec fn is_valid(&self) -> bool {
        &&& has_values_of(self.stored, self.range@, self.column@)
        &&& type_in_range(self.range@, self.column@) == *self.column_type
        &&& self.row_count <= MAX_NEW_ROWS
    }

    /// The value of a row of the page at `i`.
    pub open spec fn stored_value(&self, i: int, row: nat) -> Option<Value> {
        let column_type = type_in_range(self.range@, self.column@);
        stored_value_of(self.stored, column_type, *self.stored.pages()[i], row)
    }

    /// Whether `held` stands for what the table has in the column's row at `position`.
    pub open spec fn is_table_value(&self, position: int, held: Value) -> bool {
        let value = read_held(held, *self.column_type);
        is_null_or_value(seq![value], 0, *self.column_type) ==> value == value_in_table(
            self.range@,
            self.column@,
            position,
        )
    }

    /// Whether `values` are those of the first rows to read.
    pub open spec fn are_first_values(&self, values: Seq<Value>) -> bool {
        &&& values.len() <= self.row_count
        &&& forall|i: int|
            0 <= i < values.len() ==> self.is_table_value(
                self.first_row + i,
                #[trigger] values[i],
            )
    }

    /// Whether every page has an encoding that is read here.
    pub fn has_known_encodings(&self) -> bool {
        let has_dictionary = self.stored.dictionary_page().is_some();
        for page in self.stored.pages() {
            let is_known = match page.bytes() {
                PageBytes::Plain(_) => true,
                PageBytes::Dictionary(_) => has_dictionary,
                PageBytes::OtherEncoding | PageBytes::Skipped => false,
            };
            if !is_known {
                return false;
            }
        }
        true
    }

    /// Decodes the values. A column is not read here if its type has no `HeldValue`.
    pub fn read(&self, allocator: &mut SlabAllocator) -> (result: Result<
        Option<ArrayRef>,
        UnaryError,
    >)
        requires
            self.is_valid(),
        ensures
            result matches Ok(Some(values)) ==> {
                &&& values.values().len() == self.row_count
                &&& self.are_first_values(values.values())
                &&& values.column_type() == held_type(*self.column_type)
            },
    {
        let mut pages: Vec<JoinedBytes> = Vec::new();
        let stored_pages = self.stored.pages();
        for i in 0..stored_pages.len()
            invariant
                stored_pages == self.stored.pages(),
                pages.len() == i,
                forall|i: int|
                    0 <= i < pages.len() ==> has_bytes_of(
                        #[trigger] pages[i]@,
                        stored_pages[i].bytes(),
                    ),
        {
            let bytes = match stored_pages[i].bytes() {
                PageBytes::Plain(buffers) | PageBytes::Dictionary(buffers) => join_buffers(
                    allocator,
                    buffers,
                )?,
                PageBytes::OtherEncoding | PageBytes::Skipped => return Ok(None),
            };
            pages.push(bytes);
        }
        let physical_type = self.stored.physical_type();
        let dictionary_bytes = match self.stored.dictionary_page() {
            Some(page) => Some(join_buffers(allocator, &page.buffers)?),
            None => None,
        };
        let dictionary = match &dictionary_bytes {
            Some(bytes) => Some(PlainValues::new(allocator, bytes.as_slice(), physical_type)?),
            None => None,
        };
        let pages = OpenPages { bytes: &pages, dictionary };
        let values = match self.column_type {
            Type::Boolean => self.read_pages::<bool>(allocator, &pages),
            Type::Int8 => self.read_pages::<i8>(allocator, &pages),
            Type::Int16 => self.read_pages::<i16>(allocator, &pages),
            Type::Int32 | Type::Date => self.read_pages::<i32>(allocator, &pages),
            Type::Int64 | Type::Timestamp | Type::TimestampTz => self.read_pages::<i64>(
                allocator,
                &pages,
            ),
            Type::UInt8 => self.read_pages::<u8>(allocator, &pages),
            Type::UInt16 => self.read_pages::<u16>(allocator, &pages),
            Type::UInt32 => self.read_pages::<u32>(allocator, &pages),
            Type::UInt64 => self.read_pages::<u64>(allocator, &pages),
            Type::Decimal { precision, .. } if *precision <= 18 => self.read_pages::<i64>(
                allocator,
                &pages,
            ),
            Type::Decimal { .. } | Type::Int128 => self.read_pages::<i128>(allocator, &pages),
            Type::Float32 => self.read_pages::<f32>(allocator, &pages),
            Type::Float64 => self.read_pages::<f64>(allocator, &pages),
            Type::Utf8 => self.read_pages::<&[u8]>(allocator, &pages),
            _ => return Ok(None),
        };
        Ok(Some(values?))
    }

    fn read_pages<'a, T: HeldValue<'a> + 'a>(
        &self,
        allocator: &mut SlabAllocator,
        pages: &OpenPages<'a>,
    ) -> (result: Result<ArrayRef, UnaryError>)
        requires
            self.is_valid(),
            pages.are_of(self.stored),
            held_type(*self.column_type) == T::column_type(),
        ensures
            result matches Ok(values) ==> {
                &&& values.values().len() == self.row_count
                &&& self.are_first_values(values.values())
                &&& values.column_type() == T::column_type()
            },
    {
        let stored_pages = self.stored.pages();
        let mut values = ColumnBuilder::<'a, T>::new(allocator, self.row_count);
        let mut count = 0;
        for i in 0..stored_pages.len()
            invariant
                self.is_valid(),
                pages.are_of(self.stored),
                held_type(*self.column_type) == T::column_type(),
                stored_pages == self.stored.pages(),
                self.are_first_values(values@),
                count == values@.len(),
                values.capacity() == self.row_count,
                values.column_type() == T::column_type(),
        {
            let next = self.first_row as u64 + count as u64;
            let page_start = stored_pages[i].first_row() as u64;
            if count < self.row_count && page_start <= next && next < page_start
                + stored_pages[i].row_count() as u64 {
                count = self.read_page(allocator, pages, i, &mut values, count)?;
            }
        }
        if count < self.row_count {
            return Err(create_error("a page is missing"));
        }
        Ok(values.finish())
    }

    /// Reads the rows that the page at `i` has of those after the first `count`, and returns how
    /// many were read by then.
    fn read_page<'a, T: HeldValue<'a> + 'a>(
        &self,
        allocator: &mut SlabAllocator,
        pages: &OpenPages<'a>,
        i: usize,
        values: &mut ColumnBuilder<'a, T>,
        count: usize,
    ) -> (result: Result<usize, UnaryError>)
        requires
            self.is_valid(),
            pages.are_of(self.stored),
            held_type(*self.column_type) == T::column_type(),
            i < self.stored.pages().len(),
            self.are_first_values(old(values)@),
            count == old(values)@.len(),
            old(values).capacity() == self.row_count,
            self.stored.pages()[i as int].first_row() <= self.first_row + count,
        ensures
            result matches Ok(count) ==> {
                &&& self.are_first_values(final(values)@)
                &&& count == final(values)@.len()
                &&& final(values).capacity() == old(values).capacity()
                &&& final(values).column_type() == old(values).column_type()
            },
    {
        let page = &*self.stored.pages()[i];
        let bytes = pages.bytes[i].as_slice();
        let max_level = self.stored.max_definition_level();
        let page_rows = page.row_count() as usize;
        let parts = find_page_parts(bytes, max_level)?;
        let levels = read_levels(allocator, parts.levels, max_level, page_rows)?;
        if max_level > 0 && levels.len() < page_rows {
            return Err(create_error("a page has less levels than rows"));
        }
        let physical_type = self.stored.physical_type();
        let (own_values, positions) = match page.bytes() {
            PageBytes::Plain(_) => (
                Some(PlainValues::new(allocator, parts.values, physical_type)?),
                RingVec::new(),
            ),
            PageBytes::Dictionary(_) => (None, read_positions(allocator, parts.values, page_rows)?),
            PageBytes::OtherEncoding | PageBytes::Skipped => {
                return Err(create_error("a page has an encoding that is not read here"));
            },
        };
        let plain_values = match (&own_values, &pages.dictionary) {
            (Some(own_values), _) => own_values,
            (None, Some(dictionary)) => dictionary,
            (None, None) => return Err(create_error("a dictionary is missing")),
        };
        let ghost all_levels = page_levels(parts.levels@, max_level as nat);
        let mut count = count;
        let mut next_value: usize = 0;
        for row in 0..page_rows
            invariant
                self.is_valid(),
                pages.are_of(self.stored),
                held_type(*self.column_type) == T::column_type(),
                i < self.stored.pages().len(),
                *page == *self.stored.pages()[i as int],
                has_bytes_of(bytes@, page.bytes()),
                max_level == self.stored.max_definition_level(),
                page_rows == page.row_count(),
                split_page(bytes@, max_level as nat) == Some((parts.levels@, parts.values@)),
                all_levels == page_levels(parts.levels@, max_level as nat),
                are_first_numbers(
                    levels@,
                    all_levels,
                    page_rows as nat,
                ),
                max_level > 0 ==> levels@.len() == page_rows,
                plain_values.is_valid(),
                plain_values.physical_type == self.stored.physical_type(),
                match page.bytes() {
                    PageBytes::Plain(_) => own_values is Some && plain_values.bytes@
                        == parts.values@,
                    PageBytes::Dictionary(_) => {
                        &&& own_values is None
                        &&& self.stored.dictionary_page() matches Some(dictionary)
                            && plain_values.bytes@ == joined(dictionary.buffers@)
                        &&& are_first_numbers(
                            positions@,
                            page_positions(parts.values@),
                            page_rows as nat,
                        )
                    },
                    _ => false,
                },
                next_value == count_values(all_levels, max_level as nat, row as nat),
                next_value <= row,
                self.are_first_values(values@),
                count == values@.len(),
                values.capacity() == self.row_count,
                values.capacity() == old(values).capacity(),
                values.column_type() == old(values).column_type(),
                count < self.row_count ==> page.first_row() + row <= self.first_row + count,
        {
            if count == self.row_count {
                return Ok(count);
            }
            let is_there = max_level == 0 || levels.get(row) == max_level as u32;
            if page.first_row() as u64 + row as u64 == self.first_row as u64 + count as u64 {
                let ghost stored_value = self.stored_value(i as int, row as nat);
                let value = if !is_there {
                    None
                } else {
                    let position = if own_values.is_some() {
                        next_value
                    } else if next_value < positions.len() {
                        positions.get(next_value) as usize
                    } else {
                        return Err(create_error("a page has less positions than values"));
                    };
                    let value = T::read_plain(plain_values, self.column_type, position);
                    if value.is_none() {
                        return Err(create_error("a page does not have a value of a row"));
                    }
                    proof {
                        assert(stored_value == plain_values.value(
                            *self.column_type,
                            position as nat,
                        ));
                    }
                    value
                };
                proof {
                    assert(!is_there ==> stored_value == Some(Value::Null));
                    assert(self.is_table_value(self.first_row + count, value_or_null(value)));
                }
                values.push(allocator, value)?;
                count += 1;
            }
            if is_there {
                next_value += 1;
            }
        }
        Ok(count)
    }
}

/// Whether `bytes` are those of a page that `stored` are the buffers of.
pub open spec fn has_bytes_of(bytes: Seq<u8>, stored: PageBytes<'_>) -> bool {
    match stored {
        PageBytes::Plain(buffers) | PageBytes::Dictionary(buffers) => bytes == joined(buffers@),
        PageBytes::OtherEncoding | PageBytes::Skipped => false,
    }
}

/// The pages of a column, each in one piece.
struct OpenPages<'a> {
    bytes: &'a [JoinedBytes<'a>],
    dictionary: Option<PlainValues<'a>>,
}

impl OpenPages<'_> {
    spec fn are_of(&self, stored: StoredColumn<'_>) -> bool {
        &&& self.bytes.len() == stored.pages().len()
        &&& forall|i: int|
            0 <= i < self.bytes.len() ==> has_bytes_of(
                #[trigger] self.bytes[i]@,
                stored.pages()[i].bytes(),
            )
        &&& match (self.dictionary, stored.dictionary_page()) {
            (Some(values), Some(page)) => {
                &&& values.is_valid()
                &&& values.bytes@ == joined(page.buffers@)
                &&& values.physical_type == stored.physical_type()
            },
            (None, None) => true,
            _ => false,
        }
    }
}

} // verus!
