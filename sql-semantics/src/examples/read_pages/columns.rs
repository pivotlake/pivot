//! Decodes the pages of one column.

use super::page_values::{HeldValue, PageValues};
#[cfg(verus_only)]
use super::page_values::{encoding_of, held_type, read_held};
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
#[cfg(verus_only)]
use crate::pipeline::column_type::is_null_or_value;
use crate::pipeline::column_value::Bytes;
#[cfg(verus_only)]
use crate::pipeline::column_value::value_or_null;
use crate::pipeline::new_column::ColumnBuilder;
#[cfg(verus_only)]
use crate::pipeline::new_column::MAX_NEW_ROWS;
use crate::pipeline::operator::create_error;
#[cfg(verus_only)]
use crate::pipeline::ring_memory::SlabValues;
use crate::pipeline::ring_memory::{SlabAllocator, create_slab_column};
use crate::scan::decoding::joined_buffers::{JoinedBytes, join_buffers};
use crate::scan::decoding::page_parts::{find_page_parts, read_levels, read_positions};
#[cfg(verus_only)]
use crate::scan::decoding::runs::are_first_numbers;
#[cfg(verus_only)]
use crate::scan::page_encoding::{
    ValueEncoding, count_values, page_levels, page_positions, split_page,
};
#[cfg(verus_only)]
use crate::scan::stored_pages::{
    are_in_order, encoded_page, has_page_with, has_position, joined, page_with, stored_at,
    stored_value_of,
};
#[cfg(verus_only)]
use crate::sql::value::Value;
use arrow_array::{ArrayRef, RecordBatch};
use dispatch::UnaryError;
use parquet_engine::{PageBytes, StoredColumn};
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

    pub fn count(&self) -> (count: usize)
        ensures
            count == self.len(),
    {
        match self {
            RowsToRead::From { count, .. } => *count,
            RowsToRead::At(positions) => positions.len(),
        }
    }

    #[inline(always)]
    fn find_position(&self, i: usize) -> (position: u64)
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

/// Which values of a column to decode.
pub struct ColumnToRead<'a> {
    pub stored: StoredColumn<'a>,
    pub column_type: &'a Type,
    pub rows: RowsToRead<'a>,
}

impl ColumnToRead<'_> {
    /// The value of a row of the page at `i`.
    spec fn stored_value(&self, i: int, row: nat) -> Option<Value> {
        stored_value_of(self.stored, *self.column_type, *self.stored.pages()[i], row)
    }

    /// Whether `held` stands for what the column has in the row group's row at `position`.
    spec fn is_stored_value(&self, position: int, held: Value) -> bool {
        let value = read_held(held, *self.column_type);
        is_null_or_value(seq![value], 0, *self.column_type) ==> stored_at(
            self.stored,
            *self.column_type,
            position,
        ) == Some(value)
    }

    /// Whether `values` are those of the first rows to read.
    spec fn are_first_values(&self, values: Seq<Value>) -> bool {
        &&& values.len() <= self.rows.len()
        &&& forall|i: int|
            0 <= i < values.len() ==> self.is_stored_value(
                self.rows.position(i),
                #[trigger] values[i],
            )
    }

    /// Decodes the values. Fails if the type has no `HeldValue`.
    pub fn read(&self, allocator: &mut SlabAllocator) -> (result: Result<ArrayRef, UnaryError>)
        requires
            0 < self.rows.len() <= MAX_NEW_ROWS,
        ensures
            result matches Ok(values) ==> has_stored_values(
                values,
                self.stored,
                *self.column_type,
                self.rows,
            ),
    {
        let held = self.read_held_values(allocator)?;
        let batch = RecordBatch::create(vec![held]);
        let batch = batch.reinterpret_column(0, self.column_type.clone())?;
        let values = batch.column(0).clone();
        proof {
            batch.values_have_their_types();
            assert forall|i: int| 0 <= i < self.rows.len() implies stored_at(
                self.stored,
                *self.column_type,
                #[trigger] self.rows.position(i),
            ) == Some(values.values()[i]) by {
                assert(self.is_stored_value(self.rows.position(i), held.values()[i]));
                assert(batch.rows()[i][0] == read_held(held.values()[i], *self.column_type));
                assert(is_null_or_value(batch.rows()[i], 0, batch.column_types()[0]));
                assert(is_null_or_value(seq![values.values()[i]], 0, *self.column_type));
            }
        }
        Ok(values)
    }

    /// The same as the types that Arrow holds the values as.
    fn read_held_values(&self, allocator: &mut SlabAllocator) -> (result: Result<
        ArrayRef,
        UnaryError,
    >)
        requires
            self.rows.len() <= MAX_NEW_ROWS,
        ensures
            result matches Ok(values) ==> {
                &&& values.values().len() == self.rows.len()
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
            let buffers = match stored_pages[i].bytes() {
                PageBytes::Plain(buffers)
                | PageBytes::Dictionary(buffers)
                | PageBytes::DeltaBinaryPacked(buffers)
                | PageBytes::DeltaLengthByteArray(buffers)
                | PageBytes::Rle(buffers) => buffers,
                PageBytes::OtherEncoding | PageBytes::Skipped => {
                    return Err(create_error("the values of a page cannot be read"));
                },
            };
            pages.push(join_buffers(allocator, buffers)?);
        }
        let physical_type = self.stored.physical_type();
        let dictionary_bytes = match self.stored.dictionary_page() {
            Some(page) => Some(join_buffers(allocator, &page.buffers)?),
            None => None,
        };
        let dictionary = match (&dictionary_bytes, self.stored.dictionary_page()) {
            (Some(bytes), Some(page)) => Some(
                PageValues::new(allocator, bytes.as_slice(), physical_type, page.entry_count)?,
            ),
            _ => None,
        };
        let pages = OpenPages { bytes: &pages, dictionary };
        match self.column_type {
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
            Type::Binary => self.read_pages::<Bytes>(allocator, &pages),
            _ => Err(create_error("a column has a type that is not read here")),
        }
    }

    fn read_pages<'a, T: HeldValue<'a> + 'a>(
        &self,
        allocator: &mut SlabAllocator,
        pages: &OpenPages<'a>,
    ) -> (result: Result<ArrayRef, UnaryError>)
        requires
            self.rows.len() <= MAX_NEW_ROWS,
            pages.are_of(self.stored),
            held_type(*self.column_type) == T::column_type(),
        ensures
            result matches Ok(values) ==> {
                &&& values.values().len() == self.rows.len()
                &&& self.are_first_values(values.values())
                &&& values.column_type() == T::column_type()
            },
    {
        let stored_pages = self.stored.pages();
        let row_count = self.rows.count();
        let mut values = ColumnBuilder::<'a, T>::new(allocator, row_count);
        let mut count = 0;
        for i in 0..stored_pages.len()
            invariant
                self.rows.len() <= MAX_NEW_ROWS,
                pages.are_of(self.stored),
                held_type(*self.column_type) == T::column_type(),
                stored_pages == self.stored.pages(),
                self.are_first_values(values@),
                count == values@.len(),
                row_count == self.rows.len(),
                values.capacity() == row_count,
                values.column_type() == T::column_type(),
        {
            if count < row_count {
                let next = self.rows.find_position(count);
                let page_start = stored_pages[i].first_row() as u64;
                if page_start <= next && next < page_start + stored_pages[i].row_count() as u64 {
                    count = self.read_page(allocator, pages, i, &mut values, count)?;
                }
            }
        }
        if count < row_count {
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
            self.rows.len() <= MAX_NEW_ROWS,
            pages.are_of(self.stored),
            held_type(*self.column_type) == T::column_type(),
            i < self.stored.pages().len(),
            self.are_first_values(old(values)@),
            count == old(values)@.len(),
            old(values).capacity() == self.rows.len(),
        ensures
            result matches Ok(count) ==> {
                &&& self.are_first_values(final(values)@)
                &&& count == final(values)@.len()
                &&& final(values).capacity() == old(values).capacity()
                &&& final(values).column_type() == old(values).column_type()
            },
    {
        let stored_pages = self.stored.pages();
        let page = &*stored_pages[i];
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
            PageBytes::Dictionary(_) => (None, read_positions(allocator, parts.values, page_rows)?),
            encoded => (
                Some(PageValues::of_page(allocator, encoded, parts.values, physical_type, page_rows)?),
                create_slab_column(allocator, 0)?,
            ),
        };
        let page_values = match (&own_values, &pages.dictionary) {
            (Some(own_values), _) => own_values,
            (None, Some(dictionary)) => dictionary,
            (None, None) => return Err(create_error("a dictionary is missing")),
        };
        let ghost all_levels = page_levels(parts.levels@, max_level as nat);
        let row_count = self.rows.count();
        let mut count = count;
        let mut next_value: usize = 0;
        for row in 0..page_rows
            invariant
                self.rows.len() <= MAX_NEW_ROWS,
                pages.are_of(self.stored),
                held_type(*self.column_type) == T::column_type(),
                i < self.stored.pages().len(),
                are_in_order(self.stored.pages()@),
                *page == *self.stored.pages()[i as int],
                has_bytes_of(bytes@, page.bytes()),
                max_level == self.stored.max_definition_level(),
                page_rows == page.row_count(),
                split_page(bytes@, max_level as nat) == Some((parts.levels@, parts.values@)),
                all_levels == page_levels(parts.levels@, max_level as nat),
                are_first_numbers(
                    levels.values(),
                    all_levels,
                    page_rows as nat,
                ),
                max_level > 0 ==> levels.values().len() == page_rows,
                page_values.is_valid(),
                page_values.physical_type == self.stored.physical_type(),
                match page.bytes() {
                    PageBytes::Dictionary(_) => {
                        &&& own_values is None
                        &&& self.stored.dictionary_page() matches Some(dictionary)
                            && page_values.bytes@ == joined(dictionary.buffers@)
                        &&& page_values.encoding@ == ValueEncoding::Plain
                        &&& are_first_numbers(
                            positions.values(),
                            page_positions(parts.values@),
                            page_rows as nat,
                        )
                    },
                    _ => {
                        &&& own_values is Some
                        &&& page_values.bytes@ == parts.values@
                        &&& encoding_of(page.bytes()) == Some(page_values.encoding@)
                    },
                },
                next_value == count_values(all_levels, max_level as nat, row as nat),
                next_value <= row,
                self.are_first_values(values@),
                count == values@.len(),
                row_count == self.rows.len(),
                values.capacity() == row_count,
                values.capacity() == old(values).capacity(),
                values.column_type() == old(values).column_type(),
        {
            if count == row_count {
                return Ok(count);
            }
            let is_there = max_level == 0 || levels.as_slice()[row] == max_level as u32;
            if page.first_row() as u64 + row as u64 == self.rows.find_position(count) {
                let ghost stored_value = self.stored_value(i as int, row as nat);
                let value = if !is_there {
                    None
                } else {
                    let position = if own_values.is_some() {
                        next_value
                    } else if next_value < positions.len() {
                        positions.as_slice()[next_value] as usize
                    } else {
                        return Err(create_error("a page has less positions than values"));
                    };
                    let value = T::read_value(page_values, self.column_type, position);
                    if value.is_none() {
                        return Err(create_error("a page does not have a value of a row"));
                    }
                    proof {
                        assert(stored_value == page_values.value(
                            *self.column_type,
                            position as nat,
                        ));
                    }
                    value
                };
                proof {
                    assert(!is_there ==> stored_value == Some(Value::Null));
                    assert(has_position(*page, self.rows.position(count as int)));
                    a_page_has_the_value(self.stored, i as int, self.rows.position(count as int));
                    assert(self.is_stored_value(
                        self.rows.position(count as int),
                        value_or_null(value),
                    ));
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
proof fn a_page_has_the_value(stored: StoredColumn<'_>, i: int, position: int)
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

/// Whether `bytes` are those of a page that `stored` are the buffers of.
pub open spec fn has_bytes_of(bytes: Seq<u8>, stored: PageBytes<'_>) -> bool {
    match stored {
        PageBytes::Plain(buffers)
        | PageBytes::Dictionary(buffers)
        | PageBytes::DeltaBinaryPacked(buffers)
        | PageBytes::DeltaLengthByteArray(buffers)
        | PageBytes::Rle(buffers) => bytes == joined(buffers@),
        PageBytes::OtherEncoding | PageBytes::Skipped => false,
    }
}

/// The pages of a column, each in one piece.
struct OpenPages<'a> {
    bytes: &'a [JoinedBytes<'a>],
    dictionary: Option<PageValues<'a>>,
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
                &&& values.encoding@ == ValueEncoding::Plain
                &&& values.bytes@ == joined(page.buffers@)
                &&& values.physical_type == stored.physical_type()
            },
            (None, None) => true,
            _ => false,
        }
    }
}

} // verus!
