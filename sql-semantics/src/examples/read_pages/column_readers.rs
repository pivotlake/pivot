//! Reads the values of a column. A reader keeps the dictionary and the page that it used last, so it
//! goes on with these if the next range has more rows of the same row group.

use super::column_writers::{BooleanWriter, ValueWriter};
#[cfg(verus_only)]
use super::columns::{ColumnWriter, dictionary_bytes_of, has_stored_values, is_page_at};
use super::columns::{LastPage, RowsToRead};
use super::dictionaries::OpenDictionary;
#[cfg(verus_only)]
use super::held_values::ValueInColumn;
#[cfg(verus_only)]
use super::open_page::OpenPage;
use super::page_values::HeldValue;
#[cfg(verus_only)]
use crate::pipeline::new_column::MAX_NEW_ROWS;
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::scan::stored_pages::{stored_at, stored_texts_are_utf8};
#[cfg(verus_only)]
use crate::sql::value::Value;
use arrow_array::ArrayRef;
use dispatch::UnaryError;
use parquet_engine::StoredColumn;
use planner::types::Type;
use vstd::prelude::*;
#[cfg(verus_only)]
use vstd::utf8::valid_utf8;

verus! {

/// The memory that a decoder writes to. The allocator of the batches starts over at the same place
/// once nothing uses the last batch any more, so that this place stays in the cache. What is kept
/// for the next batches would prevent that.
pub struct DecoderMemory {
    pub batches: SlabAllocator,
    /// For what is kept of a page or a dictionary.
    pub pages: SlabAllocator,
}

impl DecoderMemory {
    /// Only a worker can create one.
    pub fn create() -> Self {
        DecoderMemory { batches: SlabAllocator::new(false), pages: SlabAllocator::new(false) }
    }
}

/// Reads columns whose values are held as `T`.
#[verifier::reject_recursive_types(T)]
struct ColumnReader<T: HeldValue> {
    dictionary: Option<OpenDictionary<T>>,
    page: LastPage,
}

impl<T: HeldValue> ColumnReader<T> {
    spec fn is_valid(&self, column_type: Type) -> bool {
        &&& T::is_for(column_type)
        &&& self.dictionary matches Some(dictionary) ==> dictionary.is_valid(column_type)
        &&& self.page.is_valid(self.dictionary_bytes())
    }

    spec fn dictionary_bytes(&self) -> Option<Seq<u8>> {
        match self.dictionary {
            Some(dictionary) => Some(dictionary.bytes()),
            None => None,
        }
    }

    fn new(column_type: &Type) -> (reader: Self)
        requires
            T::is_for(*column_type),
        ensures
            reader.is_valid(*column_type),
    {
        let page = LastPage::create();
        proof {
            page.a_closed_page_is_valid(None);
        }
        ColumnReader { dictionary: None, page }
    }

    /// Decodes the dictionary of the column, unless it is the one that was used last.
    fn open_dictionary(
        &mut self,
        allocator: &mut SlabAllocator,
        stored: StoredColumn<'_>,
        column_type: &Type,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_valid(*column_type),
        ensures
            result is Ok ==> {
                &&& final(self).is_valid(*column_type)
                &&& final(self).dictionary_bytes() == dictionary_bytes_of(stored)
                &&& final(self).dictionary matches Some(dictionary) ==> dictionary.physical_type()
                    == stored.physical_type()
            },
    {
        let physical_type = stored.physical_type();
        let is_open = match (&self.dictionary, stored.dictionary_page()) {
            (Some(dictionary), Some(page)) => dictionary.is_of(page, physical_type),
            (None, None) => true,
            _ => false,
        };
        if is_open {
            return Ok(());
        }
        self.dictionary = None;
        self.page = LastPage::create();
        if let Some(page) = stored.dictionary_page() {
            let dictionary = OpenDictionary::new(allocator, page, physical_type, column_type)?;
            self.dictionary = Some(dictionary);
        }
        proof {
            self.page.a_closed_page_is_valid(self.dictionary_bytes());
        }
        Ok(())
    }

    fn read(
        &mut self,
        memory: &mut DecoderMemory,
        stored: StoredColumn<'_>,
        column_type: &Type,
        rows: RowsToRead<'_>,
    ) -> (result: Result<ArrayRef, UnaryError>)
        requires
            old(self).is_valid(*column_type),
            0 < rows.len() <= MAX_NEW_ROWS,
            rows.are_in_order(),
        ensures
            result matches Ok(values) ==> {
                &&& final(self).is_valid(*column_type)
                &&& has_stored_values(values, stored, *column_type, rows)
            },
    {
        hide(stored_at);
        self.open_dictionary(&mut memory.pages, stored, column_type)?;
        let max_level = stored.max_definition_level();
        let ghost physical_type = stored.physical_type();
        let ghost dictionary_bytes = match dictionary_bytes_of(stored) {
            Some(bytes) => bytes,
            None => Seq::empty(),
        };
        let mut writer = ValueWriter::new(
            &mut memory.batches,
            rows.count(),
            max_level,
            column_type,
            self.dictionary.as_ref(),
            Ghost(physical_type),
            Ghost(dictionary_bytes),
        )?;
        proof {
            assert forall|page: OpenPage, i: int|
                0 <= i < stored.pages().len() && #[trigger] is_page_at(page, stored, i) implies
                writer.can_write(page) by {
                writer.can_write_pages_of(page, max_level, physical_type, dictionary_bytes);
            }
        }
        self.page.read_rows(&mut memory.pages, stored, rows, &mut writer)?;
        self.page.close_finished();
        let ghost values = values_in_rows(stored, *column_type, rows);
        proof {
            assert forall|i: int| 0 <= i < rows.len() implies {
                &&& writer.has_row(i, Some(#[trigger] values[i]))
                &&& stored_at(stored, *column_type, rows.position(i)) == Some(values[i])
                &&& values[i] matches Value::Text(text) ==> valid_utf8(text)
            } by {
                let value = stored_at(stored, *column_type, rows.position(i));
                assert(writer.has_row(i, value));
                writer.a_row_has_a_value(i, value);
                texts_are_utf8(stored, *column_type, rows.position(i));
            }
        }
        writer.finish(Ghost(values))
    }
}

/// What the column has in `rows`.
spec fn values_in_rows(stored: StoredColumn<'_>, column_type: Type, rows: RowsToRead<'_>) -> Seq<
    Value,
> {
    Seq::new(
        rows.len(),
        |i: int| stored_at(stored, column_type, rows.position(i))->0,
    )
}

/// Only a column of texts has values that are texts.
proof fn texts_are_utf8(stored: StoredColumn<'_>, column_type: Type, position: int)
    ensures
        stored_at(stored, column_type, position) matches Some(Value::Text(text)) ==> valid_utf8(
            text,
        ),
{
    if column_type is Utf8 {
        stored_texts_are_utf8(stored, position);
    }
}

/// Reads a column of booleans. Nothing stores these in a dictionary.
fn read_booleans(
    page: &mut LastPage,
    memory: &mut DecoderMemory,
    stored: StoredColumn<'_>,
    rows: RowsToRead<'_>,
) -> (result: Result<ArrayRef, UnaryError>)
    requires
        old(page).is_valid(None),
        0 < rows.len() <= MAX_NEW_ROWS,
        rows.are_in_order(),
    ensures
        result matches Ok(values) ==> {
            &&& final(page).is_valid(None)
            &&& has_stored_values(values, stored, Type::Boolean, rows)
        },
{
    hide(stored_at);
    if stored.dictionary_page().is_some() {
        return Err(create_error("a column of booleans has a dictionary"));
    }
    let max_level = stored.max_definition_level();
    let mut writer = BooleanWriter::new(&mut memory.batches, rows.count(), max_level);
    proof {
        assert forall|page: OpenPage, i: int|
            0 <= i < stored.pages().len() && #[trigger] is_page_at(page, stored, i) implies
            writer.can_write(page) by {
            writer.can_write_pages_of(page, max_level);
        }
    }
    page.read_rows(&mut memory.pages, stored, rows, &mut writer)?;
    page.close_finished();
    let ghost values = values_in_rows(stored, Type::Boolean, rows);
    proof {
        assert forall|i: int| 0 <= i < rows.len() implies {
            &&& writer.has_row(i, Some(#[trigger] values[i]))
            &&& stored_at(stored, Type::Boolean, rows.position(i)) == Some(values[i])
        } by {
            let value = stored_at(stored, Type::Boolean, rows.position(i));
            assert(writer.has_row(i, value));
            writer.a_row_has_a_value(i, value);
        }
    }
    Ok(writer.finish(Ghost(values)))
}

/// A reader for each type that values are held as.
enum TypedReader {
    Boolean(LastPage),
    Int8(ColumnReader<i8>),
    Int16(ColumnReader<i16>),
    Int32(ColumnReader<i32>),
    Int64(ColumnReader<i64>),
    Int128(ColumnReader<i128>),
    UInt8(ColumnReader<u8>),
    UInt16(ColumnReader<u16>),
    UInt32(ColumnReader<u32>),
    UInt64(ColumnReader<u64>),
    Float32(ColumnReader<f32>),
    Float64(ColumnReader<f64>),
    Text(ColumnReader<u128>),
}

impl TypedReader {
    spec fn is_valid(&self, column_type: Type) -> bool {
        match self {
            TypedReader::Boolean(page) => column_type is Boolean && page.is_valid(None),
            TypedReader::Int8(reader) => reader.is_valid(column_type),
            TypedReader::Int16(reader) => reader.is_valid(column_type),
            TypedReader::Int32(reader) => reader.is_valid(column_type),
            TypedReader::Int64(reader) => reader.is_valid(column_type),
            TypedReader::Int128(reader) => reader.is_valid(column_type),
            TypedReader::UInt8(reader) => reader.is_valid(column_type),
            TypedReader::UInt16(reader) => reader.is_valid(column_type),
            TypedReader::UInt32(reader) => reader.is_valid(column_type),
            TypedReader::UInt64(reader) => reader.is_valid(column_type),
            TypedReader::Float32(reader) => reader.is_valid(column_type),
            TypedReader::Float64(reader) => reader.is_valid(column_type),
            TypedReader::Text(reader) => reader.is_valid(column_type),
        }
    }

    /// Fails if a column of this type is not read here.
    fn new(column_type: &Type) -> (result: Result<Self, UnaryError>)
        ensures
            result matches Ok(reader) ==> reader.is_valid(*column_type),
    {
        let reader = match column_type {
            Type::Boolean => {
                let page = LastPage::create();
                proof {
                    page.a_closed_page_is_valid(None);
                }
                TypedReader::Boolean(page)
            },
            Type::Int64 | Type::Timestamp | Type::TimestampTz => TypedReader::Int64(
                ColumnReader::new(column_type),
            ),
            Type::Decimal { precision, .. } if *precision <= 18 => TypedReader::Int64(
                ColumnReader::new(column_type),
            ),
            Type::Decimal { .. } | Type::Int128 => TypedReader::Int128(
                ColumnReader::new(column_type),
            ),
            Type::Int8 => TypedReader::Int8(ColumnReader::new(column_type)),
            Type::Int16 => TypedReader::Int16(ColumnReader::new(column_type)),
            Type::Int32 | Type::Date => TypedReader::Int32(ColumnReader::new(column_type)),
            Type::UInt8 => TypedReader::UInt8(ColumnReader::new(column_type)),
            Type::UInt16 => TypedReader::UInt16(ColumnReader::new(column_type)),
            Type::UInt32 => TypedReader::UInt32(ColumnReader::new(column_type)),
            Type::UInt64 => TypedReader::UInt64(ColumnReader::new(column_type)),
            Type::Float32 => TypedReader::Float32(ColumnReader::new(column_type)),
            Type::Float64 => TypedReader::Float64(ColumnReader::new(column_type)),
            Type::Utf8 | Type::Binary => TypedReader::Text(ColumnReader::new(column_type)),
            _ => return Err(create_error("a column has a type that is not read here")),
        };
        Ok(reader)
    }

    fn read(
        &mut self,
        memory: &mut DecoderMemory,
        stored: StoredColumn<'_>,
        column_type: &Type,
        rows: RowsToRead<'_>,
    ) -> (result: Result<ArrayRef, UnaryError>)
        requires
            old(self).is_valid(*column_type),
            0 < rows.len() <= MAX_NEW_ROWS,
            rows.are_in_order(),
        ensures
            result matches Ok(values) ==> {
                &&& final(self).is_valid(*column_type)
                &&& has_stored_values(values, stored, *column_type, rows)
            },
    {
        match self {
            TypedReader::Boolean(page) => read_booleans(page, memory, stored, rows),
            TypedReader::Int8(reader) => reader.read(memory, stored, column_type, rows),
            TypedReader::Int16(reader) => reader.read(memory, stored, column_type, rows),
            TypedReader::Int32(reader) => reader.read(memory, stored, column_type, rows),
            TypedReader::Int64(reader) => reader.read(memory, stored, column_type, rows),
            TypedReader::Int128(reader) => reader.read(memory, stored, column_type, rows),
            TypedReader::UInt8(reader) => reader.read(memory, stored, column_type, rows),
            TypedReader::UInt16(reader) => reader.read(memory, stored, column_type, rows),
            TypedReader::UInt32(reader) => reader.read(memory, stored, column_type, rows),
            TypedReader::UInt64(reader) => reader.read(memory, stored, column_type, rows),
            TypedReader::Float32(reader) => reader.read(memory, stored, column_type, rows),
            TypedReader::Float64(reader) => reader.read(memory, stored, column_type, rows),
            TypedReader::Text(reader) => reader.read(memory, stored, column_type, rows),
        }
    }
}

/// Reads one column after the other. If the next one has the same type, this goes on with what it
/// kept of the last one.
pub struct KeptColumn {
    reader: Option<(Type, TypedReader)>,
}

impl KeptColumn {
    pub closed spec fn is_valid(&self) -> bool {
        self.reader matches Some((column_type, reader)) ==> reader.is_valid(column_type)
    }

    pub fn create() -> (column: Self)
        ensures
            column.is_valid(),
    {
        KeptColumn { reader: None }
    }

    /// Reads what `stored` has in `rows`. Fails if a column of this type is not read here.
    pub fn read(
        &mut self,
        memory: &mut DecoderMemory,
        stored: StoredColumn<'_>,
        column_type: &Type,
        rows: RowsToRead<'_>,
    ) -> (result: Result<ArrayRef, UnaryError>)
        requires
            old(self).is_valid(),
            0 < rows.len() <= MAX_NEW_ROWS,
            rows.are_in_order(),
        ensures
            result matches Ok(values) ==> {
                &&& final(self).is_valid()
                &&& has_stored_values(values, stored, *column_type, rows)
            },
    {
        let is_for_type = match &self.reader {
            Some((own_type, _)) => *own_type == *column_type,
            None => false,
        };
        if !is_for_type {
            self.reader = Some((column_type.clone(), TypedReader::new(column_type)?));
        }
        let Some((_, reader)) = &mut self.reader else {
            return Err(create_error("a column has no reader"));
        };
        reader.read(memory, stored, column_type, rows)
    }
}

} // verus!
