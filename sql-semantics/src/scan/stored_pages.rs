//! What pivot promises about the pages of a `DecodeRange`, for an operator that decodes them
//! itself.
//!
//! Such an operator takes the place of pivot's `Decoder`, or gives that the ranges that it does
//! not want to decode. The promise is `DecodeRange::stored_column`: the values of the table
//! are what `page_encoding` says that the bytes of the pages mean. `stored_variants` has the same
//! for the columns that a file stores a variant in.

#[cfg(verus_only)]
use crate::pipeline::ring_memory::SlabValues;
#[cfg(verus_only)]
use crate::scan::page_encoding::{ValueEncoding, value_in_page};
#[cfg(verus_only)]
use crate::scan::parquet_table::{Table, read_types};
#[cfg(verus_only)]
use crate::scan::scan_operators::RowsToDecode;
#[cfg(verus_only)]
use crate::scan::table_reads::{RequestedRow, can_be_read, is_from_table};
#[cfg(verus_only)]
use crate::sql::expression::evaluate;
#[cfg(verus_only)]
use crate::sql::value::Value;
#[cfg(not(verus_only))]
use arrow_buffer::Buffer;
use bytes::Bytes;
use dispatch::arrays::SlabColumn;
#[cfg(verus_only)]
use parquet_engine::{DecodeRange, PhysicalType};
use parquet_engine::{DictionaryPage, PageBytes, StoredColumn, StoredPage};
#[cfg(verus_only)]
use planner::types::Type;
#[cfg(verus_only)]
use std::ops::Deref;
use std::sync::Arc;
use vstd::prelude::*;
#[cfg(verus_only)]
use vstd::utf8::valid_utf8;

verus! {

/// A part of the bytes of a page.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExBytes(Bytes);

pub uninterp spec fn buffer_bytes(buffer: Bytes) -> Seq<u8>;

pub assume_specification[ <Bytes as Deref>::deref ](buffer: &Bytes) -> (bytes: &[u8])
    ensures
        bytes@ == buffer_bytes(*buffer),
;

pub assume_specification[ Bytes::len ](buffer: &Bytes) -> (len: usize)
    ensures
        len == buffer_bytes(*buffer).len(),
;

/// This does not copy them.
pub assume_specification[ <Bytes as Clone>::clone ](buffer: &Bytes) -> (same: Bytes)
    ensures
        buffer_bytes(same) == buffer_bytes(*buffer),
;

/// Whether both are the same part of the memory. Nothing changes the bytes of a buffer, so these
/// are the same then too.
#[verifier::external_body]
pub fn is_same_buffer(left: &Bytes, right: &Bytes) -> (is_same: bool)
    ensures
        is_same ==> buffer_bytes(*left) == buffer_bytes(*right),
{
    trusted_body!(left.as_ptr() == right.as_ptr() && left.len() == right.len())
}

/// The bytes of `buffer` from `start` on. This does not copy them.
#[verifier::external_body]
pub fn skip_in_buffer(buffer: &Bytes, start: usize) -> (rest: Bytes)
    requires
        start <= buffer_bytes(*buffer).len(),
    ensures
        buffer_bytes(rest) == buffer_bytes(*buffer).skip(start as int),
{
    trusted_body!(buffer.slice(start..))
}

/// The bytes of `buffer` from `start` to `end`. This does not copy them.
#[verifier::external_body]
pub fn slice_buffer(buffer: &Bytes, start: usize, end: usize) -> (part: Bytes)
    requires
        start <= end <= buffer_bytes(*buffer).len(),
    ensures
        buffer_bytes(part) == buffer_bytes(*buffer).subrange(start as int, end as int),
{
    trusted_body!(buffer.slice(start..end))
}

pub assume_specification[ <Bytes as From<Vec<u8>>>::from ](bytes: Vec<u8>) -> (buffer: Bytes)
    ensures
        buffer_bytes(buffer) == bytes@,
;

/// A buffer that takes over the memory of `bytes`.
#[verifier::external_body]
pub fn create_buffer(bytes: SlabColumn<u8>) -> (buffer: Bytes)
    ensures
        buffer_bytes(buffer) == bytes.values(),
{
    trusted_body!({
        struct Owner(Buffer);
        impl AsRef<[u8]> for Owner {
            fn as_ref(&self) -> &[u8] {
                &self.0
            }
        }
        Bytes::from_owner(Owner(bytes.into_buffer()))
    })
}

/// The bytes of all `buffers`, one after the other.
pub open spec fn joined(buffers: Seq<Bytes>) -> Seq<u8> {
    buffers.map_values(|buffer: Bytes| buffer_bytes(buffer)).flatten_alt()
}

#[verifier::external_type_specification]
pub struct ExDictionaryPage(DictionaryPage);

#[verifier::external_type_specification]
pub struct ExPageBytes<'a>(PageBytes<'a>);

/// A page of a column.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExStoredPage(StoredPage);

pub uninterp spec fn first_row_of(page: &StoredPage) -> u32;

#[verifier::when_used_as_spec(first_row_of)]
pub assume_specification[ StoredPage::first_row ](page: &StoredPage) -> (row: u32)
    ensures
        row == first_row_of(page),
;

pub uninterp spec fn row_count_of(page: &StoredPage) -> u32;

#[verifier::when_used_as_spec(row_count_of)]
pub assume_specification[ StoredPage::row_count ](page: &StoredPage) -> (count: u32)
    ensures
        count == row_count_of(page),
;

pub uninterp spec fn bytes_of<'a>(page: &'a StoredPage) -> PageBytes<'a>;

#[verifier::when_used_as_spec(bytes_of)]
pub assume_specification<'a>[ StoredPage::bytes ](page: &'a StoredPage) -> (bytes: PageBytes<'a>)
    ensures
        bytes == bytes_of(page),
;

/// Whether both are the same page of the file. Nothing changes a page, so it has the same rows and
/// bytes then, wherever the operator got it from.
#[verifier::external_body]
pub fn is_same_page(left: &Arc<StoredPage>, right: &Arc<StoredPage>) -> (is_same: bool)
    ensures
        is_same ==> **left == **right,
{
    trusted_body!(Arc::ptr_eq(left, right))
}

/// The pages of a column.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExStoredColumn<'a>(StoredColumn<'a>);

pub uninterp spec fn physical_type_of(column: &StoredColumn<'_>) -> PhysicalType;

#[verifier::when_used_as_spec(physical_type_of)]
pub assume_specification<'a>[ StoredColumn::<'a>::physical_type ](
    column: &StoredColumn<'a>,
) -> (physical_type: PhysicalType)
    ensures
        physical_type == physical_type_of(column),
;

pub uninterp spec fn max_level_of(column: &StoredColumn<'_>) -> u16;

#[verifier::when_used_as_spec(max_level_of)]
pub assume_specification<'a>[ StoredColumn::<'a>::max_definition_level ](
    column: &StoredColumn<'a>,
) -> (level: u16)
    ensures
        level == max_level_of(column),
;

pub uninterp spec fn pages_of<'a>(column: &StoredColumn<'a>) -> &'a [Arc<StoredPage>];

#[verifier::when_used_as_spec(pages_of)]
pub assume_specification<'a>[ StoredColumn::<'a>::pages ](column: &StoredColumn<'a>) -> (pages:
    &'a [Arc<StoredPage>])
    ensures
        pages == pages_of(column),
        are_in_order(pages@),
;

/// Whether each page has later rows than those before it.
pub open spec fn are_in_order(pages: Seq<Arc<StoredPage>>) -> bool {
    forall|i: int, j: int|
        0 <= i < j < pages.len() ==> (#[trigger] pages[i]).first_row() + pages[i].row_count() <= (
        #[trigger] pages[j]).first_row()
}

pub uninterp spec fn dictionary_page_of<'a>(column: &StoredColumn<'a>) -> Option<
    &'a DictionaryPage,
>;

/// There is one if `RangeCutterFactory::keep_dictionary_pages` was set, and the file has one.
#[verifier::when_used_as_spec(dictionary_page_of)]
pub assume_specification<'a>[ StoredColumn::<'a>::dictionary_page ](
    column: &StoredColumn<'a>,
) -> (page: Option<&'a DictionaryPage>)
    ensures
        page == dictionary_page_of(column),
;

/// The bytes of a page, and how they have its values. `None` for a page that was not read, or
/// that needs a dictionary where there is none.
pub open spec fn encoded_page(
    page: PageBytes<'_>,
    dictionary: Option<&DictionaryPage>,
) -> Option<(Seq<u8>, ValueEncoding)> {
    match page {
        PageBytes::Plain(buffers) => Some((joined(buffers@), ValueEncoding::Plain)),
        PageBytes::Dictionary(buffers) => match dictionary {
            Some(dictionary) => Some(
                (joined(buffers@), ValueEncoding::Dictionary(joined(dictionary.buffers@))),
            ),
            None => None,
        },
        PageBytes::DeltaBinaryPacked(buffers) => Some(
            (joined(buffers@), ValueEncoding::DeltaBinaryPacked),
        ),
        PageBytes::DeltaLengthByteArray(buffers) => Some(
            (joined(buffers@), ValueEncoding::DeltaLengthByteArray),
        ),
        PageBytes::Rle(buffers) => Some((joined(buffers@), ValueEncoding::Rle)),
        PageBytes::OtherEncoding | PageBytes::Skipped => None,
    }
}

/// The value that `page` of `column` has for its row at `row`, or `None` if `page_encoding` does
/// not say.
pub open spec fn stored_value_of(
    column: StoredColumn<'_>,
    column_type: Type,
    page: StoredPage,
    row: nat,
) -> Option<Value> {
    match encoded_page(page.bytes(), column.dictionary_page()) {
        Some((bytes, encoding)) => value_in_page(
            bytes,
            column.max_definition_level() as nat,
            row,
            encoding,
            column.physical_type(),
            column_type,
        ),
        None => None,
    }
}

/// Whether `page` has the row group's row at `position`.
pub open spec fn has_position(page: StoredPage, position: int) -> bool {
    page.first_row() <= position < page.first_row() + page.row_count()
}

/// Whether one of the pages of `column` has the row.
pub open spec fn has_page_with(column: StoredColumn<'_>, position: int) -> bool {
    exists|i: int|
        0 <= i < column.pages().len() && #[trigger] has_position(*column.pages()[i], position)
}

pub open spec fn page_with(column: StoredColumn<'_>, position: int) -> StoredPage {
    let i = choose|i: int|
        0 <= i < column.pages().len() && #[trigger] has_position(*column.pages()[i], position);
    *column.pages()[i]
}

/// The value that `column` has in the row group's row at `position`, or `None` if none of its pages
/// has the row, or if `page_encoding` does not say.
pub open spec fn stored_at(column: StoredColumn<'_>, column_type: Type, position: int) -> Option<
    Value,
> {
    let page = page_with(column, position);
    if has_page_with(column, position) {
        stored_value_of(column, column_type, page, (position - page.first_row()) as nat)
    } else {
        None
    }
}

/// A file is broken if a column of texts has other bytes. Pivot does not check that either.
pub axiom fn stored_texts_are_utf8(column: StoredColumn<'_>, position: int)
    ensures
        stored_at(column, Type::Utf8, position) matches Some(Value::Text(text)) ==> valid_utf8(
            text,
        ),
;

/// The type of what `range` has in `column`.
pub open spec fn type_in_range(range: DecodeRange, column: int) -> Type {
    read_types(range.request().columns, range.request().table.column_types())[column]
}

/// What the table has for `column` of the request, in the row group's row at `position`.
pub open spec fn value_in_table(range: DecodeRange, column: int, position: int) -> Value {
    evaluate(range.request().columns[column], range.request().row_group_rows()[position])
}

/// Whether the values that the table has for `column` of the request are those of the pages of
/// `stored`.
pub open spec fn has_values_of(
    stored: StoredColumn<'_>,
    range: DecodeRange,
    column: int,
) -> bool {
    forall|position: int|
        #![trigger stored_at(stored, type_in_range(range, column), position)]
        #![trigger value_in_table(range, column, position)]
        0 <= position < range.request().row_group_rows().len() ==> (stored_at(
            stored,
            type_in_range(range, column),
            position,
        ) matches Some(value) ==> value_in_table(range, column, position) == value)
}

/// The pages of `column`, if its values are stored one by one. `DecodeRange::stored_variant` has
/// those of a variant.
pub assume_specification[ DecodeRange::stored_column ](range: &DecodeRange, column: usize) -> (stored:
    Option<StoredColumn<'_>>)
    requires
        column < range.request().columns.len(),
    ensures
        stored matches Some(stored) ==> has_values_of(stored, *range, column as int),
;

/// Whether the file does not have `column`, which a table can get after the file was written.
pub assume_specification[ DecodeRange::is_column_absent ](range: &DecodeRange, column: usize) -> (
    is_absent: bool)
    requires
        column < range.request().columns.len(),
    ensures
        is_absent ==> forall|position: int|
            0 <= position < range.request().row_group_rows().len() ==> #[trigger] value_in_table(
                *range,
                column as int,
                position,
            ) == Value::Null,
;

/// The rows that the range is for are those of the table that were asked for.
pub axiom fn range_is_from_table(range: &DecodeRange)
    ensures
        can_be_read(range.request()),
        0 <= range.first_row(),
        range.first_row() + range.requested_rows().len() <= range.request().positions.len(),
        forall|i: int|
            0 <= i < range.requested_rows().len() ==> is_from_table(
                RequestedRow {
                    request: range.request(),
                    index: range.first_row() + i,
                    row: #[trigger] range.requested_rows()[i],
                },
            ),
;

/// To be called when a range was decoded, unless the range is given to pivot's decoder. The
/// decoder keeps some memory until all ranges of a row group are.
pub assume_specification[ DecodeRange::decoded ](range: DecodeRange)
;

} // verus!
