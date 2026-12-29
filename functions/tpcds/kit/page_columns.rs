//! Reads one column of a range of rows from its stored pages, row by row or many rows that are
//! alike at once, and says of each row what the table has there.
//!
//! `find_positions` says where the rows of a range are in their row group. `open_page` finds
//! the page of a column that has a row, and `ColumnPage::read_from` goes through its rows: a row
//! is NULL, or its value has a place, see `page_cursor`. `ColumnPage::entries` has the values
//! by their places, for a column that is stored with 32 bits a value.

use super::page_cursor::{
    PageCursor, PagePlace, as_place, place_at_bit, place_has_the_value, place_in_page, value_bytes_of, value_of_place,
};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::bytes::read_u32;
use sql_semantics::pipeline::column_type::has_digits;
use sql_semantics::pipeline::ring_memory::{
    SlabAllocator, SlabValues, create_slab_column, numbers_can_have_any_bits,
};
use sql_semantics::scan::decoding::differences::read_numbers_from_differences;
use sql_semantics::scan::decoding::joined_buffers::{JoinedBytes, join_buffers};
use sql_semantics::scan::decoding::page_parts::find_page_parts;
use sql_semantics::scan::delta_encoding::numbers_from_differences;
use sql_semantics::scan::page_encoding::{
    ValueEncoding, bytes_at, encoded_value, plain_value, split_page, value_in_page,
    value_of_32_bits, value_of_digits,
};
use sql_semantics::scan::scan_operators::RowsToDecode;
use sql_semantics::scan::stored_pages::{
    are_in_order, encoded_page, has_page_with, has_position, has_values_of, joined, page_with,
    range_is_from_table, stored_at, stored_value_of, type_in_range, value_in_table,
};
use sql_semantics::scan::table_reads::{ReadRequest, RequestedRow, can_be_read, is_from_table};
use sql_semantics::sql::value::Value;
use dispatch::UnaryError;
use dispatch::arrays::SlabColumn;
use bytes::Bytes;
use parquet_engine::{
    DecodeRange, PageBytes, PhysicalType, RowSelection, StoredColumn, StoredPage,
};
use planner::types::Type;
use vstd::arithmetic::power::pow;
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use numbers_can_have_any_bits;

/// What is known of the row at `position` of the row group when its page says `found` of it:
/// that the table has NULL there, or the value at that place of the page.
pub open spec fn page_says(
    range: DecodeRange,
    column: int,
    position: int,
    stored: StoredValues,
    found: Option<Option<nat>>,
) -> bool {
    0 <= position < range.request().row_group_rows().len() ==> match found {
        Some(None) => value_in_table(range, column, position) == Value::Null,
        Some(Some(place)) => value_of_place(
            stored.value_bytes,
            stored.encoding,
            stored.physical_type,
            type_in_range(range, column),
            place,
        ) matches Some(value) ==> value_in_table(range, column, position) == value,
        None => true,
    }
}

/// How a page stores the values that are not NULL.
pub ghost struct StoredValues {
    /// The second part of the page.
    pub value_bytes: Seq<u8>,
    pub encoding: ValueEncoding,
    pub physical_type: PhysicalType,
}

/// The values of a page by their places, for a column that is stored with 32 bits a value.
#[derive(Clone, Copy)]
pub enum Entries<'p> {
    /// One after the other, with four bytes each: the entries of a dictionary, or the values
    /// of a page that has them as they are.
    FourBytes(&'p [u8]),
    /// As numbers that were read from the differences between them.
    Numbers(&'p [u64]),
    /// Not read. The rows of such a page can be read as far as they are NULL.
    Unread,
}

impl Entries<'_> {
    pub open spec fn are_of(self, stored: StoredValues) -> bool {
        match self {
            Entries::FourBytes(bytes) => match stored.encoding {
                ValueEncoding::Dictionary(dictionary) => bytes@ == dictionary,
                ValueEncoding::Plain => bytes@ == stored.value_bytes,
                _ => false,
            },
            Entries::Numbers(numbers) => {
                &&& stored.encoding == ValueEncoding::DeltaBinaryPacked
                &&& numbers_from_differences(stored.value_bytes) matches Some((all, _)) && all
                    == numbers@
            },
            Entries::Unread => true,
        }
    }

    /// The 32 bits of the value at `place`. Fails if there is none.
    #[inline(always)]
    pub fn read_bits(self, place: u32, stored: Ghost<StoredValues>) -> (result: Result<
        u32,
        UnaryError,
    >)
        requires
            self.are_of(stored@),
            stored@.physical_type == PhysicalType::Int32,
        ensures
            result matches Ok(bits) ==> forall|column_type: Type| #[trigger]
                value_of_place(
                    stored@.value_bytes,
                    stored@.encoding,
                    PhysicalType::Int32,
                    column_type,
                    place as nat,
                ) == value_of_32_bits(bits, column_type),
    {
        match self {
            Entries::FourBytes(bytes) => {
                let count = bytes.len() / 4;
                if place as usize >= count {
                    return Err(create_error("a page uses a value that is not there"));
                }
                let start = place as usize * 4;
                let bits = read_u32(bytes, start);
                proof {
                    assert(bytes_at(bytes@, 4, place as nat) == Some(
                        bytes@.subrange(start as int, start + 4),
                    ));
                }
                Ok(bits)
            },
            Entries::Numbers(numbers) => {
                if place as usize >= numbers.len() {
                    return Err(create_error("a page has fewer values than its rows need"));
                }
                Ok(numbers[place as usize] as u32)
            },
            Entries::Unread => Err(create_error("the values of a page are stored in a way that is not read")),
        }
    }

    /// The value at `place` of a column of 32-bit integers.
    #[inline(always)]
    pub fn read_integer(self, place: u32, stored: Ghost<StoredValues>) -> (result: Result<
        i32,
        UnaryError,
    >)
        requires
            self.are_of(stored@),
            stored@.physical_type == PhysicalType::Int32,
        ensures
            result matches Ok(value) ==> value_of_place(
                stored@.value_bytes,
                stored@.encoding,
                PhysicalType::Int32,
                Type::Int32,
                place as nat,
            ) == Some(Value::Integer(value as int)),
    {
        let bits = self.read_bits(place, stored)?;
        Ok(bits as i32)
    }

    /// The digits of the value at `place` of a decimal column. `limit` is the first number with
    /// more digits than the column has. Fails if the value has too many digits.
    #[inline(always)]
    pub fn read_digits(
        self,
        place: u32,
        limit: i32,
        stored: Ghost<StoredValues>,
        precision: Ghost<u8>,
        scale: Ghost<i8>,
    ) -> (result: Result<i32, UnaryError>)
        requires
            self.are_of(stored@),
            stored@.physical_type == PhysicalType::Int32,
            0 < limit == pow(10, precision@ as nat),
        ensures
            result matches Ok(digits) ==> {
                &&& -limit < digits < limit
                &&& value_of_place(
                    stored@.value_bytes,
                    stored@.encoding,
                    PhysicalType::Int32,
                    Type::Decimal { precision: precision@, scale: scale@ },
                    place as nat,
                ) == Some(Value::Decimal { digits: digits as int, scale: scale@ as int })
            },
    {
        let bits = self.read_bits(place, stored)?;
        let digits = bits as i32;
        if digits <= -limit || digits >= limit {
            return Err(create_error("a decimal has more digits than its column"));
        }
        proof {
            assert(has_digits(digits as int, precision@ as nat));
        }
        Ok(digits)
    }
}

/// The rows of a range follow each other in their row group, from `first` on.
pub open spec fn has_positions_from(range: DecodeRange, first: int, count: int) -> bool {
    &&& count == range.requested_rows().len()
    &&& 0 <= first
    &&& first + count <= range.request().row_group_rows().len()
    &&& first + count <= usize::MAX
    &&& forall|i: int|
        0 <= i < count ==> #[trigger] range.request().positions[range.first_row() + i] == first + i
}

/// Where the first row of a range is in its row group, and how many rows the range has. Fails
/// if its rows do not follow each other there.
pub fn find_positions(range: &DecodeRange) -> (result: Result<(usize, usize), UnaryError>)
    ensures
        result matches Ok((first, count)) ==> has_positions_from(*range, first as int, count as int),
{
    proof {
        range_is_from_table(range);
    }
    let rows = range.rows_of_request();
    let count = (rows.end - rows.start) as usize;
    if count == 0 {
        return Ok((0, 0));
    }
    let first = match range.metadata().selection() {
        RowSelection::All => rows.start as usize,
        RowSelection::Range(selected) => {
            let Some(first) = selected.start.checked_add(rows.start) else {
                return Err(create_error("a row is not in its row group"));
            };
            first as usize
        },
        RowSelection::Indices(_) => {
            return Err(create_error("the rows of a range do not follow each other"));
        },
    };
    if first > usize::MAX - count {
        return Err(create_error("a row group has more rows than can be counted"));
    }
    proof {
        let request = range.request();
        assert(request.positions[range.first_row() + count - 1] == first + count - 1);
    }
    Ok((first, count))
}

/// A row of a range has what the table has at its position, in each column.
pub proof fn a_row_has_the_values_of_its_position(range: DecodeRange, i: int, column: int)
    requires
        0 <= i < range.requested_rows().len(),
        0 <= column < range.request().columns.len(),
    ensures
        range.requested_rows()[i][column] == value_in_table(
            range,
            column,
            range.request().positions[range.first_row() + i],
        ),
{
    range_is_from_table(&range);
    let requested = RequestedRow {
        request: range.request(),
        index: range.first_row() + i,
        row: range.requested_rows()[i],
    };
    assert(is_from_table(requested));
}

/// The buffers that the bytes of a page are in.
pub open spec fn buffers_of(page: PageBytes<'_>) -> Seq<Bytes> {
    match page {
        PageBytes::Plain(buffers) => buffers@,
        PageBytes::Dictionary(buffers) => buffers@,
        PageBytes::DeltaBinaryPacked(buffers) => buffers@,
        PageBytes::DeltaLengthByteArray(buffers) => buffers@,
        PageBytes::Rle(buffers) => buffers@,
        PageBytes::OtherEncoding | PageBytes::Skipped => Seq::empty(),
    }
}

/// The buffers of a page, or `None` for a page that was not read.
fn find_buffers<'a>(page: PageBytes<'a>) -> (buffers: Option<&'a [Bytes]>)
    ensures
        buffers matches Some(buffers) ==> buffers@ == buffers_of(page),
        buffers is None <==> page is OtherEncoding || page is Skipped,
{
    match page {
        PageBytes::Plain(buffers) => Some(buffers),
        PageBytes::Dictionary(buffers) => Some(buffers),
        PageBytes::DeltaBinaryPacked(buffers) => Some(buffers),
        PageBytes::DeltaLengthByteArray(buffers) => Some(buffers),
        PageBytes::Rle(buffers) => Some(buffers),
        PageBytes::OtherEncoding => None,
        PageBytes::Skipped => None,
    }
}

/// A copy of `bytes` that is not borrowed.
fn copy_bytes(allocator: &mut SlabAllocator, bytes: &[u8]) -> (result: Result<
    SlabColumn<u8>,
    UnaryError,
>)
    ensures
        result matches Ok(copy) ==> copy.values() == bytes@,
{
    let mut copy = create_slab_column(allocator, bytes.len())?;
    copy.spare_mut(bytes.len()).copy_from_slice(bytes);
    proof {
        assert(copy.values() =~= bytes@);
    }
    Ok(copy)
}

/// The values of a kept page.
pub enum KeptValues {
    /// A copy of the entries of the dictionary that the values are positions in.
    Dictionary(SlabColumn<u8>),
    /// They follow each other in the page, from this byte on.
    InPage { values_start: usize },
    /// The numbers that were read from the differences between them.
    Numbers(SlabColumn<u64>),
    Unread,
}

/// One page of a column, which is kept for as long as rows of it are read: for all ranges of
/// rows that have rows of the page, whichever of them is taken first.
pub struct KeptPage {
    pub page: Arc<StoredPage>,
    /// The bytes of the page in one piece, if the page has them in several.
    pub joined: Option<SlabColumn<u8>>,
    pub values: KeptValues,
    pub max_level: u16,
    pub physical_type: PhysicalType,
    /// Which rows of the row group the page has: those from `first_row` up to `end`.
    pub first_row: usize,
    pub end: usize,
    pub encoding: Ghost<ValueEncoding>,
}

impl KeptPage {
    /// The bytes of the page.
    pub closed spec fn bytes(&self) -> Seq<u8> {
        joined(buffers_of(self.page.bytes()))
    }

    /// Whether the values of the page are positions in a dictionary.
    pub closed spec fn is_dictionary(&self) -> bool {
        self.values is Dictionary
    }

    /// How the page stores its values.
    pub closed spec fn stored(&self) -> StoredValues {
        StoredValues {
            value_bytes: value_bytes_of(self.bytes(), self.max_level as nat),
            encoding: self.encoding@,
            physical_type: self.physical_type,
        }
    }

    pub closed spec fn is_right(&self) -> bool {
        let stored = self.stored();
        &&& self.first_row <= self.end
        &&& (self.joined matches Some(copy) ==> copy.values() == self.bytes())
        &&& match self.values {
            KeptValues::Dictionary(entries) => stored.encoding == ValueEncoding::Dictionary(
                entries.values(),
            ),
            KeptValues::InPage { values_start } => {
                &&& stored.encoding == ValueEncoding::Plain
                &&& values_start <= self.bytes().len()
                &&& self.bytes().skip(values_start as int) == stored.value_bytes
            },
            KeptValues::Numbers(numbers) => {
                &&& stored.encoding == ValueEncoding::DeltaBinaryPacked
                &&& numbers_from_differences(stored.value_bytes) matches Some((all, _)) && all
                    == numbers.values()
            },
            KeptValues::Unread => !(stored.encoding is Dictionary),
        }
    }

    /// What the page says of the row at `position` of the row group.
    pub open spec fn says_at(&self, position: int) -> Option<Option<nat>> {
        place_in_page(
            self.bytes(),
            self.max_level as nat,
            self.is_dictionary(),
            (position - self.first_row) as nat,
        )
    }

    /// Whether the table has in `column` of the request of `range` what the page says of its
    /// rows.
    pub open spec fn is_page_of(&self, range: DecodeRange, column: int) -> bool {
        &&& self.is_right()
        &&& forall|position: int|
            self.first_row <= position < self.end ==> page_says(
                range,
                column,
                position,
                self.stored(),
                #[trigger] self.says_at(position),
            )
    }

    /// The page is also one of any other range of the same request.
    pub proof fn is_page_of_the_request(&self, range: DecodeRange, other: DecodeRange, column: int)
        requires
            self.is_page_of(range, column),
            range.request() == other.request(),
        ensures
            self.is_page_of(other, column),
    {
        assert forall|position: int| self.first_row <= position < self.end implies page_says(
            other,
            column,
            position,
            self.stored(),
            #[trigger] self.says_at(position),
        ) by {
            assert(page_says(range, column, position, self.stored(), self.says_at(position)));
            assert(value_in_table(range, column, position) == value_in_table(
                other,
                column,
                position,
            ));
            assert(type_in_range(range, column) == type_in_range(other, column));
        }
    }

    /// The page with its bytes in one piece, to read rows from.
    pub fn open<'p>(
        &'p self,
        allocator: &mut SlabAllocator,
        range: Ghost<DecodeRange>,
        column: Ghost<int>,
    ) -> (result: Result<ColumnPage<'p>, UnaryError>)
        requires
            self.is_page_of(range@, column@),
        ensures
            result matches Ok(page) ==> {
                &&& page.is_page_of(range@, column@)
                &&& page.is_view_of(*self)
            },
    {
        let bytes = match &self.joined {
            Some(copy) => JoinedBytes::InPlace(copy.as_slice()),
            None => {
                let Some(buffers) = find_buffers(self.page.bytes()) else {
                    return Err(create_error("the values of a page cannot be read"));
                };
                join_buffers(allocator, buffers)?
            },
        };
        let values = match &self.values {
            KeptValues::Dictionary(entries) => PageValues::Dictionary(entries.as_slice()),
            KeptValues::InPage { values_start } => PageValues::InPage {
                values_start: *values_start,
            },
            KeptValues::Numbers(numbers) => PageValues::Numbers(numbers.as_slice()),
            KeptValues::Unread => PageValues::Unread,
        };
        let page = ColumnPage {
            bytes,
            values,
            max_level: self.max_level,
            physical_type: self.physical_type,
            first_row: self.first_row,
            end: self.end,
            encoding: self.encoding,
        };
        proof {
            assert(page.stored() == self.stored());
            assert forall|position: int| page.first_row <= position < page.end implies page_says(
                range@,
                column@,
                position,
                page.stored(),
                #[trigger] page.says_at(position),
            ) by {
                assert(page.says_at(position) == self.says_at(position));
            }
        }
        Ok(page)
    }
}

/// The values of a page whose bytes are in one piece.
#[derive(Clone, Copy)]
pub enum PageValues<'p> {
    /// The entries of the dictionary that the values are positions in.
    Dictionary(&'p [u8]),
    /// They follow each other in the page, from this byte on.
    InPage { values_start: usize },
    /// The numbers that were read from the differences between them.
    Numbers(&'p [u64]),
    Unread,
}

/// One page of a column, with its bytes in one piece.
pub struct ColumnPage<'p> {
    pub bytes: JoinedBytes<'p>,
    pub values: PageValues<'p>,
    pub max_level: u16,
    pub physical_type: PhysicalType,
    /// Which rows of the row group the page has: those from `first_row` up to `end`.
    pub first_row: usize,
    pub end: usize,
    pub encoding: Ghost<ValueEncoding>,
}

impl<'a> ColumnPage<'a> {
    /// How the page stores its values.
    pub open spec fn stored(&self) -> StoredValues {
        StoredValues {
            value_bytes: value_bytes_of(self.bytes@, self.max_level as nat),
            encoding: self.encoding@,
            physical_type: self.physical_type,
        }
    }

    /// Whether this is `kept` with its bytes in one piece.
    pub open spec fn is_view_of(&self, kept: KeptPage) -> bool {
        &&& self.bytes@ == kept.bytes()
        &&& (self.values is Dictionary) == kept.is_dictionary()
        &&& self.max_level == kept.max_level
        &&& self.physical_type == kept.physical_type
        &&& self.first_row == kept.first_row
        &&& self.end == kept.end
    }

    /// What the page says of the row at `position` of the row group.
    pub open spec fn says_at(&self, position: int) -> Option<Option<nat>> {
        place_in_page(
            self.bytes@,
            self.max_level as nat,
            self.values is Dictionary,
            (position - self.first_row) as nat,
        )
    }

    /// Whether `values` are those of the page.
    pub open spec fn has_its_values(&self) -> bool {
        let stored = self.stored();
        match self.values {
            PageValues::Dictionary(entries) => stored.encoding == ValueEncoding::Dictionary(
                entries@,
            ),
            PageValues::InPage { values_start } => {
                &&& stored.encoding == ValueEncoding::Plain
                &&& values_start <= self.bytes@.len()
                &&& self.bytes@.skip(values_start as int) == stored.value_bytes
            },
            PageValues::Numbers(numbers) => {
                &&& stored.encoding == ValueEncoding::DeltaBinaryPacked
                &&& numbers_from_differences(stored.value_bytes) matches Some((all, _)) && all
                    == numbers@
            },
            PageValues::Unread => !(stored.encoding is Dictionary),
        }
    }

    /// Whether the table has in `column` of the request what the page says of its rows.
    pub open spec fn is_page_of(&self, range: DecodeRange, column: int) -> bool {
        &&& self.first_row <= self.end
        &&& self.has_its_values()
        &&& forall|position: int|
            self.first_row <= position < self.end ==> page_says(
                range,
                column,
                position,
                self.stored(),
                #[trigger] self.says_at(position),
            )
    }

    /// What a cursor over the page reads.
    pub open spec fn read_of(&self, range: DecodeRange, column: int) -> ColumnRead {
        ColumnRead {
            range,
            column,
            stored: self.stored(),
            end: self.end as int,
            page: self.bytes@,
            max_level: self.max_level as nat,
            is_dictionary: self.values is Dictionary,
            first_row: self.first_row as int,
        }
    }

    /// The values of the page by their places.
    #[inline(always)]
    pub fn entries(&self) -> (entries: Entries<'_>)
        requires
            self.has_its_values(),
        ensures
            entries.are_of(self.stored()),
    {
        match self.values {
            PageValues::Dictionary(entries) => Entries::FourBytes(entries),
            PageValues::InPage { values_start } => {
                let bytes = self.bytes.as_slice();
                let values = vstd::slice::slice_subrange(bytes, values_start, bytes.len());
                proof {
                    assert(values@ =~= bytes@.skip(values_start as int));
                }
                Entries::FourBytes(values)
            },
            PageValues::Numbers(numbers) => Entries::Numbers(numbers),
            PageValues::Unread => Entries::Unread,
        }
    }

    /// Goes through the rows of the page, from the one at `position` of the row group on.
    pub fn read_from<'p>(
        &'p self,
        position: usize,
        range: Ghost<DecodeRange>,
        column: Ghost<int>,
    ) -> (result: Result<ColumnCursor<'p>, UnaryError>)
        requires
            self.is_page_of(range@, column@),
            self.first_row <= position <= self.end,
        ensures
            result matches Ok(cursor) ==> {
                &&& cursor.is_right()
                &&& cursor.position() == position
                &&& cursor.read() == self.read_of(range@, column@)
            },
    {
        let is_dictionary = match self.values {
            PageValues::Dictionary(_) => true,
            _ => false,
        };
        let mut rows = PageCursor::new(self.bytes.as_slice(), self.max_level, is_dictionary)?;
        rows.skip_rows(position - self.first_row)?;
        Ok(self.read_with(rows, position, range, column))
    }

    /// Goes on through the rows of the page from where a cursor stood at `place`.
    pub fn go_on_from<'p>(
        &'p self,
        place: ColumnPlace,
        range: Ghost<DecodeRange>,
        column: Ghost<int>,
    ) -> (result: Result<ColumnCursor<'p>, UnaryError>)
        requires
            self.is_page_of(range@, column@),
            place.is_of(
                self.bytes@,
                self.max_level as nat,
                self.values is Dictionary,
                self.first_row as int,
            ),
            place.position() <= self.end,
        ensures
            result matches Ok(cursor) ==> {
                &&& cursor.is_right()
                &&& cursor.position() == place.position()
                &&& cursor.read() == self.read_of(range@, column@)
            },
    {
        let is_dictionary = match self.values {
            PageValues::Dictionary(_) => true,
            _ => false,
        };
        let rows = PageCursor::restore(
            self.bytes.as_slice(),
            self.max_level,
            is_dictionary,
            place.rows,
            Ghost((place.position - self.first_row) as nat),
        )?;
        Ok(self.read_with(rows, place.position, range, column))
    }

    /// The cursor that reads the rows of the page with `rows`.
    fn read_with<'p>(
        &'p self,
        rows: PageCursor<'p>,
        position: usize,
        range: Ghost<DecodeRange>,
        column: Ghost<int>,
    ) -> (cursor: ColumnCursor<'p>)
        requires
            self.is_page_of(range@, column@),
            self.first_row <= position <= self.end,
            rows.is_right(),
            rows.page() == self.bytes@,
            rows.max_level() == self.max_level,
            rows.is_dictionary() == (self.values is Dictionary),
            rows.row() == position - self.first_row,
        ensures
            cursor.is_right(),
            cursor.position() == position,
            cursor.read() == self.read_of(range@, column@),
    {
        let ghost read = self.read_of(range@, column@);
        let cursor = ColumnCursor {
            rows,
            position,
            end: self.end,
            first_row: Ghost(self.first_row as int),
            read: Ghost(read),
        };
        proof {
            assert forall|at: int| self.first_row <= at < self.end implies page_says(
                read.range,
                read.column,
                at,
                read.stored,
                #[trigger] cursor.rows.place_at((at - self.first_row) as nat),
            ) by {
                assert(cursor.rows.place_at((at - self.first_row) as nat) == self.says_at(at));
            }
        }
        cursor
    }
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

/// Finds the page of `stored` that has the row at `position` of the row group, and keeps it
/// with what it takes to read its values. Fails if there is none, or if pivot does not read
/// how it stores values.
pub fn keep_page(
    allocator: &mut SlabAllocator,
    stored: StoredColumn<'_>,
    position: usize,
    range: Ghost<DecodeRange>,
    column: Ghost<int>,
) -> (result: Result<KeptPage, UnaryError>)
    requires
        has_values_of(stored, range@, column@),
    ensures
        result matches Ok(page) ==> {
            &&& page.is_page_of(range@, column@)
            &&& page.first_row <= position < page.end
        },
{
    let pages = stored.pages();
    let mut i = 0;
    while i < pages.len()
        invariant
            pages == stored.pages(),
            has_values_of(stored, range@, column@),
        decreases pages.len() - i,
    {
        let first_row = pages[i].first_row() as usize;
        let Some(end) = first_row.checked_add(pages[i].row_count() as usize) else {
            return Err(create_error("a page has more rows than can be counted"));
        };
        if first_row <= position && position < end {
            return keep_page_at(allocator, stored, i, range, column);
        }
        i += 1;
    }
    Err(create_error("no page has a row of its row group"))
}

/// Keeps the page at `i` of `stored`.
fn keep_page_at(
    allocator: &mut SlabAllocator,
    stored: StoredColumn<'_>,
    i: usize,
    range: Ghost<DecodeRange>,
    column: Ghost<int>,
) -> (result: Result<KeptPage, UnaryError>)
    requires
        has_values_of(stored, range@, column@),
        i < stored.pages().len(),
        stored.pages()[i as int].first_row() + stored.pages()[i as int].row_count() <= usize::MAX,
    ensures
        result matches Ok(page) ==> {
            &&& page.is_page_of(range@, column@)
            &&& page.first_row == stored.pages()[i as int].first_row()
            &&& page.end == page.first_row + stored.pages()[i as int].row_count()
        },
{
    let pages = stored.pages();
    let first_row = pages[i].first_row() as usize;
    let end = first_row + pages[i].row_count() as usize;
    let max_level = stored.max_definition_level();
    let page_bytes = pages[i].bytes();
    let Some(buffers) = find_buffers(page_bytes) else {
        return Err(create_error("the values of a page cannot be read"));
    };
    let bytes = join_buffers(allocator, buffers)?;
    let ghost (encoded_bytes, encoding) = match encoded_page(page_bytes, stored.dictionary_page()) {
        Some(encoded) => encoded,
        None => (bytes@, ValueEncoding::Plain),
    };
    let values = match page_bytes {
        PageBytes::Dictionary(_) => {
            let Some(dictionary) = stored.dictionary_page() else {
                return Err(create_error("a page needs a dictionary that is not there"));
            };
            let entries = join_buffers(allocator, &dictionary.buffers)?;
            KeptValues::Dictionary(copy_bytes(allocator, entries.as_slice())?)
        },
        PageBytes::Plain(_) => {
            let all = bytes.as_slice();
            let parts = find_page_parts(all, max_level)?;
            proof {
                values_end_the_page(all@, max_level as nat);
            }
            KeptValues::InPage { values_start: all.len() - parts.values.len() }
        },
        PageBytes::DeltaBinaryPacked(_) => {
            let parts = find_page_parts(bytes.as_slice(), max_level)?;
            KeptValues::Numbers(
                read_numbers_from_differences(allocator, parts.values, u32::MAX as usize)?.numbers,
            )
        },
        _ => KeptValues::Unread,
    };
    assert(page_bytes is Dictionary ==> stored.dictionary_page() is Some);
    assert(encoded_page(page_bytes, stored.dictionary_page()) is Some);
    assert(encoded_page(page_bytes, stored.dictionary_page()) == Some((encoded_bytes, encoding)));
    assert(encoded_bytes == bytes@);
    let joined = match bytes {
        JoinedBytes::Copied(copy) => Some(copy),
        JoinedBytes::InPlace(_) => None,
    };
    let page = KeptPage {
        page: Arc::clone(&pages[i]),
        joined,
        values,
        max_level,
        physical_type: stored.physical_type(),
        first_row,
        end,
        encoding: Ghost(encoding),
    };
    proof {
        assert(page.page == pages[i as int]);
        assert(page.bytes() == encoded_bytes);
        assert((encoding is Dictionary) == page.is_dictionary());
        assert(page.is_right());
        page_says_the_values(stored, i as int, page, range@, column@);
    }
    Ok(page)
}

/// A kept page says what its column has.
proof fn page_says_the_values(
    stored: StoredColumn<'_>,
    i: int,
    page: KeptPage,
    range: DecodeRange,
    column: int,
)
    requires
        has_values_of(stored, range, column),
        are_in_order(stored.pages()@),
        0 <= i < stored.pages().len(),
        page.first_row == stored.pages()[i].first_row(),
        page.end == page.first_row + stored.pages()[i].row_count(),
        page.max_level == stored.max_definition_level(),
        page.physical_type == stored.physical_type(),
        encoded_page(stored.pages()[i].bytes(), stored.dictionary_page()) == Some(
            (page.bytes(), page.stored().encoding),
        ),
        (page.stored().encoding is Dictionary) == page.is_dictionary(),
    ensures
        forall|position: int|
            page.first_row <= position < page.end ==> page_says(
                range,
                column,
                position,
                page.stored(),
                #[trigger] page.says_at(position),
            ),
{
    let column_type = type_in_range(range, column);
    let encoding = page.stored().encoding;
    assert forall|at: int| page.first_row <= at < page.end implies page_says(
        range,
        column,
        at,
        page.stored(),
        #[trigger] page.says_at(at),
    ) by {
        let row = (at - page.first_row) as nat;
        a_page_has_the_value(stored, i, at);
        place_has_the_value(
            page.bytes(),
            page.max_level as nat,
            row,
            encoding,
            page.physical_type,
            column_type,
        );
        assert(stored_at(stored, column_type, at) == value_in_page(
            page.bytes(),
            page.max_level as nat,
            row,
            encoding,
            page.physical_type,
            column_type,
        ));
        if 0 <= at < range.request().row_group_rows().len() {
            assert(stored_at(stored, column_type, at) matches Some(value) ==> value_in_table(
                range,
                column,
                at,
            ) == value);
        }
    }
}

/// What a cursor reads: `column` of the request of `range`, in rows of the row group before
/// `end`, from a page that stores its values like `stored`.
pub ghost struct ColumnRead {
    pub range: DecodeRange,
    pub column: int,
    pub stored: StoredValues,
    pub end: int,
    /// The bytes of the page, and how it has its rows.
    pub page: Seq<u8>,
    pub max_level: nat,
    pub is_dictionary: bool,
    pub first_row: int,
}

impl ColumnRead {
    /// What is known of the row at `position` when it has `place`: the table has NULL there for
    /// `None`, and otherwise the value at that place of the page.
    pub open spec fn has(self, position: int, place: Option<u32>) -> bool {
        page_says(self.range, self.column, position, self.stored, Some(as_place(place)))
    }
}

/// Where a `ColumnCursor` stands in its page.
#[derive(Clone, Copy)]
pub struct ColumnPlace {
    rows: PagePlace,
    position: usize,
}

impl ColumnPlace {
    /// Where the next row is in the row group.
    pub closed spec fn position(self) -> int {
        self.position as int
    }

    /// Whether a cursor stood here over a page with these bytes, whose first row is the one at
    /// `first_row` of the row group.
    pub closed spec fn is_of(
        self,
        page: Seq<u8>,
        max_level: nat,
        is_dictionary: bool,
        first_row: int,
    ) -> bool {
        &&& first_row <= self.position
        &&& self.rows.is_of(page, max_level, is_dictionary, (self.position - first_row) as nat)
    }

    /// Where the next row is in the row group.
    #[inline(always)]
    pub fn find_position(self) -> (position: usize)
        ensures
            position == self.position(),
    {
        self.position
    }
}

/// The rows of a column that were not passed yet, up to the end of their page.
pub struct ColumnCursor<'p> {
    rows: PageCursor<'p>,
    /// Where the next row is in the row group, and where the page ends.
    position: usize,
    end: usize,
    first_row: Ghost<int>,
    read: Ghost<ColumnRead>,
}

impl<'p> ColumnCursor<'p> {
    pub closed spec fn read(&self) -> ColumnRead {
        self.read@
    }

    /// Where the next row is in the row group.
    pub closed spec fn position(&self) -> int {
        self.position as int
    }

    pub closed spec fn is_right(&self) -> bool {
        let read = self.read@;
        &&& self.rows.is_right()
        &&& self.rows.page() == read.page
        &&& self.rows.max_level() == read.max_level
        &&& self.rows.is_dictionary() == read.is_dictionary
        &&& self.first_row@ == read.first_row
        &&& self.first_row@ <= self.position <= self.end == read.end
        &&& self.rows.row() == self.position - self.first_row@
        &&& forall|at: int|
            self.first_row@ <= at < self.end ==> page_says(
                read.range,
                read.column,
                at,
                read.stored,
                #[trigger] self.rows.place_at((at - self.first_row@) as nat),
            )
    }

    /// Where the cursor stands, for `ColumnPage::go_on_from`.
    pub fn place(&self) -> (place: ColumnPlace)
        requires
            self.is_right(),
        ensures
            place.position() == self.position(),
            place.is_of(
                self.read().page,
                self.read().max_level,
                self.read().is_dictionary,
                self.read().first_row,
            ),
    {
        ColumnPlace { rows: self.rows.place(), position: self.position }
    }

    /// Passes a row, and returns the place of its value, or `None` if it is NULL. Fails if the
    /// page does not say what the row has.
    #[inline(always)]
    pub fn read_next(&mut self) -> (result: Result<Option<u32>, UnaryError>)
        requires
            old(self).is_right(),
            old(self).position() < old(self).read().end,
        ensures
            result matches Ok(place) ==> {
                &&& final(self).is_right()
                &&& final(self).read() == old(self).read()
                &&& final(self).position() == old(self).position() + 1
                &&& old(self).read().has(old(self).position(), place)
            },
    {
        let ghost before = *self;
        let place = self.rows.read_next()?;
        proof {
            let at = before.position as int;
            assert(before.rows.place_at((at - before.first_row@) as nat) == Some(
                as_place(place),
            ));
            self.is_still_of(before);
        }
        self.position += 1;
        Ok(place)
    }

    /// Passes at most `most` rows, and not more than 32. Returns how many, and a bit for each
    /// that says whether the row has a value: the row that is passed first has the least
    /// significant bit. The place of the value of a row is in `places` at the place of its bit.
    pub fn read_places(&mut self, most: usize, places: &mut Vec<u32>) -> (result: Result<
        (usize, u32),
        UnaryError,
    >)
        requires
            old(self).is_right(),
            0 < most <= old(self).read().end - old(self).position(),
            old(places).len() >= 32,
        ensures
            result matches Ok((count, bits)) ==> {
                &&& final(self).is_right()
                &&& final(self).read() == old(self).read()
                &&& 0 < count <= most
                &&& count <= 32
                &&& final(self).position() == old(self).position() + count
                &&& final(places).len() == old(places).len()
                &&& forall|j: nat|
                    j < count ==> old(self).read().has(
                        old(self).position() + j,
                        #[trigger] place_at_bit(bits, final(places)@, j),
                    )
            },
    {
        let ghost before = *self;
        let (count, bits) = self.rows.read_many(most, places)?;
        proof {
            self.is_still_of(before);
            assert forall|j: nat| j < count implies before.read@.has(
                before.position + j,
                #[trigger] place_at_bit(bits, places@, j),
            ) by {
                let at = before.position + j;
                let row = before.rows.row() + j;
                assert(row == (at - before.first_row@) as nat);
                assert(before.rows.place_at(row) == Some(
                    as_place(place_at_bit(bits, places@, j)),
                ));
            }
        }
        self.position += count;
        Ok((count, bits))
    }

    /// Passes at most `most` rows that are alike: all are NULL, or all have the same place.
    /// Returns how many they are, and the place.
    #[inline(always)]
    pub fn take_same(&mut self, most: usize) -> (result: Result<(usize, Option<u32>), UnaryError>)
        requires
            old(self).is_right(),
            0 < most <= old(self).read().end - old(self).position(),
        ensures
            result matches Ok((count, place)) ==> {
                &&& final(self).is_right()
                &&& final(self).read() == old(self).read()
                &&& 0 < count <= most
                &&& final(self).position() == old(self).position() + count
                &&& forall|j: int|
                    0 <= j < count ==> #[trigger] old(self).read().has(
                        old(self).position() + j,
                        place,
                    )
            },
    {
        let ghost before = *self;
        let (count, place) = self.rows.take_same(most)?;
        proof {
            self.is_still_of(before);
            assert forall|j: int| 0 <= j < count implies #[trigger] before.read@.has(
                before.position + j,
                place,
            ) by {
                let at = before.position + j;
                let row = before.rows.row() + j as nat;
                assert(row == (at - before.first_row@) as nat);
                assert(before.rows.place_at(row) == Some(as_place(place)));
            }
        }
        self.position += count;
        Ok((count, place))
    }

    /// Passes `count` rows without a look at what they have.
    pub fn skip_rows(&mut self, count: usize) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_right(),
            count <= old(self).read().end - old(self).position(),
        ensures
            result is Ok ==> {
                &&& final(self).is_right()
                &&& final(self).read() == old(self).read()
                &&& final(self).position() == old(self).position() + count
            },
    {
        let ghost before = *self;
        self.rows.skip_rows(count)?;
        proof {
            self.is_still_of(before);
        }
        self.position += count;
        Ok(())
    }

    /// The page says the same of its rows after some of them were passed.
    proof fn is_still_of(&self, before: Self)
        requires
            before.is_right(),
            self.rows.page() == before.rows.page(),
            self.rows.max_level() == before.rows.max_level(),
            self.rows.is_dictionary() == before.rows.is_dictionary(),
            self.first_row == before.first_row,
            self.end == before.end,
            self.read == before.read,
        ensures
            forall|at: int|
                self.first_row@ <= at < self.end ==> page_says(
                    self.read@.range,
                    self.read@.column,
                    at,
                    self.read@.stored,
                    #[trigger] self.rows.place_at((at - self.first_row@) as nat),
                ),
    {
        assert forall|at: int| self.first_row@ <= at < self.end implies page_says(
            self.read@.range,
            self.read@.column,
            at,
            self.read@.stored,
            #[trigger] self.rows.place_at((at - self.first_row@) as nat),
        ) by {
            assert(self.rows.place_at((at - self.first_row@) as nat)
                == before.rows.place_at((at - before.first_row@) as nat));
        }
    }
}

/// The second part of a page is its last bytes.
proof fn values_end_the_page(page: Seq<u8>, max_level: nat)
    requires
        split_page(page, max_level) is Some,
    ensures
        ({
            let values = value_bytes_of(page, max_level);
            &&& values.len() <= page.len()
            &&& page.skip(page.len() - values.len()) == values
        }),
{
    let values = value_bytes_of(page, max_level);
    assert(page.skip(page.len() - values.len()) =~= values);
}

} // verus!
