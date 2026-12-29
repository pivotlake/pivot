//! The values that a column stores for the rows of a row group, if it has them in one page.

use dispatch::UnaryError;
use parquet_engine::PageBytes;
use parquet_engine::PhysicalType;
use parquet_engine::StoredColumn;
use planner::types::Type;
use sql_semantics::pipeline::bytes::number_of;
use sql_semantics::pipeline::bytes::read_u32;
use sql_semantics::pipeline::bytes::read_u64;
use sql_semantics::pipeline::column_type::has_digits;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::scan::decoding::joined_buffers::JoinedBytes;
use sql_semantics::scan::decoding::joined_buffers::join_buffers;
use sql_semantics::scan::decoding::page_parts::count_bits;
use sql_semantics::scan::decoding::page_parts::find_page_parts;
use sql_semantics::scan::decoding::runs::Run;
use sql_semantics::scan::decoding::runs::RunReader;
use sql_semantics::scan::page_encoding::ValueEncoding;
use sql_semantics::scan::page_encoding::bits_for;
use sql_semantics::scan::page_encoding::bytes_at;
use sql_semantics::scan::page_encoding::count_values;
use sql_semantics::scan::page_encoding::encoded_value;
use sql_semantics::scan::page_encoding::numbers_in_runs;
use sql_semantics::scan::page_encoding::page_levels;
use sql_semantics::scan::page_encoding::plain_value;
use sql_semantics::scan::page_encoding::repeat;
use sql_semantics::scan::page_encoding::split_page;
use sql_semantics::scan::page_encoding::text_at;
use sql_semantics::scan::page_encoding::text_end;
use sql_semantics::scan::page_encoding::text_start;
use sql_semantics::scan::page_encoding::value_in_page;
use sql_semantics::scan::page_encoding::value_of_32_bits;
use sql_semantics::scan::page_encoding::value_of_64_bits;
use sql_semantics::scan::page_encoding::value_of_bytes;
use sql_semantics::scan::page_encoding::value_of_digits;
use sql_semantics::scan::stored_pages::encoded_page;
use sql_semantics::scan::stored_pages::has_page_with;
use sql_semantics::scan::stored_pages::has_position;
use sql_semantics::scan::stored_pages::joined;
use sql_semantics::scan::stored_pages::page_with;
use sql_semantics::scan::stored_pages::stored_at;
use sql_semantics::scan::stored_pages::stored_value_of;
use sql_semantics::sql::value::Value;
use vstd::arithmetic::power::pow;
use vstd::prelude::*;

verus! {

/// Whether `column` has one page with all `row_count` rows of the row group.
pub open spec fn has_one_page(column: StoredColumn<'_>, row_count: nat) -> bool {
    &&& column.pages().len() == 1
    &&& column.pages()[0].first_row() == 0
    &&& column.pages()[0].row_count() == row_count
}

/// The bytes of the only page of `column`, and how they have its values.
pub open spec fn only_page_of(column: StoredColumn<'_>) -> Option<(Seq<u8>, ValueEncoding)> {
    encoded_page((*column.pages()[0]).bytes(), column.dictionary_page())
}

/// Whether a page has a value for each of its first `row_count` rows.
pub open spec fn has_all_values(page: Seq<u8>, max_level: nat, row_count: nat) -> bool {
    match split_page(page, max_level) {
        Some((level_bytes, _)) => max_level == 0 || {
            let levels = page_levels(level_bytes, max_level);
            &&& row_count <= levels.len()
            &&& forall|row: int| 0 <= row < row_count ==> #[trigger] levels[row] == max_level
        },
        None => false,
    }
}

/// The values of a page that are not missing.
pub open spec fn values_of_page(page: Seq<u8>, max_level: nat) -> Seq<u8> {
    match split_page(page, max_level) {
        Some((_, values)) => values,
        None => Seq::empty(),
    }
}

/// Whether `values` are the values of the only page of `column`, which has one for each of the
/// `row_count` rows of the row group.
pub open spec fn are_all_values_of(values: Seq<u8>, column: StoredColumn<'_>, row_count: nat) -> bool {
    let max_level = column.max_definition_level() as nat;
    &&& has_one_page(column, row_count)
    &&& only_page_of(column) matches Some((page, _)) && has_all_values(page, max_level, row_count)
        && values_of_page(page, max_level) == values
}

/// How the only page of `column` has its values.
pub open spec fn encoding_of(column: StoredColumn<'_>) -> ValueEncoding {
    match only_page_of(column) {
        Some((_, encoding)) => encoding,
        None => ValueEncoding::Plain,
    }
}

/// Where no value is missing, each row has the value with its own number.
proof fn present_values_are_counted(levels: Seq<nat>, max_level: nat, row: nat)
    requires
        forall|earlier: int| 0 <= earlier < row ==> #[trigger] levels[earlier] == max_level,
    ensures
        count_values(levels, max_level, row) == row,
    decreases row,
{
    if max_level != 0 && row > 0 {
        present_values_are_counted(levels, max_level, (row - 1) as nat);
    }
}

/// The value that a column has for a row is the one with the number of the row among `values`.
pub proof fn row_value_is_stored(
    values: Seq<u8>,
    column: StoredColumn<'_>,
    column_type: Type,
    row_count: nat,
    row: int,
)
    requires
        are_all_values_of(values, column, row_count),
        0 <= row < row_count,
    ensures
        stored_at(column, column_type, row) == encoded_value(
            values,
            encoding_of(column),
            column.physical_type(),
            column_type,
            row as nat,
        ),
{
    let page = *column.pages()[0];
    let max_level = column.max_definition_level() as nat;
    assert(has_position(*column.pages()[0], row));
    assert(has_page_with(column, row));
    assert(page_with(column, row) == page);
    let (bytes, encoding) = only_page_of(column)->0;
    assert(stored_value_of(column, column_type, page, row as nat) == value_in_page(
        bytes,
        max_level,
        row as nat,
        encoding,
        column.physical_type(),
        column_type,
    ));
    if max_level > 0 {
        let (level_bytes, _) = split_page(bytes, max_level)->0;
        let levels = page_levels(level_bytes, max_level);
        assert forall|earlier: int| 0 <= earlier < row implies #[trigger] levels[earlier] == max_level by {}
        present_values_are_counted(levels, max_level, row as nat);
    }
}

pub proof fn fifteen_digits_are_a_quadrillion()
    ensures
        pow(10, 15) == 1_000_000_000_000_000,
{
    reveal_with_fuel(pow, 16);
}

/// The bytes of the only page that a column has for a row group.
pub struct OnlyPage<'a> {
    pub bytes: JoinedBytes<'a>,
    /// Whether the page has the differences between its values, and not positions in a dictionary.
    pub is_from_differences: bool,
}

impl<'a> OnlyPage<'a> {
    pub open spec fn is_of(&self, column: StoredColumn<'_>, row_count: nat) -> bool {
        &&& has_one_page(column, row_count)
        &&& only_page_of(column) matches Some((page, encoding)) && page == self.bytes@ && if self.is_from_differences {
            encoding == ValueEncoding::DeltaBinaryPacked
        } else {
            column.dictionary_page() matches Some(dictionary) && encoding == ValueEncoding::Dictionary(
                joined(dictionary.buffers@),
            )
        }
    }

    /// Fails if the column has several pages for the row group, or one that is stored in another
    /// way.
    pub fn join(allocator: &mut SlabAllocator, column: &StoredColumn<'a>, row_count: usize) -> (result: Result<
        OnlyPage<'a>,
        UnaryError,
    >)
        ensures
            result matches Ok(page) ==> page.is_of(*column, row_count as nat),
    {
        let pages = column.pages();
        if pages.len() != 1 {
            return Err(create_error("a column has several pages for a row group"));
        }
        let page = &pages[0];
        if page.first_row() != 0 || page.row_count() as usize != row_count {
            return Err(create_error("a page does not have all rows of its row group"));
        }
        let dictionary = column.dictionary_page();
        match page.bytes() {
            PageBytes::Dictionary(buffers) => {
                if dictionary.is_none() {
                    return Err(create_error("a column has no dictionary"));
                }
                let bytes = join_buffers(allocator, buffers)?;
                Ok(OnlyPage { bytes, is_from_differences: false })
            },
            PageBytes::DeltaBinaryPacked(buffers) => {
                let bytes = join_buffers(allocator, buffers)?;
                Ok(OnlyPage { bytes, is_from_differences: true })
            },
            PageBytes::Plain(buffers) => Err(create_error("a page is stored plainly")),
            PageBytes::DeltaLengthByteArray(buffers) => Err(create_error("a page has lengths first")),
            PageBytes::Rle(buffers) => Err(create_error("a page has runs of booleans")),
            PageBytes::OtherEncoding => Err(create_error("a page has an encoding that is not read")),
            PageBytes::Skipped => Err(create_error("a page was skipped")),
        }
    }

    /// The values of the page. Fails if one of the rows has none.
    pub fn find_values(&self, column: &StoredColumn<'_>, row_count: usize) -> (result: Result<&[u8], UnaryError>)
        requires
            self.is_of(*column, row_count as nat),
        ensures
            result matches Ok(values) ==> are_all_values_of(values@, *column, row_count as nat),
    {
        let max_level = column.max_definition_level();
        let parts = find_page_parts(self.bytes.as_slice(), max_level)?;
        if max_level > 0 {
            let width = count_bits(max_level);
            let mut levels = RunReader::new(parts.levels, width);
            let ghost all = levels.numbers();
            match levels.read_run()? {
                Some(Run::Repeated { number, count }) => {
                    if number != max_level as u32 || count < row_count {
                        return Err(create_error("a column has missing values"));
                    }
                    proof {
                        let first = repeat(number as nat, count as nat);
                        assert(all == first + levels.numbers());
                        assert(all == page_levels(parts.levels@, max_level as nat));
                        assert forall|row: int| 0 <= row < row_count implies #[trigger] all[row] == max_level by {
                            assert(all[row] == first[row]);
                        }
                    }
                },
                _ => {
                    return Err(create_error("a column has missing values"));
                },
            }
        }
        Ok(parts.values)
    }
}

/// The bytes of the dictionary of a column.
pub struct Dictionary<'a> {
    pub bytes: JoinedBytes<'a>,
}

impl<'a> Dictionary<'a> {
    pub open spec fn is_of(&self, column: StoredColumn<'_>) -> bool {
        column.dictionary_page() matches Some(dictionary) && self.bytes@ == joined(dictionary.buffers@)
    }

    pub fn join(allocator: &mut SlabAllocator, column: &StoredColumn<'a>) -> (result: Result<Dictionary<'a>, UnaryError>)
        ensures
            result matches Ok(dictionary) ==> dictionary.is_of(*column),
    {
        match column.dictionary_page() {
            Some(dictionary) => {
                let bytes = join_buffers(allocator, dictionary.buffers.as_slice())?;
                Ok(Dictionary { bytes })
            },
            None => Err(create_error("a column has no dictionary")),
        }
    }

    /// The one letter that each entry is, of a dictionary of texts.
    pub fn read_letters(&self) -> (result: Result<Vec<u8>, UnaryError>)
        ensures
            result matches Ok(letters) ==> forall|position: int|
                0 <= position < letters.len() ==> plain_value(
                    self.bytes@,
                    PhysicalType::ByteArray,
                    Type::Utf8,
                    position as nat,
                ) == Some(Value::Text(seq![#[trigger] letters[position]])),
    {
        let bytes = self.bytes.as_slice();
        let len = bytes.len();
        let mut letters: Vec<u8> = Vec::new();
        let mut start: usize = 0;
        while start < len
            invariant
                bytes@ == self.bytes@,
                len == bytes.len(),
                start <= len,
                start == 5 * letters.len(),
                text_start(bytes@, letters.len() as nat) == Some(start as nat),
                forall|position: int|
                    0 <= position < letters.len() ==> plain_value(
                        bytes@,
                        PhysicalType::ByteArray,
                        Type::Utf8,
                        position as nat,
                    ) == Some(Value::Text(seq![#[trigger] letters[position]])),
            decreases len - start,
        {
            if len - start < 5 {
                return Err(create_error("a dictionary of letters ends within an entry"));
            }
            if read_u32(bytes, start) != 1 {
                return Err(create_error("a return flag or a line status is not one letter"));
            }
            let letter = bytes[start + 4];
            proof {
                let entry = letters.len() as nat;
                assert(text_end(bytes@, start as nat) == Some((start + 5) as nat));
                assert(text_start(bytes@, entry + 1) == text_end(bytes@, start as nat));
                assert(text_at(bytes@, entry) == Some(bytes@.subrange(start + 4, start + 5)));
                assert(bytes@.subrange(start + 4, start + 5) =~= seq![letter]);
                assert(value_of_bytes(seq![letter], Type::Utf8) == Some(Value::Text(seq![letter])));
            }
            letters.push(letter);
            start += 5;
        }
        Ok(letters)
    }

    /// The digits of each entry, of a dictionary of decimals with 15 digits that are stored as
    /// integers of 64 bits.
    pub fn read_digits(&self) -> (result: Result<Vec<i64>, UnaryError>)
        ensures
            result matches Ok(digits) ==> forall|position: int|
                0 <= position < digits.len() ==> plain_value(
                    self.bytes@,
                    PhysicalType::Int64,
                    Type::Decimal { precision: 15, scale: 2 },
                    position as nat,
                ) == Some(Value::Decimal { digits: (#[trigger] digits[position]) as int, scale: 2 }),
    {
        let bytes = self.bytes.as_slice();
        let len = bytes.len();
        let mut digits: Vec<i64> = Vec::new();
        let mut start: usize = 0;
        proof {
            assert(pow(10, 15) == 1_000_000_000_000_000) by {
                reveal_with_fuel(pow, 16);
            }
        }
        while start < len
            invariant
                bytes@ == self.bytes@,
                len == bytes.len(),
                start <= len,
                start == 8 * digits.len(),
                pow(10, 15) == 1_000_000_000_000_000,
                forall|position: int|
                    0 <= position < digits.len() ==> plain_value(
                        bytes@,
                        PhysicalType::Int64,
                        Type::Decimal { precision: 15, scale: 2 },
                        position as nat,
                    ) == Some(Value::Decimal { digits: (#[trigger] digits[position]) as int, scale: 2 }),
            decreases len - start,
        {
            if len - start < 8 {
                return Err(create_error("a dictionary of decimals ends within an entry"));
            }
            let bits = read_u64(bytes, start);
            let entry_digits = bits as i64;
            if entry_digits <= -1_000_000_000_000_000 || entry_digits >= 1_000_000_000_000_000 {
                return Err(create_error("a decimal has more digits than its column"));
            }
            proof {
                let entry = digits.len() as nat;
                let column_type = Type::Decimal { precision: 15, scale: 2 };
                assert(bytes_at(bytes@, 8, entry) == Some(bytes@.subrange(start as int, start + 8)));
                assert(number_of(bytes@.subrange(start as int, start + 8)) as u64 == bits);
                assert(has_digits(entry_digits as int, 15));
                assert(value_of_64_bits(bits, column_type) == value_of_digits(bits as i64 as int, column_type));
            }
            digits.push(entry_digits);
            start += 8;
        }
        Ok(digits)
    }

    /// The day of each entry, of a dictionary of dates.
    pub fn read_days(&self) -> (result: Result<Vec<i32>, UnaryError>)
        ensures
            result matches Ok(days) ==> forall|position: int|
                0 <= position < days.len() ==> plain_value(
                    self.bytes@,
                    PhysicalType::Int32,
                    Type::Date,
                    position as nat,
                ) == Some(Value::Date((#[trigger] days[position]) as int)),
    {
        let bytes = self.bytes.as_slice();
        let len = bytes.len();
        let mut days: Vec<i32> = Vec::new();
        let mut start: usize = 0;
        while start < len
            invariant
                bytes@ == self.bytes@,
                len == bytes.len(),
                start <= len,
                start == 4 * days.len(),
                forall|position: int|
                    0 <= position < days.len() ==> plain_value(
                        bytes@,
                        PhysicalType::Int32,
                        Type::Date,
                        position as nat,
                    ) == Some(Value::Date((#[trigger] days[position]) as int)),
            decreases len - start,
        {
            if len - start < 4 {
                return Err(create_error("a dictionary of dates ends within an entry"));
            }
            let bits = read_u32(bytes, start);
            proof {
                let entry = days.len() as nat;
                assert(bytes_at(bytes@, 4, entry) == Some(bytes@.subrange(start as int, start + 4)));
                assert(number_of(bytes@.subrange(start as int, start + 4)) as u32 == bits);
                assert(value_of_32_bits(bits, Type::Date) == Some(Value::Date(bits as i32 as int)));
            }
            days.push(bits as i32);
            start += 4;
        }
        Ok(days)
    }
}

} // verus!
