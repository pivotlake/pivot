//! The columns of a row group that are added up, each read from its only page.

use super::codes::CodeReader;
use super::bits::pair_at;
use super::buckets::MarkTable;
use super::buckets::MOST_ROWS;
use super::buckets::PRICE_LIMIT;
use super::buckets::LATE_BUCKET;
use super::buckets::NO_ENTRY;
use super::pages::Dictionary;
use super::pages::OnlyPage;
use super::pages::are_all_values_of;
use super::pages::encoding_of;
use super::pages::fifteen_digits_are_a_quadrillion;
use super::pages::row_value_is_stored;
use super::gather::GatherPlans;
use super::prices::PriceReader;
use super::shorts::PositionBytes;
use super::shorts::ShortReader;
use dispatch::UnaryError;
use dispatch::arrays::SlabColumn;
use parquet_engine::DecodeRange;
use parquet_engine::PhysicalType;
use parquet_engine::StoredColumn;
use planner::types::Type;
use sql_semantics::pipeline::column_type::has_digits;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::pipeline::ring_memory::SlabValues;
use sql_semantics::scan::decoding::differences::read_numbers_from_differences;
use sql_semantics::scan::decoding::page_parts::read_positions;
use sql_semantics::scan::decoding::runs::are_first_numbers;
use sql_semantics::scan::delta_encoding::numbers_from_differences;
use sql_semantics::scan::page_encoding::ValueEncoding;
use sql_semantics::scan::page_encoding::encoded_value;
use sql_semantics::scan::page_encoding::page_positions;
use sql_semantics::scan::page_encoding::plain_value;
use sql_semantics::scan::page_encoding::value_of_32_bits;
use sql_semantics::scan::page_encoding::value_of_64_bits;
use sql_semantics::scan::page_encoding::value_of_digits;
use sql_semantics::scan::scan_operators::RowsToDecode;
use sql_semantics::scan::stored_pages::has_values_of;
use sql_semantics::scan::stored_pages::stored_at;
use sql_semantics::scan::stored_pages::type_in_range;
use sql_semantics::scan::stored_pages::value_in_table;
use sql_semantics::scan::table_reads::ReadRequest;
use sql_semantics::sql::value::Value;
use sql_semantics::scan::page_encoding::packed_number;
use super::prices::PricePage;
use sql_semantics::scan::delta_encoding::add_differences;
use sql_semantics::scan::delta_encoding::bits_of;
use vstd::arithmetic::div_mod::lemma_small_mod;
use vstd::arithmetic::power2::lemma2_to64_rest;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

/// A row of the table has in a column of the request what the page of the column has for it.
pub proof fn stored_value_is_in_table(
    range: DecodeRange,
    column: int,
    stored: StoredColumn<'_>,
    values: Seq<u8>,
    row: int,
    value: Value,
)
    requires
        has_values_of(stored, range, column),
        are_all_values_of(values, stored, range.request().row_group_rows().len()),
        0 <= row < range.request().row_group_rows().len(),
        encoded_value(
            values,
            encoding_of(stored),
            stored.physical_type(),
            type_in_range(range, column),
            row as nat,
        ) == Some(value),
    ensures
        value_in_table(range, column, row) == value,
{
    row_value_is_stored(
        values,
        stored,
        type_in_range(range, column),
        range.request().row_group_rows().len(),
        row,
    );
    assert(stored_at(stored, type_in_range(range, column), row) == Some(value));
}

/// The only page that a column of the request has for the row group.
pub struct ColumnPage<'a> {
    pub stored: StoredColumn<'a>,
    pub page: OnlyPage<'a>,
    pub row_count: usize,
}

impl<'a> ColumnPage<'a> {
    pub open spec fn is_of(&self, range: DecodeRange, column: int) -> bool {
        &&& has_values_of(self.stored, range, column)
        &&& self.page.is_of(self.stored, self.row_count as nat)
        &&& self.row_count == range.request().row_group_rows().len()
    }

    pub fn open(allocator: &mut SlabAllocator, range: &'a DecodeRange, column: usize, row_count: usize) -> (result:
        Result<ColumnPage<'a>, UnaryError>)
        requires
            column < range.request().columns.len(),
            row_count == range.request().row_group_rows().len(),
        ensures
            result matches Ok(page) ==> page.is_of(*range, column as int),
    {
        let Some(stored) = range.stored_column(column) else {
            return Err(create_error("a column is not stored value by value"));
        };
        let page = OnlyPage::join(allocator, &stored, row_count)?;
        Ok(ColumnPage { stored, page, row_count })
    }

    /// Whether the page has the differences between numbers of 64 bits.
    pub open spec fn has_differences(&self) -> bool {
        &&& self.page.is_from_differences
        &&& self.stored.physical_type() matches PhysicalType::Int64
    }

    /// Fails unless the page has the differences between numbers of 64 bits.
    pub fn check_differences(&self) -> (result: Result<(), UnaryError>)
        ensures
            result is Ok ==> self.has_differences(),
    {
        match self.stored.physical_type() {
            PhysicalType::Int64 => {},
            _ => {
                return Err(create_error("a decimal is not stored as an integer of 64 bits"));
            },
        }
        if !self.page.is_from_differences {
            return Err(create_error("a page of prices does not have their differences"));
        }
        Ok(())
    }

    /// The prices that were read from the page of a column of prices, which is all read, are
    /// those of the table.
    pub proof fn prices_are_in_table(
        &self,
        range: DecodeRange,
        column: int,
        values: Seq<u8>,
        page: PricePage<'_>,
        window: Seq<u32>,
        prices: Seq<u32>,
    )
        requires
            self.is_of(range, column),
            self.has_differences(),
            type_in_range(range, column) == (Type::Decimal { precision: 15, scale: 2 }),
            are_all_values_of(values, self.stored, self.row_count as nat),
            page.page@ == values,
            page.count@ == self.row_count,
            page.is_valid(window),
            page.count@ > 0 ==> page.left == 0,
            page.has_read(prices, self.row_count as int),
        ensures
            forall|row: int|
                0 <= row < self.row_count ==> #[trigger] value_in_table(range, column, row) == (Value::Decimal {
                    digits: prices[row] as int,
                    scale: 2,
                }),
    {
        if self.row_count > 0 {
            page.page_has_numbers(window);
            let numbers = add_differences(page.first_number@, page.differences());
            fifteen_digits_are_a_quadrillion();
            lemma2_to64_rest();
            let column_type = Type::Decimal { precision: 15, scale: 2 };
            assert forall|row: int| 0 <= row < self.row_count implies #[trigger] value_in_table(range, column, row) == (
            Value::Decimal { digits: prices[row] as int, scale: 2 }) by {
                let number = page.number_of_row(row);
                assert(prices[row] as int == number);
                lemma_small_mod(number as nat, 0x1_0000_0000_0000_0000);
                assert(numbers[row] == bits_of(number));
                assert(numbers[row] == prices[row]);
                let value = Value::Decimal { digits: numbers[row] as int, scale: 2 };
                assert(has_digits(numbers[row] as int, 15));
                assert(value_of_64_bits(numbers[row], column_type) == value_of_digits(
                    numbers[row] as i64 as int,
                    column_type,
                ));
                stored_value_is_in_table(range, column, self.stored, values, row, value);
            }
        }
    }

    /// The bytes of the page that have its values.
    pub fn find_values(&self) -> (result: Result<&[u8], UnaryError>)
        requires
            self.page.is_of(self.stored, self.row_count as nat),
        ensures
            result matches Ok(values) ==> are_all_values_of(values@, self.stored, self.row_count as nat),
    {
        self.page.find_values(&self.stored, self.row_count)
    }
}

/// Whether the rows whose position in the dictionary is one of `digits` have those digits in a
/// column of decimals with two digits after the point.
pub open spec fn are_digit_positions(positions: Seq<nat>, digits: Seq<i64>, range: DecodeRange, column: int) -> bool {
    forall|row: int|
        0 <= row < positions.len() && row < range.request().row_group_rows().len() && (#[trigger] positions[row])
            < digits.len() ==> value_in_table(range, column, row) == (Value::Decimal {
            digits: digits[positions[row] as int] as int,
            scale: 2,
        })
}

/// Whether the rows whose position in the dictionary is one of `letters` have that letter as the
/// text of a column.
pub open spec fn are_letter_positions(positions: Seq<nat>, letters: Seq<u8>, range: DecodeRange, column: int) -> bool {
    forall|row: int|
        0 <= row < positions.len() && row < range.request().row_group_rows().len() && (#[trigger] positions[row])
            < letters.len() ==> value_in_table(range, column, row) == Value::Text(seq![letters[positions[row] as int]])
}

/// A column of decimals with 15 digits, two of them after the point, whose page has positions in
/// a dictionary.
pub struct DigitCodes<'a> {
    pub reader: CodeReader<'a>,
    /// The digits of each entry of the dictionary.
    pub digits: Vec<i64>,
}

impl<'a> DigitCodes<'a> {
    pub open spec fn is_of(&self, range: DecodeRange, column: int) -> bool {
        &&& self.reader.is_reading()
        &&& are_digit_positions(self.reader.positions@, self.digits@, range, column)
    }

    pub fn open(
        allocator: &mut SlabAllocator,
        range: &DecodeRange,
        column: usize,
        page: &ColumnPage<'_>,
        values: &'a [u8],
    ) -> (result: Result<DigitCodes<'a>, UnaryError>)
        requires
            page.is_of(*range, column as int),
            are_all_values_of(values@, page.stored, page.row_count as nat),
            type_in_range(*range, column as int) == (Type::Decimal { precision: 15, scale: 2 }),
        ensures
            result matches Ok(codes) ==> codes.is_of(*range, column as int) && codes.reader.done@ == 0,
    {
        match page.stored.physical_type() {
            PhysicalType::Int64 => {},
            _ => {
                return Err(create_error("a decimal is not stored as an integer of 64 bits"));
            },
        }
        if page.page.is_from_differences {
            return Err(create_error("a column has no dictionary"));
        }
        let dictionary = Dictionary::join(allocator, &page.stored)?;
        let digits = dictionary.read_digits()?;
        let reader = CodeReader::new(values)?;
        proof {
            let positions = reader.positions@;
            assert forall|row: int|
                0 <= row < positions.len() && row < range.request().row_group_rows().len() && (#[trigger] positions[row])
                    < digits@.len() implies value_in_table(*range, column as int, row) == (Value::Decimal {
                digits: digits@[positions[row] as int] as int,
                scale: 2,
            }) by {
                let value = Value::Decimal { digits: digits@[positions[row] as int] as int, scale: 2 };
                assert(plain_value(
                    dictionary.bytes@,
                    PhysicalType::Int64,
                    Type::Decimal { precision: 15, scale: 2 },
                    positions[row],
                ) == Some(value));
                stored_value_is_in_table(*range, column as int, page.stored, values@, row, value);
            }
        }
        Ok(DigitCodes { reader, digits })
    }
}

/// A column of texts of one letter, whose page has positions in a dictionary.
pub struct LetterCodes<'a> {
    pub reader: CodeReader<'a>,
    /// The letter of each entry of the dictionary.
    pub letters: Vec<u8>,
}

impl<'a> LetterCodes<'a> {
    pub open spec fn is_of(&self, range: DecodeRange, column: int) -> bool {
        &&& self.reader.is_reading()
        &&& are_letter_positions(self.reader.positions@, self.letters@, range, column)
    }

    pub fn open(
        allocator: &mut SlabAllocator,
        range: &DecodeRange,
        column: usize,
        page: &ColumnPage<'_>,
        values: &'a [u8],
    ) -> (result: Result<LetterCodes<'a>, UnaryError>)
        requires
            page.is_of(*range, column as int),
            are_all_values_of(values@, page.stored, page.row_count as nat),
            type_in_range(*range, column as int) == Type::Utf8,
        ensures
            result matches Ok(codes) ==> codes.is_of(*range, column as int) && codes.reader.done@ == 0,
    {
        match page.stored.physical_type() {
            PhysicalType::ByteArray => {},
            _ => {
                return Err(create_error("a text is not stored as its bytes"));
            },
        }
        if page.page.is_from_differences {
            return Err(create_error("a column has no dictionary"));
        }
        let dictionary = Dictionary::join(allocator, &page.stored)?;
        let letters = dictionary.read_letters()?;
        let reader = CodeReader::new(values)?;
        proof {
            let positions = reader.positions@;
            assert forall|row: int|
                0 <= row < positions.len() && row < range.request().row_group_rows().len() && (#[trigger] positions[row])
                    < letters@.len() implies value_in_table(*range, column as int, row) == Value::Text(
                seq![letters@[positions[row] as int]],
            ) by {
                let value = Value::Text(seq![letters@[positions[row] as int]]);
                assert(plain_value(dictionary.bytes@, PhysicalType::ByteArray, Type::Utf8, positions[row]) == Some(
                    value,
                ));
                stored_value_is_in_table(*range, column as int, page.stored, values@, row, value);
            }
        }
        Ok(LetterCodes { reader, letters })
    }
}

/// A column of decimals with 15 digits, two of them after the point, whose page has the
/// differences between its values, all of which are small.
pub struct PriceColumn {
    /// The digits of each row, and then room that is not used.
    pub prices: Vec<u32>,
}

impl PriceColumn {
    pub open spec fn is_of(&self, range: DecodeRange, column: int) -> bool {
        &&& self.prices@.len() >= range.request().row_group_rows().len()
        &&& forall|row: int|
            0 <= row < range.request().row_group_rows().len() ==> {
                &&& (#[trigger] self.prices@[row]) < PRICE_LIMIT
                &&& value_in_table(range, column, row) == (Value::Decimal { digits: self.prices@[row] as int, scale: 2 })
            }
    }

    /// Reads the prices of a row group into `buffer`, or into a new one if that is too small.
    /// Fails if a price is too large for this function to add up.
    pub fn open(
        allocator: &mut SlabAllocator,
        range: &DecodeRange,
        column: usize,
        row_count: usize,
        buffer: Vec<u32>,
    ) -> (result: Result<PriceColumn, UnaryError>)
        requires
            column < range.request().columns.len(),
            type_in_range(*range, column as int) == (Type::Decimal { precision: 15, scale: 2 }),
            row_count == range.request().row_group_rows().len(),
            row_count <= MOST_ROWS,
        ensures
            result matches Ok(opened) ==> opened.is_of(*range, column as int),
    {
        let Some(stored) = range.stored_column(column) else {
            return Err(create_error("a column is not stored value by value"));
        };
        match stored.physical_type() {
            PhysicalType::Int64 => {},
            _ => {
                return Err(create_error("a decimal is not stored as an integer of 64 bits"));
            },
        }
        let page = OnlyPage::join(allocator, &stored, row_count)?;
        if !page.is_from_differences {
            return Err(create_error("a page of prices does not have their differences"));
        }
        let values = page.find_values(&stored, row_count)?;
        let mut prices = if buffer.len() < MOST_ROWS {
            vec![0u32; MOST_ROWS]
        } else {
            buffer
        };
        let plans = GatherPlans::new();
        let read = PriceReader::read_page(values, prices.as_mut_slice(), &plans, row_count)?;
        let ghost numbers = read@;
        proof {
            fifteen_digits_are_a_quadrillion();
            let column_type = Type::Decimal { precision: 15, scale: 2 };
            assert forall|row: int| 0 <= row < row_count implies {
                &&& (#[trigger] prices@[row]) < PRICE_LIMIT
                &&& value_in_table(*range, column as int, row) == (Value::Decimal {
                    digits: prices@[row] as int,
                    scale: 2,
                })
            } by {
                let value = Value::Decimal { digits: numbers[row] as int, scale: 2 };
                assert(prices@[row] == numbers[row]);
                assert(has_digits(numbers[row] as int, 15));
                assert(value_of_64_bits(numbers[row], column_type) == value_of_digits(
                    numbers[row] as i64 as int,
                    column_type,
                ));
                stored_value_is_in_table(*range, column as int, stored, values@, row, value);
            }
        }
        Ok(PriceColumn { prices })
    }
}

/// Whether the rows whose position in the dictionary is one of `entries` have that day in a column
/// of dates.
pub open spec fn are_day_positions(positions: Seq<nat>, entries: Seq<i32>, range: DecodeRange, column: int) -> bool {
    forall|row: int|
        0 <= row < positions.len() && row < range.request().row_group_rows().len() && (#[trigger] positions[row])
            < entries.len() ==> value_in_table(range, column, row) == Value::Date(entries[positions[row] as int] as int)
}

/// What is added to the place of the bucket of a row with this day, so that rows after the last
/// day are in a bucket of their own.
pub open spec fn mark_of(day: int, last_day: i32) -> u16 {
    if day <= last_day {
        0
    } else {
        LATE_BUCKET as u16
    }
}

/// A column of dates, whose page has positions in a dictionary or the differences between the
/// dates.
pub struct DayReader<'a> {
    /// The positions, if the page has them.
    pub reader: ShortReader<'a>,
    pub has_positions: bool,
    /// The mark of each entry of the dictionary. If the page has no positions, the first entry is
    /// for the days that count and the second for those after the last day.
    pub marks: MarkTable,
    pub entry_count: usize,
    pub entries: Ghost<Seq<i32>>,
    /// The date of each row, if the page has differences.
    pub numbers: Option<SlabColumn<u64>>,
    pub last_day: i32,
}

impl<'a> DayReader<'a> {
    pub open spec fn is_of(&self, range: DecodeRange, column: int, done: nat) -> bool {
        &&& self.marks.is_valid()
        &&& if self.has_positions {
            &&& self.reader.is_reading()
            &&& self.reader.done@ == done
            &&& are_day_positions(self.reader.positions@, self.entries@, range, column)
            &&& self.entry_count == self.entries@.len()
            &&& self.entry_count <= 4096
            &&& forall|position: int|
                0 <= position < self.entry_count ==> #[trigger] self.marks.marks@[position] == mark_of(
                    self.entries@[position] as int,
                    self.last_day,
                )
            &&& forall|position: int|
                self.entry_count <= position < 4096 ==> #[trigger] self.marks.marks@[position] == NO_ENTRY
        } else {
            &&& self.numbers matches Some(numbers)
            &&& numbers.values().len() == range.request().row_group_rows().len()
            &&& self.marks.marks@[0] == 0
            &&& self.marks.marks@[1] == LATE_BUCKET
            &&& forall|row: int|
                0 <= row < numbers.values().len() ==> #[trigger] value_in_table(range, column, row) == Value::Date(
                    numbers.values()[row] as u32 as i32 as int,
                )
        }
    }

    pub fn open(
        allocator: &mut SlabAllocator,
        range: &DecodeRange,
        column: usize,
        page: &ColumnPage<'_>,
        values: &'a [u8],
        last_day: i32,
    ) -> (result: Result<DayReader<'a>, UnaryError>)
        requires
            page.is_of(*range, column as int),
            are_all_values_of(values@, page.stored, page.row_count as nat),
            type_in_range(*range, column as int) == Type::Date,
        ensures
            result matches Ok(reader) ==> reader.is_of(*range, column as int, 0) && reader.last_day == last_day,
    {
        match page.stored.physical_type() {
            PhysicalType::Int32 => {},
            _ => {
                return Err(create_error("a date is not stored as an integer of 32 bits"));
            },
        }
        let mut marks = MarkTable::new();
        if page.page.is_from_differences {
            let read = read_numbers_from_differences(allocator, values, page.row_count)?;
            if read.numbers.len() != page.row_count {
                return Err(create_error("a page has fewer values than its row group has rows"));
            }
            let reader = ShortReader::without_runs(slice_subrange(values, 0, 0));
            marks.marks[0] = 0;
            marks.marks[1] = LATE_BUCKET as u16;
            proof {
                let numbers = read.numbers.values();
                assert forall|row: int| 0 <= row < numbers.len() implies #[trigger] value_in_table(
                    *range,
                    column as int,
                    row,
                ) == Value::Date(numbers[row] as u32 as i32 as int) by {
                    let day = numbers[row] as u32 as i32;
                    assert(value_of_32_bits(numbers[row] as u32, Type::Date) == Some(Value::Date(day as int)));
                    stored_value_is_in_table(*range, column as int, page.stored, values@, row, Value::Date(day as int));
                }
            }
            return Ok(
                DayReader {
                    reader,
                    has_positions: false,
                    marks,
                    entry_count: 2,
                    entries: Ghost(Seq::empty()),
                    numbers: Some(read.numbers),
                    last_day,
                },
            );
        }
        let dictionary = Dictionary::join(allocator, &page.stored)?;
        let entries = dictionary.read_days()?;
        if entries.len() > 4096 {
            return Err(create_error("a dictionary has more days than this function adds up"));
        }
        let reader = ShortReader::new(values)?;
        let mut position: usize = 0;
        while position < entries.len()
            invariant
                position <= entries.len() <= 4096,
                marks.is_valid(),
                forall|earlier: int|
                    0 <= earlier < position ==> #[trigger] marks.marks@[earlier] == mark_of(
                        entries@[earlier] as int,
                        last_day,
                    ),
                forall|later: int| position <= later < 4096 ==> #[trigger] marks.marks@[later] == NO_ENTRY,
            decreases entries.len() - position,
        {
            let ghost marks_then = marks.marks@;
            marks.marks[position] = if entries[position] <= last_day {
                0
            } else {
                LATE_BUCKET as u16
            };
            proof {
                assert forall|other: int| 0 <= other < 4096 implies (#[trigger] marks.marks@[other]) == 0
                    || marks.marks@[other] == LATE_BUCKET || marks.marks@[other] == NO_ENTRY by {
                    if other != position {
                        assert(marks.marks@[other] == marks_then[other]);
                    }
                }
                assert forall|later: int| position + 1 <= later < 4096 implies #[trigger] marks.marks@[later]
                    == NO_ENTRY by {
                    assert(marks.marks@[later] == marks_then[later]);
                }
                assert forall|earlier: int| 0 <= earlier < position + 1 implies #[trigger] marks.marks@[earlier]
                    == mark_of(entries@[earlier] as int, last_day) by {
                    if earlier < position {
                        assert(marks.marks@[earlier] == marks_then[earlier]);
                    }
                }
            }
            position = position + 1;
        }
        proof {
            let positions = reader.positions@;
            assert forall|row: int|
                0 <= row < positions.len() && row < range.request().row_group_rows().len() && (#[trigger] positions[row])
                    < entries@.len() implies value_in_table(*range, column as int, row) == Value::Date(
                entries@[positions[row] as int] as int,
            ) by {
                let value = Value::Date(entries@[positions[row] as int] as int);
                assert(plain_value(dictionary.bytes@, PhysicalType::Int32, Type::Date, positions[row]) == Some(value));
                stored_value_is_in_table(*range, column as int, page.stored, values@, row, value);
            }
        }
        Ok(
            DayReader {
                reader,
                has_positions: true,
                marks,
                entry_count: entries.len(),
                entries: Ghost(entries@),
                numbers: None,
                last_day,
            },
        )
    }

    /// Writes whether the day of each of `count` rows after the first `done`, which `numbers`
    /// has, is after the last day: one if so, and zero if not.
    fn mark_numbers(numbers: &[u64], positions: &mut [u16], done: usize, count: usize, last_day: i32)
        requires
            done + count <= numbers.len(),
            count <= old(positions).len(),
        ensures
            final(positions).len() == old(positions).len(),
            forall|k: int|
                0 <= k < count ==> #[trigger] final(positions)@[k] == (if numbers@[done + k] as u32 as i32 <= last_day {
                    0u16
                } else {
                    1u16
                }),
    {
        let mut k: usize = 0;
        while k < count
            invariant
                k <= count,
                done + count <= numbers.len(),
                count <= positions.len(),
                positions.len() == old(positions).len(),
                forall|earlier: int|
                    0 <= earlier < k ==> #[trigger] positions@[earlier] == (if numbers@[done + earlier] as u32 as i32
                        <= last_day {
                        0u16
                    } else {
                        1u16
                    }),
            decreases count - k,
        {
            let day = numbers[done + k] as u32 as i32;
            positions[k] = if day <= last_day {
                0
            } else {
                1
            };
            k = k + 1;
        }
    }

    /// If the positions of the days of the next rows, which come after the first `done`, are packed
    /// with 12 bits each, takes those of the next `most` rows that are in the same run, and returns
    /// the bytes of the run, which of its numbers the first position taken is, and how many were
    /// taken. Takes nothing otherwise.
    pub fn take_packed(&mut self, most: usize, range: Ghost<DecodeRange>, column: Ghost<int>, done: Ghost<nat>) -> (result:
        Result<Option<(&'a [u8], usize, usize)>, UnaryError>)
        requires
            old(self).is_of(range@, column@, done@),
        ensures
            final(self).last_day == old(self).last_day,
            final(self).marks == old(self).marks,
            final(self).entry_count == old(self).entry_count,
            final(self).entries == old(self).entries,
            final(self).has_positions == old(self).has_positions,
            result matches Ok(taken) ==> final(self).reader.positions@ == old(self).reader.positions@,
            result matches Ok(taken) ==> match taken {
                Some((packed, used, count)) => {
                    &&& old(self).has_positions
                    &&& final(self).is_of(range@, column@, done@ + count as nat)
                    &&& 0 < count <= most
                    &&& used + count <= u32::MAX
                    &&& 12 * (used + count) <= 8 * packed@.len()
                    &&& done@ + count <= old(self).reader.positions@.len()
                    &&& forall|k: int|
                        0 <= k < count ==> old(self).reader.positions@[done@ + k] == #[trigger] packed_number(
                            packed@,
                            12,
                            used + k,
                        )
                },
                None => final(self).is_of(range@, column@, done@),
            },
    {
        if !self.has_positions {
            return Ok(None);
        }
        self.reader.take_packed(most)
    }

    /// Reads the positions of the days of the next `count` rows, which come after the first
    /// `done`, into `bytes`. Returns the day of each of them. `positions` is only written to.
    pub fn read_positions(
        &mut self,
        positions: &mut [u16],
        bytes: &mut PositionBytes,
        done: usize,
        count: usize,
        range: Ghost<DecodeRange>,
        column: Ghost<int>,
    ) -> (result: Result<Ghost<Seq<int>>, UnaryError>)
        requires
            old(self).is_of(range@, column@, done as nat),
            count <= old(positions).len(),
            2 * count <= old(bytes).bytes@.len(),
            2 * count <= usize::MAX,
            done + count <= range@.request().row_group_rows().len(),
        ensures
            final(positions).len() == old(positions).len(),
            final(bytes).bytes@.len() == old(bytes).bytes@.len(),
            final(self).last_day == old(self).last_day,
            final(self).marks == old(self).marks,
            result matches Ok(days) ==> {
                &&& final(self).is_of(range@, column@, (done + count) as nat)
                &&& days@.len() == count
                &&& forall|k: int|
                    0 <= k < count ==> {
                        &&& value_in_table(range@, column@, done + k) == Value::Date(#[trigger] days@[k])
                        &&& 0 <= pair_at(final(bytes).bytes@, k) < 4096
                        &&& final(self).marks.marks@[pair_at(final(bytes).bytes@, k)] == mark_of(
                            days@[k],
                            old(self).last_day,
                        )
                    }
            },
    {
        let last_day = self.last_day;
        if !self.has_positions {
            let Some(numbers) = &self.numbers else {
                return Err(create_error("a page of dates was not read"));
            };
            let numbers = numbers.as_slice();
            Self::mark_numbers(numbers, positions, done, count, last_day);
            bytes.fill(positions, count, 2)?;
            let ghost days = Seq::new(count as nat, |k: int| numbers@[done + k] as u32 as i32 as int);
            proof {
                assert forall|k: int| 0 <= k < count implies {
                    &&& value_in_table(range@, column@, done + k) == Value::Date(#[trigger] days[k])
                    &&& 0 <= pair_at(bytes.bytes@, k) < 4096
                    &&& self.marks.marks@[pair_at(bytes.bytes@, k)] == mark_of(days[k], last_day)
                } by {
                    assert(value_in_table(range@, column@, done + k) == Value::Date(
                        numbers@[done + k] as u32 as i32 as int,
                    ));
                    assert(pair_at(bytes.bytes@, k) == positions@[k]);
                }
            }
            return Ok(Ghost(days));
        }
        let most = self.reader.read_pairs(bytes.bytes.as_mut_slice(), count)?;
        if most as usize >= self.entry_count {
            return Err(create_error("a page has a position that its dictionary does not have"));
        }
        let ghost all = self.reader.positions@;
        let ghost entries = self.entries@;
        let ghost days = Seq::new(count as nat, |k: int| entries[all[done + k] as int] as int);
        proof {
            assert forall|k: int| 0 <= k < count implies {
                &&& value_in_table(range@, column@, done + k) == Value::Date(#[trigger] days[k])
                &&& 0 <= pair_at(bytes.bytes@, k) < 4096
                &&& self.marks.marks@[pair_at(bytes.bytes@, k)] == mark_of(days[k], last_day)
            } by {
                let position = pair_at(bytes.bytes@, k);
                assert(position == all[done + k]);
                assert(position <= most);
                assert(self.marks.marks@[position] == mark_of(entries[position] as int, last_day));
            }
        }
        Ok(Ghost(days))
    }
}

} // verus!
