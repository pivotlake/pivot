//! Finds the rows of a range whose key is allowed in the pages of the column as they are
//! stored, without a column of all keys of the range.
//!
//! A page that has positions in a dictionary: whether a key is allowed is looked up once for
//! each entry of the dictionary, and a row then only needs the flag of its entry. A page that
//! has the differences between its keys: the keys of the page are added up once, and tested
//! where they are. A column that is stored in another way is left to the reader of the spec
//! library: `find_rows_with_allowed_keys` returns `None` then.

use super::page_select_rows::{AllowedKeys, KeySet, MOST_WORDS_AT_HAND, are_at, is_allowed_key};
use sql_semantics::examples::read_pages::open_page::joined_bytes_of;
use sql_semantics::facts::row_bags::{add_passing_position, are_passing_positions};
use sql_semantics::pipeline::bitmaps::{count_set_bits, is_bit_set};
use sql_semantics::pipeline::bytes::{number_of, read_u32};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::ring_memory::{
    SlabAllocator, SlabValues, create_slab_column, group_ring_memory,
};
use sql_semantics::scan::decoding::differences::read_numbers_from_differences;
use sql_semantics::scan::decoding::joined_buffers::join_buffers;
use sql_semantics::scan::decoding::marks::{
    marks_count_values, read_marks, values_of_two_parts, zero_has_no_marks,
};
use sql_semantics::scan::decoding::packed_numbers::MAX_WIDTH;
use sql_semantics::scan::decoding::page_parts::{count_bits, find_page_parts};
use sql_semantics::scan::decoding::runs::{RunReader, fill_places};
use sql_semantics::scan::decoding::varints::skip_bytes;
use sql_semantics::scan::delta_encoding::numbers_from_differences;
use sql_semantics::scan::page_encoding::{
    ValueEncoding, bytes_at, count_values, encoded_value, page_levels, page_positions,
    plain_value, split_page, value_in_page, value_of_32_bits,
};
use sql_semantics::scan::scan_operators::RowsToDecode;
use sql_semantics::scan::stored_pages::{
    are_in_order, buffer_bytes, encoded_page, has_page_with, has_position, has_values_of,
    is_same_buffer, is_same_page, joined, page_with, skip_in_buffer, stored_at, stored_value_of,
    type_in_range, value_in_table,
};
use sql_semantics::sql::value::{Row, Value};
use bytes::Bytes;
use dispatch::UnaryError;
use dispatch::arrays::{SlabColumn, count_set};
use parquet_engine::{DecodeRange, PageBytes, PhysicalType, StoredColumn, StoredPage};
use planner::types::Type;
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use group_ring_memory;

/// The key that the entry at `place` of a dictionary of 32-bit integers is.
pub open spec fn entry_key(dictionary: Seq<u8>, place: int) -> int {
    number_of(dictionary.subrange(place * 4, place * 4 + 4)) as u32 as i32 as int
}

/// The key that a number is which was read from the differences of a page of 32-bit integers.
pub open spec fn number_key(number: u64) -> int {
    number as u32 as i32 as int
}

/// An entry of a dictionary is the value that its key is.
proof fn an_entry_is_its_key(dictionary: Seq<u8>, place: nat)
    requires
        place * 4 + 4 <= dictionary.len(),
    ensures
        plain_value(dictionary, PhysicalType::Int32, Type::Int32, place) == Some(
            Value::Integer(entry_key(dictionary, place as int)),
        ),
{
    assert(bytes_at(dictionary, 4, place) == Some(
        dictionary.subrange(place as int * 4, place as int * 4 + 4),
    ));
}

/// A page with positions in a dictionary has the key of an entry where it has its position.
proof fn a_position_is_the_key_of_its_entry(value_bytes: Seq<u8>, dictionary: Seq<u8>, i: nat)
    requires
        i < page_positions(value_bytes).len(),
        page_positions(value_bytes)[i as int] * 4 + 4 <= dictionary.len(),
    ensures
        encoded_value(
            value_bytes,
            ValueEncoding::Dictionary(dictionary),
            PhysicalType::Int32,
            Type::Int32,
            i,
        ) == Some(
            Value::Integer(entry_key(dictionary, page_positions(value_bytes)[i as int] as int)),
        ),
{
    an_entry_is_its_key(dictionary, page_positions(value_bytes)[i as int]);
}

/// A page with differences has the keys that its numbers are.
proof fn a_number_is_its_key(value_bytes: Seq<u8>, numbers: Seq<u64>, i: nat)
    requires
        numbers_from_differences(value_bytes) matches Some((all, _)) && all == numbers,
        i < numbers.len(),
    ensures
        encoded_value(
            value_bytes,
            ValueEncoding::DeltaBinaryPacked,
            PhysicalType::Int32,
            Type::Int32,
            i,
        ) == Some(Value::Integer(number_key(numbers[i as int]))),
{
}

/// Whether the bit at `bit` of `marks` is set.
#[inline(always)]
fn has_mark_at(marks: &[u8], bit: usize) -> (is_set: bool)
    requires
        bit < 8 * marks.len(),
    ensures
        is_set == is_bit_set(marks@, bit as int),
{
    let shift = (bit % 8) as u8;
    (marks[bit / 8] >> shift) & 1 == 1
}

/// The key of the entry at `place` of a dictionary.
#[inline(always)]
fn read_entry(dictionary: &[u8], place: usize) -> (key: i32)
    requires
        place * 4 + 4 <= dictionary.len(),
    ensures
        key == entry_key(dictionary@, place as int),
{
    read_u32(dictionary, place * 4) as i32
}

/// For each entry of a dictionary, whether its key is allowed.
struct EntryFlags {
    /// The bytes of the dictionary.
    bytes: Bytes,
    flags: Vec<bool>,
}

impl EntryFlags {
    spec fn is_valid(&self, keys: KeySet) -> bool {
        &&& self.flags.len() * 4 <= buffer_bytes(self.bytes).len()
        &&& forall|place: int|
            0 <= place < self.flags.len() ==> #[trigger] self.flags[place] == keys(
                entry_key(buffer_bytes(self.bytes), place),
            )
    }

    /// Looks up the key of each entry of the dictionary with these bytes.
    fn create(bytes: Bytes, filter: &AllowedKeys, keys: Ghost<KeySet>) -> (entries: Self)
        requires
            filter.are_keys(keys@),
        ensures
            entries.is_valid(keys@),
            buffer_bytes(entries.bytes) == buffer_bytes(bytes),
    {
        let mut flags: Vec<bool> = Vec::new();
        {
            let dictionary: &[u8] = &bytes;
            let count = dictionary.len() / 4;
            let mut place: usize = 0;
            while place < count
                invariant
                    dictionary@ == buffer_bytes(bytes),
                    place <= count,
                    count * 4 <= dictionary.len(),
                    flags.len() == place,
                    filter.are_keys(keys@),
                    forall|earlier: int|
                        0 <= earlier < place ==> #[trigger] flags[earlier] == (keys@)(
                            entry_key(dictionary@, earlier),
                        ),
                decreases count - place,
            {
                let key = read_entry(dictionary, place);
                let is_allowed = filter.has_key(key);
                proof {
                    assert(filter.has(key as int) == (keys@)(key as int));
                }
                flags.push(is_allowed);
                place += 1;
            }
        }
        EntryFlags { bytes, flags }
    }
}

/// Where the next key of a page is.
enum KeyValues {
    /// The page has positions in a dictionary.
    Positions(RunReader),
    /// The bits of all keys of the page, which were stored as differences.
    Numbers(SlabColumn<u64>),
}

/// A page of a column of 32-bit keys that is being read. The next range often has the rows
/// after those that were read.
struct OpenKeyPage {
    page: Arc<StoredPage>,
    row_count: usize,
    /// The level that a row with a key has. It is 0 if no key can be missing.
    max_level: u16,
    levels: Ghost<Seq<nat>>,
    /// If a key can be missing, this has a bit for each row, which is set if the row has one.
    marks: SlabColumn<u8>,
    value_bytes: Bytes,
    values: KeyValues,
    /// How many rows were read or left out.
    done: usize,
    /// How many of them have a key.
    values_done: usize,
    /// The bytes of the dictionary, if the page has positions in one.
    dictionary: Ghost<Seq<u8>>,
}

/// Marks each of the first `row_count` rows that has a value. Fails if there are less levels.
fn mark_values(
    allocator: &mut SlabAllocator,
    level_bytes: &[u8],
    max_level: u16,
    row_count: usize,
) -> (result: Result<SlabColumn<u8>, UnaryError>)
    requires
        max_level > 0,
        row_count <= u32::MAX,
    ensures
        result matches Ok(marks) ==> {
            let levels = page_levels(level_bytes@, max_level as nat);
            &&& row_count <= levels.len()
            &&& row_count <= 8 * marks.values().len()
            &&& forall|row: int|
                0 <= row < row_count ==> #[trigger] is_bit_set(marks.values(), row) == (levels[row]
                    == max_level)
        },
{
    let byte_count = row_count / 8 + 1;
    let mut column = create_slab_column(allocator, byte_count)?;
    let marks = column.spare_mut(byte_count);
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
    let mut reader = RunReader::new(level_bytes, count_bits(max_level));
    read_marks(&mut reader, level_bytes, max_level as u32, marks, 0, row_count)?;
    let ghost marked = marks@;
    proof {
        assert(column.values() =~= marked);
    }
    Ok(column)
}

/// If a bit is set, there are less before it than in total. If all are, each has all before it.
proof fn marked_rows_are_counted(marks: Seq<u8>, first: int, i: int, count: int)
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

impl OpenKeyPage {
    /// How the page stores its keys.
    spec fn encoding(&self) -> ValueEncoding {
        match self.values {
            KeyValues::Positions(_) => ValueEncoding::Dictionary(self.dictionary@),
            KeyValues::Numbers(_) => ValueEncoding::DeltaBinaryPacked,
        }
    }

    spec fn has_marks_of_levels(&self) -> bool {
        &&& self.row_count <= self.levels@.len()
        &&& self.row_count <= 8 * self.marks.values().len()
        &&& forall|row: int|
            0 <= row < self.row_count ==> #[trigger] is_bit_set(self.marks.values(), row) == (
            self.levels@[row] == self.max_level)
    }

    spec fn is_valid(&self) -> bool {
        let max_level = self.max_level as nat;
        let value_bytes = buffer_bytes(self.value_bytes);
        &&& self.done <= self.row_count == self.page.row_count()
        &&& joined_bytes_of(self.page.bytes()) matches Some(bytes) && split_page(bytes, max_level)
            matches Some((level_bytes, values)) && {
            &&& self.levels@ == page_levels(level_bytes, max_level)
            &&& value_bytes == values
        }
        &&& match self.values {
            KeyValues::Positions(reader) => {
                &&& self.page.bytes() is Dictionary
                &&& value_bytes.len() > 0
                &&& reader.is_in(value_bytes.skip(1))
                &&& self.values_done <= page_positions(value_bytes).len()
                &&& reader.numbers_left(value_bytes.skip(1)) == page_positions(value_bytes).skip(
                    self.values_done as int,
                )
            },
            KeyValues::Numbers(numbers) => {
                &&& self.page.bytes() is DeltaBinaryPacked
                &&& self.values_done <= numbers.values().len()
                &&& numbers_from_differences(value_bytes) matches Some((all, _)) && all
                    == numbers.values()
            },
        }
        &&& self.values_done == count_values(self.levels@, max_level, self.done as nat)
        &&& max_level > 0 ==> self.has_marks_of_levels()
    }

    spec fn has_value(&self, row: int) -> bool {
        self.max_level == 0 || is_bit_set(self.marks.values(), row)
    }

    /// The value of the page's row at `row`.
    spec fn value(&self, row: int) -> Option<Value> {
        value_in_page(
            joined_bytes_of(self.page.bytes())->0,
            self.max_level as nat,
            row as nat,
            self.encoding(),
            PhysicalType::Int32,
            Type::Int32,
        )
    }

    /// Whether this is the same page, but maybe with other rows read.
    spec fn has_same_page(&self, other: Self) -> bool {
        &&& self.page == other.page
        &&& self.row_count == other.row_count
        &&& self.max_level == other.max_level
        &&& self.levels == other.levels
        &&& self.marks == other.marks
        &&& self.value_bytes == other.value_bytes
        &&& self.dictionary == other.dictionary
        &&& self.encoding() == other.encoding()
    }

    /// Whether this is the page at `i` of a column of 32-bit integers.
    spec fn is_page_at(&self, stored: StoredColumn<'_>, i: int) -> bool {
        &&& self.is_valid()
        &&& *self.page == *stored.pages()[i]
        &&& self.max_level == stored.max_definition_level()
        &&& stored.physical_type() == PhysicalType::Int32
        &&& self.values is Positions ==> (stored.dictionary_page() matches Some(dictionary)
            && joined(dictionary.buffers@) == self.dictionary@)
    }

    /// Starts with the first row of a page. If it has positions in a dictionary, that has the
    /// bytes `dictionary`. `None` if the page stores its values in another way than these two.
    fn open(
        allocator: &mut SlabAllocator,
        page: &Arc<StoredPage>,
        max_level: u16,
        dictionary: Ghost<Seq<u8>>,
    ) -> (result: Result<Option<Self>, UnaryError>)
        ensures
            result matches Ok(Some(open)) ==> {
                &&& open.is_valid()
                &&& *open.page == **page
                &&& open.done == 0
                &&& open.max_level == max_level
                &&& open.dictionary@ == dictionary@
                &&& (open.values is Positions) == (page.bytes() is Dictionary)
            },
    {
        let row_count = page.row_count() as usize;
        let encoded = page.bytes();
        let buffers = match encoded {
            PageBytes::Dictionary(buffers) | PageBytes::DeltaBinaryPacked(buffers) => buffers,
            _ => {
                return Ok(None);
            },
        };
        let joined = join_buffers(allocator, buffers)?;
        let bytes: &[u8] = &joined;
        let parts = find_page_parts(bytes, max_level)?;
        let marks = if max_level == 0 {
            create_slab_column(allocator, 0)?
        } else {
            mark_values(allocator, parts.levels, max_level, row_count)?
        };
        let values = match encoded {
            PageBytes::Dictionary(_) => {
                if parts.values.len() == 0 {
                    return Ok(None);
                }
                let width = parts.values[0] as u32;
                if width > MAX_WIDTH {
                    return Err(create_error("the positions of a page have too many bits"));
                }
                proof {
                    assert(page_positions(parts.values@).skip(0) =~= page_positions(
                        parts.values@,
                    ));
                }
                KeyValues::Positions(RunReader::new(skip_bytes(parts.values, 1), width))
            },
            _ => KeyValues::Numbers(
                read_numbers_from_differences(allocator, parts.values, row_count)?.numbers,
            ),
        };
        let value_bytes = skip_in_buffer(&joined, bytes.len() - parts.values.len());
        proof {
            assert(bytes@.skip(bytes.len() - parts.values.len()) =~= parts.values@);
        }
        Ok(
            Some(
                OpenKeyPage {
                    page: page.clone(),
                    row_count,
                    max_level,
                    levels: Ghost(page_levels(parts.levels@, max_level as nat)),
                    marks,
                    value_bytes,
                    values,
                    done: 0,
                    values_done: 0,
                    dictionary,
                },
            ),
        )
    }

    /// How many of the next `count` rows have a key.
    fn count_next_values(&self, count: usize) -> (value_count: usize)
        requires
            self.is_valid(),
            self.done + count <= self.row_count,
        ensures
            value_count <= count,
            self.values_done + value_count == count_values(
                self.levels@,
                self.max_level as nat,
                (self.done + count) as nat,
            ),
            self.max_level > 0 ==> value_count == count_set_bits(
                self.marks.values(),
                self.done as int,
                count as nat,
            ),
            self.max_level == 0 ==> value_count == count,
    {
        if self.max_level == 0 {
            return count;
        }
        proof {
            let max_level = self.max_level as nat;
            let left = self.levels@.skip(self.done as int);
            marks_count_values(
                self.marks.values(),
                self.done as int,
                left,
                max_level,
                count as nat,
            );
            values_of_two_parts(self.levels@, max_level, self.done as nat, count as nat);
        }
        count_set(self.marks.as_slice(), self.done, count)
    }

    /// Which value the row after the next `i` has.
    proof fn next_row_has_value(&self, i: int, count: int)
        requires
            self.is_valid(),
            0 <= i < count,
            self.done + count <= self.row_count,
        ensures
            self.has_value(self.done + i) ==> {
                let earlier = if self.max_level == 0 {
                    i
                } else {
                    count_set_bits(self.marks.values(), self.done as int, i as nat) as int
                };
                &&& self.max_level > 0 ==> earlier < count_set_bits(
                    self.marks.values(),
                    self.done as int,
                    count as nat,
                )
                &&& self.max_level > 0 && count_set_bits(
                    self.marks.values(),
                    self.done as int,
                    count as nat,
                ) == count ==> earlier == i
                &&& self.value(self.done + i) == encoded_value(
                    buffer_bytes(self.value_bytes),
                    self.encoding(),
                    PhysicalType::Int32,
                    Type::Int32,
                    (self.values_done + earlier) as nat,
                )
            },
            !self.has_value(self.done + i) ==> {
                &&& self.value(self.done + i) == Some(Value::Null)
                &&& count_set_bits(self.marks.values(), self.done as int, count as nat) < count
            },
    {
        hide(encoded_value);
        if self.max_level > 0 {
            let max_level = self.max_level as nat;
            let left = self.levels@.skip(self.done as int);
            let marks = self.marks.values();
            marks_count_values(marks, self.done as int, left, max_level, i as nat);
            values_of_two_parts(self.levels@, max_level, self.done as nat, i as nat);
            assert(is_bit_set(marks, self.done + i) == (self.levels@[self.done + i] == max_level));
            if self.has_value(self.done + i) {
                marked_rows_are_counted(marks, self.done as int, i, count);
            } else {
                other_rows_are_not_counted(marks, self.done as int, i, count);
            }
        }
    }

    /// Where each of the next `count` rows has a key, the row after the next `k` has the key
    /// that the number at its place is.
    proof fn next_row_has_number(&self, k: int, count: int, numbers: Seq<u64>)
        requires
            self.is_valid(),
            self.values matches KeyValues::Numbers(all) && all.values() == numbers,
            0 <= k < count,
            self.done + count <= self.row_count,
            self.values_done + count <= numbers.len(),
            self.max_level > 0 ==> count_set_bits(
                self.marks.values(),
                self.done as int,
                count as nat,
            ) == count,
        ensures
            self.value(self.done + k) == Some(
                Value::Integer(number_key(numbers[self.values_done + k])),
            ),
    {
        self.next_row_has_value(k, count);
        a_number_is_its_key(
            buffer_bytes(self.value_bytes),
            numbers,
            (self.values_done + k) as nat,
        );
    }

    /// Leaves out the next `count` rows.
    fn skip(&mut self, count: usize) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_valid(),
            old(self).done + count <= old(self).row_count,
        ensures
            result is Ok ==> {
                &&& final(self).is_valid()
                &&& final(self).has_same_page(*old(self))
                &&& final(self).done == old(self).done + count
            },
    {
        let value_count = self.count_next_values(count);
        let Some(values_done) = self.values_done.checked_add(value_count) else {
            return Err(create_error("a page has less values than rows"));
        };
        match &mut self.values {
            KeyValues::Positions(reader) => {
                let bytes: &[u8] = &self.value_bytes;
                reader.skip_numbers(skip_bytes(bytes, 1), value_count)?;
                proof {
                    let all = page_positions(bytes@);
                    assert(all.skip(self.values_done as int).skip(value_count as int) =~= all.skip(
                        values_done as int,
                    ));
                }
            },
            KeyValues::Numbers(numbers) => {
                if values_done > numbers.len() {
                    return Err(create_error("a page has less values than rows"));
                }
            },
        }
        self.values_done = values_done;
        self.done += count;
        Ok(())
    }

    /// Collects the positions of the next `count` rows whose key is allowed, and their keys, in
    /// a page that has positions in the dictionary of `entries`. The first of the rows is at
    /// `first` of its row group.
    fn find_rows_with_flagged_entries(
        &mut self,
        allocator: &mut SlabAllocator,
        count: usize,
        entries: &EntryFlags,
        first: usize,
        positions: &mut Vec<u32>,
        found: &mut Vec<i32>,
        keys: Ghost<KeySet>,
        rows: Ghost<Seq<Row>>,
        passes: Ghost<spec_fn(Row) -> bool>,
    ) -> (result: Result<Ghost<Seq<u32>>, UnaryError>)
        requires
            old(self).is_valid(),
            old(self).values is Positions,
            old(self).done + count <= old(self).row_count,
            entries.is_valid(keys@),
            buffer_bytes(entries.bytes) == old(self).dictionary@,
            first + count <= u32::MAX,
            count == rows@.len(),
            old(positions).len() == 0,
            old(found).len() == 0,
            forall|i: int|
                0 <= i < count ==> (old(self).value(old(self).done + i) matches Some(value)
                    ==> (passes@)(#[trigger] rows@[i]) == is_allowed_key(keys@, value)),
        ensures
            result matches Ok(indexes) ==> {
                &&& final(self).is_valid()
                &&& final(self).has_same_page(*old(self))
                &&& final(self).done == old(self).done + count
                &&& are_at(final(positions)@, indexes@, first as int)
                &&& are_passing_positions(indexes@, rows@, passes@, count as int)
                &&& final(positions).len() <= count
                &&& final(found).len() == indexes@.len()
                &&& forall|a: int|
                    0 <= a < indexes@.len() ==> old(self).value(old(self).done + indexes@[a])
                        == Some(Value::Integer(#[trigger] final(found)[a] as int))
            },
    {
        let ghost before = *self;
        let value_count = self.count_next_values(count);
        let Some(values_done) = self.values_done.checked_add(value_count) else {
            return Err(create_error("a page has less values than rows"));
        };
        let mut column = create_slab_column::<u32>(allocator, value_count)?;
        let places = column.spare_mut(value_count);
        match &mut self.values {
            KeyValues::Positions(reader) => {
                let bytes: &[u8] = &self.value_bytes;
                reader.read_numbers(skip_bytes(bytes, 1), places)?;
                proof {
                    let all = page_positions(bytes@);
                    assert(all.skip(self.values_done as int).skip(value_count as int) =~= all.skip(
                        values_done as int,
                    ));
                }
            },
            KeyValues::Numbers(_) => {
                return Err(create_error("a page has no positions"));
            },
        }
        let ghost read = places@;
        proof {
            assert(column.values() =~= read);
        }
        let numbers = column.as_slice();
        let marks = self.marks.as_slice();
        let dictionary: &[u8] = &entries.bytes;
        let done = self.done;
        let ghost value_bytes = buffer_bytes(self.value_bytes);
        let ghost all = page_positions(value_bytes);
        let ghost mut indexes = Seq::<u32>::empty();
        let mut i: usize = 0;
        if value_count == count {
            // Every row has a key.
            while i < count
                invariant
                    before.is_valid(),
                    before.values is Positions,
                    before.done == done,
                    done + count <= before.row_count,
                    before.dictionary@ == dictionary@,
                    value_bytes == buffer_bytes(before.value_bytes),
                    all == page_positions(value_bytes),
                    before.max_level > 0 ==> count_set_bits(
                        before.marks.values(),
                        done as int,
                        count as nat,
                    ) == count,
                    entries.is_valid(keys@),
                    dictionary@ == buffer_bytes(entries.bytes),
                    numbers.len() == count,
                    before.values_done + count <= all.len(),
                    forall|k: int|
                        0 <= k < count ==> #[trigger] numbers[k] == all[before.values_done + k],
                    first + count <= u32::MAX,
                    i <= count == rows@.len(),
                    forall|k: int|
                        0 <= k < count ==> (before.value(done + k) matches Some(value) ==> (
                        passes@)(#[trigger] rows@[k]) == is_allowed_key(keys@, value)),
                    are_at(positions@, indexes, first as int),
                    are_passing_positions(indexes, rows@, passes@, i as int),
                    positions.len() <= i,
                    found.len() == indexes.len(),
                    forall|a: int|
                        0 <= a < indexes.len() ==> before.value(done + indexes[a]) == Some(
                            Value::Integer(#[trigger] found[a] as int),
                        ),
                decreases count - i,
            {
                let place = numbers[i] as usize;
                if place >= entries.flags.len() {
                    return Err(create_error("a page has a position that its dictionary has not"));
                }
                let is_allowed = entries.flags[place];
                proof {
                    before.next_row_has_value(i as int, count as int);
                    a_position_is_the_key_of_its_entry(
                        value_bytes,
                        dictionary@,
                        (before.values_done + i) as nat,
                    );
                    let key = entry_key(dictionary@, place as int);
                    assert(before.value(done + i) == Some(Value::Integer(key)));
                    assert(is_allowed == (passes@)(rows@[i as int]));
                    add_passing_position(indexes, rows@, passes@, i as u32);
                }
                if is_allowed {
                    positions.push((first + i) as u32);
                    found.push(read_entry(dictionary, place));
                    proof {
                        indexes = indexes.push(i as u32);
                    }
                }
                i += 1;
            }
        } else {
            let mut seen: usize = 0;
            while i < count
                invariant
                    before.is_valid(),
                    before.values is Positions,
                    before.done == done,
                    done + count <= before.row_count,
                    before.dictionary@ == dictionary@,
                    value_bytes == buffer_bytes(before.value_bytes),
                    all == page_positions(value_bytes),
                    before.max_level > 0,
                    marks@ == before.marks.values(),
                    value_count == count_set_bits(before.marks.values(), done as int, count as nat),
                    seen == count_set_bits(before.marks.values(), done as int, i as nat),
                    entries.is_valid(keys@),
                    dictionary@ == buffer_bytes(entries.bytes),
                    numbers.len() == value_count,
                    before.values_done + value_count <= all.len(),
                    forall|k: int|
                        0 <= k < value_count ==> #[trigger] numbers[k] == all[before.values_done
                            + k],
                    first + count <= u32::MAX,
                    i <= count == rows@.len(),
                    forall|k: int|
                        0 <= k < count ==> (before.value(done + k) matches Some(value) ==> (
                        passes@)(#[trigger] rows@[k]) == is_allowed_key(keys@, value)),
                    are_at(positions@, indexes, first as int),
                    are_passing_positions(indexes, rows@, passes@, i as int),
                    positions.len() <= i,
                    found.len() == indexes.len(),
                    forall|a: int|
                        0 <= a < indexes.len() ==> before.value(done + indexes[a]) == Some(
                            Value::Integer(#[trigger] found[a] as int),
                        ),
                decreases count - i,
            {
                proof {
                    before.next_row_has_value(i as int, count as int);
                }
                if has_mark_at(marks, done + i) {
                    let place = numbers[seen] as usize;
                    if place >= entries.flags.len() {
                        return Err(
                            create_error("a page has a position that its dictionary has not"),
                        );
                    }
                    let is_allowed = entries.flags[place];
                    proof {
                        a_position_is_the_key_of_its_entry(
                            value_bytes,
                            dictionary@,
                            (before.values_done + seen) as nat,
                        );
                        let key = entry_key(dictionary@, place as int);
                        assert(before.value(done + i) == Some(Value::Integer(key)));
                        assert(is_allowed == (passes@)(rows@[i as int]));
                        add_passing_position(indexes, rows@, passes@, i as u32);
                    }
                    if is_allowed {
                        positions.push((first + i) as u32);
                        found.push(read_entry(dictionary, place));
                        proof {
                            indexes = indexes.push(i as u32);
                        }
                    }
                    seen += 1;
                } else {
                    proof {
                        assert(before.value(done + i) == Some(Value::Null));
                        assert(!(passes@)(rows@[i as int]));
                        add_passing_position(indexes, rows@, passes@, i as u32);
                    }
                }
                i += 1;
            }
        }
        self.values_done = values_done;
        self.done += count;
        Ok(Ghost(indexes))
    }

    /// Collects the positions of the next `count` rows whose key is allowed, and their keys, in
    /// a page whose keys were stored as differences. The first of the rows is at `first` of its
    /// row group.
    fn find_rows_with_allowed_numbers(
        &mut self,
        count: usize,
        filter: &AllowedKeys,
        first: usize,
        positions: &mut Vec<u32>,
        found: &mut Vec<i32>,
        keys: Ghost<KeySet>,
        rows: Ghost<Seq<Row>>,
        passes: Ghost<spec_fn(Row) -> bool>,
    ) -> (result: Result<Ghost<Seq<u32>>, UnaryError>)
        requires
            old(self).is_valid(),
            old(self).values is Numbers,
            old(self).done + count <= old(self).row_count,
            filter.are_keys(keys@),
            first + count <= u32::MAX,
            count == rows@.len(),
            old(positions).len() == 0,
            old(found).len() == 0,
            forall|i: int|
                0 <= i < count ==> (old(self).value(old(self).done + i) matches Some(value)
                    ==> (passes@)(#[trigger] rows@[i]) == is_allowed_key(keys@, value)),
        ensures
            result matches Ok(indexes) ==> {
                &&& final(self).is_valid()
                &&& final(self).has_same_page(*old(self))
                &&& final(self).done == old(self).done + count
                &&& are_at(final(positions)@, indexes@, first as int)
                &&& are_passing_positions(indexes@, rows@, passes@, count as int)
                &&& final(positions).len() <= count
                &&& final(found).len() == indexes@.len()
                &&& forall|a: int|
                    0 <= a < indexes@.len() ==> old(self).value(old(self).done + indexes@[a])
                        == Some(Value::Integer(#[trigger] final(found)[a] as int))
            },
    {
        let ghost before = *self;
        let value_count = self.count_next_values(count);
        let Some(values_done) = self.values_done.checked_add(value_count) else {
            return Err(create_error("a page has less values than rows"));
        };
        let numbers = match &self.values {
            KeyValues::Numbers(numbers) => numbers.as_slice(),
            KeyValues::Positions(_) => {
                return Err(create_error("a page has no numbers"));
            },
        };
        if values_done > numbers.len() {
            return Err(create_error("a page has less values than rows"));
        }
        let marks = self.marks.as_slice();
        let done = self.done;
        let start = self.values_done;
        let ghost value_bytes = buffer_bytes(self.value_bytes);
        let ghost mut indexes = Seq::<u32>::empty();
        let mut i: usize = 0;
        if value_count < count {
            let mut seen: usize = 0;
            while i < count
                invariant
                    before.is_valid(),
                    before.values is Numbers,
                    before.done == done,
                    before.values_done == start,
                    done + count <= before.row_count,
                    value_bytes == buffer_bytes(before.value_bytes),
                    numbers_from_differences(value_bytes) matches Some((all, _)) && all
                        == numbers@,
                    before.max_level > 0,
                    marks@ == before.marks.values(),
                    value_count == count_set_bits(before.marks.values(), done as int, count as nat),
                    seen == count_set_bits(before.marks.values(), done as int, i as nat),
                    start + value_count <= numbers.len(),
                    filter.are_keys(keys@),
                    first + count <= u32::MAX,
                    i <= count == rows@.len(),
                    forall|k: int|
                        0 <= k < count ==> (before.value(done + k) matches Some(value) ==> (
                        passes@)(#[trigger] rows@[k]) == is_allowed_key(keys@, value)),
                    are_at(positions@, indexes, first as int),
                    are_passing_positions(indexes, rows@, passes@, i as int),
                    positions.len() <= i,
                    found.len() == indexes.len(),
                    forall|a: int|
                        0 <= a < indexes.len() ==> before.value(done + indexes[a]) == Some(
                            Value::Integer(#[trigger] found[a] as int),
                        ),
                decreases count - i,
            {
                proof {
                    before.next_row_has_value(i as int, count as int);
                }
                if has_mark_at(marks, done + i) {
                    let key = numbers[start + seen] as u32 as i32;
                    let is_allowed = filter.has_key(key);
                    proof {
                        a_number_is_its_key(value_bytes, numbers@, (start + seen) as nat);
                        assert(before.value(done + i) == Some(Value::Integer(key as int)));
                        assert(filter.has(key as int) == (keys@)(key as int));
                        assert(is_allowed == (passes@)(rows@[i as int]));
                        add_passing_position(indexes, rows@, passes@, i as u32);
                    }
                    if is_allowed {
                        positions.push((first + i) as u32);
                        found.push(key);
                        proof {
                            indexes = indexes.push(i as u32);
                        }
                    }
                    seen += 1;
                } else {
                    proof {
                        assert(before.value(done + i) == Some(Value::Null));
                        assert(!(passes@)(rows@[i as int]));
                        add_passing_position(indexes, rows@, passes@, i as u32);
                    }
                }
                i += 1;
            }
        } else if filter.flags.words.len() > MOST_WORDS_AT_HAND {
            // Every row has a key. Rows with the same key often follow each other, so the flag
            // of a key is looked up once for each run of them. Finding the end of a run does not
            // wait for that flag, so the flags of the next runs are already being fetched from
            // memory by then.
            while i < count
                invariant
                    before.is_valid(),
                    before.values is Numbers,
                    before.done == done,
                    before.values_done == start,
                    done + count <= before.row_count,
                    value_bytes == buffer_bytes(before.value_bytes),
                    numbers_from_differences(value_bytes) matches Some((all, _)) && all
                        == numbers@,
                    before.max_level > 0 ==> count_set_bits(
                        before.marks.values(),
                        done as int,
                        count as nat,
                    ) == count,
                    start + count <= numbers.len(),
                    filter.are_keys(keys@),
                    first + count <= u32::MAX,
                    i <= count == rows@.len(),
                    forall|k: int|
                        0 <= k < count ==> (before.value(done + k) matches Some(value) ==> (
                        passes@)(#[trigger] rows@[k]) == is_allowed_key(keys@, value)),
                    are_at(positions@, indexes, first as int),
                    are_passing_positions(indexes, rows@, passes@, i as int),
                    positions.len() <= i,
                    found.len() == indexes.len(),
                    forall|a: int|
                        0 <= a < indexes.len() ==> before.value(done + indexes[a]) == Some(
                            Value::Integer(#[trigger] found[a] as int),
                        ),
                decreases count - i,
            {
                let number = numbers[start + i];
                let key = number as u32 as i32;
                let mut end = i + 1;
                while end < count && numbers[start + end] == number
                    invariant
                        i < end <= count,
                        start + count <= numbers.len(),
                        forall|k: int| i <= k < end ==> #[trigger] numbers[start + k] == number,
                    decreases count - end,
                {
                    end += 1;
                }
                let is_allowed = filter.has_key(key);
                proof {
                    assert(filter.has(key as int) == (keys@)(key as int));
                    assert forall|k: int| i <= k < end implies (passes@)(#[trigger] rows@[k])
                        == is_allowed && before.value(done + k) == Some(
                        Value::Integer(key as int),
                    ) by {
                        before.next_row_has_number(k, count as int, numbers@);
                        assert(numbers[start + k] == number);
                    }
                }
                if is_allowed {
                    let ghost run_start = i;
                    let ghost found_before = found@;
                    let ghost indexes_before = indexes;
                    while i < end
                        invariant
                            run_start <= i <= end <= count == rows@.len(),
                            first + count <= u32::MAX,
                            forall|k: int| run_start <= k < end ==> (passes@)(#[trigger] rows@[k]),
                            are_at(positions@, indexes, first as int),
                            are_passing_positions(indexes, rows@, passes@, i as int),
                            positions.len() <= i,
                            found.len() == indexes.len(),
                            found_before.len() == indexes_before.len() <= indexes.len(),
                            forall|a: int|
                                0 <= a < indexes_before.len() ==> #[trigger] indexes[a]
                                    == indexes_before[a] && found[a] == found_before[a],
                            forall|a: int|
                                indexes_before.len() <= a < indexes.len() ==> run_start
                                    <= #[trigger] indexes[a] < end && found[a] == key,
                        decreases end - i,
                    {
                        proof {
                            assert((passes@)(rows@[i as int]));
                            add_passing_position(indexes, rows@, passes@, i as u32);
                        }
                        positions.push((first + i) as u32);
                        found.push(key);
                        proof {
                            indexes = indexes.push(i as u32);
                        }
                        i += 1;
                    }
                    proof {
                        assert forall|a: int| 0 <= a < indexes.len() implies before.value(
                            done + indexes[a],
                        ) == Some(Value::Integer(#[trigger] found[a] as int)) by {
                            if a < indexes_before.len() {
                                assert(indexes[a] == indexes_before[a]);
                                assert(found_before[a] == found[a]);
                            } else {
                                let k = indexes[a] as int;
                                assert((passes@)(rows@[k]));
                            }
                        }
                    }
                } else {
                    i = end;
                }
            }
        } else {
            // Every row has a key.
            while i < count
                invariant
                    before.is_valid(),
                    before.values is Numbers,
                    before.done == done,
                    before.values_done == start,
                    done + count <= before.row_count,
                    value_bytes == buffer_bytes(before.value_bytes),
                    numbers_from_differences(value_bytes) matches Some((all, _)) && all
                        == numbers@,
                    before.max_level > 0 ==> count_set_bits(
                        before.marks.values(),
                        done as int,
                        count as nat,
                    ) == count,
                    start + count <= numbers.len(),
                    filter.are_keys(keys@),
                    first + count <= u32::MAX,
                    i <= count == rows@.len(),
                    forall|k: int|
                        0 <= k < count ==> (before.value(done + k) matches Some(value) ==> (
                        passes@)(#[trigger] rows@[k]) == is_allowed_key(keys@, value)),
                    are_at(positions@, indexes, first as int),
                    are_passing_positions(indexes, rows@, passes@, i as int),
                    positions.len() <= i,
                    found.len() == indexes.len(),
                    forall|a: int|
                        0 <= a < indexes.len() ==> before.value(done + indexes[a]) == Some(
                            Value::Integer(#[trigger] found[a] as int),
                        ),
                decreases count - i,
            {
                let key = numbers[start + i] as u32 as i32;
                let is_allowed = filter.has_key(key);
                proof {
                    before.next_row_has_value(i as int, count as int);
                    a_number_is_its_key(value_bytes, numbers@, (start + i) as nat);
                    assert(before.value(done + i) == Some(Value::Integer(key as int)));
                    assert(filter.has(key as int) == (keys@)(key as int));
                    assert(is_allowed == (passes@)(rows@[i as int]));
                    add_passing_position(indexes, rows@, passes@, i as u32);
                }
                if is_allowed {
                    positions.push((first + i) as u32);
                    found.push(key);
                    proof {
                        indexes = indexes.push(i as u32);
                    }
                }
                i += 1;
            }
        }
        self.values_done = values_done;
        self.done += count;
        Ok(Ghost(indexes))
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

/// What an open page has in a row is what the table has there.
proof fn a_row_has_the_value_of_its_page(
    open: OpenKeyPage,
    stored: StoredColumn<'_>,
    i: int,
    range: DecodeRange,
    column: int,
    row: int,
)
    requires
        are_in_order(stored.pages()@),
        0 <= i < stored.pages().len(),
        0 <= row < stored.pages()[i].row_count(),
        open.is_page_at(stored, i),
        has_values_of(stored, range, column),
        type_in_range(range, column) == Type::Int32,
        stored.pages()[i].first_row() + row < range.request().row_group_rows().len(),
    ensures
        open.value(row) matches Some(value) ==> value_in_table(
            range,
            column,
            stored.pages()[i].first_row() + row,
        ) == value,
{
    hide(value_in_page);
    let position = stored.pages()[i].first_row() + row;
    assert(has_position(*stored.pages()[i], position));
    a_page_has_the_value(stored, i, position);
    assert(encoded_page(stored.pages()[i].bytes(), stored.dictionary_page()) == Some(
        (joined_bytes_of(open.page.bytes())->0, open.encoding()),
    ));
    assert(stored_at(stored, Type::Int32, position) == open.value(row));
}

/// What a selector keeps of the column of its first filter between ranges.
pub struct KeptKeys {
    open: Option<OpenKeyPage>,
    entries: Option<EntryFlags>,
}

impl KeptKeys {
    /// Whether it is kept for a filter that allows `keys`.
    pub closed spec fn is_valid(&self, keys: KeySet) -> bool {
        &&& self.open matches Some(open) ==> {
            &&& open.is_valid()
            &&& open.values is Positions ==> (self.entries matches Some(entries) && buffer_bytes(
                entries.bytes,
            ) == open.dictionary@)
        }
        &&& self.entries matches Some(entries) ==> entries.is_valid(keys)
    }

    pub fn create() -> (kept: Self)
        ensures
            forall|keys: KeySet| #[trigger] kept.is_valid(keys),
    {
        KeptKeys { open: None, entries: None }
    }
}

/// Goes to the row at `first` of its row group in the page of `stored` that has it and the
/// `count - 1` rows after it, and returns which page that is. `None` if no page has them all, or
/// if the page is not stored in a way that is read here.
fn go_to_rows(
    kept: &mut KeptKeys,
    allocator: &mut SlabAllocator,
    stored: StoredColumn<'_>,
    filter: &AllowedKeys,
    first: usize,
    count: usize,
    keys: Ghost<KeySet>,
) -> (result: Result<Option<Ghost<int>>, UnaryError>)
    requires
        old(kept).is_valid(keys@),
        filter.are_keys(keys@),
        0 < count,
    ensures
        result is Ok ==> final(kept).is_valid(keys@),
        result matches Ok(Some(i)) ==> {
            &&& are_in_order(stored.pages()@)
            &&& 0 <= i@ < stored.pages().len()
            &&& final(kept).open matches Some(open) && {
                &&& open.is_page_at(stored, i@)
                &&& stored.pages()[i@].first_row() + open.done == first
                &&& open.done + count <= open.row_count
            }
        },
{
    match stored.physical_type() {
        PhysicalType::Int32 => {},
        _ => {
            return Ok(None);
        },
    }
    let pages = stored.pages();
    let mut i: usize = 0;
    while i < pages.len()
        invariant
            pages == stored.pages(),
            i <= pages.len(),
        decreases pages.len() - i,
    {
        let page_first = pages[i].first_row() as usize;
        if page_first <= first && first - page_first < pages[i].row_count() as usize {
            break ;
        }
        i += 1;
    }
    if i == pages.len() {
        return Ok(None);
    }
    let page = &pages[i];
    let page_first = page.first_row() as usize;
    let page_rows = page.row_count() as usize;
    if first < page_first || first - page_first >= page_rows {
        return Ok(None);
    }
    let row = first - page_first;
    if count > page_rows - row {
        // The rows are in more than one page.
        return Ok(None);
    }
    let max_level = stored.max_definition_level();
    let ghost mut dictionary_bytes = Seq::<u8>::empty();
    match page.bytes() {
        PageBytes::Dictionary(_) => {
            let Some(dictionary_page) = stored.dictionary_page() else {
                return Ok(None);
            };
            if dictionary_page.buffers.len() != 1 {
                return Ok(None);
            }
            let dictionary = join_buffers(allocator, &dictionary_page.buffers)?;
            let is_same = match &kept.entries {
                Some(entries) => is_same_buffer(&entries.bytes, &dictionary),
                None => false,
            };
            proof {
                dictionary_bytes = buffer_bytes(dictionary);
            }
            if !is_same {
                kept.open = None;
                kept.entries = Some(EntryFlags::create(dictionary, filter, keys));
            }
        },
        PageBytes::DeltaBinaryPacked(_) => {},
        _ => {
            return Ok(None);
        },
    }
    let can_go_on = match &kept.open {
        Some(open) => is_same_page(&open.page, page) && open.max_level == max_level && open.done
            <= row,
        None => false,
    };
    if !can_go_on {
        let Some(open) = OpenKeyPage::open(allocator, page, max_level, Ghost(dictionary_bytes))?
        else {
            return Ok(None);
        };
        kept.open = Some(open);
    }
    let Some(open) = &mut kept.open else {
        return Err(create_error("a page was not opened"));
    };
    let skipped = row - open.done;
    open.skip(skipped)?;
    Ok(Some(Ghost(i as int)))
}

/// Collects the positions in the row group of the rows of `range` whose key in `column` is
/// allowed, and their keys. The rows of the range follow each other from `first` on. `None`
/// if the column is not stored in a way that is read here; nothing was collected then.
pub fn find_rows_with_allowed_keys(
    kept: &mut KeptKeys,
    allocator: &mut SlabAllocator,
    range: &DecodeRange,
    column: usize,
    filter: &AllowedKeys,
    first: usize,
    count: usize,
    positions: &mut Vec<u32>,
    found: &mut Vec<i32>,
    keys: Ghost<KeySet>,
    rows: Ghost<Seq<Row>>,
    passes: Ghost<spec_fn(Row) -> bool>,
) -> (result: Result<Option<Ghost<Seq<u32>>>, UnaryError>)
    requires
        old(kept).is_valid(keys@),
        column < range.request().columns.len(),
        type_in_range(*range, column as int) == Type::Int32,
        first + count <= range.request().row_group_rows().len(),
        first + count <= u32::MAX,
        0 < count == rows@.len(),
        filter.are_keys(keys@),
        old(positions).len() == 0,
        old(found).len() == 0,
        forall|i: int|
            0 <= i < count ==> (passes@)(#[trigger] rows@[i]) == is_allowed_key(
                keys@,
                value_in_table(*range, column as int, first + i),
            ),
    ensures
        result is Ok ==> final(kept).is_valid(keys@),
        result matches Ok(None) ==> final(positions).len() == 0 && final(found).len() == 0,
        result matches Ok(Some(indexes)) ==> {
            &&& are_at(final(positions)@, indexes@, first as int)
            &&& are_passing_positions(indexes@, rows@, passes@, count as int)
            &&& final(positions).len() <= count
            &&& final(found).len() == indexes@.len()
            &&& forall|a: int|
                0 <= a < indexes@.len() ==> value_in_table(
                    *range,
                    column as int,
                    first + indexes@[a],
                ) == Value::Integer(#[trigger] final(found)[a] as int)
        },
{
    hide(value_in_page);
    hide(encoded_value);
    let Some(stored) = range.stored_column(column) else {
        return Ok(None);
    };
    let Some(page_index) = go_to_rows(kept, allocator, stored, filter, first, count, keys)? else {
        return Ok(None);
    };
    let ghost i = page_index@;
    let Some(open) = &mut kept.open else {
        return Err(create_error("a page was not opened"));
    };
    let ghost before = *open;
    proof {
        assert forall|k: int| 0 <= k < count implies (before.value(before.done + k) matches Some(
            value,
        ) ==> (passes@)(#[trigger] rows@[k]) == is_allowed_key(keys@, value)) by {
            a_row_has_the_value_of_its_page(
                before,
                stored,
                i,
                *range,
                column as int,
                before.done + k,
            );
        }
    }
    let is_dictionary = match &open.values {
        KeyValues::Positions(_) => true,
        KeyValues::Numbers(_) => false,
    };
    let indexes = if is_dictionary {
        let Some(entries) = &kept.entries else {
            return Err(create_error("the flags of a dictionary are missing"));
        };
        open.find_rows_with_flagged_entries(
            allocator,
            count,
            entries,
            first,
            positions,
            found,
            keys,
            rows,
            passes,
        )?
    } else {
        open.find_rows_with_allowed_numbers(
            count,
            filter,
            first,
            positions,
            found,
            keys,
            rows,
            passes,
        )?
    };
    proof {
        assert forall|a: int| 0 <= a < indexes@.len() implies value_in_table(
            *range,
            column as int,
            first + indexes@[a],
        ) == Value::Integer(#[trigger] found[a] as int) by {
            a_row_has_the_value_of_its_page(
                before,
                stored,
                i,
                *range,
                column as int,
                before.done + indexes@[a],
            );
        }
    }
    Ok(Some(indexes))
}

} // verus!
