//! Finds the rows of a range whose key is allowed in the pages of the column as they are
//! stored, without a column of all keys of the range.
//!
//! A page that has positions in a dictionary: whether a key is allowed is looked up once for
//! each entry of the dictionary, and a key then only needs the flag of its entry. The positions
//! are stored in runs, and a run that repeats one position needs the flag once, however many
//! keys it has. Which rows the allowed keys are in is only counted from the marks of the rows
//! afterwards, for those keys; where every key of the rows is allowed, the rows are simply
//! those with a mark. A page that has the differences between its keys: these are added up a
//! part of the page at a time, and the keys of a part are tested as soon as they are read. A
//! column that is stored in another way is left to the reader of the spec library:
//! `find_rows_with_allowed_keys` returns `None` then.
//!
//! The loops that go over every row write the row to the next free place of a small array
//! whatever its key is, and only move that place on if the key is allowed or the row has a
//! mark (`list_rows_with_allowed_keys`, `list_rows_with_marks`). The lists grow by what the
//! array holds after `KEYS_AT_ONCE` rows. A loop that decides for each row whether to add it
//! costs about three times as much where one row in ten passes, because the processor cannot
//! tell which.

use super::page_differences::DifferenceCursor;
use super::page_select_rows::{AllowedKeys, KeySet, MOST_WORDS_AT_HAND, are_at, is_allowed_key};
use bytes::Bytes;
use dispatch::UnaryError;
use dispatch::arrays::{SlabColumn, count_set};
use parquet_engine::{DecodeRange, PageBytes, PhysicalType, StoredColumn, StoredPage};
use planner::types::Type;
use sql_semantics::examples::read_pages::open_page::joined_bytes_of;
use sql_semantics::facts::differences::a_page_has_each_number;
use sql_semantics::facts::row_bags::{add_passing_position, are_passing_positions};
use sql_semantics::pipeline::bitmaps::{count_set_bits, is_bit_set};
use sql_semantics::pipeline::bytes::{number_of, read_u32};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::ring_memory::{
    SlabAllocator, SlabValues, create_slab_column, group_ring_memory,
};
use sql_semantics::scan::decoding::joined_buffers::join_buffers;
use sql_semantics::scan::decoding::marks::{
    MarkedLevels, marks_count_values, read_marks, values_of_two_parts, zero_has_no_marks,
};
use sql_semantics::scan::decoding::packed_numbers::{MAX_WIDTH, unpack_numbers};
use sql_semantics::scan::decoding::page_parts::{count_bits, find_page_parts};
use sql_semantics::scan::decoding::runs::{
    Run, RunReader, are_next_numbers, fill_places, next_numbers_of_run,
};
use sql_semantics::scan::decoding::varints::skip_bytes;
use sql_semantics::scan::delta_encoding::numbers_from_differences;
use sql_semantics::scan::page_encoding::{
    ValueEncoding, bytes_at, count_values, encoded_value, page_levels, page_positions, plain_value,
    split_page, value_in_page,
};
use sql_semantics::scan::scan_operators::RowsToDecode;
use sql_semantics::scan::stored_pages::{
    are_in_order, buffer_bytes, encoded_page, has_page_with, has_position, has_values_of,
    is_same_buffer, is_same_page, joined, page_with, skip_in_buffer, stored_at, type_in_range,
    value_in_table,
};
use sql_semantics::simd::prefetch::prefetch;
use sql_semantics::sql::value::{Row, Value};
use std::sync::Arc;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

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
pub proof fn a_position_is_the_key_of_its_entry(value_bytes: Seq<u8>, dictionary: Seq<u8>, i: nat)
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
pub proof fn a_number_is_its_key(value_bytes: Seq<u8>, numbers: Seq<u64>, i: nat)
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
    a_page_has_each_number(value_bytes, i);
}

/// How many keys are tested before the rows that passed are added to the lists.
pub const KEYS_AT_ONCE: usize = 256;

/// Tests `read`, the keys of the rows from `start` of `rows` on, of which the first is at
/// `first_position` of its row group. The positions and the keys of the rows whose key is
/// allowed are written to the start of `listed_positions` and `listed_keys`, and it returns
/// how many they are.
///
/// Every row writes its position and its key to the next free place, and only a row whose key
/// is allowed moves that place on. So the only thing that depends on the flag of a key is a
/// count, and the processor never has to guess whether a row passes.
#[inline(never)]
fn list_rows_with_allowed_keys(
    read: &[u32],
    filter: &AllowedKeys,
    first_position: u32,
    listed_positions: &mut [u32; KEYS_AT_ONCE],
    listed_keys: &mut [i32; KEYS_AT_ONCE],
    start: Ghost<int>,
    indexes: Ghost<Seq<u32>>,
    rows: Ghost<Seq<Row>>,
    passes: Ghost<spec_fn(Row) -> bool>,
) -> (result: (usize, Ghost<Seq<u32>>))
    requires
        filter.folds_all_flags(),
        read.len() <= KEYS_AT_ONCE,
        first_position + read.len() <= u32::MAX,
        0 <= start@,
        start@ + read.len() <= rows@.len(),
        start@ + read.len() <= u32::MAX,
        are_passing_positions(indexes@, rows@, passes@, start@),
        forall|j: int|
            0 <= j < read.len() ==> (passes@)(#[trigger] rows@[start@ + j]) == filter.has(
                read[j] as i32 as int,
            ),
    ensures
        result.0 == result.1@.len(),
        result.0 <= read.len(),
        are_passing_positions(indexes@ + result.1@, rows@, passes@, start@ + read.len()),
        forall|k: int|
            0 <= k < result.0 ==> {
                &&& start@ <= #[trigger] result.1@[k] < start@ + read.len()
                &&& final(listed_positions)[k] == first_position + (result.1@[k] - start@)
                &&& final(listed_keys)[k] == read[result.1@[k] - start@] as i32
            },
{
    let ghost mut added = Seq::<u32>::empty();
    let mut listed: usize = 0;
    let mut j: usize = 0;
    proof {
        assert(indexes@ + added =~= indexes@);
    }
    while j < read.len()
        invariant
            filter.folds_all_flags(),
            j <= read.len() <= KEYS_AT_ONCE,
            first_position + read.len() <= u32::MAX,
            0 <= start@,
            start@ + read.len() <= rows@.len(),
            start@ + read.len() <= u32::MAX,
            forall|j: int|
                0 <= j < read.len() ==> (passes@)(#[trigger] rows@[start@ + j]) == filter.has(
                    read[j] as i32 as int,
                ),
            listed == added.len(),
            listed <= j,
            are_passing_positions(indexes@ + added, rows@, passes@, start@ + j),
            forall|k: int|
                0 <= k < listed ==> {
                    &&& start@ <= #[trigger] added[k] < start@ + j
                    &&& listed_positions[k] == first_position + (added[k] - start@)
                    &&& listed_keys[k] == read[added[k] - start@] as i32
                },
        decreases read.len() - j,
    {
        // Where few keys are allowed, most groups of eight have none.
        if filter.is_sparse && j % 8 == 0 && read.len() - j >= 8 && filter.has_none_of_eight(
            read,
            j,
        ) {
            proof {
                assert forall|k: int| start@ + j <= k < start@ + j + 8 implies !(passes@)(
                    #[trigger] rows@[k],
                ) by {
                    let place = k - start@;
                    assert(!filter.has(read[place] as i32 as int));
                    assert((passes@)(rows@[start@ + place]) == filter.has(
                        read[place] as i32 as int,
                    ));
                }
            }
            j += 8;
            continue ;
        }
        let key = read[j] as i32;
        let wide = listed as u64;
        let place = (wide & 255) as usize;
        proof {
            assert(wide & 255 == wide) by (bit_vector)
                requires
                    wide < 256,
            ;
        }
        listed_positions[place] = first_position + j as u32;
        listed_keys[place] = key;
        let is_allowed = filter.has_key(key);
        proof {
            let ghost position = (start@ + j) as u32;
            let ghost earlier = added;
            assert((passes@)(rows@[start@ + j]) == is_allowed);
            add_passing_position(indexes@ + added, rows@, passes@, position);
            if is_allowed {
                added = added.push(position);
                assert((indexes@ + earlier).push(position) =~= indexes@ + added);
                assert forall|k: int| 0 <= k < listed + 1 implies {
                    &&& start@ <= #[trigger] added[k] < start@ + j + 1
                    &&& listed_positions[k] == first_position + (added[k] - start@)
                    &&& listed_keys[k] == read[added[k] - start@] as i32
                } by {
                    if k < listed {
                        assert(added[k] == earlier[k]);
                    }
                }
            }
        }
        if is_allowed {
            listed += 1;
        }
        j += 1;
    }
    (listed, Ghost(added))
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
pub fn read_entry(dictionary: &[u8], place: usize) -> (key: i32)
    requires
        place * 4 + 4 <= dictionary.len(),
    ensures
        key == entry_key(dictionary@, place as int),
{
    read_u32(dictionary, place * 4) as i32
}

/// How many entries ahead of the one whose key is looked up the flag of a key is asked for.
const ENTRIES_AHEAD: usize = 128;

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

    /// Looks up the key of each entry of the dictionary with these bytes. The flags of a big
    /// set of keys are not in the cache, and the keys of a dictionary are far from each other,
    /// so the flag of a later entry is asked for while this one is looked up.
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
                if place + ENTRIES_AHEAD < count {
                    let later_key = read_entry(dictionary, place + ENTRIES_AHEAD);
                    let offset = later_key as i64 - filter.first_key as i64;
                    if offset >= 0 && filter.words_with_keys.has((offset / 64) as usize) {
                        prefetch(filter.flags.words.as_slice(), (offset / 64) as usize);
                    }
                }
                let key = read_entry(dictionary, place);
                let is_allowed = filter.has_far_key(key);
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
    /// The page has the differences between its keys. The cursor is where they were added up
    /// to.
    Differences(DifferenceCursor),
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
    let with_value = MarkedLevels::Only(max_level as u32);
    read_marks(&mut reader, level_bytes, with_value, marks, 0, row_count)?;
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

/// Whether the row at `row` of a page has a key, where `marks` has a bit for each row if a key
/// can be missing.
spec fn has_key_at(marks: Seq<u8>, max_level: u16, row: int) -> bool {
    max_level == 0 || is_bit_set(marks, row)
}

/// How many of the `count` rows from `first` on have a key.
spec fn count_keys(marks: Seq<u8>, max_level: u16, first: int, count: int) -> int {
    if max_level == 0 {
        count
    } else {
        count_set_bits(marks, first, count as nat) as int
    }
}

/// The bits of two parts that follow each other are counted together.
proof fn set_bits_of_two_parts(marks: Seq<u8>, first: int, count: nat, more: nat)
    ensures
        count_set_bits(marks, first, count + more) == count_set_bits(marks, first, count)
            + count_set_bits(marks, first + count, more),
    decreases more,
{
    if more > 0 {
        set_bits_of_two_parts(marks, first, count, (more - 1) as nat);
        assert(count + more - 1 == count + (more - 1) as nat);
    }
}

/// A row with a key has less keys before it than a later row has.
proof fn a_later_row_has_more_keys_before(
    marks: Seq<u8>,
    max_level: u16,
    first: int,
    row: int,
    later: int,
)
    requires
        0 <= row < later,
        has_key_at(marks, max_level, first + row),
    ensures
        count_keys(marks, max_level, first, row) < count_keys(marks, max_level, first, later),
{
    if max_level > 0 {
        marked_rows_are_counted(marks, first, row, later);
    }
}

/// Whether `hit_values` lists, in ascending order, which of the first `checked` of `places` have
/// a set flag, and `hit_places` has the place of each. Only the first `written` of both count.
/// Every one of those places has a flag.
spec fn are_hits_among(
    places: Seq<nat>,
    flags: Seq<bool>,
    hit_values: Seq<u32>,
    hit_places: Seq<u32>,
    written: int,
    checked: int,
) -> bool {
    &&& 0 <= written <= checked <= places.len()
    &&& written <= hit_values.len()
    &&& written <= hit_places.len()
    &&& forall|j: int| 0 <= j < checked ==> (#[trigger] places[j]) < flags.len()
    &&& forall|a: int|
        0 <= a < written ==> {
            &&& (#[trigger] hit_values[a]) < checked
            &&& hit_places[a] == places[hit_values[a] as int]
            &&& flags[hit_places[a] as int]
        }
    &&& forall|a: int, b: int|
        0 <= a < b < written ==> (#[trigger] hit_values[a]) < (#[trigger] hit_values[b])
    &&& forall|j: int|
        0 <= j < checked && flags[(#[trigger] places[j]) as int] ==> exists|a: int|
            0 <= a < written && #[trigger] hit_values[a] == j
}

/// Looks up the flag of each of the next numbers that `reader` has in `bytes`, as many as
/// `numbers` has places, and lists those whose flag is set: which of the numbers they are, and
/// the numbers. A run that repeats one number takes one look. `numbers` is memory to work in.
/// It fails if a number has no flag.
fn find_flagged_values(
    reader: &mut RunReader,
    bytes: &[u8],
    flags: &Vec<bool>,
    numbers: &mut [u32],
    hit_values: &mut [u32],
    hit_places: &mut [u32],
) -> (result: Result<usize, UnaryError>)
    requires
        old(reader).is_in(bytes@),
        old(numbers).len() == old(hit_values).len() == old(hit_places).len(),
        old(numbers).len() <= u32::MAX,
    ensures
        result matches Ok(written) ==> {
            let all = old(reader).numbers_left(bytes@);
            &&& final(numbers).len() == old(numbers).len()
            &&& final(hit_values).len() == old(hit_values).len()
            &&& final(hit_places).len() == old(hit_places).len()
            &&& final(reader).is_in(bytes@)
            &&& are_next_numbers(all, final(reader).numbers_left(bytes@), old(numbers).len())
            &&& are_hits_among(
                all,
                flags@,
                final(hit_values)@,
                final(hit_places)@,
                written as int,
                old(numbers).len() as int,
            )
        },
{
    let value_count = numbers.len();
    let ghost all = reader.numbers_left(bytes@);
    let mut checked: usize = 0;
    let mut written: usize = 0;
    proof {
        assert(all.skip(0) =~= all);
    }
    while checked < value_count
        invariant
            reader.is_in(bytes@),
            numbers.len() == value_count == hit_values.len() == hit_places.len(),
            value_count == old(numbers).len(),
            value_count <= u32::MAX,
            checked <= value_count,
            are_next_numbers(all, reader.numbers_left(bytes@), checked),
            are_hits_among(all, flags@, hit_values@, hit_places@, written as int, checked as int),
        decreases value_count - checked,
    {
        let ghost left_before = reader.numbers_left(bytes@);
        let Some(run) = reader.read_run(bytes, value_count - checked)? else {
            return Err(create_error("a page has less numbers than rows"));
        };
        let count = run.count();
        let width = reader.get_width();
        let ghost of_run = run.numbers(width);
        proof {
            next_numbers_of_run(all, left_before, of_run, reader.numbers_left(bytes@), checked);
        }
        match run {
            Run::Repeated { number, .. } => {
                let place = number as usize;
                if place >= flags.len() {
                    return Err(create_error("a page has a position that its dictionary has not"));
                }
                if flags[place] {
                    let mut j: usize = 0;
                    while j < count
                        invariant
                            j <= count,
                            checked + count <= value_count == hit_values.len() == hit_places.len(),
                            value_count <= u32::MAX,
                            checked + count <= all.len(),
                            place == number < flags.len(),
                            flags[place as int],
                            of_run.len() == count,
                            forall|i: int| 0 <= i < count ==> #[trigger] of_run[i] == all[checked + i],
                            forall|i: int| 0 <= i < count ==> #[trigger] of_run[i] == number,
                            are_hits_among(
                                all,
                                flags@,
                                hit_values@,
                                hit_places@,
                                written as int,
                                checked + j,
                            ),
                        decreases count - j,
                    {
                        let ghost values_before = hit_values@;
                        let ghost places_before = hit_places@;
                        hit_values[written] = (checked + j) as u32;
                        hit_places[written] = number;
                        proof {
                            assert(of_run[j as int] == number);
                            a_hit_is_listed(
                                all,
                                flags@,
                                values_before,
                                places_before,
                                hit_values@,
                                hit_places@,
                                written as int,
                                checked + j,
                            );
                        }
                        written += 1;
                        j += 1;
                    }
                } else {
                    proof {
                        assert forall|j: int|
                            0 <= j < checked + count && flags[(#[trigger] all[j]) as int] implies exists|
                            a: int,
                        |
                            0 <= a < written && #[trigger] hit_values[a] == j by {
                            if j >= checked {
                                assert(of_run[j - checked] == number);
                            }
                        }
                        assert forall|j: int| 0 <= j < checked + count implies (#[trigger] all[j])
                            < flags.len() by {
                            if j >= checked {
                                assert(of_run[j - checked] == number);
                            }
                        }
                    }
                }
            },
            Run::Packed { bytes: packed, first, .. } => {
                let (places, _) = numbers.split_at_mut(count);
                unpack_numbers(packed, width, first, places);
                proof {
                    assert forall|i: int| 0 <= i < count implies #[trigger] places[i] == of_run[i] by {}
                }
                let mut j: usize = 0;
                while j < count
                    invariant
                        j <= count == places.len(),
                        checked + count <= value_count == hit_values.len() == hit_places.len(),
                        value_count <= u32::MAX,
                        checked + count <= all.len(),
                        of_run.len() == count,
                        forall|i: int| 0 <= i < count ==> #[trigger] of_run[i] == all[checked + i],
                        forall|i: int| 0 <= i < count ==> #[trigger] places[i] == of_run[i],
                        are_hits_among(
                            all,
                            flags@,
                            hit_values@,
                            hit_places@,
                            written as int,
                            checked + j,
                        ),
                    decreases count - j,
                {
                    let number = places[j];
                    let place = number as usize;
                    if place >= flags.len() {
                        return Err(
                            create_error("a page has a position that its dictionary has not"),
                        );
                    }
                    proof {
                        assert(places[j as int] == of_run[j as int]);
                        assert(all[checked + j] == number);
                    }
                    if flags[place] {
                        let ghost values_before = hit_values@;
                        let ghost places_before = hit_places@;
                        hit_values[written] = (checked + j) as u32;
                        hit_places[written] = number;
                        proof {
                            a_hit_is_listed(
                                all,
                                flags@,
                                values_before,
                                places_before,
                                hit_values@,
                                hit_places@,
                                written as int,
                                checked + j,
                            );
                        }
                        written += 1;
                    } else {
                        proof {
                            a_miss_is_not_listed(
                                all,
                                flags@,
                                hit_values@,
                                hit_places@,
                                written as int,
                                checked + j,
                            );
                        }
                    }
                    j += 1;
                }
            },
        }
        checked += count;
    }
    Ok(written)
}

/// The list goes on with a number whose flag is set.
proof fn a_hit_is_listed(
    places: Seq<nat>,
    flags: Seq<bool>,
    values_before: Seq<u32>,
    places_before: Seq<u32>,
    hit_values: Seq<u32>,
    hit_places: Seq<u32>,
    written: int,
    checked: int,
)
    requires
        are_hits_among(places, flags, values_before, places_before, written, checked),
        checked < places.len(),
        checked <= u32::MAX,
        written < values_before.len(),
        written < places_before.len(),
        places[checked] < flags.len(),
        flags[places[checked] as int],
        hit_values == values_before.update(written, checked as u32),
        hit_places == places_before.update(written, places[checked] as u32),
        places[checked] <= u32::MAX,
    ensures
        are_hits_among(places, flags, hit_values, hit_places, written + 1, checked + 1),
{
    assert forall|a: int| 0 <= a < written + 1 implies {
        &&& (#[trigger] hit_values[a]) < checked + 1
        &&& hit_places[a] == places[hit_values[a] as int]
        &&& flags[hit_places[a] as int]
    } by {
        if a < written {
            assert(hit_values[a] == values_before[a]);
            assert(hit_places[a] == places_before[a]);
        }
    }
    assert forall|a: int, b: int| 0 <= a < b < written + 1 implies (#[trigger] hit_values[a]) < (
    #[trigger] hit_values[b]) by {
        assert(hit_values[a] == values_before[a]);
        if b < written {
            assert(hit_values[b] == values_before[b]);
        }
    }
    assert forall|j: int| 0 <= j < checked + 1 && flags[(#[trigger] places[j]) as int] implies exists|
        a: int,
    |
        0 <= a < written + 1 && #[trigger] hit_values[a] == j by {
        if j < checked {
            let a = choose|a: int| 0 <= a < written && #[trigger] values_before[a] == j;
            assert(hit_values[a] == j);
        } else {
            assert(hit_values[written] == j);
        }
    }
}

/// The list stays as it is after a number whose flag is not set.
proof fn a_miss_is_not_listed(
    places: Seq<nat>,
    flags: Seq<bool>,
    hit_values: Seq<u32>,
    hit_places: Seq<u32>,
    written: int,
    checked: int,
)
    requires
        are_hits_among(places, flags, hit_values, hit_places, written, checked),
        checked < places.len(),
        places[checked] < flags.len(),
        !flags[places[checked] as int],
    ensures
        are_hits_among(places, flags, hit_values, hit_places, written, checked + 1),
{
}

/// Goes past parts of `len` rows as long as no part can have the row that has a key and `wanted`
/// rows with a key before it. Gives the row it got to, and how many rows before it have a key.
#[inline(always)]
fn pass_parts(
    marks: &[u8],
    done: usize,
    count: usize,
    row: usize,
    keys_before: usize,
    wanted: usize,
    len: usize,
) -> (passed: (usize, usize))
    requires
        0 < len <= 64,
        done + count <= 8 * marks.len(),
        done + count <= usize::MAX,
        row <= count,
        keys_before <= wanted,
        keys_before == count_set_bits(marks@, done as int, row as nat),
    ensures
        row <= passed.0 <= count,
        passed.1 <= wanted,
        passed.1 == count_set_bits(marks@, done as int, passed.0 as nat),
{
    let mut at = row;
    let mut seen = keys_before;
    while wanted - seen >= len && count - at >= len
        invariant
            0 < len <= 64,
            done + count <= 8 * marks.len(),
            done + count <= usize::MAX,
            row <= at <= count,
            seen <= wanted,
            seen == count_set_bits(marks@, done as int, at as nat),
        decreases count - at,
    {
        let ones = count_set(marks, done + at, len);
        proof {
            set_bits_of_two_parts(marks@, done as int, at as nat, len as nat);
            set_bits_are_bounded(marks@, done + at, len as nat);
        }
        seen += ones;
        at += len;
    }
    (at, seen)
}

/// Goes on from the row at `row`, which has `keys_before` rows with a key before it among the
/// rows from `done` on, to the row with a key that has `wanted` of them before it. The marks
/// are counted a word at a time up to the word that has the row. It returns `count` if none of
/// the first `count` rows is that row.
fn find_row_with_keys_before(
    marks: &[u8],
    done: usize,
    count: usize,
    row: usize,
    keys_before: usize,
    wanted: usize,
) -> (found: usize)
    requires
        done + count <= 8 * marks.len(),
        done + count <= usize::MAX,
        row <= count,
        keys_before <= wanted,
        keys_before == count_set_bits(marks@, done as int, row as nat),
    ensures
        row <= found <= count,
        found < count ==> is_bit_set(marks@, done + found) && count_set_bits(
            marks@,
            done as int,
            found as nat,
        ) == wanted,
{
    let (at, seen) = pass_parts(marks, done, count, row, keys_before, wanted, 64);
    let (at, seen) = pass_parts(marks, done, count, at, seen, wanted, 32);
    let (mut at, mut seen) = pass_parts(marks, done, count, at, seen, wanted, 8);
    while at < count
        invariant
            done + count <= 8 * marks.len(),
            done + count <= usize::MAX,
            row <= at <= count,
            seen <= wanted,
            seen == count_set_bits(marks@, done as int, at as nat),
        decreases count - at,
    {
        if has_mark_at(marks, done + at) {
            if seen == wanted {
                return at;
            }
            seen += 1;
        }
        at += 1;
    }
    count
}

/// Numbers that rise are at least as large as their place.
proof fn rising_numbers_are_not_below_their_place(numbers: Seq<u32>, count: int, a: int)
    requires
        0 <= a < count <= numbers.len(),
        forall|i: int, j: int|
            0 <= i < j < count ==> (#[trigger] numbers[i]) < (#[trigger] numbers[j]),
    ensures
        numbers[a] >= a,
    decreases a,
{
    if a > 0 {
        rising_numbers_are_not_below_their_place(numbers, count, a - 1);
        assert(numbers[a - 1] < numbers[a]);
    }
}

/// Numbers that rise and are below their count are at most as far below it as their place is.
proof fn rising_numbers_are_not_above_their_place(numbers: Seq<u32>, count: int, a: int)
    requires
        0 <= a < count <= numbers.len(),
        forall|i: int, j: int|
            0 <= i < j < count ==> (#[trigger] numbers[i]) < (#[trigger] numbers[j]),
        forall|i: int| 0 <= i < count ==> (#[trigger] numbers[i]) < count,
    ensures
        numbers[a] <= a,
    decreases count - a,
{
    if a + 1 < count {
        rising_numbers_are_not_above_their_place(numbers, count, a + 1);
        assert(numbers[a] < numbers[a + 1]);
    }
}

/// Writes the positions of those of the `count` rows from bit `first_bit` of `marks` on that
/// have a mark to the start of `listed_positions`, where the first of the rows is at
/// `first_position` of its row group. It returns how many they are, and which of the rows.
///
/// Every row writes its position to the next free place, and only a row with a mark moves that
/// place on, so the processor never has to guess whether a row has one.
#[inline(never)]
fn list_rows_with_marks(
    marks: &[u8],
    first_bit: usize,
    count: usize,
    first_position: u32,
    listed_positions: &mut [u32; KEYS_AT_ONCE],
) -> (result: (usize, Ghost<Seq<u32>>))
    requires
        count <= KEYS_AT_ONCE,
        first_bit + count <= 8 * marks.len(),
        first_bit + count <= usize::MAX,
        first_position + count <= u32::MAX,
    ensures
        result.0 == result.1@.len(),
        result.0 <= count,
        result.0 == count_set_bits(marks@, first_bit as int, count as nat),
        forall|k: int|
            0 <= k < result.0 ==> {
                &&& (#[trigger] result.1@[k]) < count
                &&& is_bit_set(marks@, first_bit + result.1@[k])
                &&& count_set_bits(marks@, first_bit as int, result.1@[k] as nat) == k
                &&& final(listed_positions)[k] == first_position + result.1@[k]
            },
        forall|k: int, l: int|
            0 <= k < l < result.0 ==> (#[trigger] result.1@[k]) < (#[trigger] result.1@[l]),
{
    let ghost mut added = Seq::<u32>::empty();
    let mut listed: usize = 0;
    let mut j: usize = 0;
    while j < count
        invariant
            j <= count <= KEYS_AT_ONCE,
            first_bit + count <= 8 * marks.len(),
            first_bit + count <= usize::MAX,
            first_position + count <= u32::MAX,
            listed == added.len(),
            listed == count_set_bits(marks@, first_bit as int, j as nat),
            listed <= j,
            forall|k: int|
                0 <= k < listed ==> {
                    &&& (#[trigger] added[k]) < j
                    &&& is_bit_set(marks@, first_bit + added[k])
                    &&& count_set_bits(marks@, first_bit as int, added[k] as nat) == k
                    &&& listed_positions[k] == first_position + added[k]
                },
            forall|k: int, l: int| 0 <= k < l < listed ==> (#[trigger] added[k]) < (#[trigger] added[l]),
        decreases count - j,
    {
        let wide = listed as u64;
        let place = (wide & 255) as usize;
        proof {
            assert(wide & 255 == wide) by (bit_vector)
                requires
                    wide < 256,
            ;
        }
        listed_positions[place] = first_position + j as u32;
        let has_mark = has_mark_at(marks, first_bit + j);
        proof {
            let ghost earlier = added;
            assert(count_set_bits(marks@, first_bit as int, (j + 1) as nat) == if has_mark {
                listed + 1
            } else {
                listed as int
            });
            if has_mark {
                added = added.push(j as u32);
                assert forall|k: int| 0 <= k < listed + 1 implies {
                    &&& (#[trigger] added[k]) < j + 1
                    &&& is_bit_set(marks@, first_bit + added[k])
                    &&& count_set_bits(marks@, first_bit as int, added[k] as nat) == k
                    &&& listed_positions[k] == first_position + added[k]
                } by {
                    if k < listed {
                        assert(added[k] == earlier[k]);
                    }
                }
                assert forall|k: int, l: int| 0 <= k < l < listed + 1 implies (#[trigger] added[k]) < (
                #[trigger] added[l]) by {
                    assert(added[k] == earlier[k]);
                    if l < listed {
                        assert(added[l] == earlier[l]);
                    }
                }
            }
        }
        if has_mark {
            listed += 1;
        }
        j += 1;
    }
    (listed, Ghost(added))
}

/// Reads the keys of the entries of `dictionary` at `places` to the start of `keys`.
#[inline(never)]
fn read_entries_at_places(dictionary: &[u8], places: &[u32], keys: &mut [i32; KEYS_AT_ONCE])
    requires
        places.len() <= KEYS_AT_ONCE,
        forall|a: int| 0 <= a < places.len() ==> (#[trigger] places[a]) * 4 + 4 <= dictionary.len(),
    ensures
        forall|a: int|
            0 <= a < places.len() ==> #[trigger] final(keys)[a] == entry_key(
                dictionary@,
                places[a] as int,
            ),
{
    let mut a: usize = 0;
    while a < places.len()
        invariant
            a <= places.len() <= KEYS_AT_ONCE,
            forall|a: int|
                0 <= a < places.len() ==> (#[trigger] places[a]) * 4 + 4 <= dictionary.len(),
            forall|earlier: int|
                0 <= earlier < a ==> #[trigger] keys[earlier] == entry_key(
                    dictionary@,
                    places[earlier] as int,
                ),
        decreases places.len() - a,
    {
        let wide = a as u64;
        let place = (wide & 255) as usize;
        proof {
            assert(wide & 255 == wide) by (bit_vector)
                requires
                    wide < 256,
            ;
        }
        keys[place] = read_entry(dictionary, places[a] as usize);
        a += 1;
    }
}

/// Collects the positions in the row group of those of the `count` rows from `done` on that
/// have a mark, where the first of the rows is at `first`, and the keys of these rows: the
/// entries of `dictionary` at the first `written` of `hit_places`, one for each such row.
fn list_rows_with_keys(
    marks: &[u8],
    done: usize,
    count: usize,
    first: usize,
    hit_places: &[u32],
    written: usize,
    dictionary: &[u8],
    positions: &mut Vec<u32>,
    found: &mut Vec<i32>,
) -> (result: Ghost<Seq<u32>>)
    requires
        done + count <= 8 * marks.len(),
        done + count <= usize::MAX,
        first + count <= u32::MAX,
        written <= hit_places.len(),
        written == count_set_bits(marks@, done as int, count as nat),
        forall|a: int| 0 <= a < written ==> (#[trigger] hit_places[a]) * 4 + 4 <= dictionary.len(),
        old(positions).len() == 0,
        old(found).len() == 0,
    ensures
        result@.len() == written == final(found).len(),
        are_at(final(positions)@, result@, first as int),
        forall|a: int|
            0 <= a < written ==> {
                &&& (#[trigger] result@[a]) < count
                &&& is_bit_set(marks@, done + result@[a])
                &&& count_set_bits(marks@, done as int, result@[a] as nat) == a
                &&& final(found)[a] == entry_key(dictionary@, hit_places[a] as int)
            },
        forall|a: int, b: int|
            0 <= a < b < written ==> (#[trigger] result@[a]) < (#[trigger] result@[b]),
{
    let ghost mut indexes = Seq::<u32>::empty();
    let mut part_positions = [0u32; KEYS_AT_ONCE];
    let mut row: usize = 0;
    while row < count
        invariant
            done + count <= 8 * marks.len(),
            done + count <= usize::MAX,
            first + count <= u32::MAX,
            row <= count,
            indexes.len() == positions.len(),
            indexes.len() == count_set_bits(marks@, done as int, row as nat),
            forall|a: int|
                0 <= a < indexes.len() ==> {
                    &&& (#[trigger] indexes[a]) < row
                    &&& positions[a] == first + indexes[a]
                    &&& is_bit_set(marks@, done + indexes[a])
                    &&& count_set_bits(marks@, done as int, indexes[a] as nat) == a
                },
            forall|a: int, b: int|
                0 <= a < b < indexes.len() ==> (#[trigger] indexes[a]) < (#[trigger] indexes[b]),
        decreases count - row,
    {
        let left = count - row;
        let part = if left < KEYS_AT_ONCE {
            left
        } else {
            KEYS_AT_ONCE
        };
        let (listed, added) = list_rows_with_marks(
            marks,
            done + row,
            part,
            (first + row) as u32,
            &mut part_positions,
        );
        let ghost positions_before = positions@;
        let ghost indexes_before = indexes;
        let ghost base = row as int;
        let listed_positions: &[u32] = &part_positions;
        positions.extend_from_slice(slice_subrange(listed_positions, 0, listed));
        proof {
            indexes = indexes + added@.map_values(|x: u32| (base + x) as u32);
            set_bits_of_two_parts(marks@, done as int, row as nat, part as nat);
            assert forall|a: int| 0 <= a < indexes.len() implies {
                &&& (#[trigger] indexes[a]) < row + part
                &&& positions[a] == first + indexes[a]
                &&& is_bit_set(marks@, done + indexes[a])
                &&& count_set_bits(marks@, done as int, indexes[a] as nat) == a
            } by {
                if a < indexes_before.len() {
                    assert(indexes[a] == indexes_before[a]);
                    assert(positions[a] == positions_before[a]);
                } else {
                    let k = a - indexes_before.len();
                    let x = added@[k];
                    assert(indexes[a] == (base + x) as u32);
                    assert(positions[a] == part_positions[k]);
                    set_bits_of_two_parts(marks@, done as int, row as nat, x as nat);
                }
            }
            assert forall|a: int, b: int| 0 <= a < b < indexes.len() implies (
            #[trigger] indexes[a]) < (#[trigger] indexes[b]) by {
                if b < indexes_before.len() {
                    assert(indexes[a] == indexes_before[a]);
                    assert(indexes[b] == indexes_before[b]);
                } else {
                    let l = b - indexes_before.len();
                    assert(indexes[b] == (base + added@[l]) as u32);
                    if a < indexes_before.len() {
                        assert(indexes[a] == indexes_before[a]);
                    } else {
                        let k = a - indexes_before.len();
                        assert(indexes[a] == (base + added@[k]) as u32);
                        assert(added@[k] < added@[l]);
                    }
                }
            }
        }
        row += part;
    }
    let mut part_keys = [0i32; KEYS_AT_ONCE];
    let mut a: usize = 0;
    while a < written
        invariant
            a <= written <= hit_places.len(),
            found.len() == a,
            forall|a: int|
                0 <= a < written ==> (#[trigger] hit_places[a]) * 4 + 4 <= dictionary.len(),
            forall|earlier: int|
                0 <= earlier < a ==> #[trigger] found[earlier] == entry_key(
                    dictionary@,
                    hit_places[earlier] as int,
                ),
        decreases written - a,
    {
        let left = written - a;
        let part = if left < KEYS_AT_ONCE {
            left
        } else {
            KEYS_AT_ONCE
        };
        let places = slice_subrange(hit_places, a, a + part);
        read_entries_at_places(dictionary, places, &mut part_keys);
        let ghost found_before = found@;
        let read_keys: &[i32] = &part_keys;
        found.extend_from_slice(slice_subrange(read_keys, 0, part));
        proof {
            assert forall|earlier: int| 0 <= earlier < a + part implies #[trigger] found[earlier]
                == entry_key(dictionary@, hit_places[earlier] as int) by {
                if earlier < a {
                    assert(found[earlier] == found_before[earlier]);
                } else {
                    assert(found[earlier] == part_keys[earlier - a]);
                    assert(places[earlier - a] == hit_places[earlier]);
                }
            }
        }
        a += part;
    }
    proof {
        assert(are_at(positions@, indexes, first as int));
    }
    Ghost(indexes)
}

/// Each of four marked rows has one marked row more before it than the row before it.
proof fn four_marks_count_on(marks: Seq<u8>, first: int, row: nat)
    requires
        is_bit_set(marks, first + row),
        is_bit_set(marks, first + row + 1),
        is_bit_set(marks, first + row + 2),
        is_bit_set(marks, first + row + 3),
    ensures
        count_set_bits(marks, first, row + 1) == count_set_bits(marks, first, row) + 1,
        count_set_bits(marks, first, row + 2) == count_set_bits(marks, first, row) + 2,
        count_set_bits(marks, first, row + 3) == count_set_bits(marks, first, row) + 3,
        count_set_bits(marks, first, row + 4) == count_set_bits(marks, first, row) + 4,
{
    reveal_with_fuel(count_set_bits, 5);
}

/// Finds the rows of the keys that `hit_values` lists: `hit_values[a]` says how many rows with
/// a key come before the row, among the `count` rows from `done` on. It collects the positions
/// of those rows in the row group, where the first of the `count` rows is at `first`, and the
/// keys, which are the entries of `dictionary` at `hit_places`. `value_count` is how many of
/// the `count` rows have a key: where every one of them is listed, the rows are those with a
/// key, and no list has to be followed.
fn find_rows_of_values(
    marks: &[u8],
    max_level: u16,
    done: usize,
    count: usize,
    first: usize,
    hit_values: &[u32],
    hit_places: &[u32],
    written: usize,
    value_count: usize,
    dictionary: &[u8],
    positions: &mut Vec<u32>,
    found: &mut Vec<i32>,
) -> (result: Result<Ghost<Seq<u32>>, UnaryError>)
    requires
        max_level > 0 ==> done + count <= 8 * marks.len(),
        done + count <= usize::MAX,
        value_count == count_keys(marks@, max_level, done as int, count as int),
        forall|a: int| 0 <= a < written ==> (#[trigger] hit_values[a]) < value_count,
        first + count <= u32::MAX,
        written <= hit_values.len(),
        written <= hit_places.len(),
        forall|a: int, b: int|
            0 <= a < b < written ==> (#[trigger] hit_values[a]) < (#[trigger] hit_values[b]),
        forall|a: int| 0 <= a < written ==> (#[trigger] hit_places[a]) * 4 + 4 <= dictionary.len(),
        max_level == 0 ==> forall|a: int| 0 <= a < written ==> (#[trigger] hit_values[a]) < count,
        old(positions).len() == 0,
        old(found).len() == 0,
    ensures
        result matches Ok(indexes) ==> {
            &&& indexes@.len() == written == final(found).len()
            &&& are_at(final(positions)@, indexes@, first as int)
            &&& forall|a: int|
                0 <= a < written ==> {
                    &&& (#[trigger] indexes@[a]) < count
                    &&& has_key_at(marks@, max_level, done + indexes@[a])
                    &&& count_keys(marks@, max_level, done as int, indexes@[a] as int)
                        == hit_values[a]
                    &&& final(found)[a] == entry_key(dictionary@, hit_places[a] as int)
                }
            &&& forall|a: int, b: int|
                0 <= a < b < written ==> (#[trigger] indexes@[a]) < (#[trigger] indexes@[b])
        },
{
    if max_level > 0 && written == value_count {
        proof {
            assert forall|a: int| 0 <= a < written implies #[trigger] hit_values[a] == a by {
                rising_numbers_are_not_below_their_place(hit_values@, written as int, a);
                rising_numbers_are_not_above_their_place(hit_values@, written as int, a);
            }
        }
        let indexes = list_rows_with_keys(
            marks,
            done,
            count,
            first,
            hit_places,
            written,
            dictionary,
            positions,
            found,
        );
        return Ok(indexes);
    }
    let ghost mut indexes = Seq::<u32>::empty();
    // The next row to look at, and how many rows before it have a key.
    let mut row: usize = 0;
    let mut keys_before: usize = 0;
    let mut a: usize = 0;
    while a < written
        invariant
            max_level > 0 ==> done + count <= 8 * marks.len(),
            done + count <= usize::MAX,
            first + count <= u32::MAX,
            a <= written <= hit_values.len(),
            written <= hit_places.len(),
            forall|a: int|
                0 <= a < written - 1 ==> (#[trigger] hit_values[a]) < hit_values[a + 1],
            forall|a: int|
                0 <= a < written ==> (#[trigger] hit_places[a]) * 4 + 4 <= dictionary.len(),
            max_level == 0 ==> forall|a: int| 0 <= a < written ==> (#[trigger] hit_values[a]) < count,
            row <= count,
            max_level > 0 ==> keys_before == count_set_bits(marks@, done as int, row as nat),
            a < written ==> keys_before <= hit_values[a as int],
            max_level == 0 && a < written ==> row <= hit_values[a as int],
            indexes.len() == a == found.len() == positions.len(),
            forall|earlier: int|
                0 <= earlier < a ==> {
                    &&& (#[trigger] indexes[earlier]) < row
                    &&& positions[earlier] == first + indexes[earlier]
                    &&& has_key_at(marks@, max_level, done + indexes[earlier])
                    &&& count_keys(marks@, max_level, done as int, indexes[earlier] as int)
                        == hit_values[earlier]
                    &&& found[earlier] == entry_key(dictionary@, hit_places[earlier] as int)
                },
            forall|earlier: int, later: int|
                0 <= earlier < later < a ==> (#[trigger] indexes[earlier]) < (
                #[trigger] indexes[later]),
        decreases written - a,
    {
        let wanted = hit_values[a] as usize;
        if max_level == 0 {
            row = wanted;
        } else {
            row = find_row_with_keys_before(marks, done, count, row, keys_before, wanted);
            if row >= count {
                return Err(create_error("a page has less rows with a key than keys"));
            }
            keys_before = wanted;
            proof {
                assert(count_set_bits(marks@, done as int, (row + 1) as nat) == wanted + 1);
            }
        }
        let ghost before = indexes;
        if written - a >= 4 && count - row >= 4 && hit_values[a + 3] as usize == wanted + 3 && (
        max_level == 0 || (has_mark_at(marks, done + row + 1) && has_mark_at(marks, done + row + 2)
            && has_mark_at(marks, done + row + 3))) {
            // Rows with an allowed key are often next to each other.
            let at = (first + row) as u32;
            let four_positions = [at, at + 1, at + 2, at + 3];
            let four_keys = [
                read_entry(dictionary, hit_places[a] as usize),
                read_entry(dictionary, hit_places[a + 1] as usize),
                read_entry(dictionary, hit_places[a + 2] as usize),
                read_entry(dictionary, hit_places[a + 3] as usize),
            ];
            let ghost positions_before = positions@;
            let ghost found_before = found@;
            positions.extend_from_slice(&four_positions);
            found.extend_from_slice(&four_keys);
            proof {
                let place = a as int;
                assert(hit_values[place] < hit_values[place + 1]);
                assert(hit_values[place + 1] < hit_values[place + 2]);
                assert(hit_values[place + 2] < hit_values[place + 3]);
                assert(positions@ =~= positions_before + four_positions@);
                assert(found@ =~= found_before + four_keys@);
                let next = seq![row as u32, (row + 1) as u32, (row + 2) as u32, (row + 3) as u32];
                indexes = before + next;
                if max_level > 0 {
                    four_marks_count_on(marks@, done as int, row as nat);
                }
                assert forall|earlier: int| 0 <= earlier < a + 4 implies {
                    &&& (#[trigger] indexes[earlier]) < row + 4
                    &&& positions[earlier] == first + indexes[earlier]
                    &&& has_key_at(marks@, max_level, done + indexes[earlier])
                    &&& count_keys(marks@, max_level, done as int, indexes[earlier] as int)
                        == hit_values[earlier]
                    &&& found[earlier] == entry_key(dictionary@, hit_places[earlier] as int)
                } by {
                    if earlier < a {
                        assert(indexes[earlier] == before[earlier]);
                        assert(positions[earlier] == positions_before[earlier]);
                        assert(found[earlier] == found_before[earlier]);
                    } else {
                        let step = earlier - a;
                        assert(indexes[earlier] == next[step]);
                        assert(positions[earlier] == four_positions[step]);
                        assert(found[earlier] == four_keys[step]);
                        assert(step == 0 || step == 1 || step == 2 || step == 3);
                    }
                }
                assert forall|earlier: int, later: int| 0 <= earlier < later < a + 4 implies (
                #[trigger] indexes[earlier]) < (#[trigger] indexes[later]) by {
                    if earlier < a {
                        assert(indexes[earlier] == before[earlier]);
                    }
                    if later < a {
                        assert(indexes[later] == before[later]);
                    }
                }
                if a + 4 < written {
                    assert(hit_values[place + 3] < hit_values[place + 4]);
                }
            }
            row += 4;
            keys_before = wanted + 4;
            a += 4;
            continue ;
        }
        positions.push((first + row) as u32);
        found.push(read_entry(dictionary, hit_places[a] as usize));
        proof {
            indexes = indexes.push(row as u32);
            assert forall|earlier: int, later: int| 0 <= earlier < later < a + 1 implies (
            #[trigger] indexes[earlier]) < (#[trigger] indexes[later]) by {
                assert(indexes[earlier] == before[earlier]);
                if later < a {
                    assert(indexes[later] == before[later]);
                }
            }
            if a + 1 < written {
                assert(hit_values[a as int] < hit_values[a + 1]);
            }
        }
        keys_before += 1;
        row += 1;
        a += 1;
    }
    proof {
        assert(are_at(positions@, indexes, first as int));
    }
    Ok(Ghost(indexes))
}

impl OpenKeyPage {
    /// How the page stores its keys.
    spec fn encoding(&self) -> ValueEncoding {
        match self.values {
            KeyValues::Positions(_) => ValueEncoding::Dictionary(self.dictionary@),
            KeyValues::Differences(_) => ValueEncoding::DeltaBinaryPacked,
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
            KeyValues::Differences(cursor) => {
                &&& self.page.bytes() is DeltaBinaryPacked
                &&& cursor.is_in(value_bytes)
                &&& self.values_done <= cursor.count()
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
            _ => {
                let Some(cursor) = DifferenceCursor::open(parts.values)? else {
                    return Ok(None);
                };
                KeyValues::Differences(cursor)
            },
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
            self.values is Differences,
            numbers_from_differences(buffer_bytes(self.value_bytes)) matches Some((all, _)) && all
                == numbers,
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
            KeyValues::Differences(cursor) => {
                if values_done > cursor.find_count() {
                    return Err(create_error("a page has less values than rows"));
                }
            },
        }
        self.values_done = values_done;
        self.done += count;
        Ok(())
    }

    /// The rows that `find_rows_of_values` found for the keys that `find_flagged_values` listed
    /// are the rows that pass, and `found` has their keys.
    proof fn rows_of_flagged_values_pass(
        &self,
        entries: EntryFlags,
        keys: KeySet,
        rows: Seq<Row>,
        passes: spec_fn(Row) -> bool,
        count: int,
        value_count: int,
        hit_values: Seq<u32>,
        hit_places: Seq<u32>,
        written: int,
        indexes: Seq<u32>,
        found: Seq<i32>,
    )
        requires
            self.is_valid(),
            self.values is Positions,
            self.done + count <= self.row_count,
            entries.is_valid(keys),
            buffer_bytes(entries.bytes) == self.dictionary@,
            count == rows.len(),
            value_count == count_keys(
                self.marks.values(),
                self.max_level,
                self.done as int,
                count,
            ),
            self.values_done + value_count <= page_positions(buffer_bytes(self.value_bytes)).len(),
            forall|i: int|
                0 <= i < count ==> (self.value(self.done + i) matches Some(value) ==> passes(
                    #[trigger] rows[i],
                ) == is_allowed_key(keys, value)),
            are_hits_among(
                page_positions(buffer_bytes(self.value_bytes)).skip(self.values_done as int),
                entries.flags@,
                hit_values,
                hit_places,
                written,
                value_count,
            ),
            indexes.len() == written == found.len(),
            forall|a: int|
                0 <= a < written ==> {
                    &&& (#[trigger] indexes[a]) < count
                    &&& has_key_at(self.marks.values(), self.max_level, self.done + indexes[a])
                    &&& count_keys(
                        self.marks.values(),
                        self.max_level,
                        self.done as int,
                        indexes[a] as int,
                    ) == hit_values[a]
                    &&& found[a] == entry_key(self.dictionary@, hit_places[a] as int)
                },
            forall|a: int, b: int|
                0 <= a < b < written ==> (#[trigger] indexes[a]) < (#[trigger] indexes[b]),
        ensures
            are_passing_positions(indexes, rows, passes, count),
            forall|a: int|
                0 <= a < indexes.len() ==> self.value(self.done + indexes[a]) == Some(
                    Value::Integer(#[trigger] found[a] as int),
                ),
    {
        hide(value_in_page);
        hide(encoded_value);
        let value_bytes = buffer_bytes(self.value_bytes);
        let all = page_positions(value_bytes);
        let places = all.skip(self.values_done as int);
        let dictionary = self.dictionary@;
        let marks = self.marks.values();
        let max_level = self.max_level;
        let done = self.done as int;
        let flags = entries.flags@;
        // What each row has, and whether it passes.
        assert forall|i: int| 0 <= i < count implies {
            let j = count_keys(marks, max_level, done, i);
            &&& has_key_at(marks, max_level, done + i) ==> 0 <= j < value_count && self.value(
                done + i,
            ) == Some(Value::Integer(entry_key(dictionary, places[j] as int))) && passes(
                #[trigger] rows[i],
            ) == flags[places[j] as int]
            &&& !has_key_at(marks, max_level, done + i) ==> !passes(rows[i])
        } by {
            self.next_row_has_value(i, count);
            let j = count_keys(marks, max_level, done, i);
            if has_key_at(marks, max_level, done + i) {
                assert(places[j] == all[self.values_done + j]);
                assert(places[j] < flags.len());
                a_position_is_the_key_of_its_entry(
                    value_bytes,
                    dictionary,
                    (self.values_done + j) as nat,
                );
                let key = entry_key(dictionary, places[j] as int);
                assert(flags[places[j] as int] == keys(key));
                assert(is_allowed_key(keys, Value::Integer(key)) == keys(key));
            }
        }
        assert forall|a: int| 0 <= a < indexes.len() implies indexes[a] < count && passes(
            rows[indexes[a] as int],
        ) && self.value(done + indexes[a]) == Some(Value::Integer(#[trigger] found[a] as int)) by {
            let i = indexes[a] as int;
            let j = hit_values[a] as int;
            assert(passes(rows[i]) == flags[places[j] as int]);
            assert(hit_places[a] == places[j]);
        }
        assert forall|position: u32|
            position < count && #[trigger] passes(rows[position as int]) implies indexes.contains(
            position,
        ) by {
            let p = position as int;
            let j = count_keys(marks, max_level, done, p);
            assert(passes(rows[p]));
            assert(has_key_at(marks, max_level, done + p));
            assert(flags[places[j] as int]);
            let a = choose|a: int| 0 <= a < written && #[trigger] hit_values[a] == j;
            let i = indexes[a] as int;
            if i < p {
                a_later_row_has_more_keys_before(marks, max_level, done, i, p);
            }
            if p < i {
                a_later_row_has_more_keys_before(marks, max_level, done, p, i);
            }
            assert(indexes[a] == position);
        }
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
        let mut numbers_column = create_slab_column::<u32>(allocator, value_count)?;
        let mut values_column = create_slab_column::<u32>(allocator, value_count)?;
        let mut places_column = create_slab_column::<u32>(allocator, value_count)?;
        let numbers = numbers_column.spare_mut(value_count);
        let hit_values = values_column.spare_mut(value_count);
        let hit_places = places_column.spare_mut(value_count);
        let ghost value_bytes = buffer_bytes(self.value_bytes);
        let ghost all = page_positions(value_bytes);
        let written = match &mut self.values {
            KeyValues::Positions(reader) => {
                let bytes: &[u8] = &self.value_bytes;
                let written = find_flagged_values(
                    reader,
                    skip_bytes(bytes, 1),
                    &entries.flags,
                    numbers,
                    hit_values,
                    hit_places,
                )?;
                proof {
                    assert(all.skip(self.values_done as int).skip(value_count as int) =~= all.skip(
                        values_done as int,
                    ));
                }
                written
            },
            KeyValues::Differences(_) => {
                return Err(create_error("a page has no positions"));
            },
        };
        let ghost listed_values = hit_values@;
        let ghost listed_places = hit_places@;
        proof {
            assert(values_column.values() =~= listed_values);
            assert(places_column.values() =~= listed_places);
            assert forall|a: int| 0 <= a < written implies (#[trigger] listed_places[a]) * 4 + 4
                <= buffer_bytes(entries.bytes).len() by {
                assert(listed_values[a] < value_count);
            }
        }
        let dictionary: &[u8] = &entries.bytes;
        let indexes = find_rows_of_values(
            self.marks.as_slice(),
            self.max_level,
            self.done,
            count,
            first,
            values_column.as_slice(),
            places_column.as_slice(),
            written,
            value_count,
            dictionary,
            positions,
            found,
        )?;
        proof {
            before.rows_of_flagged_values_pass(
                *entries,
                keys@,
                rows@,
                passes@,
                count as int,
                value_count as int,
                listed_values,
                listed_places,
                written as int,
                indexes@,
                found@,
            );
        }
        self.values_done = values_done;
        self.done += count;
        Ok(indexes)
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
            old(self).values is Differences,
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
        let bytes: &[u8] = &self.value_bytes;
        let cursor = match &mut self.values {
            KeyValues::Differences(cursor) => cursor,
            KeyValues::Positions(_) => {
                return Err(create_error("a page has no differences"));
            },
        };
        let page_count = cursor.find_count();
        if values_done > page_count {
            return Err(create_error("a page has less values than rows"));
        }
        let marks = self.marks.as_slice();
        let done = self.done;
        let start = self.values_done;
        let ghost value_bytes = buffer_bytes(self.value_bytes);
        let ghost all = numbers_from_differences(value_bytes)->Some_0.0;
        let ghost mut indexes = Seq::<u32>::empty();
        proof {
            cursor.cursor_keeps_numbers(value_bytes);
        }
        let mut i: usize = 0;
        if value_count < count {
            let mut seen: usize = 0;
            while i < count
                invariant
                    before.is_valid(),
                    before.values is Differences,
                    before.done == done,
                    before.values_done == start,
                    done + count <= before.row_count,
                    value_bytes == buffer_bytes(before.value_bytes),
                    value_bytes == bytes@,
                    cursor.is_in(value_bytes),
                    numbers_from_differences(value_bytes) matches Some((numbers, _)) && numbers
                        == all,
                    all.len() == page_count,
                    before.max_level > 0,
                    marks@ == before.marks.values(),
                    value_count == count_set_bits(before.marks.values(), done as int, count as nat),
                    seen == count_set_bits(before.marks.values(), done as int, i as nat),
                    start + value_count <= all.len(),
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
                    let key = cursor.read_number_at(bytes, start + seen)? as i32;
                    let is_allowed = filter.has_key(key);
                    proof {
                        a_number_is_its_key(value_bytes, all, (start + seen) as nat);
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
            // Every row has a key, and looking up the flag of a key is what takes the time.
            let listed = Self::find_rows_in_runs(
                cursor,
                bytes,
                done,
                start,
                count,
                filter,
                first,
                positions,
                found,
                Ghost(before),
                keys,
                rows,
                passes,
            )?;
            proof {
                indexes = listed@;
            }
        } else {
            // Every row has a key.
            let listed = Self::find_rows_in_parts(
                cursor,
                bytes,
                done,
                start,
                count,
                filter,
                first,
                positions,
                found,
                Ghost(before),
                keys,
                rows,
                passes,
            )?;
            proof {
                indexes = listed@;
            }
        }
        proof {
            cursor.cursor_keeps_numbers(value_bytes);
        }
        self.values_done = values_done;
        self.done += count;
        Ok(Ghost(indexes))
    }

    /// Collects the positions of the `count` rows from `done` on whose key is allowed, and their
    /// keys, in a page whose keys were stored as differences and where each of these rows has
    /// one: the first of them has the number at `start` of the page. `page` is the page as it
    /// was before `cursor` went on. Rows with the same key often follow each other, so the flag
    /// of a key is looked up once for each run of them. Finding the end of a run does not wait
    /// for that flag, so the flags of the next runs are already being fetched from memory by
    /// then.
    fn find_rows_in_runs(
        cursor: &mut DifferenceCursor,
        bytes: &[u8],
        done: usize,
        start: usize,
        count: usize,
        filter: &AllowedKeys,
        first: usize,
        positions: &mut Vec<u32>,
        found: &mut Vec<i32>,
        page: Ghost<Self>,
        keys: Ghost<KeySet>,
        rows: Ghost<Seq<Row>>,
        passes: Ghost<spec_fn(Row) -> bool>,
    ) -> (result: Result<Ghost<Seq<u32>>, UnaryError>)
        requires
            old(cursor).is_in(bytes@),
            page@.is_valid(),
            page@.values is Differences,
            page@.done == done,
            page@.values_done == start,
            done + count <= page@.row_count,
            bytes@ == buffer_bytes(page@.value_bytes),
            numbers_from_differences(bytes@) matches Some((numbers, _)) && start + count
                <= numbers.len(),
            page@.max_level > 0 ==> count_set_bits(page@.marks.values(), done as int, count as nat)
                == count,
            start + count <= usize::MAX,
            filter.are_keys(keys@),
            first + count <= u32::MAX,
            count == rows@.len(),
            old(positions).len() == 0,
            old(found).len() == 0,
            forall|k: int|
                0 <= k < count ==> (page@.value(done + k) matches Some(value) ==> (passes@)(
                    #[trigger] rows@[k],
                ) == is_allowed_key(keys@, value)),
        ensures
            result matches Ok(indexes) ==> {
                &&& final(cursor).is_in(bytes@)
                &&& are_at(final(positions)@, indexes@, first as int)
                &&& are_passing_positions(indexes@, rows@, passes@, count as int)
                &&& final(positions).len() <= count
                &&& final(found).len() == indexes@.len()
                &&& forall|a: int|
                    0 <= a < indexes@.len() ==> page@.value(done + indexes@[a]) == Some(
                        Value::Integer(#[trigger] final(found)[a] as int),
                    )
            },
    {
        let ghost before = page@;
        let ghost value_bytes = bytes@;
        let ghost all = numbers_from_differences(value_bytes)->Some_0.0;
        let ghost mut indexes = Seq::<u32>::empty();
        let mut i: usize = 0;
        while i < count
            invariant
                before.is_valid(),
                before.values is Differences,
                before.done == done,
                before.values_done == start,
                done + count <= before.row_count,
                value_bytes == buffer_bytes(before.value_bytes),
                value_bytes == bytes@,
                cursor.is_in(value_bytes),
                numbers_from_differences(value_bytes) matches Some((numbers, _)) && numbers
                    == all,
                start + count <= usize::MAX,
                before.max_level > 0 ==> count_set_bits(
                    before.marks.values(),
                    done as int,
                    count as nat,
                ) == count,
                start + count <= all.len(),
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
            let number = cursor.read_number_at(bytes, start + i)?;
            let key = number as i32;
            let mut end = i + 1;
            while end < count
                invariant
                    i < end <= count,
                    start + count <= all.len(),
                    value_bytes == bytes@,
                    cursor.is_in(value_bytes),
                    numbers_from_differences(value_bytes) matches Some((numbers, _)) && numbers
                        == all,
                    start + count <= usize::MAX,
                    forall|k: int| i <= k < end ==> #[trigger] all[start + k] as u32 == number,
                decreases count - end,
            {
                let next = cursor.read_number_at(bytes, start + end)?;
                if next != number {
                    break ;
                }
                end += 1;
            }
            let is_allowed = filter.has_far_key(key);
            proof {
                assert(filter.has(key as int) == (keys@)(key as int));
                assert forall|k: int| i <= k < end implies (passes@)(#[trigger] rows@[k])
                    == is_allowed && before.value(done + k) == Some(
                    Value::Integer(key as int),
                ) by {
                    before.next_row_has_number(k, count as int, all);
                    assert(all[start + k] as u32 == number);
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
        Ok(Ghost(indexes))
    }

    /// Where each of the next `count` rows has a key, the row after the next `k` passes if
    /// `filter` has the key that the number at its place is.
    proof fn next_row_passes_by_its_number(
        &self,
        k: int,
        count: int,
        numbers: Seq<u64>,
        filter: AllowedKeys,
        keys: KeySet,
        rows: Seq<Row>,
        passes: spec_fn(Row) -> bool,
    )
        requires
            self.is_valid(),
            self.values is Differences,
            numbers_from_differences(buffer_bytes(self.value_bytes)) matches Some((all, _)) && all
                == numbers,
            0 <= k < count,
            self.done + count <= self.row_count,
            self.values_done + count <= numbers.len(),
            self.max_level > 0 ==> count_set_bits(
                self.marks.values(),
                self.done as int,
                count as nat,
            ) == count,
            filter.are_keys(keys),
            self.value(self.done + k) matches Some(value) ==> passes(rows[k]) == is_allowed_key(
                keys,
                value,
            ),
        ensures
            passes(rows[k]) == filter.has(number_key(numbers[self.values_done + k])),
    {
        self.next_row_has_number(k, count, numbers);
        let key = numbers[self.values_done + k] as u32 as i32;
        assert(filter.has(key as int) == keys(key as int));
    }

    /// Collects the positions of the `count` rows from `done` on whose key is allowed, and their
    /// keys, in a page whose keys were stored as differences and where each of these rows has
    /// one: the first of them has the number at `start` of the page. `page` is the page as it
    /// was before `cursor` went on. The keys are tested a part of the page at a time, as soon
    /// as the part was read.
    fn find_rows_in_parts(
        cursor: &mut DifferenceCursor,
        bytes: &[u8],
        done: usize,
        start: usize,
        count: usize,
        filter: &AllowedKeys,
        first: usize,
        positions: &mut Vec<u32>,
        found: &mut Vec<i32>,
        page: Ghost<Self>,
        keys: Ghost<KeySet>,
        rows: Ghost<Seq<Row>>,
        passes: Ghost<spec_fn(Row) -> bool>,
    ) -> (result: Result<Ghost<Seq<u32>>, UnaryError>)
        requires
            old(cursor).is_in(bytes@),
            page@.is_valid(),
            page@.values is Differences,
            page@.done == done,
            page@.values_done == start,
            done + count <= page@.row_count,
            bytes@ == buffer_bytes(page@.value_bytes),
            numbers_from_differences(bytes@) matches Some((numbers, _)) && start + count
                <= numbers.len(),
            page@.max_level > 0 ==> count_set_bits(page@.marks.values(), done as int, count as nat)
                == count,
            start + count <= usize::MAX,
            filter.are_keys(keys@),
            first + count <= u32::MAX,
            count == rows@.len(),
            old(positions).len() == 0,
            old(found).len() == 0,
            forall|k: int|
                0 <= k < count ==> (page@.value(done + k) matches Some(value) ==> (passes@)(
                    #[trigger] rows@[k],
                ) == is_allowed_key(keys@, value)),
        ensures
            result matches Ok(indexes) ==> {
                &&& final(cursor).is_in(bytes@)
                &&& are_at(final(positions)@, indexes@, first as int)
                &&& are_passing_positions(indexes@, rows@, passes@, count as int)
                &&& final(positions).len() <= count
                &&& final(found).len() == indexes@.len()
                &&& forall|a: int|
                    0 <= a < indexes@.len() ==> page@.value(done + indexes@[a]) == Some(
                        Value::Integer(#[trigger] final(found)[a] as int),
                    )
            },
    {
        hide(value_in_page);
        hide(encoded_value);
        let ghost before = page@;
        let ghost value_bytes = bytes@;
        let ghost all = numbers_from_differences(value_bytes)->Some_0.0;
        let ghost mut indexes = Seq::<u32>::empty();
        let mut part_positions = [0u32; KEYS_AT_ONCE];
        let mut part_keys = [0i32; KEYS_AT_ONCE];
        let mut i: usize = 0;
        while i < count
            invariant
                cursor.is_in(value_bytes),
                before.is_valid(),
                before.values is Differences,
                before.done == done,
                before.values_done == start,
                done + count <= before.row_count,
                value_bytes == buffer_bytes(before.value_bytes),
                value_bytes == bytes@,
                numbers_from_differences(value_bytes) matches Some((numbers, _)) && numbers == all,
                before.max_level > 0 ==> count_set_bits(
                    before.marks.values(),
                    done as int,
                    count as nat,
                ) == count,
                start + count <= all.len(),
                start + count <= usize::MAX,
                filter.are_keys(keys@),
                first + count <= u32::MAX,
                i <= count == rows@.len(),
                forall|k: int|
                    0 <= k < count ==> (before.value(done + k) matches Some(value) ==> (passes@)(
                        #[trigger] rows@[k],
                    ) == is_allowed_key(keys@, value)),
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
            cursor.keep_number_at(bytes, start + i)?;
            let kept = cursor.find_kept_from(start + i, Ghost(value_bytes));
            let left = count - i;
            let most = if left < KEYS_AT_ONCE {
                left
            } else {
                KEYS_AT_ONCE
            };
            let part = if kept.len() < most {
                kept.len()
            } else {
                most
            };
            let read = slice_subrange(kept, 0, part);
            proof {
                assert forall|j: int| 0 <= j < part implies (passes@)(#[trigger] rows@[i + j])
                    == filter.has(read[j] as i32 as int) by {
                    before.next_row_passes_by_its_number(
                        i + j,
                        count as int,
                        all,
                        *filter,
                        keys@,
                        rows@,
                        passes@,
                    );
                    assert(read[j] == all[start + i + j] as u32);
                }
            }
            let (listed, added) = list_rows_with_allowed_keys(
                read,
                filter,
                (first + i) as u32,
                &mut part_positions,
                &mut part_keys,
                Ghost(i as int),
                Ghost(indexes),
                rows,
                passes,
            );
            let ghost positions_before = positions@;
            let ghost found_before = found@;
            let ghost indexes_before = indexes;
            let listed_positions: &[u32] = &part_positions;
            let listed_keys: &[i32] = &part_keys;
            positions.extend_from_slice(slice_subrange(listed_positions, 0, listed));
            found.extend_from_slice(slice_subrange(listed_keys, 0, listed));
            proof {
                indexes = indexes + added@;
                assert forall|a: int| 0 <= a < indexes.len() implies positions[a] == first
                    + #[trigger] indexes[a] by {
                    if a < indexes_before.len() {
                        assert(positions[a] == positions_before[a]);
                        assert(indexes[a] == indexes_before[a]);
                    } else {
                        let k = a - indexes_before.len();
                        assert(indexes[a] == added@[k]);
                        assert(positions[a] == part_positions[k]);
                    }
                }
                assert forall|a: int| 0 <= a < indexes.len() implies before.value(
                    done + indexes[a],
                ) == Some(Value::Integer(#[trigger] found[a] as int)) by {
                    if a < indexes_before.len() {
                        assert(found[a] == found_before[a]);
                        assert(indexes[a] == indexes_before[a]);
                    } else {
                        let k = a - indexes_before.len();
                        let j = added@[k] - i;
                        assert(indexes[a] == added@[k]);
                        assert(found[a] == part_keys[k]);
                        before.next_row_has_number(i + j, count as int, all);
                        assert(read[j] == all[start + i + j] as u32);
                    }
                }
            }
            i += part;
        }
        Ok(Ghost(indexes))
    }
}

/// No other page has the row.
pub proof fn a_page_has_the_value(stored: StoredColumn<'_>, i: int, position: int)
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

/// Collects the positions of the next `count` rows of the open page whose key is allowed, and
/// their keys. The first of the rows is at `first` of its row group.
fn find_rows_in_open_page(
    kept: &mut KeptKeys,
    allocator: &mut SlabAllocator,
    filter: &AllowedKeys,
    first: usize,
    count: usize,
    positions: &mut Vec<u32>,
    found: &mut Vec<i32>,
    keys: Ghost<KeySet>,
    rows: Ghost<Seq<Row>>,
    passes: Ghost<spec_fn(Row) -> bool>,
) -> (result: Result<Ghost<Seq<u32>>, UnaryError>)
    requires
        old(kept).is_valid(keys@),
        old(kept).open matches Some(open) && open.done + count <= open.row_count && forall|k: int|
            0 <= k < count ==> (open.value(open.done + k) matches Some(value) ==> (passes@)(
                #[trigger] rows@[k],
            ) == is_allowed_key(keys@, value)),
        filter.are_keys(keys@),
        first + count <= u32::MAX,
        count == rows@.len(),
        old(positions).len() == 0,
        old(found).len() == 0,
    ensures
        result matches Ok(indexes) ==> {
            let open = old(kept).open->Some_0;
            &&& final(kept).is_valid(keys@)
            &&& are_at(final(positions)@, indexes@, first as int)
            &&& are_passing_positions(indexes@, rows@, passes@, count as int)
            &&& final(positions).len() <= count
            &&& final(found).len() == indexes@.len()
            &&& forall|a: int|
                0 <= a < indexes@.len() ==> open.value(open.done + indexes@[a]) == Some(
                    Value::Integer(#[trigger] final(found)[a] as int),
                )
        },
{
    hide(value_in_page);
    hide(encoded_value);
    let Some(open) = &mut kept.open else {
        return Err(create_error("a page was not opened"));
    };
    let is_dictionary = match &open.values {
        KeyValues::Positions(_) => true,
        KeyValues::Differences(_) => false,
    };
    if is_dictionary {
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
        )
    } else {
        open.find_rows_with_allowed_numbers(count, filter, first, positions, found, keys, rows, passes)
    }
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
    let ghost before = kept.open->Some_0;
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
    let indexes = find_rows_in_open_page(
        kept,
        allocator,
        filter,
        first,
        count,
        positions,
        found,
        keys,
        rows,
        passes,
    )?;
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
