//! A table that finds a small number by a key without searching, from little memory. It has a
//! bit for every key from the smallest to the largest, and the numbers of the keys that have
//! one side by side. A lookup that is asked for many keys that it does not have, or whose keys
//! are few and far apart, stays in the cache with it. No two entries may have the same key.

use super::key_table::{
    KeyEntry, MAX_PLACE_COUNT, find_key_range, has_entry, has_no_entry, have_different_keys,
    have_numbers,
};
use super::page_level_counts::{count_ones_below, has_bit, is_bit_set, ones_below};
use dispatch::UnaryError;
use sql_semantics::pipeline::operator::create_error;
use vstd::bits::lemma_u64_shr_is_div;
use vstd::prelude::*;

verus! {

pub struct CompactKeyTable {
    /// The key of the first place.
    first_key: i64,
    /// A bit for each place, 32 places in a word: whether an entry has the key of the place.
    marks: Vec<u32>,
    /// For each word of the marks, how many places of the words before it have an entry.
    counts: Vec<u32>,
    /// The numbers of the places that have an entry, in the order of the places.
    numbers: Vec<u16>,
}

/// Whether a place has a mark: the bit of the place is set.
pub open spec fn has_mark(marks: Seq<u32>, place: int) -> bool {
    0 <= place && place / 32 < marks.len() && is_bit_set(marks[place / 32], (place % 32) as nat)
}

/// Where the number of a place with a mark is: as many numbers are before it as places with a
/// mark are before the place.
pub open spec fn rank_of(marks: Seq<u32>, counts: Seq<u32>, place: int) -> int {
    counts[place / 32] + ones_below(marks[place / 32], (place % 32) as nat)
}

/// Whether an entry before `end` has the key of a place.
pub open spec fn has_key_at(entries: Seq<KeyEntry>, end: int, first_key: i64, place: int) -> bool {
    exists|j: int| 0 <= j < end && (#[trigger] entries[j]).key - first_key == place
}

/// A bit is set if the number, shifted down by that many bits, is odd.
proof fn bit_is_found_by_shifting(bits: u32, j: u32)
    requires
        j < 32,
    ensures
        is_bit_set(bits, j as nat) == (((bits as u64) >> (j as u64)) & 1 == 1),
{
    let shifted = (bits as u64) >> (j as u64);
    lemma_u64_shr_is_div(bits as u64, j as u64);
    assert(shifted & 1 == shifted % 2) by (bit_vector);
}

/// No bit of zero is set.
proof fn no_bit_of_zero_is_set(j: u32)
    requires
        j < 32,
    ensures
        !is_bit_set(0, j as nat),
{
    bit_is_found_by_shifting(0, j);
    let wide = j as u64;
    assert((0u64 >> wide) & 1 == 0) by (bit_vector);
}

/// Setting one bit sets that bit and leaves every other bit as it is.
proof fn one_more_bit_is_set(bits: u32, bit: u32, other: u32)
    requires
        bit < 32,
        other < 32,
    ensures
        is_bit_set(bits | (1u32 << bit), other as nat) == (other == bit || is_bit_set(
            bits,
            other as nat,
        )),
{
    let more = bits | (1u32 << bit);
    bit_is_found_by_shifting(bits, other);
    bit_is_found_by_shifting(more, other);
    assert((((more as u64) >> (other as u64)) & 1 == 1) == (other == bit || (((bits as u64) >> (
    other as u64)) & 1 == 1))) by (bit_vector)
        requires
            more == bits | (1u32 << bit),
            bit < 32,
            other < 32,
    ;
}

impl CompactKeyTable {
    /// The number that the table has for a key.
    pub closed spec fn number_of(&self, key: int) -> Option<u16> {
        let place = key - self.first_key;
        if has_mark(self.marks@, place) && place / 32 < self.counts.len() {
            let rank = rank_of(self.marks@, self.counts@, place);
            if rank < self.numbers.len() && self.numbers[rank] > 0 {
                Some(self.numbers[rank])
            } else {
                None
            }
        } else {
            None
        }
    }

    /// Whether the table has for this key what the entries before `end` have.
    pub open spec fn knows(&self, entries: Seq<KeyEntry>, end: int, key: int) -> bool {
        match self.number_of(key) {
            Some(number) => has_entry(entries, end, key, number),
            None => has_no_entry(entries, end, key),
        }
    }

    /// Whether the table has what the entries before `end` have, which all have different
    /// keys.
    pub open spec fn has_entries(&self, entries: Seq<KeyEntry>, end: int) -> bool {
        &&& have_different_keys(entries, end)
        &&& forall|key: int| #[trigger] self.knows(entries, end, key)
    }

    pub open spec fn is_table_of(&self, entries: Seq<KeyEntry>) -> bool {
        self.has_entries(entries, entries.len() as int)
    }

    /// Creates the table of the entries. Fails if two of them have the same key, or if the
    /// keys are too far apart for a table.
    ///
    /// Each key gets the place of its number from how many smaller keys have a mark. That two
    /// keys never get the same place is not proved: the place is checked to be empty when the
    /// number is put there, and the creation fails if it is not, which no entries can cause.
    pub fn create(entries: &Vec<KeyEntry>) -> (result: Result<Self, UnaryError>)
        requires
            have_numbers(entries@),
        ensures
            result matches Ok(table) ==> table.is_table_of(entries@),
    {
        let (first_key, place_count) = match find_key_range(entries) {
            Some((first, last)) => {
                let place_count = last as i128 - first as i128 + 1;
                if place_count > MAX_PLACE_COUNT as i128 {
                    return Err(create_error("the keys are too far apart for a table"));
                }
                (first, place_count as usize)
            },
            None => (0, 0),
        };
        let word_count = place_count / 32 + 1;
        let mut marks: Vec<u32> = Vec::with_capacity(word_count);
        for w in 0..word_count
            invariant
                marks.len() == w,
                forall|v: int| 0 <= v < w ==> #[trigger] marks[v] == 0,
        {
            marks.push(0);
        }
        assert forall|place: int| !#[trigger] has_mark(marks@, place) by {
            if 0 <= place && place / 32 < marks.len() {
                no_bit_of_zero_is_set((place % 32) as u32);
            }
        }
        for i in 0..entries.len()
            invariant
                marks.len() == word_count,
                word_count == place_count / 32 + 1,
                forall|j: int|
                    0 <= j < entries.len() ==> 0 <= (#[trigger] entries[j]).key - first_key
                        < place_count,
                forall|j: int| 0 <= j < i ==> has_mark(marks@, (#[trigger] entries[j]).key - first_key),
                forall|place: int| #[trigger]
                    has_mark(marks@, place) ==> has_key_at(entries@, i as int, first_key, place),
                have_different_keys(entries@, i as int),
        {
            let entry = entries[i];
            let place = (entry.key as i128 - first_key as i128) as usize;
            let (word, bit) = (place / 32, place % 32);
            let ghost before = marks@;
            let bits = marks[word];
            if has_bit(bits, bit) {
                return Err(create_error("two entries of a table have the same key"));
            }
            let more = bits | (1u32 << (bit as u32));
            marks.set(word, more);
            proof {
                assert(!has_mark(before, place as int));
                assert forall|other: int| has_mark(marks@, other) == (other == place || has_mark(
                    before,
                    other,
                )) by {
                    if 0 <= other && other / 32 == word {
                        one_more_bit_is_set(bits, bit as u32, (other % 32) as u32);
                    }
                }
                assert forall|other: int| #[trigger] has_mark(marks@, other) implies has_key_at(
                    entries@,
                    i + 1,
                    first_key,
                    other,
                ) by {
                    if other == place {
                        assert(entries[i as int].key - first_key == other);
                    } else {
                        assert(has_mark(before, other));
                        assert(has_key_at(entries@, i as int, first_key, other));
                        let j = choose|j: int|
                            0 <= j < i && (#[trigger] entries[j]).key - first_key == other;
                        assert(entries[j].key - first_key == other);
                    }
                }
                assert forall|j: int, k: int| 0 <= j < k < i + 1 implies (#[trigger] entries[j]).key != (
                #[trigger] entries[k]).key by {
                    if k == i {
                        assert(has_mark(before, entries[j].key - first_key));
                    }
                }
            }
        }
        let mut counts: Vec<u32> = Vec::with_capacity(word_count);
        let mut marked: u64 = 0;
        for w in 0..word_count
            invariant
                marks.len() == word_count,
                word_count <= MAX_PLACE_COUNT,
                counts.len() == w,
                marked <= 32 * w,
        {
            counts.push(marked as u32);
            marked = marked + count_ones_below(marks[w], 32) as u64;
        }
        let mut numbers: Vec<u16> = Vec::with_capacity(marked as usize);
        for r in 0..marked as usize
            invariant
                numbers.len() == r,
                forall|j: int| 0 <= j < r ==> #[trigger] numbers[j] == 0,
        {
            numbers.push(0);
        }
        let mut table = CompactKeyTable { first_key, marks, counts, numbers };
        let ghost all_marks = table.marks@;
        let ghost all_counts = table.counts@;
        for i in 0..entries.len()
            invariant
                have_numbers(entries@),
                table.first_key == first_key,
                table.marks@ == all_marks,
                table.counts@ == all_counts,
                all_marks.len() == word_count,
                all_counts.len() == word_count,
                word_count == place_count / 32 + 1,
                forall|j: int|
                    0 <= j < entries.len() ==> 0 <= (#[trigger] entries[j]).key - first_key
                        < place_count,
                forall|j: int|
                    0 <= j < entries.len() ==> has_mark(
                        all_marks,
                        (#[trigger] entries[j]).key - first_key,
                    ),
                forall|j: int|
                    0 <= j < i ==> table.number_of((#[trigger] entries[j]).key as int) == Some(
                        entries[j].number,
                    ),
        {
            let entry = entries[i];
            let place = (entry.key as i128 - first_key as i128) as usize;
            let (word, bit) = (place / 32, place % 32);
            let rank = table.counts[word] as u64 + count_ones_below(table.marks[word], bit) as u64;
            if rank >= table.numbers.len() as u64 || table.numbers[rank as usize] != 0 {
                return Err(create_error("two keys of a table have the same place"));
            }
            let ghost before = table;
            table.numbers.set(rank as usize, entry.number);
            proof {
                assert(rank == rank_of(all_marks, all_counts, place as int));
                assert(table.number_of(entry.key as int) == Some(entry.number));
                assert forall|j: int| 0 <= j < i implies table.number_of(
                    (#[trigger] entries[j]).key as int,
                ) == Some(entries[j].number) by {
                    assert(before.number_of(entries[j].key as int) == Some(entries[j].number));
                }
            }
        }
        proof {
            let end = entries.len() as int;
            assert forall|key: int| #[trigger] table.knows(entries@, end, key) by {
                let place = key - first_key;
                if has_mark(all_marks, place) {
                    assert(has_key_at(entries@, end, first_key, place));
                    let j = choose|j: int|
                        0 <= j < end && (#[trigger] entries[j]).key - first_key == place;
                    assert(entries[j].key == key && table.number_of(key) == Some(entries[j].number));
                } else {
                    assert(table.number_of(key) is None);
                    assert forall|j: int| 0 <= j < end implies (#[trigger] entries[j]).key != key by {
                        assert(has_mark(all_marks, entries[j].key - first_key));
                    }
                }
            }
        }
        Ok(table)
    }

    /// The number of a key, or 0 if there is none.
    #[inline(always)]
    pub fn find(&self, key: i64) -> (number: u16)
        ensures
            self.number_of(key as int) == if number > 0 {
                Some(number)
            } else {
                None
            },
    {
        if key < self.first_key {
            return 0;
        }
        let place = (key as i128 - self.first_key as i128) as u64;
        let word = place / 32;
        if word >= self.marks.len() as u64 {
            return 0;
        }
        let word = word as usize;
        let bit = (place % 32) as usize;
        let bits = self.marks[word];
        if !has_bit(bits, bit) || word >= self.counts.len() {
            return 0;
        }
        let rank = self.counts[word] as u64 + count_ones_below(bits, bit) as u64;
        if rank >= self.numbers.len() as u64 {
            return 0;
        }
        self.numbers[rank as usize]
    }
}

/// An entry of a table is found by its key.
pub proof fn entry_is_found(table: CompactKeyTable, entries: Seq<KeyEntry>, j: int)
    requires
        table.is_table_of(entries),
        0 <= j < entries.len(),
        entries[j].number > 0,
    ensures
        table.number_of(entries[j].key as int) == Some(entries[j].number),
{
    let key = entries[j].key as int;
    assert(table.knows(entries, entries.len() as int, key));
    if let Some(number) = table.number_of(key) {
        let k = choose|k: int|
            0 <= k < entries.len() && (#[trigger] entries[k]).key == key && entries[k].number
                == number;
        if k < j {
            assert(entries[k].key != entries[j].key);
        } else if j < k {
            assert(entries[j].key != entries[k].key);
        }
    } else {
        assert(entries[j].key != key);
    }
}

/// The entry that a number was found in.
pub proof fn find_entry_with(table: CompactKeyTable, entries: Seq<KeyEntry>, key: int) -> (j: int)
    requires
        table.is_table_of(entries),
        table.number_of(key) is Some,
    ensures
        0 <= j < entries.len(),
        entries[j].key == key,
        entries[j].number == table.number_of(key)->Some_0,
{
    assert(table.knows(entries, entries.len() as int, key));
    let number = table.number_of(key)->Some_0;
    choose|j: int|
        0 <= j < entries.len() && (#[trigger] entries[j]).key == key && entries[j].number == number
}

/// Two entries with one key are the same entry.
pub proof fn entries_have_their_own_keys(table: CompactKeyTable, entries: Seq<KeyEntry>, j: int, k: int)
    requires
        table.is_table_of(entries),
        0 <= j < entries.len(),
        0 <= k < entries.len(),
        entries[j].key == entries[k].key,
    ensures
        j == k,
{
    if j < k {
        assert(entries[j].key != entries[k].key);
    } else if k < j {
        assert(entries[k].key != entries[j].key);
    }
}

} // verus!
