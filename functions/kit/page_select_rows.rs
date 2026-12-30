//! The step of a plan that reads a table for the rows whose keys are allowed: a scan that
//! decodes only what it needs.
//!
//! A filter is a column of 32-bit whole numbers and the set of keys that it may hold, given as
//! flags over a range of keys (`AllowedKeys`), one bit for each key. The sets are built while the
//! query runs, from everything that another chain sent, so the table is read only once that
//! chain has finished.
//! For each range of rows, `RowSelector::select` reads the column of the first filter for all
//! rows, the column of each later filter only at the rows that are left, and the columns to send
//! only at the rows that passed every filter. NULL is not an allowed key.
//!
//! The column of the first filter is read from its pages as they are stored
//! (`page_key_rows.rs`). So is a column that is read at some rows only, a later filter or a
//! column to send, if it has 32-bit whole numbers, or decimals of at most 18 digits that the
//! file stores as such (`page_sparse_keys.rs`). A column of another type, or one that is stored
//! in a way that those do not read, is read with the reader of the spec library
//! (`page_column_rows.rs`).
//!
//! `select_rows_after` is the chain. It sends exactly the rows of
//! `project(filter(table, the keys are allowed), sent columns)`.
//!
//! A selector can be given a filter of row groups that only leaves out row groups without an
//! allowed key of the first filter (`page_prune_row_groups.rs` makes one from the smallest and
//! the largest allowed key). The ranges of such a row group are not decoded.

use super::page_column_rows::{
    are_in_row_group, are_values_in_rows, find_rows_of_range, read_column_rows,
};
use super::page_key_rows::{KeptKeys, find_rows_with_allowed_keys};
use super::page_ranges::{
    a_row_has_the_values_of_its_position, are_ranges_of, arrived_ranges_are_ranges_of,
    find_positions, has_positions_from, is_range_of, range_rows, read_ranges,
};
use super::page_sparse_keys::{KeptSparseKeys, are_all_kept, can_read_at_rows, read_keys_at_rows};
use arrow_array::{ArrayRef, RecordBatch};
use dispatch::{
    DataFlowDispatcher, OperatorIO, Sender, Unary, UnaryError, UnaryResult, WorkStatus,
    stealable_fifo,
};
use parquet_engine::{DecodeRange, ParquetTable, RowGroupFilter};
use planner::types::Type;
use sql_semantics::examples::read_pages::column_readers::{DecoderMemory, KeptColumn};
use sql_semantics::examples::read_pages::columns::RowsToRead;
use sql_semantics::examples::read_pages::has_rows_of_types;
use sql_semantics::examples::read_pages::ranges::types_of;
use sql_semantics::examples::read_pages::row_groups::request_row_group;
use sql_semantics::examples::scan_table::{pick_from_each, rows_with_columns};
use sql_semantics::facts::arrivals::{
    a_list_is_part_of_all, rows_in, taking_in_and_sending_goes_on,
};
use sql_semantics::facts::projected_rows::{
    fewer_rows_have_fewer_projected, project_each, projecting_each_item_projects_all,
};
use sql_semantics::facts::row_bags::{
    add_passing_position, are_passing_positions, filtering_each_item_filters_all, is_ascending,
    passing_positions_select_filter, rows_at, rows_of_both, rows_of_items, rows_of_lists,
    rows_of_one_item, same_rows_of_each,
};
use sql_semantics::facts::whole_columns::whole_columns_have_their_types;
use sql_semantics::pipeline::batch::{Batch, ColumnValues, pick_columns};
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, have_types, operator_can_send, operators_can_send, sends_types, worker_count,
};
use sql_semantics::pipeline::chain_after::{
    AllSent, can_be_all_sent, chain_after, creates_after, is_before_start,
};
use sql_semantics::pipeline::channels::{Channels, arrives_at_any_worker};
use sql_semantics::pipeline::column::Column;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::new_column::{ColumnBuilder, MAX_NEW_ROWS};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, create_error, is_proved, items_sent,
    items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::scan::parquet_table::{Table, has_readable_columns};
use sql_semantics::scan::row_group_filter::LeavesOutRowGroups;
use sql_semantics::scan::scan_operators::RowsToDecode;
use sql_semantics::scan::stored_pages::{type_in_range, value_in_table};
use sql_semantics::sql::number::wrap_around;
use sql_semantics::sql::operator::{evaluate_each, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::arithmetic::div_mod::lemma_fundamental_div_mod_converse;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// A set of keys: whether each whole number is one of them.
pub type KeySet = spec_fn(int) -> bool;

/// Whether `value` is one of `keys`. NULL is none, and neither is a number that 32 bits do not
/// hold.
pub open spec fn is_allowed_key(keys: KeySet, value: Value) -> bool {
    value matches Value::Integer(key) && i32::MIN <= key <= i32::MAX && keys(key)
}

/// Whether `filter` only leaves out row groups of `table` in which no row holds one of `keys`
/// in `column`.
pub open spec fn leaves_out_only_without_keys(
    filter: RowGroupFilter,
    table: ParquetTable,
    column: int,
    keys: KeySet,
) -> bool {
    forall|row_group: int, i: int|
        0 <= row_group < table.rows_by_row_group().len() && filter.can_leave_out(
            table.row_group(row_group),
        ) && 0 <= i < table.rows_by_row_group()[row_group].len() ==> !is_allowed_key(
            keys,
            (#[trigger] table.rows_by_row_group()[row_group][i])[column],
        )
}

/// Whether the bit of `word` at `place` is set.
pub open spec fn has_bit(word: u64, place: int) -> bool {
    (word >> (place as u64)) & 1u64 == 1u64
}

proof fn zero_has_no_bit(place: int)
    requires
        0 <= place < 64,
    ensures
        !has_bit(0u64, place),
{
    let bit = place as u64;
    assert((0u64 >> bit) & 1u64 == 0u64) by (bit_vector)
        requires
            bit < 64,
    ;
}

/// Setting one bit of a word sets that bit, and leaves the others as they are.
proof fn one_more_bit_is_set(word: u64, place: int, marked: u64)
    requires
        0 <= place < 64,
        marked == word | (1u64 << (place as u64)),
    ensures
        forall|other: int|
            0 <= other < 64 ==> #[trigger] has_bit(marked, other) == (other == place || has_bit(
                word,
                other,
            )),
{
    let bit = place as u64;
    assert forall|other: int| 0 <= other < 64 implies #[trigger] has_bit(marked, other) == (other
        == place || has_bit(word, other)) by {
        let shift = other as u64;
        assert(((marked >> shift) & 1u64 == 1u64) == (shift == bit || (word >> shift) & 1u64
            == 1u64)) by (bit_vector)
            requires
                marked == word | (1u64 << bit),
                bit < 64,
                shift < 64,
        ;
    }
}

/// The most words of flags that can hold a key of 32 bits.
pub const MOST_WORDS_WITH_KEYS: usize = 0x400_0000;

/// One flag for each of some numbers from zero on: the bits of words of 64.
pub struct KeyFlags {
    pub words: Vec<u64>,
}

impl View for KeyFlags {
    type V = Seq<bool>;

    open spec fn view(&self) -> Seq<bool> {
        Seq::new(
            (self.words.len() * 64) as nat,
            |place: int| has_bit(self.words[place / 64], place % 64),
        )
    }
}

impl KeyFlags {
    /// At least `count` flags, of which none is set.
    pub fn create(count: usize) -> (flags: Self)
        ensures
            flags@.len() >= count,
            forall|place: int| 0 <= place < flags@.len() ==> !#[trigger] flags@[place],
    {
        let word_count = count / 64 + 1;
        let mut words: Vec<u64> = Vec::with_capacity(word_count);
        for index in 0..word_count
            invariant
                words.len() == index,
                forall|other: int| 0 <= other < index ==> #[trigger] words[other] == 0u64,
        {
            words.push(0u64);
        }
        let flags = KeyFlags { words };
        proof {
            assert forall|place: int| 0 <= place < flags@.len() implies !#[trigger] flags@[place] by {
                zero_has_no_bit(place % 64);
            }
        }
        flags
    }

    /// Whether the flag at `place` is set. There is none past the last one.
    #[inline(always)]
    pub fn has(&self, place: usize) -> (is_set: bool)
        ensures
            is_set == (place < self@.len() && self@[place as int]),
    {
        let index = place / 64;
        index < self.words.len() && (self.words[index] >> ((place % 64) as u64)) & 1u64 == 1u64
    }

    /// Sets the flag at `place`.
    #[inline(always)]
    pub fn set(&mut self, place: usize)
        requires
            place < old(self)@.len(),
        ensures
            final(self)@ == old(self)@.update(place as int, true),
    {
        let index = place / 64;
        let word = self.words[index];
        let marked = word | (1u64 << ((place % 64) as u64));
        self.words.set(index, marked);
        proof {
            one_more_bit_is_set(word, place as int % 64, marked);
            assert forall|other: int| 0 <= other < self@.len() implies self@[other] == old(
                self,
            )@.update(place as int, true)[other] by {
                if other / 64 == index {
                    assert(has_bit(marked, other % 64) == (other % 64 == place % 64 || has_bit(
                        word,
                        other % 64,
                    )));
                }
            }
            assert(self@ =~= old(self)@.update(place as int, true));
        }
    }

    /// The first flag that is set among those of the first `most_words` words.
    pub fn find_first(&self, most_words: usize) -> (first: Option<usize>)
        requires
            most_words <= MOST_WORDS_WITH_KEYS,
        ensures
            match first {
                Some(place) => {
                    &&& place < self@.len()
                    &&& place < most_words * 64
                    &&& self@[place as int]
                    &&& forall|other: int| 0 <= other < place ==> !#[trigger] self@[other]
                },
                None => forall|other: int|
                    0 <= other < self@.len() && other < most_words * 64 ==> !#[trigger] self@[other],
            },
    {
        let mut index: usize = 0;
        while index < self.words.len() && index < most_words
            invariant
                index <= most_words <= MOST_WORDS_WITH_KEYS,
                index <= self.words.len(),
                forall|other: int| 0 <= other < index * 64 ==> !#[trigger] self@[other],
            decreases most_words - index,
        {
            let word = self.words[index];
            if word != 0 {
                let mut bit: usize = 0;
                while bit < 64
                    invariant
                        bit <= 64,
                        index < self.words.len(),
                        index < most_words <= MOST_WORDS_WITH_KEYS,
                        forall|other: int| 0 <= other < index * 64 + bit ==> !#[trigger] self@[other],
                    decreases 64 - bit,
                {
                    let place = index * 64 + bit;
                    if self.has(place) {
                        return Some(place);
                    }
                    bit += 1;
                }
            } else {
                proof {
                    assert forall|other: int|
                        index * 64 <= other < index * 64 + 64 implies !#[trigger] self@[other] by {
                        zero_has_no_bit(other % 64);
                    }
                }
            }
            index += 1;
        }
        None
    }

    /// The last flag that is set among those of the first `most_words` words.
    pub fn find_last(&self, most_words: usize) -> (last: Option<usize>)
        requires
            most_words <= MOST_WORDS_WITH_KEYS,
        ensures
            match last {
                Some(place) => {
                    &&& place < self@.len()
                    &&& place < most_words * 64
                    &&& self@[place as int]
                    &&& forall|other: int|
                        place < other < self@.len() && other < most_words * 64
                            ==> !#[trigger] self@[other]
                },
                None => forall|other: int|
                    0 <= other < self@.len() && other < most_words * 64 ==> !#[trigger] self@[other],
            },
    {
        let word_count = if self.words.len() < most_words {
            self.words.len()
        } else {
            most_words
        };
        let mut index: usize = word_count;
        while index > 0
            invariant
                index <= word_count <= most_words <= MOST_WORDS_WITH_KEYS,
                word_count <= self.words.len(),
                word_count == self.words.len() || word_count == most_words,
                forall|other: int| index * 64 <= other < word_count * 64 ==> !#[trigger] self@[other],
            decreases index,
        {
            index -= 1;
            let word = self.words[index];
            if word != 0 {
                let mut bit: usize = 64;
                while bit > 0
                    invariant
                        bit <= 64,
                        index < word_count <= most_words <= MOST_WORDS_WITH_KEYS,
                        word_count <= self.words.len(),
                        word_count == self.words.len() || word_count == most_words,
                        forall|other: int|
                            index * 64 + bit <= other < word_count * 64 ==> !#[trigger] self@[other],
                    decreases bit,
                {
                    bit -= 1;
                    let place = index * 64 + bit;
                    if self.has(place) {
                        return Some(place);
                    }
                }
            } else {
                proof {
                    assert forall|other: int|
                        index * 64 <= other < index * 64 + 64 implies !#[trigger] self@[other] by {
                        zero_has_no_bit(other % 64);
                    }
                }
            }
        }
        None
    }

    /// The first flag at `start` or after it that is set, among those of the first `most_words`
    /// words.
    pub fn find_next(&self, start: usize, most_words: usize) -> (next: Option<usize>)
        requires
            most_words <= MOST_WORDS_WITH_KEYS,
        ensures
            match next {
                Some(place) => {
                    &&& start <= place < self@.len()
                    &&& place < most_words * 64
                    &&& self@[place as int]
                    &&& forall|other: int| start <= other < place ==> !#[trigger] self@[other]
                },
                None => forall|other: int|
                    start <= other < self@.len() && other < most_words * 64 ==> !#[trigger] self@[other],
            },
    {
        let word_count = if self.words.len() < most_words {
            self.words.len()
        } else {
            most_words
        };
        let mut place = start;
        while place / 64 < word_count
            invariant
                start <= place,
                word_count <= most_words <= MOST_WORDS_WITH_KEYS,
                word_count <= self.words.len(),
                word_count == self.words.len() || word_count == most_words,
                forall|other: int|
                    start <= other < place && other < word_count * 64 ==> !#[trigger] self@[other],
            decreases word_count * 64 - place,
        {
            let index = place / 64;
            if place % 64 == 0 && self.words[index] == 0 {
                proof {
                    assert forall|other: int| place <= other < place + 64 implies !#[trigger] self@[other] by {
                        zero_has_no_bit(other % 64);
                    }
                }
                place += 64;
            } else {
                if self.has(place) {
                    return Some(place);
                }
                place += 1;
            }
        }
        None
    }

    /// The last flag at `start` or before it that is set.
    pub fn find_previous(&self, start: usize) -> (previous: Option<usize>)
        requires
            start < self@.len(),
        ensures
            match previous {
                Some(place) => {
                    &&& place <= start
                    &&& self@[place as int]
                    &&& forall|other: int| place < other <= start ==> !#[trigger] self@[other]
                },
                None => forall|other: int| 0 <= other <= start ==> !#[trigger] self@[other],
            },
    {
        let mut place = start;
        loop
            invariant
                place <= start < self@.len(),
                forall|other: int| place < other <= start ==> !#[trigger] self@[other],
            decreases place,
        {
            let index = place / 64;
            if place % 64 == 63 && self.words[index] == 0 {
                proof {
                    assert forall|other: int| place - 63 <= other <= place implies !#[trigger] self@[other] by {
                        zero_has_no_bit(other % 64);
                    }
                }
                if place < 64 {
                    return None;
                }
                place -= 64;
            } else {
                if self.has(place) {
                    return Some(place);
                }
                if place == 0 {
                    return None;
                }
                place -= 1;
            }
        }
    }
}

/// A set of keys: those from `first_key` on whose flag is set.
pub struct AllowedKeys {
    pub first_key: i32,
    pub flags: KeyFlags,
    /// One flag for each word of `flags`, set where that word has a flag that is set. These are
    /// 64 times fewer, so they stay in the memory next to the processor where the flags do
    /// not, and a set of few keys that are far from each other has few such words.
    pub words_with_keys: KeyFlags,
    /// The words of `flags`, laid on top of each other every `FOLDED_WORDS` words. A key whose
    /// bit is not set here is not in the set. There are always as many words as this, so
    /// finding one takes no comparison.
    pub folded: Box<[u64; FOLDED_WORDS]>,
    /// Whether the keys are so few that most groups of eight keys have none of them, so that it
    /// pays to test eight at once.
    pub is_sparse: bool,
}

/// How many words the folded flags have: 64 KiB of them.
pub const FOLDED_WORDS: usize = 8192;

/// A word that others were laid on has the bits of each.
proof fn laid_words_keep_their_bits(word: u64, added: u64)
    ensures
        forall|place: int|
            0 <= place < 64 ==> #[trigger] has_bit(word | added, place) == (has_bit(word, place)
                || has_bit(added, place)),
{
    assert forall|place: int| 0 <= place < 64 implies #[trigger] has_bit(word | added, place) == (
    has_bit(word, place) || has_bit(added, place)) by {
        let shift = place as u64;
        assert((((word | added) >> shift) & 1u64 == 1u64) == ((word >> shift) & 1u64 == 1u64 || (
        added >> shift) & 1u64 == 1u64)) by (bit_vector)
            requires
                shift < 64,
        ;
    }
}

/// Whether every bit of the words is set in the word of `folded` that they are laid on.
pub open spec fn has_bits_of(folded: Seq<u64>, words: Seq<u64>, count: int) -> bool {
    forall|word: int, place: int|
        0 <= word < count && 0 <= place < 64 && #[trigger] has_bit(words[word], place) ==> has_bit(
            folded[word % 8192],
            place,
        )
}

/// How many words of flags are folded at most. The keys in more words than this are taken to be
/// so many that they would set about every bit of the folded flags.
const MOST_FOLDED_WORDS: usize = 0x10_0000;

/// Folded flags that are all set, which are right for any words.
fn set_all_folded(Ghost(words): Ghost<Seq<u64>>) -> (folded: Box<[u64; FOLDED_WORDS]>)
    ensures
        has_bits_of(folded@, words, words.len() as int),
{
    proof {
        assert forall|place: int| 0 <= place < 64 implies #[trigger] has_bit(u64::MAX, place) by {
            let shift = place as u64;
            assert((0xffff_ffff_ffff_ffffu64 >> shift) & 1u64 == 1u64) by (bit_vector)
                requires
                    shift < 64,
            ;
        }
    }
    Box::new([u64::MAX; FOLDED_WORDS])
}

/// Lays the words on top of each other.
fn fold_words(words: &Vec<u64>) -> (folded: Box<[u64; FOLDED_WORDS]>)
    ensures
        has_bits_of(folded@, words@, words.len() as int),
{
    let mut folded = Box::new([0u64; FOLDED_WORDS]);
    for word in 0..words.len()
        invariant
            has_bits_of(folded@, words@, word as int),
    {
        let ghost before = folded@;
        let slot = word % FOLDED_WORDS;
        let laid = folded[slot] | words[word];
        proof {
            laid_words_keep_their_bits(folded[slot as int], words[word as int]);
        }
        folded[slot] = laid;
        proof {
            assert forall|earlier: int, place: int|
                0 <= earlier < word + 1 && 0 <= place < 64 && #[trigger] has_bit(
                    words[earlier],
                    place,
                ) implies has_bit(folded@[earlier % 8192], place) by {
                if earlier < word {
                    assert(has_bit(before[earlier % 8192], place));
                }
            }
        }
    }
    folded
}

impl AllowedKeys {
    pub open spec fn has(&self, key: int) -> bool {
        &&& self.first_key <= key < self.first_key + self.flags@.len()
        &&& self.flags@[key - self.first_key]
    }

    /// Whether every word of the flags that has a flag set is marked in `words_with_keys`.
    pub open spec fn marks_words_with_keys(&self) -> bool {
        forall|word: int|
            0 <= word < self.flags.words.len() && (#[trigger] self.flags.words[word]) != 0 ==> word
                < self.words_with_keys@.len() && self.words_with_keys@[word]
    }

    /// Whether every flag that is set is set in the folded flags too.
    pub open spec fn folds_all_flags(&self) -> bool {
        has_bits_of(self.folded@, self.flags.words@, self.flags.words.len() as int)
    }

    /// Whether these are `keys`, as far as 32 bits can tell.
    pub open spec fn are_keys(&self, keys: KeySet) -> bool {
        &&& self.marks_words_with_keys()
        &&& self.folds_all_flags()
        &&& forall|key: i32| #[trigger] self.has(key as int) == keys(key as int)
    }

    /// The set of the keys from `first_key` on whose flag is set in `flags`.
    pub fn create(first_key: i32, flags: KeyFlags) -> (allowed: Self)
        ensures
            allowed.first_key == first_key,
            allowed.flags == flags,
            allowed.marks_words_with_keys(),
            allowed.folds_all_flags(),
    {
        let word_count = flags.words.len();
        let mut words_with_keys = KeyFlags::create(word_count);
        let mut used_words: usize = 0;
        for word in 0..word_count
            invariant
                used_words <= word,
                word_count == flags.words.len(),
                words_with_keys@.len() >= word_count,
                forall|earlier: int|
                    0 <= earlier < word && (#[trigger] flags.words[earlier]) != 0
                        ==> words_with_keys@[earlier],
        {
            if flags.words[word] != 0 {
                words_with_keys.set(word);
                used_words += 1;
            }
        }
        let is_foldable = word_count <= MOST_FOLDED_WORDS;
        let folded = if is_foldable {
            fold_words(&flags.words)
        } else {
            set_all_folded(Ghost(flags.words@))
        };
        // Keys that are anywhere, one in thirty, leave one word in eight without a key.
        let is_sparse = is_foldable && used_words <= word_count - word_count / 8;
        AllowedKeys { first_key, flags, words_with_keys, folded, is_sparse }
    }

    /// The folded word of a key, moved so that the bit of the key is the lowest.
    #[inline(always)]
    fn find_folded_bit(&self, key: u32) -> (moved: u64)
        requires
            self.folds_all_flags(),
        ensures
            self.has(key as i32 as int) ==> moved & 1u64 == 1u64,
    {
        let place = key.wrapping_sub(self.first_key as u32);
        let slot = ((place >> 6) & 8191) as usize;
        let shift = (place & 63) as u64;
        proof {
            assert(place >> 6 == place / 64) by (bit_vector);
            assert((place >> 6) & 8191 == (place / 64) % 8192) by (bit_vector);
            assert(place & 63 == place % 64) by (bit_vector);
            if self.has(key as i32 as int) {
                let first = self.first_key;
                let first_bits = first as u32;
                let number = key as i32;
                assert(key as i64 == if number >= 0 {
                    number as i64
                } else {
                    add(number as i64, 0x1_0000_0000i64)
                }) by (bit_vector)
                    requires
                        number == key as i32,
                ;
                assert(first_bits as i64 == if first >= 0 {
                    first as i64
                } else {
                    add(first as i64, 0x1_0000_0000i64)
                }) by (bit_vector)
                    requires
                        first_bits == first as u32,
                ;
                assert(place as int == number as int - first as int);
                let word = place as int / 64;
                assert(has_bit(self.flags.words[word], place as int % 64));
                assert(has_bit(self.folded@[word % 8192], place as int % 64));
            }
        }
        self.folded[slot] >> shift
    }

    /// Whether the folded flags tell that none of the eight keys from `start` of `keys` on is
    /// in the set. All eight are looked up before the only decision.
    #[inline(always)]
    pub fn has_none_of_eight(&self, keys: &[u32], start: usize) -> (has_none: bool)
        requires
            self.folds_all_flags(),
            start + 8 <= keys.len(),
        ensures
            has_none ==> forall|j: int|
                start <= j < start + 8 ==> !self.has(#[trigger] keys[j] as i32 as int),
    {
        let first = self.find_folded_bit(keys[start]);
        let second = self.find_folded_bit(keys[start + 1]);
        let third = self.find_folded_bit(keys[start + 2]);
        let fourth = self.find_folded_bit(keys[start + 3]);
        let fifth = self.find_folded_bit(keys[start + 4]);
        let sixth = self.find_folded_bit(keys[start + 5]);
        let seventh = self.find_folded_bit(keys[start + 6]);
        let eighth = self.find_folded_bit(keys[start + 7]);
        let any = ((first | second) | (third | fourth)) | ((fifth | sixth) | (seventh | eighth));
        let has_none = any & 1 == 0;
        proof {
            if has_none {
                assert(first & 1 == 0 && second & 1 == 0 && third & 1 == 0 && fourth & 1 == 0
                    && fifth & 1 == 0 && sixth & 1 == 0 && seventh & 1 == 0 && eighth & 1 == 0)
                    by (bit_vector)
                    requires
                        any == ((first | second) | (third | fourth)) | ((fifth | sixth) | (seventh
                            | eighth)),
                        any & 1 == 0,
                ;
            }
        }
        has_none
    }

    /// The same as `has_key`, for a set whose flags do not stay in the memory next to the
    /// processor: the flag of a key is only looked up if its word has a key at all.
    #[inline(always)]
    pub fn has_far_key(&self, key: i32) -> (has: bool)
        requires
            self.marks_words_with_keys(),
        ensures
            has == self.has(key as int),
    {
        let offset = key as i64 - self.first_key as i64;
        if offset < 0 {
            return false;
        }
        let place = offset as usize;
        let word = place / 64;
        if !self.words_with_keys.has(word) {
            proof {
                if word < self.flags.words.len() {
                    assert(self.flags.words[word as int] == 0);
                    zero_has_no_bit(place as int % 64);
                    assert(!self.flags@[place as int]);
                }
            }
            return false;
        }
        self.flags.has(place)
    }

    #[inline(always)]
    pub fn has_key(&self, key: i32) -> (has: bool)
        ensures
            has == self.has(key as int),
    {
        let offset = key as i64 - self.first_key as i64;
        offset >= 0 && self.flags.has(offset as usize)
    }
}

/// Whether `filters` have the sets `key_sets`, one after the other.
pub open spec fn are_filters_of(filters: Seq<AllowedKeys>, key_sets: Seq<KeySet>) -> bool {
    &&& filters.len() == key_sets.len()
    &&& forall|f: int| 0 <= f < filters.len() ==> (#[trigger] filters[f]).are_keys(key_sets[f])
}

/// One number for two keys: `first + second * factor` in 32 bits, which starts over at the
/// smallest number past the largest one. Different pairs can have the same number.
pub open spec fn combine(first: int, second: int, factor: int) -> int {
    wrap_around(
        first + wrap_around(second * factor, i32::MIN as int, i32::MAX as int),
        i32::MIN as int,
        i32::MAX as int,
    )
}

/// The same for two values, which is NULL if one of them is not a number.
pub open spec fn combined_value(first: Value, second: Value, factor: int) -> Value {
    match (first, second) {
        (Value::Integer(first), Value::Integer(second)) => Value::Integer(
            combine(first, second, factor),
        ),
        _ => Value::Null,
    }
}

#[inline(always)]
fn combine_keys(first: i32, second: i32, factor: i32) -> (combined: i32)
    ensures
        combined == combine(first as int, second as int, factor as int),
{
    let moved = second.wrapping_mul(factor);
    let combined = first.wrapping_add(moved);
    proof {
        let product = second as int * factor as int;
        number_starts_over(product);
        assert(moved == wrap_around(product, i32::MIN as int, i32::MAX as int));
        number_starts_over(first as int + moved as int);
    }
    combined
}

/// What starting over makes of a number, said with the rest of its division.
proof fn number_starts_over(number: int)
    ensures
        ({
            let rest = number % 0x1_0000_0000;
            wrap_around(number, i32::MIN as int, i32::MAX as int) == if rest > i32::MAX as int {
                rest - 0x1_0000_0000
            } else {
                rest
            }
        }),
{
    let count = 0x1_0000_0000int;
    let (times, rest) = (number / count, number % count);
    let from_smallest = number - i32::MIN as int;
    assert(number == times * count + rest) by (nonlinear_arith)
        requires
            times == number / count,
            rest == number % count,
            count > 0,
    ;
    if rest > i32::MAX as int {
        assert((times + 1) * count == times * count + count) by (nonlinear_arith);
        lemma_fundamental_div_mod_converse(
            from_smallest,
            count,
            times + 1,
            rest - 0x8000_0000,
        );
    } else {
        lemma_fundamental_div_mod_converse(from_smallest, count, times, rest + 0x8000_0000);
    }
}

/// The combined number of the keys at each place of two lists.
fn combine_each(first: &Vec<i32>, second: &Vec<i32>, factor: i32) -> (combined: Vec<i32>)
    requires
        first.len() == second.len(),
    ensures
        combined.len() == first.len(),
        forall|k: int|
            0 <= k < combined.len() ==> #[trigger] combined[k] == combine(
                first[k] as int,
                second[k] as int,
                factor as int,
            ),
{
    let mut combined: Vec<i32> = Vec::with_capacity(first.len());
    for k in 0..first.len()
        invariant
            first.len() == second.len(),
            combined.len() == k,
            forall|j: int|
                0 <= j < k ==> #[trigger] combined[j] == combine(
                    first[j] as int,
                    second[j] as int,
                    factor as int,
                ),
    {
        combined.push(combine_keys(first[k], second[k], factor));
    }
    combined
}

/// A test of the keys that a row holds for two of the filters together: their combined number
/// has to be one of `keys`.
pub ghost struct PairTest {
    /// The two filters.
    pub first: int,
    pub second: int,
    pub factor: int,
    pub keys: KeySet,
}

/// The two filters whose keys are tested together, and the factor of the second one.
#[derive(Clone, Copy)]
pub struct PairOfFilters {
    pub first: usize,
    pub second: usize,
    pub factor: i32,
}

/// Whether `pair` is what `test` needs.
pub open spec fn is_pair_of(pair: Option<PairOfFilters>, test: Option<PairTest>) -> bool {
    match (pair, test) {
        (None, None) => true,
        (Some(pair), Some(test)) => {
            &&& pair.first == test.first
            &&& pair.second == test.second
            &&& pair.factor == test.factor
        },
        _ => false,
    }
}

/// Whether `filters` have the sets of keys of a selection: those of its filters, and then the
/// one of its pair, if it tests one.
pub open spec fn are_filters_for(filters: Seq<AllowedKeys>, selection: Selection) -> bool {
    &&& filters.len() >= selection.key_sets.len()
    &&& forall|f: int|
        0 <= f < selection.key_sets.len() ==> (#[trigger] filters[f]).are_keys(
            selection.key_sets[f],
        )
    &&& selection.pair matches Some(pair) ==> {
        &&& filters.len() == selection.key_sets.len() + 1
        &&& filters[selection.key_sets.len() as int].are_keys(pair.keys)
    }
}

/// Which rows of a table a selective scan sends, and what of them.
pub ghost struct Selection {
    pub table: ParquetTable,
    /// The columns of the table that are read: those of the filters and those that are sent.
    pub columns: Seq<usize>,
    pub column_types: Seq<Type>,
    /// Where the column of each filter is in `columns`. The most selective filter comes first.
    pub filter_columns: Seq<usize>,
    /// The keys that each filter allows.
    pub key_sets: Seq<KeySet>,
    /// Where the columns that are sent are in `columns`.
    pub sent_columns: Seq<usize>,
    /// What the keys for two of the filters have to be together, if anything.
    pub pair: Option<PairTest>,
}

impl Selection {
    pub open spec fn is_valid(self) -> bool {
        &&& self.column_types.len() == self.columns.len()
        &&& self.filter_columns.len() == self.key_sets.len() > 0
        &&& forall|f: int|
            0 <= f < self.filter_columns.len() ==> {
                &&& (#[trigger] self.filter_columns[f]) < self.columns.len()
                &&& self.column_types[self.filter_columns[f] as int] == Type::Int32
            }
        &&& self.sent_columns.len() > 0
        &&& forall|s: int|
            0 <= s < self.sent_columns.len() ==> (#[trigger] self.sent_columns[s])
                < self.columns.len()
        &&& self.pair matches Some(pair) ==> {
            &&& 0 <= pair.first < self.key_sets.len()
            &&& 0 <= pair.second < self.key_sets.len()
        }
    }

    /// Whether the keys of a row for the two filters of the pair are allowed together.
    pub open spec fn passes_pair(self, row: Row) -> bool {
        self.pair matches Some(pair) ==> is_allowed_key(
            pair.keys,
            combined_value(
                row[self.filter_columns[pair.first] as int],
                row[self.filter_columns[pair.second] as int],
                pair.factor,
            ),
        )
    }

    /// Whether a row with `columns` holds allowed keys in the columns of the first `count`
    /// filters.
    pub open spec fn passes_first(self, count: int) -> spec_fn(Row) -> bool {
        |row: Row|
            forall|f: int|
                0 <= f < count ==> is_allowed_key(
                    #[trigger] self.key_sets[f],
                    row[self.filter_columns[f] as int],
                )
    }

    /// Whether a row with `columns` holds an allowed key in the column of every filter, and
    /// allowed keys for the pair.
    pub open spec fn passes(self) -> spec_fn(Row) -> bool {
        |row: Row|
            (self.passes_first(self.key_sets.len() as int))(row) && self.passes_pair(row)
    }

    /// Whether no row of a row group holds an allowed key of filter `f`.
    pub open spec fn holds_no_key_of(self, row_group: int, f: int) -> bool {
        let column = self.columns[self.filter_columns[f] as int] as int;
        forall|i: int|
            0 <= i < self.table.rows_by_row_group()[row_group].len() ==> !is_allowed_key(
                self.key_sets[f],
                (#[trigger] self.table.rows_by_row_group()[row_group][i])[column],
            )
    }

    /// Whether one of the filters allows no key that a row of the row group holds: no row of
    /// such a row group passes.
    pub open spec fn holds_no_key_of_a_filter(self, row_group: int) -> bool {
        exists|f: int| 0 <= f < self.key_sets.len() && #[trigger] self.holds_no_key_of(row_group, f)
    }

    /// Whether `pruning` only leaves out row groups without an allowed key of one of the
    /// filters.
    pub open spec fn can_prune_with(self, pruning: Option<RowGroupFilter>) -> bool {
        pruning matches Some(filter) ==> forall|row_group: int|
            0 <= row_group < self.table.rows_by_row_group().len() && #[trigger] filter.can_leave_out(
                self.table.row_group(row_group),
            ) ==> self.holds_no_key_of_a_filter(row_group)
    }

    /// The types of the columns that are sent.
    pub open spec fn sent_types(self) -> Seq<Type> {
        pick_columns(self.column_types, self.sent_columns)
    }

    /// The rows that are sent of a list of rows with `columns`.
    pub open spec fn selected_of(self, rows: Rows) -> Rows {
        project(rows.filter(self.passes()), read_columns(self.sent_columns))
    }

    /// The rows that are sent of a range.
    pub open spec fn selected_rows(self) -> spec_fn(DecodeRange) -> Rows {
        |range: DecodeRange| self.selected_of(range.requested_rows().to_multiset())
    }
}

/// A filter of row groups that only leaves out those without a key of the first filter can be
/// pruned with.
pub proof fn the_first_filter_can_prune(selection: Selection, filter: RowGroupFilter)
    requires
        selection.is_valid(),
        leaves_out_only_without_keys(
            filter,
            selection.table,
            selection.columns[selection.filter_columns[0] as int] as int,
            selection.key_sets[0],
        ),
    ensures
        selection.can_prune_with(Some(filter)),
{
    assert forall|row_group: int|
        0 <= row_group < selection.table.rows_by_row_group().len() && #[trigger] filter.can_leave_out(
            selection.table.row_group(row_group),
        ) implies selection.holds_no_key_of_a_filter(row_group) by {
        assert(selection.holds_no_key_of(row_group, 0));
    }
}

/// Whether `batch` has the rows that are sent of `range`: none means that there are none.
pub open spec fn is_selection_of(
    batch: Option<RecordBatch>,
    range: DecodeRange,
    selection: Selection,
) -> bool {
    match batch {
        Some(batch) => {
            &&& batch.column_types() == selection.sent_types()
            &&& batch.rows().to_multiset() == selection.selected_rows()(range)
        },
        None => selection.selected_rows()(range) == Multiset::<Row>::empty(),
    }
}

/// Whether `positions` are the positions in a row group of the rows at `indexes` of a range
/// that starts at `first`.
pub open spec fn are_at(positions: Seq<u32>, indexes: Seq<u32>, first: int) -> bool {
    &&& positions.len() == indexes.len()
    &&& forall|k: int| 0 <= k < positions.len() ==> #[trigger] positions[k] == first + indexes[k]
}

/// The values of columns of rows are a projection of the rows.
proof fn picked_rows_are_projected(rows: Seq<Row>, columns: Seq<usize>)
    ensures
        pick_from_each(rows, columns).to_multiset() == project(
            rows.to_multiset(),
            read_columns(columns),
        ),
{
    let expressions = read_columns(columns);
    project_each(rows, expressions);
    assert forall|row: Row| #[trigger] evaluate_each(expressions, row) == pick_columns(
        row,
        columns,
    ) by {
        assert(evaluate_each(expressions, row) =~= pick_columns(row, columns));
    }
    assert(rows.map_values(|row: Row| evaluate_each(expressions, row)) =~= pick_from_each(
        rows,
        columns,
    ));
}

/// Nothing is sent of rows of which none passes.
proof fn no_passing_rows_select_none(rows: Seq<Row>, selection: Selection)
    requires
        rows.len() <= u32::MAX,
        forall|i: int| 0 <= i < rows.len() ==> !(selection.passes())(#[trigger] rows[i]),
    ensures
        selection.selected_of(rows.to_multiset()) == Multiset::<Row>::empty(),
{
    let none = Seq::<u32>::empty();
    passing_positions_select_filter(none, rows, selection.passes());
    assert(rows_at(rows, none) =~= Seq::<Row>::empty());
    assert(rows.to_multiset().filter(selection.passes()) =~= Multiset::<Row>::empty());
    assert(project(Multiset::<Row>::empty(), read_columns(selection.sent_columns))
        =~= Multiset::<Row>::empty());
}

/// Whether `found` are the keys that `values` has at `places`.
pub open spec fn are_keys_at(found: Seq<i32>, values: Seq<Value>, places: Seq<u32>) -> bool {
    &&& found.len() == places.len()
    &&& forall|a: int|
        0 <= a < found.len() ==> values[places[a] as int] == Value::Integer(
            #[trigger] found[a] as int,
        )
}

/// The most words of flags that stay in the memory next to the processor while a column is
/// read. With more, looking up the flag of a key is what takes the time.
pub const MOST_WORDS_AT_HAND: usize = 0x8000;

/// Collects the positions of the rows whose key is allowed, and their keys, where `values` has
/// the key of each row of a range that starts at `first` of its row group.
fn find_allowed_rows(
    values: &ArrayRef,
    count: usize,
    filter: &AllowedKeys,
    first: usize,
    positions: &mut Vec<u32>,
    found: &mut Vec<i32>,
    keys: Ghost<KeySet>,
    rows: Ghost<Seq<Row>>,
    passes: Ghost<spec_fn(Row) -> bool>,
) -> (indexes: Ghost<Seq<u32>>)
    requires
        values.column_type() == Type::Int32,
        count == values.values().len() == rows@.len(),
        first + count <= u32::MAX,
        filter.are_keys(keys@),
        old(positions).len() == 0,
        old(found).len() == 0,
        forall|i: int|
            0 <= i < count ==> passes@(#[trigger] rows@[i]) == is_allowed_key(
                keys@,
                values.values()[i],
            ),
    ensures
        are_at(final(positions)@, indexes@, first as int),
        are_passing_positions(indexes@, rows@, passes@, count as int),
        are_keys_at(final(found)@, values.values(), indexes@),
        final(positions).len() <= count,
{
    let column = Column::<i32>::new(values);
    let numbers = column.as_slice();
    let ghost mut indexes = Seq::<u32>::empty();
    let mut i: usize = 0;
    if filter.flags.words.len() > MOST_WORDS_AT_HAND {
        // Rows with the same key often follow each other, so the flag of a key is looked up
        // once for each run of them. Finding the end of a run does not wait for that flag, so
        // the flags of the next runs are already being fetched from memory by then.
        while i < numbers.len()
            invariant
                i <= count == column@.len() == values.values().len() == rows@.len(),
                first + count <= u32::MAX,
                filter.are_keys(keys@),
                forall|row: int|
                    0 <= row < count ==> #[trigger] values.values()[row] == value_or_null(
                        column@[row],
                    ),
                forall|i: int|
                    0 <= i < count ==> passes@(#[trigger] rows@[i]) == is_allowed_key(
                        keys@,
                        values.values()[i],
                    ),
                are_at(positions@, indexes, first as int),
                are_passing_positions(indexes, rows@, passes@, i as int),
                are_keys_at(found@, values.values(), indexes),
                positions.len() <= i,
                numbers.len() == count,
                forall|row: int|
                    0 <= row < count && column@[row] is Some ==> #[trigger] numbers[row]
                        == column@[row]->Some_0,
            decreases count - i,
        {
            let key = numbers[i];
            let mut end = i + 1;
            while end < numbers.len() && numbers[end] == key
                invariant
                    i < end <= count == numbers.len(),
                    forall|row: int| i <= row < end ==> #[trigger] numbers[row] == key,
                decreases count - end,
            {
                end += 1;
            }
            if filter.has_far_key(key) {
                while i < end
                    invariant
                        i <= end <= count == column@.len() == values.values().len() == rows@.len(),
                        first + count <= u32::MAX,
                        filter.are_keys(keys@),
                        filter.has(key as int),
                        forall|row: int| i <= row < end ==> #[trigger] numbers[row] == key,
                        forall|row: int|
                            0 <= row < count ==> #[trigger] values.values()[row] == value_or_null(
                                column@[row],
                            ),
                        forall|i: int|
                            0 <= i < count ==> passes@(#[trigger] rows@[i]) == is_allowed_key(
                                keys@,
                                values.values()[i],
                            ),
                        are_at(positions@, indexes, first as int),
                        are_passing_positions(indexes, rows@, passes@, i as int),
                        are_keys_at(found@, values.values(), indexes),
                        positions.len() <= i,
                        numbers.len() == count,
                        forall|row: int|
                            0 <= row < count && column@[row] is Some ==> #[trigger] numbers[row]
                                == column@[row]->Some_0,
                    decreases end - i,
                {
                    // Where the column is NULL, the slice has any number, so the key only counts
                    // if the row has a value.
                    let is_allowed = column.read(i as u32).is_some();
                    proof {
                        assert(values.values()[i as int] == value_or_null(column@[i as int]));
                        assert(numbers[i as int] == key);
                        assert(is_allowed == passes@(rows@[i as int]));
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
            } else {
                proof {
                    assert forall|row: int| i <= row < end implies !passes@(#[trigger] rows@[row]) by {
                        assert(values.values()[row] == value_or_null(column@[row]));
                        assert(numbers[row] == key);
                        assert(!filter.has(key as int));
                    }
                }
                i = end;
            }
        }
    } else {
        while i < numbers.len()
            invariant
                i <= count == column@.len() == values.values().len() == rows@.len(),
                first + count <= u32::MAX,
                filter.are_keys(keys@),
                forall|row: int|
                    0 <= row < count ==> #[trigger] values.values()[row] == value_or_null(
                        column@[row],
                    ),
                forall|i: int|
                    0 <= i < count ==> passes@(#[trigger] rows@[i]) == is_allowed_key(
                        keys@,
                        values.values()[i],
                    ),
                are_at(positions@, indexes, first as int),
                are_passing_positions(indexes, rows@, passes@, i as int),
                are_keys_at(found@, values.values(), indexes),
                positions.len() <= i,
                numbers.len() == count,
                forall|row: int|
                    0 <= row < count && column@[row] is Some ==> #[trigger] numbers[row]
                        == column@[row]->Some_0,
            decreases count - i,
        {
            let key = numbers[i];
            // Where the column is NULL, the slice has any number, so a key that is allowed
            // only counts if the row has a value.
            let is_allowed = filter.has_key(key) && column.read(i as u32).is_some();
            proof {
                assert(values.values()[i as int] == value_or_null(column@[i as int]));
                assert(is_allowed == passes@(rows@[i as int]));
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
    Ghost(indexes)
}

/// Keeps the positions of the rows whose key is allowed, where `values` has the key of the row
/// at each of `positions`. It collects the keys of these rows in `found`, and where each of
/// them was among the positions in `sources`.
fn keep_allowed_rows(
    values: &ArrayRef,
    filter: &AllowedKeys,
    first: usize,
    positions: &mut Vec<u32>,
    sources: &mut Vec<u32>,
    found: &mut Vec<i32>,
    keys: Ghost<KeySet>,
    indexes: Ghost<Seq<u32>>,
    rows: Ghost<Seq<Row>>,
    passes_before: Ghost<spec_fn(Row) -> bool>,
    passes: Ghost<spec_fn(Row) -> bool>,
) -> (kept: Ghost<Seq<u32>>)
    requires
        values.column_type() == Type::Int32,
        values.values().len() == old(positions).len() <= u32::MAX,
        rows@.len() <= u32::MAX,
        filter.are_keys(keys@),
        old(sources).len() == 0,
        old(found).len() == 0,
        are_at(old(positions)@, indexes@, first as int),
        are_passing_positions(indexes@, rows@, passes_before@, rows@.len() as int),
        forall|k: int|
            0 <= k < indexes@.len() ==> passes@(rows@[#[trigger] indexes@[k] as int])
                == is_allowed_key(keys@, values.values()[k]),
        forall|row: Row| #[trigger] passes@(row) ==> passes_before@(row),
    ensures
        are_at(final(positions)@, kept@, first as int),
        are_passing_positions(kept@, rows@, passes@, rows@.len() as int),
        final(positions).len() <= old(positions).len(),
        final(sources).len() == kept@.len(),
        forall|a: int|
            0 <= a < kept@.len() ==> (#[trigger] final(sources)[a]) < indexes@.len() && kept@[a]
                == indexes@[final(sources)[a] as int],
        are_keys_at(final(found)@, values.values(), final(sources)@),
{
    let column = Column::<i32>::new(values);
    let numbers = column.as_slice();
    let count = positions.len();
    let ghost before = positions@;
    let ghost mut kept = Seq::<u32>::empty();
    let mut kept_count: usize = 0;
    let mut k: usize = 0;
    while k < count
        invariant
            kept_count == kept.len() <= k <= count == positions.len() == indexes@.len(),
            count == column@.len() == values.values().len() <= u32::MAX,
            rows@.len() <= u32::MAX,
            filter.are_keys(keys@),
            before == old(positions)@,
            are_at(before, indexes@, first as int),
            are_passing_positions(indexes@, rows@, passes_before@, rows@.len() as int),
            forall|row: int|
                0 <= row < count ==> #[trigger] values.values()[row] == value_or_null(column@[row]),
            forall|k: int|
                0 <= k < indexes@.len() ==> passes@(rows@[#[trigger] indexes@[k] as int])
                    == is_allowed_key(keys@, values.values()[k]),
            forall|a: int| 0 <= a < kept_count ==> #[trigger] positions[a] == first + kept[a],
            forall|j: int| k <= j < count ==> #[trigger] positions[j] == before[j],
            is_ascending(kept),
            forall|a: int|
                0 <= a < kept.len() ==> (#[trigger] kept[a]) < rows@.len() && passes@(
                    rows@[kept[a] as int],
                ),
            forall|a: int, j: int|
                0 <= a < kept.len() && k <= j < count ==> #[trigger] kept[a] < #[trigger] indexes@[j],
            forall|j: int|
                0 <= j < k && passes@(rows@[#[trigger] indexes@[j] as int]) ==> kept.contains(
                    indexes@[j],
                ),
            sources.len() == kept_count,
            forall|a: int|
                0 <= a < kept_count ==> (#[trigger] sources[a]) < k && kept[a]
                    == indexes@[sources[a] as int],
            are_keys_at(found@, values.values(), sources@),
            numbers.len() == count,
            forall|row: int|
                0 <= row < count && column@[row] is Some ==> #[trigger] numbers[row]
                    == column@[row]->Some_0,
        decreases count - k,
    {
        let key = numbers[k];
        let is_allowed = filter.has_key(key) && column.read(k as u32).is_some();
        proof {
            assert(values.values()[k as int] == value_or_null(column@[k as int]));
            assert(is_allowed == is_allowed_key(keys@, values.values()[k as int]));
            assert(passes@(rows@[indexes@[k as int] as int]) == is_allowed_key(
                keys@,
                values.values()[k as int],
            ));
        }
        if is_allowed {
            let position = positions[k];
            positions.set(kept_count, position);
            sources.push(k as u32);
            found.push(key);
            proof {
                let index = indexes@[k as int];
                let longer = kept.push(index);
                assert forall|j: int|
                    0 <= j < k + 1 && passes@(
                        rows@[#[trigger] indexes@[j] as int],
                    ) implies longer.contains(indexes@[j]) by {
                    if j == k {
                        assert(longer[kept.len() as int] == index);
                    } else {
                        let a = choose|a: int| 0 <= a < kept.len() && kept[a] == indexes@[j];
                        assert(longer[a] == indexes@[j]);
                    }
                }
                assert forall|a: int, j: int| 0 <= a < longer.len() && k + 1 <= j < count implies
                    #[trigger] longer[a] < #[trigger] indexes@[j] by {
                    assert(indexes@[k as int] < indexes@[j]);
                }
                kept = longer;
            }
            kept_count += 1;
        }
        k += 1;
    }
    positions.truncate(kept_count);
    proof {
        assert forall|position: u32|
            position < rows@.len() && #[trigger] passes@(rows@[position as int]) implies kept.contains(
            position,
        ) by {
            assert(passes_before@(rows@[position as int]));
            let j = choose|j: int| 0 <= j < indexes@.len() && indexes@[j] == position;
            assert(passes@(rows@[indexes@[j] as int]));
        }
    }
    Ghost(kept)
}

/// The keys at `sources` of `keys`.
fn pick_keys(keys: &Vec<i32>, sources: &Vec<u32>) -> (picked: Vec<i32>)
    requires
        forall|a: int| 0 <= a < sources.len() ==> (#[trigger] sources[a]) < keys.len(),
    ensures
        picked.len() == sources.len(),
        forall|a: int| 0 <= a < picked.len() ==> #[trigger] picked[a] == keys[sources[a] as int],
{
    let mut picked: Vec<i32> = Vec::with_capacity(sources.len());
    for a in 0..sources.len()
        invariant
            picked.len() == a,
            forall|a: int| 0 <= a < sources.len() ==> (#[trigger] sources[a]) < keys.len(),
            forall|b: int| 0 <= b < a ==> #[trigger] picked[b] == keys[sources[b] as int],
    {
        picked.push(keys[sources[a] as usize]);
    }
    picked
}

/// A column with `keys` as its values.
fn create_key_column(allocator: &mut SlabAllocator, keys: &Vec<i32>) -> (result: Result<
    ArrayRef,
    UnaryError,
>)
    requires
        keys.len() <= MAX_NEW_ROWS,
    ensures
        result matches Ok(column) ==> {
            &&& column.column_type() == Type::Int32
            &&& column.values().len() == keys.len()
            &&& forall|a: int|
                0 <= a < keys.len() ==> #[trigger] column.values()[a] == Value::Integer(
                    keys[a] as int,
                )
        },
{
    let mut builder = ColumnBuilder::<i32>::new(allocator, keys.len());
    for a in 0..keys.len()
        invariant
            builder@.len() == a,
            builder.capacity() == keys.len(),
            builder.column_type() == Type::Int32,
            forall|b: int| 0 <= b < a ==> #[trigger] builder@[b] == Value::Integer(keys[b] as int),
    {
        builder.push(allocator, Some(keys[a]))?;
    }
    Ok(builder.finish())
}

/// Whether `keys[g]` has, for each filter `g`, the keys that the rows at `indexes` hold in the
/// column of the filter.
pub open spec fn are_keys_of_filters(
    keys: Seq<Vec<i32>>,
    rows: Seq<Row>,
    indexes: Seq<u32>,
    filter_columns: Seq<usize>,
) -> bool {
    forall|g: int|
        0 <= g < keys.len() ==> are_keys_of_rows(
            (#[trigger] keys[g])@,
            rows,
            indexes,
            filter_columns[g] as int,
        )
}

/// Whether `keys` are what the rows at `indexes` hold in `column`.
pub open spec fn are_keys_of_rows(keys: Seq<i32>, rows: Seq<Row>, indexes: Seq<u32>, column: int) -> bool {
    &&& keys.len() == indexes.len()
    &&& forall|a: int|
        0 <= a < keys.len() ==> rows[indexes[a] as int][column] == Value::Integer(
            #[trigger] keys[a] as int,
        )
}

/// Whether what is kept of each column can be used.
pub open spec fn are_all_valid(kept: Seq<KeptColumn>) -> bool {
    forall|column: int| 0 <= column < kept.len() ==> (#[trigger] kept[column]).is_valid()
}

/// Whether `sent_filters` say, for each column that is sent, a filter of the same column or
/// none.
pub open spec fn are_filters_of_sent(
    sent_filters: Seq<Option<usize>>,
    filter_columns: Seq<usize>,
    sent_columns: Seq<usize>,
) -> bool {
    &&& sent_filters.len() == sent_columns.len()
    &&& forall|s: int|
        0 <= s < sent_filters.len() ==> (#[trigger] sent_filters[s] matches Some(g) ==> g
            < filter_columns.len() && filter_columns[g as int] == sent_columns[s])
}

/// What a selector keeps between ranges, apart from what it filters with.
pub struct SelectorState {
    /// What is kept of the column of each filter for the next range.
    kept_filters: Vec<KeptColumn>,
    /// What is kept of the column of the first filter where its pages are read as they are
    /// stored.
    kept_keys: KeptKeys,
    /// What is kept of the column of each later filter where its pages are read as they are
    /// stored.
    kept_filter_keys: Vec<KeptSparseKeys>,
    /// What is kept of each column that is sent and is not the column of a filter.
    kept_sent: Vec<KeptColumn>,
    /// What is kept of each such column where its pages are read as they are stored.
    kept_sent_keys: Vec<KeptSparseKeys>,
    /// The positions in the row group of the rows that passed the filters so far.
    positions: Vec<u32>,
    /// Where the rows that passed a filter were among those that it read.
    sources: Vec<u32>,
    memory: DecoderMemory,
}

impl SelectorState {
    pub closed spec fn is_valid(&self, selection: Selection) -> bool {
        &&& self.kept_filters.len() == selection.filter_columns.len()
        &&& are_all_valid(self.kept_filters@)
        &&& self.kept_keys.is_valid(selection.key_sets[0])
        &&& self.kept_filter_keys.len() == selection.filter_columns.len()
        &&& are_all_kept(self.kept_filter_keys@)
        &&& self.kept_sent.len() == selection.sent_columns.len()
        &&& are_all_valid(self.kept_sent@)
        &&& self.kept_sent_keys.len() == selection.sent_columns.len()
        &&& are_all_kept(self.kept_sent_keys@)
    }
}

/// A column is read with the reader of whole pages when at least one row in so many of a range
/// is read. Reading a page at single rows costs about four times as much for a row as decoding
/// it with all the others.
pub const DENSE_SHARE: usize = 4;

/// Reads the values that `column` of `range` has in the rows at `positions`: positions in the
/// row group, which ascend and are among the `count` rows of the range from `first` on. A
/// column of 32-bit whole numbers or of short decimals is read from its pages as they are
/// stored, where they are stored in a way that is read so and fewer than one row in
/// `DENSE_SHARE` is read; any other one with the reader that keeps `kept`, which decodes whole
/// pages.
fn read_values_at_rows(
    memory: &mut DecoderMemory,
    kept: &mut KeptColumn,
    kept_keys: &mut KeptSparseKeys,
    range: &DecodeRange,
    column: usize,
    column_type: &Type,
    first: usize,
    count: usize,
    positions: &[u32],
) -> (result: Result<ArrayRef, UnaryError>)
    requires
        old(kept).is_valid(),
        old(kept_keys).is_valid(),
        column < range.request().columns.len(),
        *column_type == type_in_range(*range, column as int),
        first + count <= range.request().row_group_rows().len(),
        0 < count,
        0 < positions.len() <= MAX_NEW_ROWS,
        forall|k: int| 0 <= k < positions.len() ==> first <= #[trigger] positions[k] < first + count,
        forall|j: int, k: int|
            0 <= j < k < positions.len() ==> #[trigger] positions[j] < #[trigger] positions[k],
    ensures
        result is Ok ==> final(kept).is_valid() && final(kept_keys).is_valid(),
        result matches Ok(values) ==> {
            &&& values.values().len() == positions.len()
            &&& values.column_type() == type_in_range(*range, column as int)
            &&& forall|k: int|
                0 <= k < positions.len() ==> value_in_table(*range, column as int, positions[k] as int)
                    == #[trigger] values.values()[k]
        },
{
    let at = RowsToRead::At(positions);
    assert(at.are_in_order());
    let from_pages = if can_read_at_rows(column_type) && positions.len() < count / DENSE_SHARE {
        read_keys_at_rows(
            kept_keys,
            &mut memory.batches,
            range,
            column,
            column_type,
            first,
            count,
            positions,
        )?
    } else {
        None
    };
    let values = match from_pages {
        Some(values) => values,
        None => read_column_rows(memory, kept, range, column, column_type, at)?,
    };
    proof {
        assert(are_values_in_rows(*range, column as int, at, values));
        assert forall|k: int| 0 <= k < positions.len() implies value_in_table(
            *range,
            column as int,
            positions[k] as int,
        ) == #[trigger] values.values()[k] by {
            assert(at.position(k) == positions[k]);
            assert(value_in_table(*range, column as int, at.position(k)) == values.values()[k]);
        }
    }
    Ok(values)
}

/// Positions of the rows that pass a test are those of an equal test.
proof fn same_tests_pass_the_same(
    indexes: Seq<u32>,
    rows: Seq<Row>,
    passes: spec_fn(Row) -> bool,
    other: spec_fn(Row) -> bool,
    end: int,
)
    requires
        are_passing_positions(indexes, rows, passes, end),
        forall|row: Row| #[trigger] passes(row) == other(row),
    ensures
        are_passing_positions(indexes, rows, other, end),
{
    assert forall|i: int| 0 <= i < indexes.len() implies 0 <= #[trigger] indexes[i] < end && other(
        rows[indexes[i] as int],
    ) by {
        assert(passes(rows[indexes[i] as int]));
    }
    assert forall|position: u32|
        position < end && #[trigger] other(rows[position as int]) implies indexes.contains(
        position,
    ) by {
        assert(passes(rows[position as int]));
    }
}

/// Keeps of the keys of each filter those at `sources`: the rows at `indexes` had them, and
/// those at `kept` are left.
fn pick_keys_of_filters(
    keys: &mut Vec<Vec<i32>>,
    sources: &Vec<u32>,
    Ghost(rows): Ghost<Seq<Row>>,
    Ghost(indexes): Ghost<Seq<u32>>,
    Ghost(kept): Ghost<Seq<u32>>,
    Ghost(filter_columns): Ghost<Seq<usize>>,
)
    requires
        old(keys).len() <= filter_columns.len(),
        are_keys_of_filters(old(keys)@, rows, indexes, filter_columns),
        sources.len() == kept.len(),
        forall|a: int|
            0 <= a < kept.len() ==> (#[trigger] sources[a]) < indexes.len() && kept[a]
                == indexes[sources[a] as int],
    ensures
        final(keys).len() == old(keys).len(),
        are_keys_of_filters(final(keys)@, rows, kept, filter_columns),
{
    let count = keys.len();
    let mut g: usize = 0;
    while g < count
        invariant
            g <= count == keys.len() == old(keys).len(),
            sources.len() == kept.len(),
            forall|a: int|
                0 <= a < kept.len() ==> (#[trigger] sources[a]) < indexes.len() && kept[a]
                    == indexes[sources[a] as int],
            forall|h: int|
                0 <= h < g ==> are_keys_of_rows(
                    (#[trigger] keys[h])@,
                    rows,
                    kept,
                    filter_columns[h] as int,
                ),
            forall|h: int|
                g <= h < count ==> are_keys_of_rows(
                    (#[trigger] keys[h])@,
                    rows,
                    indexes,
                    filter_columns[h] as int,
                ),
        decreases count - g,
    {
        let ghost earlier = keys[g as int]@;
        let picked = pick_keys(&keys[g], sources);
        proof {
            let column = filter_columns[g as int] as int;
            assert(are_keys_of_rows(earlier, rows, indexes, column));
            assert forall|a: int| 0 <= a < picked.len() implies rows[kept[a] as int][column]
                == Value::Integer(#[trigger] picked[a] as int) by {
                let k = sources[a] as int;
                assert(picked[a] == earlier[k]);
            }
        }
        keys.set(g, picked);
        g += 1;
    }
}

/// Reads what is sent of `range`: the columns `sent_columns` of the rows that hold allowed keys
/// in `filter_columns`. Fails if the range has more rows than a new column can have.
#[verifier::rlimit(40)]
fn select_rows_of_range(
    state: &mut SelectorState,
    filter_columns: &Vec<usize>,
    filters: &Vec<AllowedKeys>,
    pair: &Option<PairOfFilters>,
    sent_columns: &Vec<usize>,
    sent_filters: &Vec<Option<usize>>,
    column_types: &Vec<Type>,
    pruning: &Option<RowGroupFilter>,
    range: &DecodeRange,
    selection: Ghost<Selection>,
) -> (result: Result<Option<RecordBatch>, UnaryError>)
    requires
        selection@.is_valid(),
        selection@.can_prune_with(*pruning),
        filter_columns@ == selection@.filter_columns,
        sent_columns@ == selection@.sent_columns,
        column_types@ == selection@.column_types,
        are_filters_for(filters@, selection@),
        is_pair_of(*pair, selection@.pair),
        are_filters_of_sent(sent_filters@, filter_columns@, sent_columns@),
        old(state).is_valid(selection@),
        is_range_of(*range, selection@.table, selection@.columns),
        has_rows_of_types(*range, selection@.column_types),
    ensures
        result matches Ok(batch) ==> {
            &&& final(state).is_valid(selection@)
            &&& is_selection_of(batch, *range, selection@)
        },
{
    let ghost selection = selection@;
    let ghost rows = range.requested_rows();
    let (first, count) = find_positions(range)?;
    if count == 0 {
        proof {
            no_passing_rows_select_none(rows, selection);
        }
        return Ok(None);
    }
    if count > MAX_NEW_ROWS || first > u32::MAX as usize - count {
        return Err(create_error("a range has more rows than a new column can have"));
    }
    proof {
        assert(range.request().columns.len() == selection.columns.len());
        assert(types_of(*range) == selection.column_types);
    }
    if let Some(filter) = pruning {
        if !filter.keeps(range.metadata().get_metadata()) {
            proof {
                let request = range.request();
                let row_group = choose|row_group: int|
                    0 <= row_group < selection.table.rows_by_row_group().len() && request
                        == #[trigger] request_row_group(
                        selection.table,
                        row_group,
                        selection.columns,
                    );
                assert(filter.can_leave_out(selection.table.row_group(row_group)));
                assert(selection.holds_no_key_of_a_filter(row_group));
                let f = choose|f: int|
                    0 <= f < selection.key_sets.len() && #[trigger] selection.holds_no_key_of(
                        row_group,
                        f,
                    );
                let column = selection.filter_columns[f] as int;
                assert forall|i: int| 0 <= i < rows.len() implies !(selection.passes())(
                    #[trigger] rows[i],
                ) by {
                    a_row_has_the_values_of_its_position(*range, i, column);
                    assert(request.positions[range.first_row() + i] == first + i);
                    let table_row = selection.table.rows_by_row_group()[row_group][first + i];
                    assert(rows[i][column] == table_row[selection.columns[column] as int]);
                    assert(!is_allowed_key(selection.key_sets[f], rows[i][column]));
                }
                no_passing_rows_select_none(rows, selection);
            }
            return Ok(None);
        }
    }
    state.positions.clear();
    let column = filter_columns[0];
    proof {
        assert forall|i: int| 0 <= i < count implies (selection.passes_first(1))(#[trigger] rows[i])
            == is_allowed_key(
            selection.key_sets[0],
            value_in_table(*range, column as int, first + i),
        ) && rows[i][column as int] == value_in_table(*range, column as int, first + i) by {
            a_row_has_the_values_of_its_position(*range, i, column as int);
        }
    }
    let ghost mut indexes = Seq::<u32>::empty();
    // The keys that the rows that are left hold, for each filter that they passed.
    let mut keys: Vec<Vec<i32>> = Vec::new();
    let mut found: Vec<i32> = Vec::new();
    let found_in_pages = find_rows_with_allowed_keys(
        &mut state.kept_keys,
        &mut state.memory.pages,
        range,
        column,
        &filters[0],
        first,
        count,
        &mut state.positions,
        &mut found,
        Ghost(selection.key_sets[0]),
        Ghost(rows),
        Ghost(selection.passes_first(1)),
    )?;
    match found_in_pages {
        Some(all_found) => {
            proof {
                indexes = all_found@;
            }
        },
        None => {
            let all = find_rows_of_range(Ghost(*range), first, count)?;
            let values = read_column_rows(
                &mut state.memory,
                &mut state.kept_filters[0],
                range,
                column,
                &column_types[column],
                all,
            )?;
            proof {
                assert forall|i: int| 0 <= i < count implies rows[i][column as int]
                    == #[trigger] values.values()[i] by {
                    assert(all.position(i) == first + i);
                }
            }
            let all_found = find_allowed_rows(
                &values,
                count,
                &filters[0],
                first,
                &mut state.positions,
                &mut found,
                Ghost(selection.key_sets[0]),
                Ghost(rows),
                Ghost(selection.passes_first(1)),
            );
            proof {
                indexes = all_found@;
                assert forall|a: int| 0 <= a < found.len() implies rows[indexes[a] as int][column as int]
                    == Value::Integer(#[trigger] found[a] as int) by {
                    assert(rows[indexes[a] as int][column as int] == values.values()[indexes[a] as int]);
                }
            }
        },
    }
    proof {
        assert(are_keys_of_rows(found@, rows, indexes, column as int));
    }
    keys.push(found);
    let mut f: usize = 1;
    let filter_count = filter_columns.len();
    while f < filter_count && state.positions.len() > 0
        invariant
            selection.is_valid(),
            filter_columns@ == selection.filter_columns,
            column_types@ == selection.column_types,
            are_filters_for(filters@, selection),
            filter_count == filter_columns.len(),
            state.is_valid(selection),
            rows == range.requested_rows(),
            has_positions_from(*range, first as int, count as int),
            0 < count <= MAX_NEW_ROWS,
            first + count <= u32::MAX,
            range.request().columns.len() == selection.columns.len(),
            types_of(*range) == selection.column_types,
            1 <= f <= filter_count,
            state.positions.len() <= count,
            are_at(state.positions@, indexes, first as int),
            are_passing_positions(indexes, rows, selection.passes_first(f as int), count as int),
            keys.len() == f,
            are_keys_of_filters(keys@, rows, indexes, selection.filter_columns),
        decreases filter_count - f,
    {
        let column = filter_columns[f];
        let at = RowsToRead::At(state.positions.as_slice());
        proof {
            assert forall|k: int| 0 <= k < state.positions.len() implies 0 <= #[trigger] at.position(k)
                < range.request().row_group_rows().len() by {
                assert(state.positions[k] == first + indexes[k]);
            }
        }
        proof {
            assert forall|j: int, k: int| 0 <= j < k < state.positions.len() implies
                #[trigger] state.positions[j] < #[trigger] state.positions[k] by {
                assert(state.positions[j] == first + indexes[j]);
                assert(state.positions[k] == first + indexes[k]);
            }
            assert forall|k: int| 0 <= k < state.positions.len() implies first
                <= #[trigger] state.positions[k] < first + count by {
                assert(state.positions[k] == first + indexes[k]);
            }
        }
        let values = read_values_at_rows(
            &mut state.memory,
            &mut state.kept_filters[f],
            &mut state.kept_filter_keys[f],
            range,
            column,
            &column_types[column],
            first,
            count,
            state.positions.as_slice(),
        )?;
        let ghost passes_before = selection.passes_first(f as int);
        let ghost passes = selection.passes_first(f + 1);
        proof {
            assert forall|k: int| 0 <= k < indexes.len() implies passes(
                rows[#[trigger] indexes[k] as int],
            ) == is_allowed_key(selection.key_sets[f as int], values.values()[k])
                && rows[indexes[k] as int][column as int] == values.values()[k] by {
                let i = indexes[k] as int;
                a_row_has_the_values_of_its_position(*range, i, column as int);
                assert(at.position(k) == state.positions[k]);
                assert(values.values()[k] == value_in_table(
                    *range,
                    column as int,
                    state.positions[k] as int,
                ));
                assert(passes_before(rows[i]));
            }
        }
        let mut found: Vec<i32> = Vec::new();
        state.sources.clear();
        let left = keep_allowed_rows(
            &values,
            &filters[f],
            first,
            &mut state.positions,
            &mut state.sources,
            &mut found,
            Ghost(selection.key_sets[f as int]),
            Ghost(indexes),
            Ghost(rows),
            Ghost(passes_before),
            Ghost(passes),
        );
        let ghost kept = left@;
        proof {
            assert(are_keys_of_rows(found@, rows, kept, column as int)) by {
                assert forall|a: int| 0 <= a < found.len() implies rows[kept[a] as int][column as int]
                    == Value::Integer(#[trigger] found[a] as int) by {
                    let k = state.sources[a] as int;
                    assert(rows[indexes[k] as int][column as int] == values.values()[k]);
                }
            }
        }
        let mut g: usize = 0;
        while g < f
            invariant
                g <= f == keys.len(),
                state.sources.len() == kept.len(),
                forall|a: int|
                    0 <= a < kept.len() ==> (#[trigger] state.sources[a]) < indexes.len() && kept[a]
                        == indexes[state.sources[a] as int],
                forall|h: int|
                    0 <= h < g ==> are_keys_of_rows(
                        (#[trigger] keys[h])@,
                        rows,
                        kept,
                        selection.filter_columns[h] as int,
                    ),
                forall|h: int|
                    g <= h < f ==> are_keys_of_rows(
                        (#[trigger] keys[h])@,
                        rows,
                        indexes,
                        selection.filter_columns[h] as int,
                    ),
            decreases f - g,
        {
            let ghost earlier = keys[g as int]@;
            let picked = pick_keys(&keys[g], &state.sources);
            proof {
                assert(are_keys_of_rows(earlier, rows, indexes, selection.filter_columns[g as int] as int));
                assert forall|a: int| 0 <= a < picked.len() implies rows[kept[a] as int][selection.filter_columns[g as int] as int]
                    == Value::Integer(#[trigger] picked[a] as int) by {
                    let k = state.sources[a] as int;
                    assert(picked[a] == earlier[k]);
                }
            }
            keys.set(g, picked);
            g += 1;
        }
        keys.push(found);
        proof {
            indexes = kept;
        }
        f += 1;
    }
    let ghost mut tested = selection.passes_first(f as int);
    if state.positions.len() > 0 {
        let ghost passes_before = selection.passes_first(f as int);
        let ghost passes = selection.passes();
        if let Some(pair) = pair {
            proof {
                assert(are_keys_of_rows(
                    keys[pair.first as int]@,
                    rows,
                    indexes,
                    selection.filter_columns[pair.first as int] as int,
                ));
                assert(are_keys_of_rows(
                    keys[pair.second as int]@,
                    rows,
                    indexes,
                    selection.filter_columns[pair.second as int] as int,
                ));
            }
            let combined = combine_each(&keys[pair.first], &keys[pair.second], pair.factor);
            let values = create_key_column(&mut state.memory.batches, &combined)?;
            let ghost test = selection.pair->Some_0;
            proof {
                let first_keys = keys[pair.first as int]@;
                let second_keys = keys[pair.second as int]@;
                assert forall|k: int| 0 <= k < indexes.len() implies passes(
                    rows[#[trigger] indexes[k] as int],
                ) == is_allowed_key(test.keys, values.values()[k]) by {
                    let row = rows[indexes[k] as int];
                    assert(row[selection.filter_columns[test.first] as int] == Value::Integer(
                        first_keys[k] as int,
                    ));
                    assert(row[selection.filter_columns[test.second] as int] == Value::Integer(
                        second_keys[k] as int,
                    ));
                    assert(values.values()[k] == Value::Integer(combined[k] as int));
                    assert(passes_before(row));
                }
            }
            let mut found: Vec<i32> = Vec::new();
            state.sources.clear();
            let left = keep_allowed_rows(
                &values,
                &filters[filter_count],
                first,
                &mut state.positions,
                &mut state.sources,
                &mut found,
                Ghost(test.keys),
                Ghost(indexes),
                Ghost(rows),
                Ghost(passes_before),
                Ghost(passes),
            );
            pick_keys_of_filters(
                &mut keys,
                &state.sources,
                Ghost(rows),
                Ghost(indexes),
                Ghost(left@),
                Ghost(selection.filter_columns),
            );
            proof {
                indexes = left@;
            }
        } else {
            proof {
                same_tests_pass_the_same(indexes, rows, passes_before, passes, count as int);
            }
        }
        proof {
            tested = passes;
        }
    }
    if state.positions.len() == 0 {
        proof {
            assert(indexes =~= Seq::<u32>::empty());
            assert forall|i: int| 0 <= i < rows.len() implies !(selection.passes())(
                #[trigger] rows[i],
            ) by {
                if tested(rows[i]) {
                    assert(indexes.contains(i as u32));
                }
            }
            no_passing_rows_select_none(rows, selection);
        }
        return Ok(None);
    }
    let at = RowsToRead::At(state.positions.as_slice());
    proof {
        assert forall|k: int| 0 <= k < state.positions.len() implies 0 <= #[trigger] at.position(k)
            < range.request().row_group_rows().len() by {
            assert(state.positions[k] == first + indexes[k]);
        }
    }
    let mut columns: Vec<ArrayRef> = Vec::new();
    for s in 0..sent_columns.len()
        invariant
            selection.is_valid(),
            sent_columns@ == selection.sent_columns,
            filter_columns@ == selection.filter_columns,
            column_types@ == selection.column_types,
            are_filters_of_sent(sent_filters@, filter_columns@, sent_columns@),
            state.kept_filters.len() == selection.filter_columns.len(),
            are_all_valid(state.kept_filters@),
            state.kept_sent.len() == selection.sent_columns.len(),
            are_all_valid(state.kept_sent@),
            state.kept_filter_keys.len() == selection.filter_columns.len(),
            are_all_kept(state.kept_filter_keys@),
            state.kept_sent_keys.len() == selection.sent_columns.len(),
            are_all_kept(state.kept_sent_keys@),
            0 < count,
            first + count <= u32::MAX,
            forall|k: int|
                0 <= k < state.positions.len() ==> first <= #[trigger] state.positions[k] < first
                    + count,
            forall|j: int, k: int|
                0 <= j < k < state.positions.len() ==> #[trigger] state.positions[j]
                    < #[trigger] state.positions[k],
            0 < state.positions.len() <= MAX_NEW_ROWS,
            at.len() == state.positions.len(),
            forall|k: int| 0 <= k < state.positions.len() ==> #[trigger] at.position(k) == state.positions[k],
            are_at(state.positions@, indexes, first as int),
            are_in_row_group(*range, at),
            rows == range.requested_rows(),
            has_positions_from(*range, first as int, count as int),
            forall|a: int| 0 <= a < indexes.len() ==> (#[trigger] indexes[a]) < count,
            range.request().columns.len() == selection.columns.len(),
            types_of(*range) == selection.column_types,
            keys.len() == filter_columns.len(),
            are_keys_of_filters(keys@, rows, indexes, selection.filter_columns),
            columns.len() == s,
            forall|c: int|
                0 <= c < columns.len() ==> are_values_in_rows(
                    *range,
                    selection.sent_columns[c] as int,
                    at,
                    #[trigger] columns[c],
                ),
    {
        let column = sent_columns[s];
        let values = match sent_filters[s] {
            Some(g) => {
                let ghost found = keys[g as int]@;
                let values = create_key_column(&mut state.memory.batches, &keys[g])?;
                proof {
                    assert(are_keys_of_rows(found, rows, indexes, column as int));
                    assert forall|a: int| 0 <= a < at.len() implies #[trigger] value_in_table(
                        *range,
                        column as int,
                        at.position(a),
                    ) == values.values()[a] by {
                        assert(state.positions[a] == first + indexes[a]);
                        a_row_has_the_values_of_its_position(*range, indexes[a] as int, column as int);
                        assert(values.values()[a] == Value::Integer(found[a] as int));
                    }
                }
                values
            },
            None => {
                let values = read_values_at_rows(
                    &mut state.memory,
                    &mut state.kept_sent[s],
                    &mut state.kept_sent_keys[s],
                    range,
                    column,
                    &column_types[column],
                    first,
                    count,
                    state.positions.as_slice(),
                )?;
                proof {
                    assert forall|a: int| 0 <= a < at.len() implies #[trigger] value_in_table(
                        *range,
                        column as int,
                        at.position(a),
                    ) == values.values()[a] by {
                        assert(values.values()[a] == value_in_table(
                            *range,
                            column as int,
                            state.positions[a] as int,
                        ));
                    }
                }
                values
            },
        };
        columns.push(values);
    }
    let ghost read = columns@;
    let batch = RecordBatch::create(columns);
    proof {
        let sent = selection.sent_columns;
        assert(batch.column_types() =~= selection.sent_types());
        let picked = pick_from_each(rows_at(rows, indexes), sent);
        assert(batch.rows().len() == picked.len());
        assert forall|k: int| 0 <= k < picked.len() implies #[trigger] batch.rows()[k]
            == picked[k] by {
            let i = indexes[k] as int;
            assert(state.positions[k] == first + i);
            assert forall|s: int| 0 <= s < sent.len() implies #[trigger] batch.rows()[k][s]
                == rows[i][sent[s] as int] by {
                assert(are_values_in_rows(*range, sent[s] as int, at, read[s]));
                assert(at.position(k) == state.positions[k]);
                a_row_has_the_values_of_its_position(*range, i, sent[s] as int);
            }
            assert(batch.rows()[k] =~= picked[k]);
        }
        assert(batch.rows() =~= picked);
        picked_rows_are_projected(rows_at(rows, indexes), sent);
        passing_positions_select_filter(indexes, rows, selection.passes());
    }
    Ok(Some(batch))
}

/// Reads the rows of ranges that hold allowed keys. It keeps what it needs to go on with the
/// next range of the same row group.
pub struct RowSelector {
    filter_columns: Vec<usize>,
    /// The flags of the keys of each filter. All workers can hold the same ones.
    filters: Arc<Vec<AllowedKeys>>,
    /// The filters whose keys are tested together. The flags for that come last in `filters`.
    pair: Option<PairOfFilters>,
    sent_columns: Vec<usize>,
    /// For each column that is sent, the filter of the same column, if there is one: its keys
    /// are sent as they were read for the filter.
    sent_filters: Vec<Option<usize>>,
    column_types: Vec<Type>,
    /// Says of which row groups nothing has to be decoded, if anything does.
    pruning: Option<RowGroupFilter>,
    state: SelectorState,
    selection: Ghost<Selection>,
}

/// The first filter whose column is `column`, if there is one.
fn find_filter_of_column(filter_columns: &Vec<usize>, column: usize) -> (filter: Option<usize>)
    ensures
        filter matches Some(g) ==> g < filter_columns.len() && filter_columns[g as int] == column,
{
    for g in 0..filter_columns.len() {
        if filter_columns[g] == column {
            return Some(g);
        }
    }
    None
}

impl RowSelector {
    pub closed spec fn selection(&self) -> Selection {
        self.selection@
    }

    pub closed spec fn is_valid(&self) -> bool {
        &&& self.selection@.is_valid()
        &&& self.filter_columns@ == self.selection@.filter_columns
        &&& self.sent_columns@ == self.selection@.sent_columns
        &&& self.column_types@ == self.selection@.column_types
        &&& are_filters_for(self.filters@, self.selection@)
        &&& is_pair_of(self.pair, self.selection@.pair)
        &&& are_filters_of_sent(self.sent_filters@, self.filter_columns@, self.sent_columns@)
        &&& self.selection@.can_prune_with(self.pruning)
        &&& self.state.is_valid(self.selection@)
    }

    /// Only a worker can create one, because it gets memory of the worker's ring.
    pub fn create(
        filters: Arc<Vec<AllowedKeys>>,
        filter_columns: Vec<usize>,
        pair: Option<PairOfFilters>,
        sent_columns: Vec<usize>,
        column_types: Vec<Type>,
        pruning: Option<RowGroupFilter>,
        selection: Ghost<Selection>,
    ) -> (selector: Self)
        requires
            selection@.is_valid(),
            selection@.can_prune_with(pruning),
            filter_columns@ == selection@.filter_columns,
            sent_columns@ == selection@.sent_columns,
            column_types@ == selection@.column_types,
            are_filters_for(filters@, selection@),
            is_pair_of(pair, selection@.pair),
        ensures
            selector.is_valid(),
            selector.selection() == selection@,
    {
        let mut kept_filters: Vec<KeptColumn> = Vec::new();
        let mut kept_filter_keys: Vec<KeptSparseKeys> = Vec::new();
        for f in 0..filter_columns.len()
            invariant
                kept_filters.len() == f,
                are_all_valid(kept_filters@),
                kept_filter_keys.len() == f,
                are_all_kept(kept_filter_keys@),
        {
            kept_filters.push(KeptColumn::create());
            kept_filter_keys.push(KeptSparseKeys::create());
        }
        let mut kept_sent_keys: Vec<KeptSparseKeys> = Vec::new();
        let mut kept_sent: Vec<KeptColumn> = Vec::new();
        let mut sent_filters: Vec<Option<usize>> = Vec::new();
        for s in 0..sent_columns.len()
            invariant
                kept_sent.len() == s,
                are_all_valid(kept_sent@),
                kept_sent_keys.len() == s,
                are_all_kept(kept_sent_keys@),
                sent_filters.len() == s,
                forall|c: int|
                    0 <= c < s ==> (#[trigger] sent_filters[c] matches Some(g) ==> g
                        < filter_columns.len() && filter_columns[g as int] == sent_columns[c]),
        {
            kept_sent.push(KeptColumn::create());
            kept_sent_keys.push(KeptSparseKeys::create());
            sent_filters.push(find_filter_of_column(&filter_columns, sent_columns[s]));
        }
        let state = SelectorState {
            kept_filters,
            kept_keys: KeptKeys::create(),
            kept_filter_keys,
            kept_sent,
            kept_sent_keys,
            positions: Vec::new(),
            sources: Vec::new(),
            memory: DecoderMemory::create(),
        };
        RowSelector {
            filter_columns,
            filters,
            pair,
            sent_columns,
            sent_filters,
            column_types,
            pruning,
            state,
            selection,
        }
    }

    /// The rows of `range` that are sent, or none if there are none.
    pub fn select(&mut self, range: &DecodeRange) -> (result: Result<
        Option<RecordBatch>,
        UnaryError,
    >)
        requires
            old(self).is_valid(),
            is_range_of(*range, old(self).selection().table, old(self).selection().columns),
            has_rows_of_types(*range, old(self).selection().column_types),
        ensures
            final(self).selection() == old(self).selection(),
            result matches Ok(batch) ==> {
                &&& final(self).is_valid()
                &&& is_selection_of(batch, *range, old(self).selection())
            },
    {
        select_rows_of_range(
            &mut self.state,
            &self.filter_columns,
            &self.filters,
            &self.pair,
            &self.sent_columns,
            &self.sent_filters,
            &self.column_types,
            &self.pruning,
            range,
            self.selection,
        )
    }
}


/// Takes ranges of rows of the table and sends, for each, the rows that hold allowed keys.
pub open spec fn selects_rows(selection: Selection) -> OperatorDefinition<DecodeRange, RecordBatch> {
    OperatorDefinition {
        accepts: |earlier: Seq<DecodeRange>, range: DecodeRange|
            {
                &&& is_range_of(range, selection.table, selection.columns)
                &&& has_rows_of_types(range, selection.column_types)
            },
        allows: |history: Seq<Taken<DecodeRange, RecordBatch>>, is_finished: bool|
            {
                let sent = items_sent(history);
                &&& forall|i: int|
                    0 <= i < sent.len() ==> (#[trigger] sent[i]).column_types()
                        == selection.sent_types()
                &&& rows_of_items(sent, rows_in()) == rows_of_items(
                    items_taken(history),
                    selection.selected_rows(),
                )
            },
    }
}

/// The operator of a selective scan. It is created once the sets of keys are there.
pub struct SelectRows {
    /// What is wrong, if the sets of keys could not be made. No range can be read then.
    selector: Result<RowSelector, &'static str>,
    selection: Ghost<Selection>,
    history: Ghost<Seq<Taken<DecodeRange, RecordBatch>>>,
}

impl SelectRows {
    /// Only a worker can create one. With `pruning`, the ranges of the row groups that it
    /// leaves out are not decoded.
    pub fn create(
        filters: Vec<AllowedKeys>,
        filter_columns: Vec<usize>,
        sent_columns: Vec<usize>,
        column_types: Vec<Type>,
        pruning: Option<RowGroupFilter>,
        selection: Ghost<Selection>,
    ) -> (operator: Self)
        requires
            selection@.is_valid(),
            selection@.can_prune_with(pruning),
            filter_columns@ == selection@.filter_columns,
            sent_columns@ == selection@.sent_columns,
            column_types@ == selection@.column_types,
            are_filters_of(filters@, selection@.key_sets),
            selection@.pair is None,
        ensures
            operator.invariant(),
            operator.definition() == selects_rows(selection@),
            operator.history() == Seq::<Taken<DecodeRange, RecordBatch>>::empty(),
    {
        let selector = RowSelector::create(
            Arc::new(filters),
            filter_columns,
            None,
            sent_columns,
            column_types,
            pruning,
            selection,
        );
        let operator = SelectRows { selector: Ok(selector), selection, history: Ghost(Seq::empty()) };
        proof {
            let history = operator.history@;
            assert(items_sent(history) =~= Seq::<RecordBatch>::empty());
            assert(items_taken(history) =~= Seq::<DecodeRange>::empty());
        }
        operator
    }

    /// An operator for a worker that could not make its sets of keys: it fails with `message`
    /// when it gets a range.
    pub fn create_failing(message: &'static str, selection: Ghost<Selection>) -> (operator: Self)
        ensures
            operator.invariant(),
            operator.definition() == selects_rows(selection@),
            operator.history() == Seq::<Taken<DecodeRange, RecordBatch>>::empty(),
    {
        let operator = SelectRows { selector: Err(message), selection, history: Ghost(Seq::empty()) };
        proof {
            let history = operator.history@;
            assert(items_sent(history) =~= Seq::<RecordBatch>::empty());
            assert(items_taken(history) =~= Seq::<DecodeRange>::empty());
        }
        operator
    }
}

impl operator::UnarySpecImpl<DecodeRange, RecordBatch> for SelectRows {
    closed spec fn definition(&self) -> OperatorDefinition<DecodeRange, RecordBatch> {
        selects_rows(self.selection@)
    }

    closed spec fn invariant(&self) -> bool {
        &&& self.selector matches Ok(selector) ==> selector.is_valid() && selector.selection()
            == self.selection@
        &&& (selects_rows(self.selection@).allows)(self.history@, true)
    }

    closed spec fn history(&self) -> Seq<Taken<DecodeRange, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

impl Unary<DecodeRange, RecordBatch> for SelectRows {
    fn ready_for_more_work(&mut self) -> bool {
        true
    }

    fn consume(
        &mut self,
        range: DecodeRange,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = self.history@;
        let ghost sent_before = sender.sent();
        let ghost selection = self.selection@;
        let batch = match &mut self.selector {
            Ok(selector) => selector.select(&range)?,
            Err(message) => {
                return Err(create_error(*message));
            },
        };
        let ghost mut sent = Seq::<RecordBatch>::empty();
        proof {
            assert(rows_of_items(sent, rows_in()) =~= Multiset::<Row>::empty());
        }
        if let Some(batch) = batch {
            proof {
                sent = seq![batch];
                rows_of_one_item(batch, rows_in());
            }
            sender.send(batch)?;
        }
        self.history = Ghost(before.push(Taken { item: range, sent }));
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= sent);
            taking_in_and_sending_goes_on(before, range, sent);
            rows_of_both(items_sent(before), sent, rows_in());
            let taken = items_taken(before);
            assert(taken.push(range).drop_last() =~= taken);
            assert(rows_of_items(sent, rows_in()) == selection.selected_rows()(range));
        }
        range.decoded();
        Ok(())
    }

    fn run(
        &mut self,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(WorkStatus::Pending)
    }

    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> UnaryResult<bool> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(true)
    }
}

pub proof fn select_rows_is_proved()
    ensures
        is_proved::<DecodeRange, RecordBatch, SelectRows>(),
{
}

/// What is sent of each item, where `rows_of` says which rows of the table an item stands for.
pub open spec fn selected_of_each<T>(
    selection: Selection,
    rows_of: spec_fn(T) -> Rows,
) -> spec_fn(T) -> Rows {
    |item: T| selection.selected_of(rows_of(item))
}

/// If each worker sent what is sent of the items that it took in, all workers together sent
/// what is sent of the rows of all items.
pub proof fn sent_rows_are_selected<T>(
    selection: Selection,
    taken: Seq<Seq<T>>,
    sent: Seq<Seq<RecordBatch>>,
    rows_of: spec_fn(T) -> Rows,
)
    requires
        taken.len() == sent.len(),
        forall|w: int|
            0 <= w < sent.len() ==> rows_of_items(#[trigger] sent[w], rows_in()) == rows_of_items(
                taken[w],
                selected_of_each(selection, rows_of),
            ),
    ensures
        rows_of_items(sent.flatten_alt(), rows_in()) == selection.selected_of(
            rows_of_items(taken.flatten_alt(), rows_of),
        ),
{
    let selected = selected_of_each(selection, rows_of);
    let passes = selection.passes();
    let expressions = read_columns(selection.sent_columns);
    let rows_sent = |items: Seq<RecordBatch>| rows_of_items(items, rows_in());
    let rows_selected = |items: Seq<T>| rows_of_items(items, selected);
    same_rows_of_each(sent, rows_sent, taken, rows_selected);
    rows_of_lists(sent, rows_in());
    rows_of_lists(taken, selected);
    let all_taken = taken.flatten_alt();
    let passing = |item: T| rows_of(item).filter(passes);
    assert(selected =~= (|item: T| project(passing(item), expressions)));
    projecting_each_item_projects_all(all_taken, passing, expressions);
    filtering_each_item_filters_all(all_taken, rows_of, passes);
}

/// What the selecting operators of all workers send are the rows of the table that hold allowed
/// keys, once the ranges that they took in are all ranges of the table.
proof fn selected_rows_arrive(
    selection: Selection,
    taken: Seq<Seq<DecodeRange>>,
    sent: Seq<Seq<RecordBatch>>,
    is_finished: bool,
)
    requires
        are_ranges_of(taken, selection.table, selection.columns, is_finished),
        operators_can_send(
            Seq::new(taken.len(), |w: int| selects_rows(selection)),
            taken,
            sent,
            is_finished,
        ),
    ensures
        have_types(sent, selection.sent_types()),
        ({
            let arrived = rows_of_items(sent.flatten_alt(), rows_in());
            let wanted = selection.selected_of(
                rows_with_columns(selection.table.rows_by_row_group(), selection.columns),
            );
            &&& arrived.subset_of(wanted)
            &&& is_finished ==> arrived == wanted
        }),
{
    let definitions = Seq::new(taken.len(), |w: int| selects_rows(selection));
    let passes = selection.passes();
    let expressions = read_columns(selection.sent_columns);
    assert(selection.selected_rows() =~= selected_of_each(selection, range_rows()));
    assert forall|w: int| 0 <= w < sent.len() implies {
        &&& rows_of_items(#[trigger] sent[w], rows_in()) == rows_of_items(
            taken[w],
            selected_of_each(selection, range_rows()),
        )
        &&& forall|i: int|
            0 <= i < sent[w].len() ==> (#[trigger] sent[w][i]).column_types()
                == selection.sent_types()
    } by {
        assert(operator_can_send(definitions[w], taken[w], sent[w], is_finished));
    }
    sent_rows_are_selected(selection, taken, sent, range_rows());
    let rows_taken = rows_of_items(taken.flatten_alt(), range_rows());
    let all = rows_with_columns(selection.table.rows_by_row_group(), selection.columns);
    assert(rows_taken.filter(passes).subset_of(all.filter(passes)));
    fewer_rows_have_fewer_projected(rows_taken.filter(passes), all.filter(passes), expressions);
}

/// Reads the rows of `table` that hold allowed keys, once `keys` has finished: `create[w]`
/// builds the operator of worker `w` from everything that `keys` sent, with
/// `SelectRows::create`. Of the rows of `project(table, columns)` that pass
/// `selection.passes()`, the chain sends the columns `selection.sent_columns`.
pub fn select_rows_after<
    K: Send + Sync + 'static,
    F: FnOnce(AllSent<K>) -> SelectRows + Send + 'static,
>(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    columns: Vec<usize>,
    keys: BoxedChain<K>,
    create: Vec<F>,
    selection: Ghost<Selection>,
) -> (rows: BoxedChain<RecordBatch>)
    requires
        columns.len() > 0,
        has_readable_columns(table.column_types(), columns@),
        selection@.is_valid(),
        selection@.table == **table,
        selection@.columns == columns@,
        selection@.column_types == pick_columns(table.column_types(), columns@),
        keys.worker_count() == worker_count(*dispatcher),
        create.len() == worker_count(*dispatcher),
        forall|all: AllSent<K>, w: int|
            can_be_all_sent(keys, all@) && 0 <= w < create.len() ==> #[trigger] creates_after(
                create[w],
                all,
                selects_rows(selection@),
            ),
    ensures
        rows.worker_count() == worker_count(*dispatcher),
        sends_types(rows, selection@.sent_types()),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            rows.can_send(sent, is_finished) ==> {
                let arrived = rows_of_items(sent.flatten_alt(), rows_in());
                let wanted = selection@.selected_of(
                    rows_with_columns(table.rows_by_row_group(), columns@),
                );
                &&& arrived.subset_of(wanted)
                &&& is_finished ==> arrived == wanted
            },
{
    let ghost selection = selection@;
    let ghost read = columns@;
    let ranges = read_ranges(dispatcher, table, columns);
    let worker_count = dispatcher.worker_count();
    let ghost definitions = Seq::new(worker_count as nat, |w: int| selects_rows(selection));
    let ghost definitions_after = |all: Seq<K>| definitions;
    let channels = stealable_fifo(ranges.dispatcher().topology());
    proof {
        assert forall|
            all: Seq<K>,
            cut: Seq<Seq<DecodeRange>>,
            taken: Seq<Seq<DecodeRange>>,
            w: int,
            i: int,
        |
            #[trigger] can_be_all_sent(keys, all) && cut.len() == worker_count && ranges.can_send(
                cut,
                false,
            ) && #[trigger] channels.can_deliver(cut, taken, false) && 0 <= w < taken.len() && 0
                <= i < taken[w].len() implies (definitions_after(all)[w].accepts)(
            taken[w].take(i),
            #[trigger] taken[w][i],
        ) by {
            assert(arrives_at_any_worker(cut, taken, false));
            arrived_ranges_are_ranges_of(cut, taken, **table, read, false);
            assert(is_range_of(taken[w][i], **table, read));
            whole_columns_have_their_types(read, table.column_types());
        }
        select_rows_is_proved();
    }
    let rows = chain_after(ranges, keys, channels, create, Ghost(definitions_after));
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            rows.can_send(sent, is_finished) implies {
            let arrived = rows_of_items(sent.flatten_alt(), rows_in());
            let wanted = selection.selected_of(rows_with_columns(table.rows_by_row_group(), read));
            &&& have_types(sent, selection.sent_types())
            &&& arrived.subset_of(wanted)
            &&& is_finished ==> arrived == wanted
        } by {
            if is_before_start(sent, is_finished) {
                assert(sent.flatten_alt() =~= Seq::<RecordBatch>::empty());
                assert forall|w: int, i: int|
                    0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
                #[trigger] sent[w][i]).column_types() == selection.sent_types() by {
                    a_list_is_part_of_all(sent, w, i);
                }
            } else {
                let (all, cut, taken) = choose|
                    all: Seq<K>,
                    cut: Seq<Seq<DecodeRange>>,
                    taken: Seq<Seq<DecodeRange>>,
                |
                    {
                        &&& #[trigger] can_be_all_sent(keys, all)
                        &&& cut.len() == worker_count
                        &&& #[trigger] ranges.can_send(cut, is_finished)
                        &&& #[trigger] channels.can_deliver(cut, taken, is_finished)
                        &&& operators_can_send(definitions_after(all), taken, sent, is_finished)
                    };
                assert(arrives_at_any_worker(cut, taken, is_finished));
                arrived_ranges_are_ranges_of(cut, taken, **table, read, is_finished);
                assert(definitions_after(all) =~= Seq::new(
                    taken.len(),
                    |w: int| selects_rows(selection),
                ));
                selected_rows_arrive(selection, taken, sent, is_finished);
            }
        }
    }
    rows
}

} // verus!
