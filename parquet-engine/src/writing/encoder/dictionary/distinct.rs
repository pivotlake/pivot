//! Collects a leaf's distinct values for a dictionary, stopping at the first
//! value that takes them past what a dictionary may hold.
//!
//! A leaf whose values are nearly all different, or few but very large, gets
//! no dictionary. Finding that out should cost in proportion to the limit and
//! not to the leaf, so the values are visited one at a time and the collection
//! is abandoned the moment a limit is reached, instead of building the whole
//! dictionary and measuring it afterwards.

use ahash::RandomState;
use arrow_array::cast::AsArray;
use arrow_array::types::{BinaryViewType, ByteViewType, StringViewType};
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, GenericByteViewArray, StringArray, StringViewArray,
};
use arrow_data::{ArrayData, ByteView};
use arrow_schema::DataType;
use hashbrown::HashTable;

use super::super::super::error::WriteResult;
use super::super::rle::IndexRun;
use super::super::{ColumnValues, plain};
use super::{DICTIONARY_PAGE_SIZE_LIMIT, MAX_DISTINCT_SHARE};
use crate::reading::decoding::leaf_decoders::bytes_view::prefetch_line;

/// The longest value a view holds in itself instead of pointing at a buffer.
const MAX_INLINE_VIEW_LEN: u32 = 12;

/// Distinct values after which a leaf is checked for holding too many of
/// them, if its values so far held too large a share of distinct ones. Few
/// leaves get this far, and one that does is mostly on its way to the limit.
const DISTINCT_VALUES_BEFORE_COUNTING_AHEAD: usize = 1024;

/// How many rows past the one being read a fragment's values are asked for
/// (see [`ValueBytes::prefetch_value_at`]): far enough that the bytes have
/// arrived when the leaf gets to them.
const ROWS_PREFETCHED_AHEAD: usize = 8;

/// A leaf's distinct values and where each of its values is among them.
pub(super) struct DistinctValues {
    /// The distinct values, in the order the leaf first holds them.
    pub(super) values: ArrayRef,
    /// The positions in `values` of the lowest and the highest of them, for
    /// strings, which order as their bytes do.
    pub(super) bounds: Option<(u32, u32)>,
    /// The position in `values` of each of the leaf's values, in order,
    /// as runs of values at the same position.
    pub(super) index_runs: Vec<IndexRun>,
}

/// Reads each value of a leaf as the bytes that tell it apart from the
/// others.
enum ValueBytes<'leaf> {
    /// The fragment's fixed-width values back to back, `width` bytes each.
    Fixed {
        bytes: &'leaf [u8],
        width: usize,
    },
    StringView(&'leaf StringViewArray),
    BinaryView(&'leaf BinaryViewArray),
    String(&'leaf StringArray),
}

impl<'leaf> ValueBytes<'leaf> {
    /// The reader for `values`, whose buffers `data` holds, or `None` for a
    /// type that has no dictionary form here.
    fn try_new(values: &'leaf ArrayRef, data: &'leaf ArrayData) -> Option<Self> {
        match values.data_type() {
            DataType::Utf8View => Some(Self::StringView(values.as_byte_view::<StringViewType>())),
            DataType::BinaryView => Some(Self::BinaryView(values.as_byte_view::<BinaryViewType>())),
            DataType::Utf8 => Some(Self::String(values.as_string::<i32>())),
            // A boolean is bits already, which the format stores without a
            // dictionary.
            DataType::Boolean => None,
            data_type => {
                let width = data_type.primitive_width()?;
                let first_value = data.offset() * width;
                let end = first_value + values.len() * width;
                Some(Self::Fixed {
                    bytes: &data.buffers()[0].as_slice()[first_value..end],
                    width,
                })
            }
        }
    }

    fn value_at(&self, row: usize) -> &'leaf [u8] {
        match self {
            Self::Fixed { bytes, width } => &bytes[row * width..(row + 1) * width],
            Self::StringView(values) => values.value(row).as_bytes(),
            Self::BinaryView(values) => values.value(row),
            Self::String(values) => values.value(row).as_bytes(),
        }
    }

    /// Ask for the bytes of the value at `row` to be brought near, ahead of
    /// reading them. The values of a fragment that came out of a dictionary
    /// point all over it, so each one's bytes are otherwise waited for.
    /// Values that sit one after another in memory need no asking.
    fn prefetch_value_at(&self, row: usize) {
        let (views, buffers) = match self {
            Self::StringView(values) => (values.views(), values.data_buffers()),
            Self::BinaryView(values) => (values.views(), values.data_buffers()),
            Self::Fixed { .. } | Self::String(_) => return,
        };
        let Some(&view) = views.get(row) else {
            return;
        };
        if view as u32 <= MAX_INLINE_VIEW_LEN {
            return;
        }
        let view = ByteView::from(view);
        let bytes = &buffers[view.buffer_index as usize].as_slice()[view.offset as usize..];
        prefetch_line(bytes.as_ptr());
        // A value mostly ends in the cache line it begins in or the next.
        prefetch_line(bytes[..view.length as usize].last().unwrap());
    }

    /// Bits made from the value at `row`: the same for equal values, and
    /// different for most values that differ.
    fn fingerprint_at(&self, row: usize) -> u64 {
        let value = self.value_at(row);
        let read_word = |bytes: &[u8]| {
            let mut word = [0; size_of::<u64>()];
            word[..bytes.len()].copy_from_slice(bytes);
            u64::from_le_bytes(word)
        };
        // Values that differ mostly do so in their first bytes or their last.
        let word_len = value.len().min(size_of::<u64>());
        let first_bytes = read_word(&value[..word_len]);
        let last_bytes = read_word(&value[value.len() - word_len..]);
        first_bytes ^ last_bytes.rotate_left(29) ^ value.len() as u64
    }

    /// The bits that stand for the value at `row` of fragment `fragment`,
    /// or `None` for a value that only its bytes identify.
    fn key_at(&self, fragment: usize, row: usize) -> Option<ValueKey> {
        match self {
            Self::Fixed { bytes, width } => {
                let value = &bytes[row * width..(row + 1) * width];
                let bits = match *width {
                    1 => u128::from(value[0]),
                    2 => u128::from(u16::from_le_bytes(value.try_into().unwrap())),
                    4 => u128::from(u32::from_le_bytes(value.try_into().unwrap())),
                    8 => u128::from(u64::from_le_bytes(value.try_into().unwrap())),
                    16 => u128::from_le_bytes(value.try_into().unwrap()),
                    _ => return None,
                };
                Some(ValueKey {
                    bits,
                    buffers_of_fragment: None,
                })
            }
            Self::StringView(values) => Some(ValueKey::of_view(values.views()[row], fragment)),
            Self::BinaryView(values) => Some(ValueKey::of_view(values.views()[row], fragment)),
            Self::String(_) => None,
        }
    }

    /// The first row after `row` that does not hold the same value as
    /// `row`, or the fragment's length.
    fn find_run_end(&self, row: usize) -> usize {
        let next_row = row + 1;
        let run_length = match self {
            Self::Fixed { bytes, width } => match *width {
                1 => count_fixed_repeats_after::<1>(bytes, row),
                2 => count_fixed_repeats_after::<2>(bytes, row),
                4 => count_fixed_repeats_after::<4>(bytes, row),
                8 => count_fixed_repeats_after::<8>(bytes, row),
                16 => count_fixed_repeats_after::<16>(bytes, row),
                _ => {
                    let value = &bytes[row * width..next_row * width];
                    bytes[next_row * width..]
                        .chunks_exact(*width)
                        .take_while(|other| *other == value)
                        .count()
                }
            },
            Self::StringView(values) => count_repeats_after(values, row),
            Self::BinaryView(values) => count_repeats_after(values, row),
            Self::String(values) => {
                let value = values.value(row);
                (next_row..values.len())
                    .take_while(|&other| values.value(other) == value)
                    .count()
            }
        };
        next_row + run_length
    }
}

/// How many values after the one at `row` hold, one after another, the same
/// `WIDTH` bytes as it.
///
/// Values of a width known when compiling are compared as whole words.
/// Values of a width only known when running are compared by a call each.
fn count_fixed_repeats_after<const WIDTH: usize>(bytes: &[u8], row: usize) -> usize {
    let values = bytes.as_chunks::<WIDTH>().0;
    let value = values[row];
    values[row + 1..]
        .iter()
        .take_while(|&&other| other == value)
        .count()
}

/// How many rows after `row` hold, one after another, the same value as
/// `row`.
///
/// Two equal views hold the same value, which is told without reading its
/// bytes. Two views of one value differ when each points at its own copy of
/// the bytes, as the values of a page without a dictionary do. Both then
/// hold the same length and first bytes, and the copies are compared.
fn count_repeats_after<T: ByteViewType>(values: &GenericByteViewArray<T>, row: usize) -> usize
where
    T::Native: PartialEq,
{
    let views = &values.views()[row..];
    let first_view = views[0];
    let points_at_bytes = first_view as u32 > MAX_INLINE_VIEW_LEN;
    views[1..]
        .iter()
        .zip(row + 1..)
        .take_while(|&(&view, other_row)| {
            view == first_view
                || (points_at_bytes
                    && view as u64 == first_view as u64
                    && values.value(other_row) == values.value(row))
        })
        .count()
}

/// Bits that are the same only for values with the same bytes, so a value
/// seen before is recognised without reading its bytes.
#[derive(Clone, Copy, PartialEq)]
struct ValueKey {
    /// The value itself when it fits, otherwise the view that points at it.
    bits: u128,
    /// The fragment whose buffers a view points into. `None` when `bits`
    /// holds the whole value, which then matches in every fragment.
    buffers_of_fragment: Option<u32>,
}

impl ValueKey {
    fn of_view(view: u128, fragment: usize) -> Self {
        let length = view as u32;
        Self {
            bits: view,
            buffers_of_fragment: (length > MAX_INLINE_VIEW_LEN).then_some(fragment as u32),
        }
    }
}

/// Where the values looked up most recently are among the distinct values.
/// Each key has one slot and replaces the key that held it before, so this
/// stays small however many distinct values a leaf has.
struct RecentPositions {
    /// Empty once the slots were given up on.
    slots: Vec<Option<(ValueKey, u32)>>,
    /// Keys that lost their slot to another key.
    replaced_keys: usize,
    /// Keys looked for since the slots were last made, and how many of
    /// them were found.
    lookups: usize,
    found_keys: usize,
}

impl RecentPositions {
    /// Slots to start with: enough for a leaf of few distinct values, which
    /// most leaves are, and small enough to stay in the nearest cache.
    const FIRST_SLOT_COUNT: usize = 1 << 10;
    /// Slots of a leaf whose values kept replacing each other in the first
    /// ones. Without them nearly every value of such a leaf is looked up by
    /// its bytes.
    const MOST_SLOTS: usize = 1 << 14;
    /// Lookups in the most slots after which the slots are given up on if
    /// fewer than one in [`Self::FEWEST_LOOKUPS_PER_FOUND_KEY`] found its
    /// key. A leaf whose values come out of many dictionaries seldom holds
    /// the same key twice, and each lookup of its keys is then only a cost.
    const LOOKUPS_BEFORE_GIVING_UP: usize = 1 << 15;
    const FEWEST_LOOKUPS_PER_FOUND_KEY: usize = 8;

    fn new() -> Self {
        Self {
            slots: vec![None; Self::FIRST_SLOT_COUNT],
            replaced_keys: 0,
            lookups: 0,
            found_keys: 0,
        }
    }

    /// Whether keys are still looked up and remembered.
    fn is_in_use(&self) -> bool {
        !self.slots.is_empty()
    }

    fn slot_of(&self, key: &ValueKey) -> usize {
        let folded = key.bits as u64
            ^ (key.bits >> u64::BITS) as u64
            ^ u64::from(key.buffers_of_fragment.unwrap_or(u32::MAX));
        let unused_hash_bits = u64::BITS - self.slots.len().trailing_zeros();
        (folded.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> unused_hash_bits) as usize
    }

    /// Only while [`Self::is_in_use`].
    fn find(&mut self, key: &ValueKey) -> Option<u32> {
        self.lookups += 1;
        match &self.slots[self.slot_of(key)] {
            Some((recent_key, position)) if recent_key == key => {
                self.found_keys += 1;
                Some(*position)
            }
            _ => None,
        }
    }

    /// Remember `key`, which no slot holds. Only while [`Self::is_in_use`].
    fn insert(&mut self, key: ValueKey, position: u32) {
        let slot = self.slot_of(&key);
        self.replaced_keys += usize::from(self.slots[slot].is_some());
        self.slots[slot] = Some((key, position));
        if self.replaced_keys == Self::FIRST_SLOT_COUNT && self.slots.len() < Self::MOST_SLOTS {
            // The keys in use are more than the slots. They are looked up
            // by their bytes once more and then found in the new slots.
            self.slots = vec![None; Self::MOST_SLOTS];
            self.lookups = 0;
            self.found_keys = 0;
        }
        if self.slots.len() == Self::MOST_SLOTS && self.lookups == Self::LOOKUPS_BEFORE_GIVING_UP {
            if self.found_keys * Self::FEWEST_LOOKUPS_PER_FOUND_KEY < self.lookups {
                self.slots = Vec::new();
            }
            self.lookups = 0;
            self.found_keys = 0;
        }
    }
}

/// The distinct values found so far, looked up by their bytes.
///
/// The bytes are kept one value after another, apart from the leaf's own.
/// A leaf's values can be spread over many megabytes, and a lookup that
/// compared against them there would wait for memory at every value. Kept
/// together, the distinct values stay in the cache: they are fewer bytes
/// than [`DICTIONARY_PAGE_SIZE_LIMIT`].
struct DistinctBytes {
    bytes: Vec<u8>,
    /// Where each distinct value ends in `bytes`.
    ends: Vec<u32>,
    /// The hash of each distinct value.
    hashes: Vec<u64>,
    /// The position of each distinct value, found by the value's hash.
    positions: HashTable<u32>,
    hasher: RandomState,
    /// The positions of the distinct values whose bytes order lowest and
    /// highest. `None` before the first value.
    bounds: Option<(u32, u32)>,
}

impl DistinctBytes {
    fn new() -> Self {
        Self {
            bytes: Vec::new(),
            ends: Vec::new(),
            hashes: Vec::new(),
            positions: HashTable::new(),
            hasher: RandomState::new(),
            bounds: None,
        }
    }

    fn value_at(&self, position: u32) -> &[u8] {
        let position = position as usize;
        let start = match position {
            0 => 0,
            _ => self.ends[position - 1] as usize,
        };
        &self.bytes[start..self.ends[position] as usize]
    }

    fn hash(&self, value: &[u8]) -> u64 {
        self.hasher.hash_one(value)
    }

    /// Whether the distinct value at `position` is `value`, whose hash is
    /// `hash`. Two values with different hashes differ, which is told
    /// without reading the bytes of the one at `position`.
    fn holds_at(&self, position: u32, hash: u64, value: &[u8]) -> bool {
        self.hashes[position as usize] == hash && self.value_at(position) == value
    }

    /// The position of `value`, whose hash is `hash`, if it was added.
    fn find(&self, hash: u64, value: &[u8]) -> Option<u32> {
        self.positions
            .find(hash, |&position| self.holds_at(position, hash, value))
            .copied()
    }

    /// Add `value`, which [`Self::find`] did not find, and return its
    /// position.
    fn add(&mut self, hash: u64, value: &[u8]) -> u32 {
        let position = self.ends.len() as u32;
        self.bounds = Some(match self.bounds {
            Some((lowest, highest)) if value < self.value_at(lowest) => (position, highest),
            Some((lowest, highest)) if value > self.value_at(highest) => (lowest, position),
            Some(bounds) => bounds,
            None => (position, position),
        });
        self.bytes.extend_from_slice(value);
        self.ends.push(self.bytes.len() as u32);
        self.hashes.push(hash);
        let hashes = &self.hashes;
        self.positions
            .insert_unique(hash, position, |&position| hashes[position as usize]);
        position
    }
}

/// The run of equal values that a fragment's next value belongs to.
#[derive(Clone, Copy, Default)]
struct Run {
    /// The fragment row the run ends before.
    end: u32,
    /// Where the run's value is among the distinct values.
    position: u32,
}

/// How many bytes one value of `values` takes PLAIN-encoded when every value
/// takes the same, or `None` for a type whose values are each as long as
/// their bytes plus a length prefix.
fn fixed_plain_width(values: &ArrayRef) -> WriteResult<Option<usize>> {
    if matches!(
        values.data_type(),
        DataType::Utf8View | DataType::BinaryView | DataType::Utf8
    ) {
        return Ok(None);
    }
    let mut one_value = Vec::new();
    plain::encode_into(values.slice(0, 1).as_ref(), &mut one_value)?;
    Ok(Some(one_value.len()))
}

/// Whether the values from `first_value` on are certain to hold
/// `distinct_limit` distinct values or more.
///
/// Counts distinct fingerprints, which takes one bit of a table for each
/// value and no lookup of its bytes among the values before it. Values with
/// different fingerprints differ, so the distinct values are at least as
/// many as the distinct fingerprints and `true` is certain. `false` only
/// says that the count did not get there, and comes as soon as the latest
/// values held new fingerprints at a smaller share than a dictionary allows.
fn hold_distinct_values_ahead(
    values: &impl ColumnValues,
    readers: &[ValueBytes],
    first_value: usize,
    distinct_limit: usize,
) -> bool {
    const VALUES_BETWEEN_CHECKS: usize = 1024;
    // Two fingerprints seldom share a bit of this many, and when they do
    // they are counted as one.
    let bit_count = (distinct_limit * 32).next_power_of_two();
    let mut seen_bits = vec![0u64; bit_count / u64::BITS as usize];
    let unused_hash_bits = u64::BITS - bit_count.trailing_zeros();
    let mut distinct = 0;
    let mut distinct_at_last_check = 0;
    let mut looked_at = 0;
    for (fragment, offsets) in values.stretches_from(first_value) {
        for offset in offsets {
            readers[fragment].prefetch_value_at(offset + ROWS_PREFETCHED_AHEAD);
            let fingerprint = readers[fragment].fingerprint_at(offset);
            let bit =
                (fingerprint.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> unused_hash_bits) as usize;
            let word = &mut seen_bits[bit / u64::BITS as usize];
            let mask = 1 << (bit % u64::BITS as usize);
            distinct += usize::from(*word & mask == 0);
            *word |= mask;
            looked_at += 1;
            if looked_at % VALUES_BETWEEN_CHECKS == 0 {
                if distinct >= distinct_limit {
                    return true;
                }
                if (distinct - distinct_at_last_check) * MAX_DISTINCT_SHARE < VALUES_BETWEEN_CHECKS
                {
                    return false;
                }
                distinct_at_last_check = distinct;
            }
        }
    }
    distinct >= distinct_limit
}

/// Stop as soon as the dictionary would exceed either limit.
pub(super) fn collect_distinct_values(
    values: &impl ColumnValues,
) -> WriteResult<Option<DistinctValues>> {
    let distinct_limit = values.value_count().div_ceil(MAX_DISTINCT_SHARE);
    if distinct_limit <= 1 {
        return Ok(None);
    }
    let fragments = values.fragments();
    let data: Vec<_> = fragments.iter().map(|array| array.to_data()).collect();
    let Some(readers) = fragments
        .iter()
        .zip(&data)
        .map(|(array, data)| ValueBytes::try_new(array, data))
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let Some((first_fragment, _)) = values.stretches_from(0).next() else {
        return Ok(None);
    };
    let fixed_plain_width = fixed_plain_width(&fragments[first_fragment])?;

    let mut distinct_bytes = DistinctBytes::new();
    // The row each distinct value was first seen at.
    let mut first_rows = Vec::new();
    let mut plain_bytes = 0;
    let mut index_runs: Vec<IndexRun> = Vec::new();
    // The position among the distinct values of the value of the row
    // before. A value often repeats from one row to the next, above all in
    // a leaf the rows are sorted by, and a repeated value is at the same
    // position without a lookup.
    let mut previous: Option<u32> = None;
    // A fragment's values are taken in order, and equal values mostly sit
    // next to each other in it, so a value is looked up once for its whole
    // run in the fragment. The leaf takes many values in a row from one
    // fragment before it turns to another, so it is walked a stretch of
    // those at a time, and each stretch a run of equal values at a time.
    let mut run_by_fragment = vec![Run::default(); fragments.len()];
    let mut recent_positions = RecentPositions::new();
    let mut values_before_stretch = 0;
    for (fragment, offsets) in values.stretches_from(0) {
        let mut offset = offsets.start;
        while offset < offsets.end {
            let run = &mut run_by_fragment[fragment];
            if offset < run.end as usize {
                let end = offsets.end.min(run.end as usize);
                let count = (end - offset) as u32;
                match index_runs.last_mut() {
                    Some(last) if last.index == run.position => last.count += count,
                    _ => index_runs.push(IndexRun {
                        index: run.position,
                        count,
                    }),
                }
                offset = end;
                continue;
            }
            let key = match recent_positions.is_in_use() {
                true => readers[fragment].key_at(fragment, offset),
                false => None,
            };
            let position = match key.and_then(|key| recent_positions.find(&key)) {
                Some(position) => position,
                None => {
                    let value = readers[fragment].value_at(offset);
                    let hash = distinct_bytes.hash(value);
                    let position = match previous {
                        Some(previous_position)
                            if distinct_bytes.holds_at(previous_position, hash, value) =>
                        {
                            previous_position
                        }
                        _ => {
                            let found = distinct_bytes.find(hash, value);
                            if found.is_none() {
                                first_rows.push((fragment, offset));
                                plain_bytes +=
                                    fixed_plain_width.unwrap_or(size_of::<u32>() + value.len());
                                if first_rows.len() >= distinct_limit
                                    || plain_bytes >= DICTIONARY_PAGE_SIZE_LIMIT
                                {
                                    return Ok(None);
                                }
                                // Collecting a value costs a lookup of its
                                // bytes. Where most values are new, the
                                // limit is reached by counting instead.
                                let values_so_far =
                                    values_before_stretch + (offset - offsets.start) + 1;
                                if first_rows.len() == DISTINCT_VALUES_BEFORE_COUNTING_AHEAD
                                    && values_so_far
                                        <= MAX_DISTINCT_SHARE
                                            * DISTINCT_VALUES_BEFORE_COUNTING_AHEAD
                                    && hold_distinct_values_ahead(
                                        values,
                                        &readers,
                                        values_so_far,
                                        distinct_limit,
                                    )
                                {
                                    return Ok(None);
                                }
                            }
                            let position = found.unwrap_or_else(|| distinct_bytes.add(hash, value));
                            previous = Some(position);
                            position
                        }
                    };
                    if let Some(key) = key {
                        recent_positions.insert(key, position);
                    }
                    position
                }
            };
            *run = Run {
                end: readers[fragment].find_run_end(offset) as u32,
                position,
            };
            readers[fragment].prefetch_value_at(offset + ROWS_PREFETCHED_AHEAD);
        }
        values_before_stretch += offsets.len();
    }
    // Only the distinct values need a contiguous array. All other rows
    // are already represented by their dictionary indices.
    let arrays: Vec<_> = fragments.iter().map(|array| array.as_ref()).collect();
    let distinct = arrow_select::interleave::interleave(&arrays, &first_rows)?;
    let orders_as_its_bytes = matches!(distinct.data_type(), DataType::Utf8View | DataType::Utf8);
    Ok(Some(DistinctValues {
        values: distinct,
        bounds: distinct_bytes.bounds.filter(|_| orders_as_its_bytes),
        index_runs,
    }))
}
