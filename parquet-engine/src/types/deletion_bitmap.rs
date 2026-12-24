//! The rows deleted from a data file, by position in the file
//! ([`DeletionBitmap`]).
//!
//! A scan asks three things of a file's deleted rows, all over a range of
//! positions: whether any is deleted, how many are, and which rows are left
//! live, as a bit per row for the decoder.
//!
//! The positions are a 64-bit roaring bitmap in the portable format, read
//! from the bytes it is stored in: nothing is decoded into another form.
//! Those are the bytes a table format stores the positions as, held as a
//! read through the compressed cache handed them back, or the bytes the
//! cache of deleted rows keeps of the positions a scan gathered (see
//! [`crate::reading::deleted_positions`]). So a file's deleted rows cost what
//! its deleted positions take in that form, not a bit per row.
//!
//! The format is the number of 32-bit bitmaps, then each one after the high
//! 32 bits of its positions, ascending. A 32-bit bitmap is a list of
//! containers of the positions sharing their high 16 bits: an array of
//! positions, a bitmap of 65536 bits, or a list of runs.
//!
//! Reading a bitmap lists where each container's bytes are, an entry per
//! 65536 positions that hold a deleted one, and keeps the list on the heap.
//! A question about a range of positions is answered from the containers the
//! range reaches: one wholly inside it by its count alone, the others by
//! their bytes where they are. A container that crosses from one piece of
//! the bytes to the next (see [`SegmentedBytes`]) is copied for the question
//! that reaches it.
//!
//! What is checked of the bytes is their framing: that the bitmaps and the
//! containers ascend and end where the bytes do. The positions within a
//! container are taken to ascend, and a container to hold as many as it
//! says, as the format has its writer store them.

use crate::types::deletion_bitmap_builder::DeletionBitmapBuilder;
use crate::types::segmented_bytes::SegmentedBytes;
use arrow_buffer::{BooleanBuffer, Buffer};
use bytes::Bytes;
use roaring::RoaringTreemap;
use std::borrow::Cow;
use std::ops::Range;

pub(crate) const WORD_BITS: u64 = u64::BITS as u64;
/// How many positions share a container.
pub(crate) const CONTAINER_POSITIONS: u64 = 1 << 16;
pub(crate) const WORDS_PER_CONTAINER: u64 = CONTAINER_POSITIONS / WORD_BITS;
/// How many containers share a 32-bit bitmap.
pub(crate) const CONTAINERS_PER_BITMAP: u64 = 1 << 16;
/// The cookie of a 32-bit bitmap with run containers; its high 16 bits hold
/// the container count less one.
pub(crate) const COOKIE_WITH_RUNS: u32 = 12347;
/// The cookie of a 32-bit bitmap without run containers.
pub(crate) const COOKIE_WITHOUT_RUNS: u32 = 12346;
/// A bitmap with runs writes container offsets only from this many
/// containers on.
pub(crate) const OFFSETS_FROM_CONTAINERS: usize = 4;
/// A container of more positions than this is a bitmap container.
pub(crate) const ARRAY_CONTAINER_MAX: usize = 4096;
pub(crate) const BITMAP_CONTAINER_BYTES: usize = 8192;

/// A position a table format names as deleted that no row of the data file
/// has.
#[derive(Debug, thiserror::Error)]
#[error("position {position} is deleted from a data file of {row_count} rows")]
pub struct PositionOutsideFile {
    pub position: i128,
    pub row_count: u64,
}

/// Bytes that are no roaring bitmap of a data file's deleted positions.
#[derive(Debug, thiserror::Error)]
pub enum DeletionBitmapError {
    #[error("{0}")]
    Malformed(String),
    #[error(transparent)]
    OutsideFile(#[from] PositionOutsideFile),
}

fn refuse_malformed<T>(message: String) -> Result<T, DeletionBitmapError> {
    Err(DeletionBitmapError::Malformed(message))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ContainerKind {
    /// 16-bit positions, ascending.
    Array,
    /// 65536 bits as 64-bit little-endian words.
    Bitmap,
    /// Pairs of a 16-bit first position and a 16-bit length less one,
    /// ascending.
    Runs,
}

/// One container of a bitmap: the deleted positions among
/// `first_position..first_position + 65536`.
#[derive(Clone, Debug)]
struct Container {
    first_position: u64,
    kind: ContainerKind,
    cardinality: u32,
    /// Where its positions, words or runs are among the bytes.
    values: Range<usize>,
}

/// A range of one container's positions, as offsets from its first.
#[derive(Clone, Copy)]
struct Reach {
    start: u32,
    end: u32,
}

impl Reach {
    /// Whether it starts at the container's first position: no position of
    /// the container comes before it.
    fn starts_container(self) -> bool {
        self.start == 0
    }

    /// Whether it ends past the container's last position: every position
    /// of the container is short of its end.
    fn ends_container(self) -> bool {
        self.end as u64 == CONTAINER_POSITIONS
    }

    fn is_whole(self) -> bool {
        self.starts_container() && self.ends_container()
    }
}

impl Container {
    /// The position past this container's last, short of it by one for the
    /// container of the highest positions there are.
    fn compute_end_position(&self) -> u64 {
        self.first_position.saturating_add(CONTAINER_POSITIONS)
    }

    /// The part of `positions`, which reach this container, that its
    /// positions cover.
    fn find_reach_of(&self, positions: &Range<u64>) -> Reach {
        let start = positions.start.max(self.first_position) - self.first_position;
        let end = positions.end.min(self.compute_end_position()) - self.first_position;
        Reach {
            start: start as u32,
            end: end as u32,
        }
    }
}

/// A value of an array container, as an offset.
fn read_value(value: &[u8; 2]) -> u32 {
    u16::from_le_bytes(*value) as u32
}

/// The values of an array container from the first at or past the start of
/// `reach` on, where a search of values that ascend finds it: every value,
/// with no search, where `reach` starts the container.
fn skip_values_before_reach(bytes: &[u8], reach: Reach) -> &[[u8; 2]] {
    let values = bytes.as_chunks::<2>().0;
    if reach.starts_container() {
        return values;
    }
    &values[values.partition_point(|value| read_value(value) < reach.start)..]
}

/// The values of an array container within `reach`, where a search of
/// values that ascend finds them: up to the last, with no search, where
/// `reach` ends the container.
fn view_reached_values(bytes: &[u8], reach: Reach) -> &[[u8; 2]] {
    let values = skip_values_before_reach(bytes, reach);
    if reach.ends_container() {
        return values;
    }
    &values[..values.partition_point(|value| read_value(value) < reach.end)]
}

/// Whether an array container holds a value within `reach`: the first one
/// at or past the start of `reach` is short of its end.
fn holds_value_in(bytes: &[u8], reach: Reach) -> bool {
    skip_values_before_reach(bytes, reach)
        .first()
        .is_some_and(|value| read_value(value) < reach.end)
}

/// The values of an array container within `reach`, as offsets. Of values
/// that do not ascend, against the format, the search may find some outside
/// `reach`, which are passed over.
fn list_reached_values(bytes: &[u8], reach: Reach) -> impl Iterator<Item = u32> + '_ {
    view_reached_values(bytes, reach)
        .iter()
        .map(read_value)
        .filter(move |value| (reach.start..reach.end).contains(value))
}

/// A run of a run container, as the offsets of its positions.
fn read_run(run: &[u8; 4]) -> Range<u32> {
    let start = u16::from_le_bytes([run[0], run[1]]) as u32;
    let length = u16::from_le_bytes([run[2], run[3]]) as u32 + 1;
    start..start + length
}

/// The runs of a run container, each as the offsets of its positions.
fn list_runs(bytes: &[u8]) -> impl DoubleEndedIterator<Item = Range<u32>> + '_ {
    bytes.as_chunks::<4>().0.iter().map(read_run)
}

/// The runs of a run container from the first that ends past the start of
/// `reach` on, where a search of runs that ascend finds it: every run, with
/// no search, where `reach` starts the container.
fn skip_runs_before_reach(bytes: &[u8], reach: Reach) -> &[[u8; 4]] {
    let runs = bytes.as_chunks::<4>().0;
    if reach.starts_container() {
        return runs;
    }
    &runs[runs.partition_point(|run| read_run(run).end <= reach.start)..]
}

/// The runs of a run container that hold a position within `reach`, where a
/// search of runs that ascend finds them: up to the first that starts at or
/// past the end of `reach`, or to the last, with no search, where `reach`
/// ends the container.
fn view_reached_runs(bytes: &[u8], reach: Reach) -> &[[u8; 4]] {
    let runs = skip_runs_before_reach(bytes, reach);
    if reach.ends_container() {
        return runs;
    }
    &runs[..runs.partition_point(|run| read_run(run).start < reach.end)]
}

/// Whether a run container holds a position within `reach`: the first run
/// that ends past the start of `reach` starts short of its end.
fn holds_run_in(bytes: &[u8], reach: Reach) -> bool {
    skip_runs_before_reach(bytes, reach)
        .first()
        .is_some_and(|run| read_run(run).start < reach.end)
}

/// The part of each run of a run container within `reach`. Of runs that do
/// not ascend, against the format, the search may find some outside `reach`,
/// which are passed over.
fn list_reached_runs(bytes: &[u8], reach: Reach) -> impl Iterator<Item = Range<u32>> + '_ {
    view_reached_runs(bytes, reach)
        .iter()
        .map(read_run)
        .map(move |run| run.start.max(reach.start)..run.end.min(reach.end))
        .filter(|run| run.start < run.end)
}

/// Word `index` of a bitmap container.
fn load_container_word(bytes: &[u8], index: usize) -> u64 {
    let word = &bytes[index * 8..index * 8 + 8];
    u64::from_le_bytes(word.try_into().expect("a whole word"))
}

/// The words of a bitmap container that `reach` touches, each under its
/// index with the bits outside `reach` cleared.
fn list_reached_words(bytes: &[u8], reach: Reach) -> impl Iterator<Item = (usize, u64)> + '_ {
    let bits = WORD_BITS as u32;
    let first = (reach.start / bits) as usize;
    let last = (reach.end.div_ceil(bits) as usize).saturating_sub(1);
    let words = if reach.end > reach.start {
        first..last + 1
    } else {
        0..0
    };
    words.map(move |index| {
        let mut word = load_container_word(bytes, index);
        if index == first {
            word &= u64::MAX << (reach.start % bits);
        }
        if index == last && !reach.end.is_multiple_of(bits) {
            word &= u64::MAX >> (bits - reach.end % bits);
        }
        (index, word)
    })
}

/// The first and the last word of a bitmap container that `reach`, which
/// holds a position, touches, each under its index with the bits outside
/// `reach` cleared: one word where `reach` touches no other.
fn list_edge_words(bytes: &[u8], reach: Reach) -> impl Iterator<Item = (usize, u64)> + '_ {
    let (first, last) = find_edge_words(reach);
    [first, last]
        .into_iter()
        .take(1 + usize::from(last != first))
        .flat_map(move |edge| list_reached_words(bytes, clip_reach_to_word(reach, edge)))
}

/// The bytes of the words of a bitmap container between the first and the
/// last that `reach`, which holds a position, touches: every bit of them is
/// within `reach`.
fn view_inner_words(bytes: &[u8], reach: Reach) -> &[[u8; 8]] {
    let (first, last) = find_edge_words(reach);
    if last <= first + 1 {
        return &[];
    }
    bytes[(first + 1) * 8..last * 8].as_chunks::<8>().0
}

/// The indices of the first and the last word of a bitmap container that
/// `reach`, which holds a position, touches.
fn find_edge_words(reach: Reach) -> (usize, usize) {
    let bits = WORD_BITS as u32;
    (
        (reach.start / bits) as usize,
        ((reach.end - 1) / bits) as usize,
    )
}

/// How many bits a bitmap container's `bytes` set within `reach`.
fn count_bits_of_words(bytes: &[u8], reach: Reach) -> u64 {
    if reach.start >= reach.end {
        return 0;
    }
    let count_bits = |word: u64| word.count_ones() as u64;
    let in_edge_words: u64 = list_edge_words(bytes, reach)
        .map(|(_, word)| count_bits(word))
        .sum();
    let in_inner_words: u64 = view_inner_words(bytes, reach)
        .iter()
        .map(|word| count_bits(u64::from_le_bytes(*word)))
        .sum();
    in_edge_words + in_inner_words
}

/// Whether a bitmap container's `bytes` set a bit within `reach`.
fn holds_bit_in(bytes: &[u8], reach: Reach) -> bool {
    if reach.start >= reach.end {
        return false;
    }
    list_edge_words(bytes, reach).any(|(_, word)| word != 0)
        || view_inner_words(bytes, reach)
            .iter()
            .any(|word| *word != [0; 8])
}

/// Clear bits `bits` of `words`.
fn clear_bit_range(words: &mut [u64], bits: Range<usize>) {
    let mut bit = bits.start;
    while bit < bits.end {
        let in_word = bit % WORD_BITS as usize;
        let run = (WORD_BITS as usize - in_word).min(bits.end - bit);
        let mask = if run == WORD_BITS as usize {
            u64::MAX
        } else {
            ((1u64 << run) - 1) << in_word
        };
        words[bit / WORD_BITS as usize] &= !mask;
        bit += run;
    }
}

/// Clear in `live` the bits a bitmap container's `bytes` set within `reach`:
/// bit `offset + first_bit` for position `offset` of the container, which is
/// never negative for a position within `reach`.
fn clear_bits_of_words(live: &mut [u64], bytes: &[u8], reach: Reach, first_bit: i64) {
    if reach.start >= reach.end {
        return;
    }
    // The first and last words `reach` touches may reach outside it, and
    // are cleared a masked word at a time.
    for (index, word) in list_edge_words(bytes, reach) {
        clear_bits_of_word(live, word, index as i64 * WORD_BITS as i64 + first_bit);
    }
    let inner = view_inner_words(bytes, reach);
    if inner.is_empty() {
        return;
    }
    // The words between lie wholly within `reach`, and all go to `live` at
    // the same shift.
    let (first, _) = find_edge_words(reach);
    let bit = ((first + 1) as i64 * WORD_BITS as i64 + first_bit) as usize;
    let (into, shift) = (bit / WORD_BITS as usize, bit % WORD_BITS as usize);
    if shift == 0 {
        for (live, word) in live[into..into + inner.len()].iter_mut().zip(inner) {
            *live &= !u64::from_le_bytes(*word);
        }
        return;
    }
    let mut carried = 0;
    for (live, word) in live[into..into + inner.len()].iter_mut().zip(inner) {
        let word = u64::from_le_bytes(*word);
        *live &= !(word << shift | carried);
        carried = word >> (WORD_BITS as usize - shift);
    }
    // The last word of `reach` follows, so `live` has a word for the carry.
    live[into + inner.len()] &= !carried;
}

/// The part of `reach` within word `index` of a bitmap container.
fn clip_reach_to_word(reach: Reach, index: usize) -> Reach {
    let word_start = index as u32 * WORD_BITS as u32;
    Reach {
        start: reach.start.max(word_start),
        end: reach.end.min(word_start + WORD_BITS as u32),
    }
}

/// Clear in `live` the bits `word` sets, its lowest bit being bit `bit` of
/// `live`. A word reaching back before the first bit holds no set bit
/// there.
fn clear_bits_of_word(live: &mut [u64], word: u64, bit: i64) {
    if word == 0 {
        return;
    }
    let (bit, word) = if bit < 0 {
        (0, word >> (-bit) as u32)
    } else {
        (bit as usize, word)
    };
    let (into, shift) = (bit / WORD_BITS as usize, bit % WORD_BITS as usize);
    live[into] &= !(word << shift);
    if shift != 0 && word >> (WORD_BITS as usize - shift) != 0 {
        live[into + 1] &= !(word >> (WORD_BITS as usize - shift));
    }
}

/// The positions deleted from a data file: a 64-bit roaring bitmap, read
/// where its bytes are. A position past the last one held is not deleted.
///
/// It holds the bytes until it is dropped: its last holder has to drop it on
/// a worker when they are a cache's.
pub struct DeletionBitmap {
    bytes: SegmentedBytes,
    /// Where in `bytes` the roaring bitmap is.
    vector: Range<usize>,
    /// Ascending by their positions.
    containers: Vec<Container>,
}

impl std::fmt::Debug for DeletionBitmap {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DeletionBitmap")
            .field("bytes", &self.bytes.len())
            .field("containers", &self.containers.len())
            .finish()
    }
}

impl DeletionBitmap {
    /// The bitmap of `positions`, read as the bytes they serialize to, on
    /// the heap.
    pub fn from_treemap(positions: &RoaringTreemap) -> Self {
        let mut bytes = Vec::with_capacity(positions.serialized_size());
        positions
            .serialize_into(&mut bytes)
            .expect("writing to memory does not fail");
        Self::from_heap_bytes(bytes)
    }

    /// The bitmap `bytes` hold whole, as this engine wrote it.
    pub(crate) fn from_heap_bytes(bytes: Vec<u8>) -> Self {
        let len = bytes.len();
        let bytes = SegmentedBytes::new(vec![Bytes::from(bytes)]);
        Self::from_roaring(bytes, 0..len, None).expect("a bitmap this engine wrote")
    }

    /// The bitmap `vector` of `bytes` stores as a 64-bit roaring bitmap in
    /// the portable format, read where the bytes are. With `row_count`, a
    /// bitmap holding a position no row of a file of that many rows has is
    /// refused.
    pub fn from_roaring(
        bytes: SegmentedBytes,
        vector: Range<usize>,
        row_count: Option<u64>,
    ) -> Result<Self, DeletionBitmapError> {
        if vector.start > vector.end || vector.end > bytes.len() {
            return refuse_malformed(format!(
                "a bitmap at bytes {vector:?} of the {} bytes read",
                bytes.len()
            ));
        }
        let mut reader = Reader {
            bytes: &bytes,
            at: vector.start,
            end: vector.end,
        };
        let bitmap_count = u64::from_le_bytes(reader.take_array()?);
        let mut containers = Vec::new();
        let mut last_key = None;
        for _ in 0..bitmap_count {
            let key = u32::from_le_bytes(reader.take_array()?);
            if last_key.is_some_and(|last| key <= last) {
                return refuse_malformed(format!("bitmap key {key} does not ascend"));
            }
            last_key = Some(key);
            read_bitmap(&mut reader, (key as u64) << 32, &mut containers)?;
        }
        if reader.at != reader.end {
            return refuse_malformed(format!(
                "{} bytes follow the last bitmap",
                reader.end - reader.at
            ));
        }
        let deleted = Self {
            bytes,
            vector,
            containers,
        };
        if let Some(row_count) = row_count
            && let Some(last) = deleted.find_last_position()
            && last >= row_count
        {
            return Err(PositionOutsideFile {
                position: last as i128,
                row_count,
            }
            .into());
        }
        Ok(deleted)
    }

    /// How many bytes the roaring bitmap takes.
    pub(crate) fn count_roaring_bytes(&self) -> usize {
        self.vector.len()
    }

    /// Hand `write` the bytes of the roaring bitmap in order, a piece at a
    /// time: bytes [`from_roaring`](Self::from_roaring) reads as this bitmap.
    pub(crate) fn write_roaring_bytes(&self, write: impl FnMut(&[u8])) {
        self.bytes.visit_slices(self.vector.clone(), write);
    }

    /// The bytes of `container`'s values.
    fn view_values_of(&self, container: &Container) -> Cow<'_, [u8]> {
        self.bytes.slice(container.values.clone())
    }

    /// The highest deleted position.
    fn find_last_position(&self) -> Option<u64> {
        self.containers.iter().rev().find_map(|container| {
            let values = self.view_values_of(container);
            let offset = match container.kind {
                ContainerKind::Array => values
                    .as_chunks::<2>()
                    .0
                    .last()
                    .map(|value| u16::from_le_bytes(*value) as u64),
                ContainerKind::Runs => list_runs(&values).next_back().map(|run| run.end as u64 - 1),
                ContainerKind::Bitmap => (0..WORDS_PER_CONTAINER as usize)
                    .rev()
                    .map(|index| (index, load_container_word(&values, index)))
                    .find(|(_, word)| *word != 0)
                    .map(|(index, word)| {
                        index as u64 * WORD_BITS + (WORD_BITS - 1 - word.leading_zeros() as u64)
                    }),
            };
            offset.map(|offset| container.first_position + offset)
        })
    }

    /// The containers holding positions of `positions`.
    fn find_containers_in(&self, positions: &Range<u64>) -> &[Container] {
        if positions.start >= positions.end {
            return &[];
        }
        let first = self
            .containers
            .partition_point(|container| container.compute_end_position() <= positions.start);
        let past = self
            .containers
            .partition_point(|container| container.first_position < positions.end);
        &self.containers[first..past.max(first)]
    }

    /// Whether any of `positions` is deleted.
    pub fn any_deleted_in(&self, positions: Range<u64>) -> bool {
        self.find_containers_in(&positions)
            .iter()
            .any(|container| self.holds_deleted_in(container, container.find_reach_of(&positions)))
    }

    /// Whether any position of `container` within `reach` is deleted, which
    /// the first one found there says.
    fn holds_deleted_in(&self, container: &Container, reach: Reach) -> bool {
        if reach.is_whole() {
            return container.cardinality > 0;
        }
        let values = self.view_values_of(container);
        match container.kind {
            ContainerKind::Array => holds_value_in(&values, reach),
            ContainerKind::Bitmap => holds_bit_in(&values, reach),
            ContainerKind::Runs => holds_run_in(&values, reach),
        }
    }

    /// How many of `positions` are deleted.
    pub fn count_deleted_in(&self, positions: Range<u64>) -> u64 {
        self.find_containers_in(&positions)
            .iter()
            .map(|container| {
                self.count_in_container(container, container.find_reach_of(&positions))
            })
            .sum()
    }

    /// How many positions of `container` within `reach` are deleted.
    fn count_in_container(&self, container: &Container, reach: Reach) -> u64 {
        if reach.is_whole() {
            return container.cardinality as u64;
        }
        let values = self.view_values_of(container);
        match container.kind {
            ContainerKind::Array => view_reached_values(&values, reach).len() as u64,
            ContainerKind::Bitmap => count_bits_of_words(&values, reach),
            ContainerKind::Runs => list_reached_runs(&values, reach)
                .map(|run| run.len() as u64)
                .sum(),
        }
    }

    /// The deleted positions among `positions`, ascending.
    pub fn list_deleted_in(&self, positions: Range<u64>) -> Vec<u64> {
        let mut deleted = Vec::new();
        for container in self.find_containers_in(&positions) {
            let reach = container.find_reach_of(&positions);
            let first = container.first_position;
            let values = self.view_values_of(container);
            match container.kind {
                ContainerKind::Array => deleted.extend(
                    list_reached_values(&values, reach).map(|offset| first + offset as u64),
                ),
                ContainerKind::Bitmap => {
                    for (index, mut word) in list_reached_words(&values, reach) {
                        while word != 0 {
                            let bit = word.trailing_zeros() as u64;
                            word &= word - 1;
                            deleted.push(first + index as u64 * WORD_BITS + bit);
                        }
                    }
                }
                ContainerKind::Runs => {
                    for run in list_reached_runs(&values, reach) {
                        deleted.extend(run.map(|offset| first + offset as u64));
                    }
                }
            }
        }
        deleted
    }

    /// One bit per position of `positions`, set for those not deleted, when
    /// any of them is deleted.
    pub fn live_rows_in(&self, positions: Range<u64>) -> Option<BooleanBuffer> {
        let containers = self.find_containers_in(&positions);
        let first_holding = containers.iter().position(|container| {
            self.holds_deleted_in(container, container.find_reach_of(&positions))
        })?;
        Some(self.mark_live_rows(&positions, &containers[first_holding..]))
    }

    /// One bit per position of `positions`, cleared for those `containers`
    /// hold: the containers that hold every deleted one of them.
    fn mark_live_rows(&self, positions: &Range<u64>, containers: &[Container]) -> BooleanBuffer {
        let len = (positions.end - positions.start) as usize;
        let mut live = vec![u64::MAX; len.div_ceil(WORD_BITS as usize)];
        for container in containers {
            let reach = container.find_reach_of(positions);
            let values = self.view_values_of(container);
            // The bit of `live` a position of the container goes to is its
            // offset in the container plus this.
            let first_bit = container.first_position.wrapping_sub(positions.start) as i64;
            match container.kind {
                ContainerKind::Array => {
                    for offset in list_reached_values(&values, reach) {
                        let bit = (offset as i64 + first_bit) as usize;
                        live[bit / WORD_BITS as usize] &= !(1 << (bit % WORD_BITS as usize));
                    }
                }
                ContainerKind::Bitmap => clear_bits_of_words(&mut live, &values, reach, first_bit),
                ContainerKind::Runs => {
                    for run in list_reached_runs(&values, reach) {
                        let bits = (run.start as i64 + first_bit) as usize
                            ..(run.end as i64 + first_bit) as usize;
                        clear_bit_range(&mut live, bits);
                    }
                }
            }
        }
        BooleanBuffer::new(Buffer::from_vec(live), 0, len)
    }

    /// Mark every position this bitmap holds deleted in `gathered`.
    pub(crate) fn add_to(
        &self,
        gathered: &DeletionBitmapBuilder,
    ) -> Result<(), PositionOutsideFile> {
        for container in &self.containers {
            let first = container.first_position;
            let values = self.view_values_of(container);
            match container.kind {
                ContainerKind::Array => {
                    let positions = values
                        .as_chunks::<2>()
                        .0
                        .iter()
                        .map(|value| first + u16::from_le_bytes(*value) as u64);
                    gathered.add_ascending_positions(positions)?;
                }
                ContainerKind::Bitmap => {
                    gathered.add_words((first / WORD_BITS) as usize, &values)?;
                }
                ContainerKind::Runs => {
                    for run in list_runs(&values) {
                        gathered.add_range(first + run.start as u64..first + run.end as u64)?;
                    }
                }
            }
        }
        Ok(())
    }
}

/// Read one 32-bit bitmap of positions `high` on, listing its containers in
/// `containers`.
fn read_bitmap(
    reader: &mut Reader,
    high: u64,
    containers: &mut Vec<Container>,
) -> Result<(), DeletionBitmapError> {
    let cookie = u32::from_le_bytes(reader.take_array()?);
    let (container_count, run_flags) = if cookie & 0xFFFF == COOKIE_WITH_RUNS {
        let container_count = (cookie >> 16) as usize + 1;
        let run_flags = reader.take(container_count.div_ceil(8))?.into_owned();
        (container_count, Some(run_flags))
    } else if cookie == COOKIE_WITHOUT_RUNS {
        let container_count = u32::from_le_bytes(reader.take_array()?) as usize;
        (container_count, None)
    } else {
        return refuse_malformed(format!("unknown bitmap cookie {cookie:#x}"));
    };
    if container_count as u64 > CONTAINERS_PER_BITMAP {
        return refuse_malformed(format!("a bitmap of {container_count} containers"));
    }
    let headers = reader.take(container_count * 4)?.into_owned();
    if run_flags.is_none() || container_count >= OFFSETS_FROM_CONTAINERS {
        reader.skip(container_count * 4)?;
    }
    let mut last_key = None;
    for (index, header) in headers.as_chunks::<4>().0.iter().enumerate() {
        let key = u16::from_le_bytes([header[0], header[1]]);
        if last_key.is_some_and(|last| key <= last) {
            return refuse_malformed(format!("container key {key} does not ascend"));
        }
        last_key = Some(key);
        let cardinality = u16::from_le_bytes([header[2], header[3]]) as usize + 1;
        let is_run = run_flags
            .as_ref()
            .is_some_and(|flags| flags[index / 8] >> (index % 8) & 1 == 1);
        let (kind, len) = if is_run {
            let run_count = u16::from_le_bytes(reader.take_array()?) as usize;
            (ContainerKind::Runs, run_count * 4)
        } else if cardinality <= ARRAY_CONTAINER_MAX {
            (ContainerKind::Array, cardinality * 2)
        } else {
            (ContainerKind::Bitmap, BITMAP_CONTAINER_BYTES)
        };
        let start = reader.at;
        reader.skip(len)?;
        containers.push(Container {
            first_position: high | (key as u64) << 16,
            kind,
            cardinality: cardinality as u32,
            values: start..start + len,
        });
    }
    Ok(())
}

/// The bytes of a bitmap still to be read.
struct Reader<'a> {
    bytes: &'a SegmentedBytes,
    at: usize,
    end: usize,
}

impl<'a> Reader<'a> {
    fn skip(&mut self, len: usize) -> Result<(), DeletionBitmapError> {
        let left = self.end - self.at;
        if len > left {
            return refuse_malformed(format!("it ends {} bytes short", len - left));
        }
        self.at += len;
        Ok(())
    }

    fn take(&mut self, len: usize) -> Result<Cow<'a, [u8]>, DeletionBitmapError> {
        let start = self.at;
        self.skip(len)?;
        Ok(self.bytes.slice(start..start + len))
    }

    fn take_array<const N: usize>(&mut self) -> Result<[u8; N], DeletionBitmapError> {
        Ok(self.take(N)?.as_ref().try_into().expect("N bytes"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn serialize(positions: &RoaringTreemap) -> Vec<u8> {
        let mut bytes = Vec::new();
        positions.serialize_into(&mut bytes).unwrap();
        bytes
    }

    /// `bytes` cut into segments of `segment_len` bytes.
    fn cut(bytes: &[u8], segment_len: usize) -> SegmentedBytes {
        let segments = bytes.chunks(segment_len).map(Bytes::copy_from_slice);
        SegmentedBytes::new(segments.collect())
    }

    /// Positions in an array container, a bitmap container and a run
    /// container, with a few past the first 32 bits.
    fn build_positions_of_every_container_kind() -> RoaringTreemap {
        let mut positions: RoaringTreemap = (0..70_000u64).filter(|p| p % 3 == 0).collect();
        positions.extend([200_000, 200_017, (1 << 32) + 5, (1 << 32) + 70_000]);
        positions.insert_range(300_000..300_500);
        positions.optimize();
        positions
    }

    /// The positions of `range` a bitmap marks as not live.
    fn list_rows_not_live(bitmap: &DeletionBitmap, range: Range<u64>) -> Vec<u64> {
        let Some(live) = bitmap.live_rows_in(range.clone()) else {
            return Vec::new();
        };
        (0..live.len())
            .filter(|&row| !live.value(row))
            .map(|row| range.start + row as u64)
            .collect()
    }

    /// Check every question about `range` against the positions `expected`
    /// holds.
    fn assert_range_is_answered_as(
        bitmap: &DeletionBitmap,
        expected: &RoaringTreemap,
        range: Range<u64>,
    ) {
        let expected: Vec<u64> = expected
            .iter()
            .filter(|position| range.contains(position))
            .collect();
        assert_eq!(bitmap.list_deleted_in(range.clone()), expected, "{range:?}");
        assert_eq!(
            bitmap.count_deleted_in(range.clone()),
            expected.len() as u64,
            "{range:?}"
        );
        assert_eq!(
            bitmap.any_deleted_in(range.clone()),
            !expected.is_empty(),
            "{range:?}"
        );
        assert_eq!(
            bitmap.live_rows_in(range.clone()).is_some(),
            !expected.is_empty(),
            "{range:?}"
        );
        assert_eq!(
            list_rows_not_live(bitmap, range.clone()),
            expected,
            "{range:?}"
        );
    }

    /// A step of a generator of the same numbers every run.
    fn next_random(state: &mut u64) -> u64 {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        *state
    }

    #[test]
    fn a_bitmap_holds_a_container_of_each_kind() {
        let positions = build_positions_of_every_container_kind();

        let bitmap = DeletionBitmap::from_treemap(&positions);

        let kinds: Vec<ContainerKind> = bitmap.containers.iter().map(|c| c.kind).collect();
        assert!(kinds.contains(&ContainerKind::Array));
        assert!(kinds.contains(&ContainerKind::Bitmap));
        assert!(kinds.contains(&ContainerKind::Runs));
        assert_eq!(
            bitmap.list_deleted_in(0..u64::MAX),
            positions.iter().collect::<Vec<_>>()
        );
    }

    #[test]
    fn ranges_that_start_and_end_inside_containers_are_answered_as_the_positions_say() {
        let positions = build_positions_of_every_container_kind();
        let bitmap = DeletionBitmap::from_treemap(&positions);
        let ranges = [
            0..1,
            1..3,
            100..65_536,
            65_530..65_600,
            65_536..131_072,
            69_990..200_001,
            200_001..200_017,
            299_990..300_010,
            300_499..300_501,
            (1 << 32) - 10..(1 << 32) + 6,
            (1 << 32) + 6..(1 << 32) + 70_001,
        ];

        for range in ranges {
            let expected: Vec<u64> = positions
                .iter()
                .filter(|position| range.contains(position))
                .collect();
            assert_eq!(bitmap.list_deleted_in(range.clone()), expected, "{range:?}");
            assert_eq!(
                bitmap.count_deleted_in(range.clone()),
                expected.len() as u64
            );
            assert_eq!(bitmap.any_deleted_in(range.clone()), !expected.is_empty());
            assert_eq!(list_rows_not_live(&bitmap, range.clone()), expected);
        }
    }

    #[test]
    fn generated_positions_are_answered_as_the_roaring_crate_answers() {
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        for round in 0..20 {
            // Some containers get few positions, some many, some runs.
            let mut positions = RoaringTreemap::new();
            for container in 0..6u64 {
                let first = container * 65_536 + (round % 2) * (1 << 32);
                match next_random(&mut state) % 3 {
                    0 => {
                        positions.extend((0..50).map(|_| first + next_random(&mut state) % 65_536))
                    }
                    1 => positions
                        .extend((0..9_000).map(|_| first + next_random(&mut state) % 65_536)),
                    _ => {
                        let start = first + next_random(&mut state) % 60_000;
                        positions.insert_range(start..start + 1 + next_random(&mut state) % 5_000);
                    }
                }
            }
            positions.optimize();
            let bitmap = DeletionBitmap::from_treemap(&positions);
            let base = (round % 2) * (1 << 32);

            for _ in 0..40 {
                let start = base + next_random(&mut state) % 400_000;
                let range = start..start + next_random(&mut state) % 140_000;
                let expected: Vec<u64> = positions
                    .iter()
                    .filter(|position| range.contains(position))
                    .collect();
                assert_eq!(bitmap.list_deleted_in(range.clone()), expected, "{range:?}");
                assert_eq!(
                    bitmap.count_deleted_in(range.clone()),
                    expected.len() as u64
                );
                assert_eq!(bitmap.any_deleted_in(range.clone()), !expected.is_empty());
                assert_eq!(list_rows_not_live(&bitmap, range.clone()), expected);
            }
        }
    }

    #[test]
    fn a_range_inside_a_run_container_is_answered_from_the_runs_it_reaches() {
        let mut positions = RoaringTreemap::new();
        for start in (0..60_000u64).step_by(100) {
            positions.insert_range(start..start + 40);
        }
        positions.optimize();
        let bitmap = DeletionBitmap::from_treemap(&positions);
        let ranges = [
            30_010..30_020,
            30_039..30_101,
            30_040..30_100,
            29_950..30_250,
            0..41,
            59_939..59_941,
            59_940..65_536,
        ];

        for range in ranges {
            assert_range_is_answered_as(&bitmap, &positions, range);
        }
        assert_eq!(bitmap.containers[0].kind, ContainerKind::Runs);
    }

    #[test]
    fn a_range_inside_a_bitmap_container_is_answered_from_the_words_it_reaches() {
        let positions: RoaringTreemap = (0..65_536u64).filter(|p| p % 3 == 0).collect();
        let bitmap = DeletionBitmap::from_treemap(&positions);
        // Within one word, one word, two words, three, and all but the
        // first or the last word.
        let ranges = [
            70..100,
            64..128,
            100..150,
            60..130,
            64..65_536,
            0..65_472,
            1..65_535,
        ];

        for range in ranges {
            assert_range_is_answered_as(&bitmap, &positions, range);
        }
        assert_eq!(bitmap.containers[0].kind, ContainerKind::Bitmap);
    }

    #[test]
    fn a_range_whose_only_deleted_position_is_its_last_holds_a_deleted_one() {
        let mut positions: RoaringTreemap = (0..20_000u64).step_by(2).collect();
        positions.extend([60_000, 200_000, 200_017]);
        positions.insert_range(300_000..300_500);
        positions.optimize();
        let bitmap = DeletionBitmap::from_treemap(&positions);
        // In a bitmap container, an array container and a run container.
        let ranges = [20_000..60_001, 200_001..200_018, 299_000..300_001];

        let answers = ranges.map(|range| {
            let without_the_last = range.start..range.end - 1;
            (
                bitmap.any_deleted_in(range),
                bitmap.any_deleted_in(without_the_last),
            )
        });

        assert_eq!(answers, [(true, false); 3]);
        let kinds: Vec<ContainerKind> = bitmap.containers.iter().map(|c| c.kind).collect();
        assert_eq!(
            kinds,
            [
                ContainerKind::Bitmap,
                ContainerKind::Array,
                ContainerKind::Runs
            ]
        );
    }

    #[test]
    fn positions_past_the_last_deleted_are_live() {
        let bitmap = DeletionBitmap::from_treemap(&[5u64].into_iter().collect());

        let live = bitmap.live_rows_in(0..300).unwrap();

        assert_eq!(live.count_set_bits(), 299);
        assert!(!bitmap.any_deleted_in(6..10_000));
        assert!(bitmap.live_rows_in(6..10_000).is_none());
        assert_eq!(bitmap.count_deleted_in(0..u64::MAX), 1);
    }

    #[test]
    fn the_highest_positions_there_are_are_read_as_any_other() {
        let highest = u64::MAX - 3;
        let bitmap = DeletionBitmap::from_treemap(&[7u64, highest].into_iter().collect());

        let listed = bitmap.list_deleted_in(0..u64::MAX);
        let live = bitmap.live_rows_in(highest - 2..highest + 2).unwrap();

        assert_eq!(listed, [7, highest]);
        assert_eq!(bitmap.count_deleted_in(highest..u64::MAX), 1);
        assert_eq!(
            (0..4).map(|row| live.value(row)).collect::<Vec<_>>(),
            [true, true, false, true]
        );
    }

    #[test]
    fn a_bitmap_whose_bytes_are_cut_at_any_length_is_read_as_one_held_whole() {
        let positions = build_positions_of_every_container_kind();
        let bytes = serialize(&positions);
        let expected: Vec<u64> = positions.iter().collect();

        for segment_len in [1, 2, 3, 7, 1000, 8191, 8193] {
            let bitmap =
                DeletionBitmap::from_roaring(cut(&bytes, segment_len), 0..bytes.len(), None);
            let bitmap = bitmap.unwrap();

            assert_eq!(
                bitmap.list_deleted_in(0..u64::MAX),
                expected,
                "{segment_len}"
            );
            assert_eq!(
                list_rows_not_live(&bitmap, 60_000..70_000),
                (60_000..70_000u64)
                    .filter(|position| positions.contains(*position))
                    .collect::<Vec<_>>(),
                "{segment_len}"
            );
        }
    }

    #[test]
    fn a_bitmap_that_starts_inside_the_bytes_is_read_from_there() {
        let positions: RoaringTreemap = [3u64, 70_000].into_iter().collect();
        let mut bytes = vec![0xAB; 5];
        bytes.extend(serialize(&positions));
        let end = bytes.len();
        bytes.extend([0xCD; 4]);

        let bitmap = DeletionBitmap::from_roaring(cut(&bytes, 4), 5..end, Some(70_001)).unwrap();

        assert_eq!(bitmap.list_deleted_in(0..100_000), [3, 70_000]);
    }

    #[test]
    fn a_position_outside_the_data_file_is_refused_in_every_container_kind() {
        let array: RoaringTreemap = [3u64, 12].into_iter().collect();
        let bitmap: RoaringTreemap = (0..10_000u64).collect();
        let mut runs = RoaringTreemap::new();
        runs.insert_range(100..10_000);
        runs.optimize();

        let outside = [(array, 12), (bitmap, 9_999), (runs, 9_999)].map(|(positions, last)| {
            let bytes = serialize(&positions);
            let len = bytes.len();
            let refused = DeletionBitmap::from_roaring(cut(&bytes, len), 0..len, Some(last));
            let admitted = DeletionBitmap::from_roaring(cut(&bytes, len), 0..len, Some(last + 1));
            (refused.unwrap_err().to_string(), admitted.is_ok(), last)
        });

        for (refused, admitted, last) in outside {
            assert!(refused.contains(&format!("position {last} ")), "{refused}");
            assert!(admitted);
        }
    }

    #[test]
    fn bytes_that_end_short_or_run_on_are_refused() {
        let bytes = serialize(&build_positions_of_every_container_kind());
        let len = bytes.len();
        let mut longer = bytes.clone();
        longer.push(0);

        let short = DeletionBitmap::from_roaring(cut(&bytes, len), 0..len - 1, None);
        let long = DeletionBitmap::from_roaring(cut(&longer, len), 0..len + 1, None);
        let past_the_bytes = DeletionBitmap::from_roaring(cut(&bytes, len), 0..len + 1, None);
        let empty = DeletionBitmap::from_roaring(SegmentedBytes::default(), 0..0, None);

        assert!(short.unwrap_err().to_string().contains("short"));
        assert!(long.unwrap_err().to_string().contains("follow"));
        assert!(
            past_the_bytes
                .unwrap_err()
                .to_string()
                .contains("bytes read")
        );
        assert!(empty.unwrap_err().to_string().contains("8 bytes short"));
    }

    #[test]
    fn bytes_cut_short_at_every_length_are_refused() {
        let bytes = serialize(&build_positions_of_every_container_kind());

        let refused = (0..bytes.len())
            .filter(|len| DeletionBitmap::from_roaring(cut(&bytes, 4096), 0..*len, None).is_err())
            .count();

        assert_eq!(refused, bytes.len());
    }

    #[test]
    fn an_unknown_cookie_and_keys_that_do_not_ascend_are_refused() {
        let positions: RoaringTreemap = [3u64, 70_000, (1 << 32) + 1].into_iter().collect();
        let bytes = serialize(&positions);
        // The count of bitmaps, a bitmap's key, its cookie, its container
        // count, then a key and a count less one per container.
        let mut unknown_cookie = bytes.clone();
        unknown_cookie[12] ^= 0xFF;
        let mut containers_descend = bytes.clone();
        containers_descend[20..22].copy_from_slice(&5u16.to_le_bytes());
        containers_descend[24..26].copy_from_slice(&2u16.to_le_bytes());
        let mut bitmaps_descend = bytes.clone();
        bitmaps_descend[8..12].copy_from_slice(&7u32.to_le_bytes());

        let errors = [unknown_cookie, containers_descend, bitmaps_descend].map(|bytes| {
            let len = bytes.len();
            let refused = DeletionBitmap::from_roaring(cut(&bytes, len), 0..len, None);
            refused.unwrap_err().to_string()
        });

        assert!(errors[0].contains("unknown bitmap cookie"), "{}", errors[0]);
        assert!(errors[1].contains("container key 2"), "{}", errors[1]);
        assert!(errors[2].contains("bitmap key 1"), "{}", errors[2]);
    }

    #[test]
    fn positions_of_an_array_that_do_not_ascend_are_never_read_outside_the_range_asked() {
        let positions: RoaringTreemap = [10u64, 20, 60_000].into_iter().collect();
        let mut bytes = serialize(&positions);
        let values = bytes.len() - 6;
        let descending = [60_000u16, 20, 10].map(u16::to_le_bytes);
        bytes[values..].copy_from_slice(descending.as_flattened());
        let len = bytes.len();
        let bitmap = DeletionBitmap::from_roaring(cut(&bytes, len), 0..len, None).unwrap();
        let ranges = (0..40u64).flat_map(|start| (1..40).map(move |len| start..start + len));

        let ranges_read_outside = ranges
            .filter(|range| {
                let listed = bitmap.list_deleted_in(range.clone());
                let not_live = list_rows_not_live(&bitmap, range.clone());
                let mut read = listed.iter().chain(&not_live);
                read.any(|position| !range.contains(position))
            })
            .count();

        assert_eq!(ranges_read_outside, 0);
    }

    #[test]
    fn runs_that_do_not_ascend_are_never_read_outside_the_range_asked() {
        let mut positions = RoaringTreemap::new();
        for start in [10u64, 30, 60_000] {
            positions.insert_range(start..start + 5);
        }
        positions.optimize();
        let mut bytes = serialize(&positions);
        // Each run is its first position and its length less one.
        let runs = bytes.len() - 12;
        let descending = [60_000u16, 4, 30, 4, 10, 4].map(u16::to_le_bytes);
        bytes[runs..].copy_from_slice(descending.as_flattened());
        let len = bytes.len();
        let bitmap = DeletionBitmap::from_roaring(cut(&bytes, len), 0..len, None).unwrap();
        let ranges = (0..40u64).flat_map(|start| (1..40).map(move |len| start..start + len));

        let ranges_read_outside = ranges
            .filter(|range| {
                let listed = bitmap.list_deleted_in(range.clone());
                let not_live = list_rows_not_live(&bitmap, range.clone());
                let counted = bitmap.count_deleted_in(range.clone());
                let mut read = listed.iter().chain(&not_live);
                read.any(|position| !range.contains(position)) || counted > range.end - range.start
            })
            .count();

        assert_eq!(ranges_read_outside, 0);
        assert_eq!(bitmap.containers[0].kind, ContainerKind::Runs);
    }

    #[test]
    fn bytes_of_any_content_are_refused_or_read_without_a_panic() {
        let bytes = serialize(&build_positions_of_every_container_kind());
        let mut state = 0x2545_F491_4F6C_DD1Du64;

        for _ in 0..2_000 {
            let mut changed = bytes.clone();
            for _ in 0..1 + next_random(&mut state) % 3 {
                let at = (next_random(&mut state) % 200.min(changed.len() as u64)) as usize;
                changed[at] = next_random(&mut state) as u8;
            }
            let len = changed.len();
            if let Ok(bitmap) = DeletionBitmap::from_roaring(cut(&changed, len), 0..len, None) {
                bitmap.count_deleted_in(10..(1 << 33));
                bitmap.live_rows_in(60_000..140_000);
                bitmap.list_deleted_in(65_000..66_000);
            }
        }
    }
}
