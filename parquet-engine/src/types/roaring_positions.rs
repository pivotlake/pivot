//! The positions deleted from a data file as a 64-bit roaring bitmap in the
//! portable format, read from the bytes it is stored in: nothing is decoded
//! into another form.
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
//! their bytes where they are.
//!
//! The bytes are held in pieces ([`SegmentedBytes`]): what a read through a
//! cache hands back, or the slots a cache keeps an entry in. A container
//! that crosses from one piece to the next is copied for the question that
//! reaches it.

use crate::types::deletion_bitmap::PositionOutsideFile;
use arrow_buffer::{BooleanBuffer, Buffer};
use bytes::Bytes;
use std::borrow::Cow;
use std::ops::Range;

const WORD_BITS: u64 = u64::BITS as u64;
/// How many positions share a container.
const CONTAINER_POSITIONS: u64 = 1 << 16;
const WORDS_PER_CONTAINER: u64 = CONTAINER_POSITIONS / WORD_BITS;
/// How many containers share a 32-bit bitmap.
const CONTAINERS_PER_BITMAP: u64 = 1 << 16;
/// The cookie of a 32-bit bitmap with run containers; its high 16 bits hold
/// the container count less one.
const COOKIE_WITH_RUNS: u32 = 12347;
/// The cookie of a 32-bit bitmap without run containers.
const COOKIE_WITHOUT_RUNS: u32 = 12346;
/// A bitmap with runs writes container offsets only from this many
/// containers on.
const OFFSETS_FROM_CONTAINERS: usize = 4;
/// A container of more positions than this is a bitmap container.
const ARRAY_CONTAINER_MAX: usize = 4096;
const BITMAP_CONTAINER_BYTES: usize = 8192;

/// Bytes held in pieces, in order.
#[derive(Clone, Default)]
pub struct SegmentedBytes {
    segments: Vec<Bytes>,
    /// Where each segment ends among all the bytes.
    ends: Vec<usize>,
}

impl SegmentedBytes {
    pub fn new(segments: Vec<Bytes>) -> Self {
        let mut end = 0;
        let ends = segments
            .iter()
            .map(|segment| {
                end += segment.len();
                end
            })
            .collect();
        Self { segments, ends }
    }

    pub fn len(&self) -> usize {
        self.ends.last().copied().unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The bytes of `range`, borrowed where one segment holds them all and
    /// copied otherwise. `None` when the range reaches past the last byte.
    pub fn slice(&self, range: Range<usize>) -> Option<Cow<'_, [u8]>> {
        if range.start > range.end || range.end > self.len() {
            return None;
        }
        if range.is_empty() {
            return Some(Cow::Borrowed(&[]));
        }
        let first = self.ends.partition_point(|end| *end <= range.start);
        let segment_start = self.ends[first] - self.segments[first].len();
        if range.end <= self.ends[first] {
            let in_segment = range.start - segment_start..range.end - segment_start;
            return Some(Cow::Borrowed(&self.segments[first][in_segment]));
        }
        let mut copied = Vec::with_capacity(range.len());
        self.visit_slices(range, |slice| copied.extend_from_slice(slice));
        Some(Cow::Owned(copied))
    }

    /// The `N` bytes from `offset` on. `None` when they reach past the last
    /// byte.
    pub fn read_array<const N: usize>(&self, offset: usize) -> Option<[u8; N]> {
        let bytes = self.slice(offset..offset.checked_add(N)?)?;
        Some(bytes.as_ref().try_into().expect("N bytes"))
    }

    /// Hand `visit` the bytes of `range`, which is within the bytes, a
    /// segment's share at a time, in order.
    pub fn visit_slices(&self, range: Range<usize>, mut visit: impl FnMut(&[u8])) {
        assert!(range.end <= self.len(), "a range within the bytes");
        let first = self.ends.partition_point(|end| *end <= range.start);
        for (segment, end) in self.segments[first..].iter().zip(&self.ends[first..]) {
            let segment_start = end - segment.len();
            if segment_start >= range.end {
                break;
            }
            let from = range.start.max(segment_start) - segment_start;
            let to = range.end.min(*end) - segment_start;
            visit(&segment[from..to]);
        }
    }

    /// Every byte, in one piece.
    pub fn to_vec(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(self.len());
        for segment in &self.segments {
            bytes.extend_from_slice(segment);
        }
        bytes
    }
}

/// Bytes that are no roaring bitmap of a data file's deleted positions.
#[derive(Debug, thiserror::Error)]
pub enum RoaringPositionsError {
    #[error("{0}")]
    Malformed(String),
    #[error(transparent)]
    OutsideFile(#[from] PositionOutsideFile),
}

fn refuse_malformed<T>(message: String) -> Result<T, RoaringPositionsError> {
    Err(RoaringPositionsError::Malformed(message))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ContainerKind {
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
    fn is_whole(self) -> bool {
        self.start == 0 && self.end as u64 == CONTAINER_POSITIONS
    }
}

impl Container {
    /// The part of `positions` this container's positions cover.
    fn reach_of(&self, positions: &Range<u64>) -> Reach {
        let start = positions.start.max(self.first_position) - self.first_position;
        let end =
            positions.end.min(self.first_position + CONTAINER_POSITIONS) - self.first_position;
        Reach {
            start: start as u32,
            end: end as u32,
        }
    }
}

/// The 16-bit values of an array container.
fn view_array_values(bytes: &[u8]) -> &[[u8; 2]] {
    bytes.as_chunks::<2>().0
}

/// How many values of an array container are below `bound`.
fn count_array_values_below(values: &[[u8; 2]], bound: u32) -> usize {
    values.partition_point(|value| (u16::from_le_bytes(*value) as u32) < bound)
}

/// The runs of a run container, each as the offsets of its positions.
fn list_runs(bytes: &[u8]) -> impl DoubleEndedIterator<Item = Range<u32>> + '_ {
    bytes.as_chunks::<4>().0.iter().map(|run| {
        let start = u16::from_le_bytes([run[0], run[1]]) as u32;
        let length = u16::from_le_bytes([run[2], run[3]]) as u32 + 1;
        start..start + length
    })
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
    let bits = WORD_BITS as u32;
    let first = (reach.start / bits) as usize;
    let last = (reach.end.div_ceil(bits) - 1) as usize;
    // The first and last words `reach` touches may reach outside it, and
    // are cleared a masked word at a time.
    for (index, word) in [first, last]
        .into_iter()
        .take(1 + usize::from(last != first))
        .flat_map(|edge| list_reached_words(bytes, clip_reach_to_word(reach, edge)))
    {
        clear_bits_of_word(live, word, index as i64 * WORD_BITS as i64 + first_bit);
    }
    if last <= first + 1 {
        return;
    }
    // The words between lie wholly within `reach`, and all go to `live` at
    // the same shift.
    let inner = bytes[(first + 1) * 8..last * 8].as_chunks::<8>().0;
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

/// A 64-bit roaring bitmap of the positions deleted from a data file, read
/// where its bytes are.
pub(crate) struct RoaringPositions {
    bytes: SegmentedBytes,
    /// Ascending by their positions.
    containers: Vec<Container>,
}

impl RoaringPositions {
    /// The bitmap stored in `vector` of `bytes`. With `row_count`, a bitmap
    /// holding a position no row of a file of that many rows has is refused.
    pub(crate) fn read(
        bytes: SegmentedBytes,
        vector: Range<usize>,
        row_count: Option<u64>,
    ) -> Result<Self, RoaringPositionsError> {
        if vector.end > bytes.len() {
            return refuse_malformed(format!(
                "a bitmap of {} bytes ends past the {} bytes read",
                vector.len(),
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
        let positions = Self { bytes, containers };
        if let Some(row_count) = row_count
            && let Some(last) = positions.find_last_position()
            && last >= row_count
        {
            return Err(PositionOutsideFile {
                position: last as i128,
                row_count,
            }
            .into());
        }
        Ok(positions)
    }

    /// The bytes of `container`'s values.
    fn values_of(&self, container: &Container) -> Cow<'_, [u8]> {
        self.bytes
            .slice(container.values.clone())
            .expect("a container's bytes are within the bytes read")
    }

    /// The highest deleted position.
    fn find_last_position(&self) -> Option<u64> {
        self.containers.iter().rev().find_map(|container| {
            let values = self.values_of(container);
            let offset = match container.kind {
                ContainerKind::Array => view_array_values(&values)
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
    fn containers_in(&self, positions: &Range<u64>) -> &[Container] {
        if positions.start >= positions.end {
            return &[];
        }
        let first = self.containers.partition_point(|container| {
            container.first_position + CONTAINER_POSITIONS <= positions.start
        });
        let past = self
            .containers
            .partition_point(|container| container.first_position < positions.end);
        &self.containers[first..past.max(first)]
    }

    pub(crate) fn is_deleted(&self, position: u64) -> bool {
        let Some(container) = self
            .containers_in(&(position..position.saturating_add(1)))
            .first()
        else {
            return false;
        };
        let offset = (position - container.first_position) as u32;
        let values = self.values_of(container);
        match container.kind {
            ContainerKind::Array => {
                let values = view_array_values(&values);
                let below = count_array_values_below(values, offset);
                values
                    .get(below)
                    .is_some_and(|value| u16::from_le_bytes(*value) as u32 == offset)
            }
            ContainerKind::Bitmap => {
                let word = load_container_word(&values, (offset / WORD_BITS as u32) as usize);
                word >> (offset % WORD_BITS as u32) & 1 == 1
            }
            ContainerKind::Runs => {
                let runs = values.as_chunks::<4>().0;
                let started = runs
                    .partition_point(|run| u16::from_le_bytes([run[0], run[1]]) as u32 <= offset);
                runs[..started].last().is_some_and(|run| {
                    let start = u16::from_le_bytes([run[0], run[1]]) as u32;
                    offset - start <= u16::from_le_bytes([run[2], run[3]]) as u32
                })
            }
        }
    }

    pub(crate) fn any_deleted_in(&self, positions: Range<u64>) -> bool {
        self.containers_in(&positions)
            .iter()
            .any(|container| self.count_in_container(container, container.reach_of(&positions)) > 0)
    }

    pub(crate) fn count_deleted_in(&self, positions: Range<u64>) -> u64 {
        self.containers_in(&positions)
            .iter()
            .map(|container| self.count_in_container(container, container.reach_of(&positions)))
            .sum()
    }

    /// How many positions of `container` within `reach` are deleted.
    fn count_in_container(&self, container: &Container, reach: Reach) -> u64 {
        if reach.is_whole() {
            return container.cardinality as u64;
        }
        let values = self.values_of(container);
        match container.kind {
            ContainerKind::Array => {
                let values = view_array_values(&values);
                let below_end = count_array_values_below(values, reach.end);
                (below_end - count_array_values_below(values, reach.start)) as u64
            }
            ContainerKind::Bitmap => list_reached_words(&values, reach)
                .map(|(_, word)| word.count_ones() as u64)
                .sum(),
            ContainerKind::Runs => list_runs(&values)
                .map(|run| {
                    run.end
                        .min(reach.end)
                        .saturating_sub(run.start.max(reach.start)) as u64
                })
                .sum(),
        }
    }

    /// The deleted positions among `positions`, ascending.
    pub(crate) fn list_deleted_in(&self, positions: Range<u64>) -> Vec<u64> {
        let mut deleted = Vec::new();
        for container in self.containers_in(&positions) {
            let reach = container.reach_of(&positions);
            let first = container.first_position;
            let values = self.values_of(container);
            match container.kind {
                ContainerKind::Array => {
                    let values = view_array_values(&values);
                    let from = count_array_values_below(values, reach.start);
                    let to = count_array_values_below(values, reach.end);
                    deleted.extend(
                        values[from..to]
                            .iter()
                            .map(|value| first + u16::from_le_bytes(*value) as u64),
                    );
                }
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
                    for run in list_runs(&values) {
                        let run = run.start.max(reach.start)..run.end.min(reach.end);
                        deleted.extend(run.map(|offset| first + offset as u64));
                    }
                }
            }
        }
        deleted
    }

    /// One bit per position of `positions`, set for those not deleted.
    pub(crate) fn live_rows_in(&self, positions: Range<u64>) -> BooleanBuffer {
        let len = (positions.end - positions.start) as usize;
        let mut live = vec![u64::MAX; len.div_ceil(WORD_BITS as usize)];
        for container in self.containers_in(&positions) {
            let reach = container.reach_of(&positions);
            let values = self.values_of(container);
            // The bit of `live` a position of the container goes to is its
            // offset in the container plus this.
            let first_bit = container.first_position as i64 - positions.start as i64;
            match container.kind {
                ContainerKind::Array => {
                    let values = view_array_values(&values);
                    let from = count_array_values_below(values, reach.start);
                    let to = count_array_values_below(values, reach.end);
                    for value in &values[from..to] {
                        let bit = (u16::from_le_bytes(*value) as i64 + first_bit) as usize;
                        live[bit / WORD_BITS as usize] &= !(1 << (bit % WORD_BITS as usize));
                    }
                }
                ContainerKind::Bitmap => clear_bits_of_words(&mut live, &values, reach, first_bit),
                ContainerKind::Runs => {
                    for run in list_runs(&values) {
                        let run = run.start.max(reach.start)..run.end.min(reach.end);
                        if run.start < run.end {
                            let bits = (run.start as i64 + first_bit) as usize
                                ..(run.end as i64 + first_bit) as usize;
                            clear_bit_range(&mut live, bits);
                        }
                    }
                }
            }
        }
        BooleanBuffer::new(Buffer::from_vec(live), 0, len)
    }
}

/// Read one 32-bit bitmap of positions `high` on, listing its containers in
/// `containers`.
fn read_bitmap(
    reader: &mut Reader,
    high: u64,
    containers: &mut Vec<Container>,
) -> Result<(), RoaringPositionsError> {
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
    let headers = reader.take(container_count * 4)?.into_owned();
    if run_flags.is_none() || container_count >= OFFSETS_FROM_CONTAINERS {
        reader.take(container_count * 4)?;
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
    fn skip(&mut self, len: usize) -> Result<(), RoaringPositionsError> {
        let left = self.end - self.at;
        if len > left {
            return refuse_malformed(format!("it ends {} bytes short", len - left));
        }
        self.at += len;
        Ok(())
    }

    fn take(&mut self, len: usize) -> Result<Cow<'a, [u8]>, RoaringPositionsError> {
        let start = self.at;
        self.skip(len)?;
        Ok(self
            .bytes
            .slice(start..start + len)
            .expect("the bytes left are within the bytes read"))
    }

    fn take_array<const N: usize>(&mut self) -> Result<[u8; N], RoaringPositionsError> {
        Ok(self.take(N)?.as_ref().try_into().expect("N bytes"))
    }
}

/// One container of a bitmap still to be written.
struct PlannedContainer {
    /// The container's first position over 65536.
    index: u64,
    kind: ContainerKind,
    cardinality: u32,
    run_count: u32,
}

impl PlannedContainer {
    fn count_bytes(&self) -> usize {
        match self.kind {
            ContainerKind::Array => self.cardinality as usize * 2,
            ContainerKind::Bitmap => BITMAP_CONTAINER_BYTES,
            ContainerKind::Runs => 2 + self.run_count as usize * 4,
        }
    }
}

/// How many bytes the header of a 32-bit bitmap of `containers` takes, its
/// cookie included.
fn count_header_bytes(containers: &[PlannedContainer]) -> usize {
    let count = containers.len();
    let has_runs = containers
        .iter()
        .any(|container| container.kind == ContainerKind::Runs);
    if !has_runs {
        return 8 + 8 * count;
    }
    let offsets = if count >= OFFSETS_FROM_CONTAINERS {
        4 * count
    } else {
        0
    };
    4 + count.div_ceil(8) + 4 * count + offsets
}

/// The positions a bit per position holds, as the roaring bitmap they are
/// written as: each container in the form that takes the fewest bytes.
pub(crate) struct RoaringEncoding {
    containers: Vec<PlannedContainer>,
    word_count: u64,
    len: usize,
}

/// The containers of each 32-bit bitmap of `containers`, in order.
fn split_into_bitmaps(
    containers: &[PlannedContainer],
) -> impl Iterator<Item = &[PlannedContainer]> {
    containers.chunk_by(|a, b| a.index / CONTAINERS_PER_BITMAP == b.index / CONTAINERS_PER_BITMAP)
}

impl RoaringEncoding {
    /// Plan the bitmap of the positions whose bits are set in the
    /// `word_count` words `load` hands out by index, the first holding
    /// positions 0 to 63.
    pub(crate) fn plan(word_count: u64, load: impl Fn(u64) -> u64) -> Self {
        let mut containers = Vec::new();
        for index in 0..word_count.div_ceil(WORDS_PER_CONTAINER) {
            let first_word = index * WORDS_PER_CONTAINER;
            let (mut cardinality, mut run_count, mut carried) = (0u32, 0u32, 0u64);
            for word_index in first_word..(first_word + WORDS_PER_CONTAINER).min(word_count) {
                let word = load(word_index);
                cardinality += word.count_ones();
                // A run starts at each set bit whose bit before is clear.
                run_count += (word & !(word << 1 | carried)).count_ones();
                carried = word >> (WORD_BITS - 1);
            }
            if cardinality == 0 {
                continue;
            }
            let kind = if cardinality as usize <= ARRAY_CONTAINER_MAX {
                ContainerKind::Array
            } else {
                ContainerKind::Bitmap
            };
            let mut container = PlannedContainer {
                index,
                kind,
                cardinality,
                run_count,
            };
            if 2 + run_count as usize * 4 < container.count_bytes() {
                container.kind = ContainerKind::Runs;
            }
            containers.push(container);
        }
        let bitmaps: usize = split_into_bitmaps(&containers)
            .map(|bitmap| {
                let values: usize = bitmap.iter().map(PlannedContainer::count_bytes).sum();
                4 + count_header_bytes(bitmap) + values
            })
            .sum();
        Self {
            containers,
            word_count,
            len: 8 + bitmaps,
        }
    }

    /// How many bytes the bitmap takes.
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// Hand `write` the bitmap's bytes in order, a piece at a time, reading
    /// the words it was planned from through `load` again.
    pub(crate) fn write(&self, load: impl Fn(u64) -> u64, mut write: impl FnMut(&[u8])) {
        // A container's last words may be past the last word planned.
        let load = |index: u64| {
            if index < self.word_count {
                load(index)
            } else {
                0
            }
        };
        let bitmap_count = split_into_bitmaps(&self.containers).count();
        write(&(bitmap_count as u64).to_le_bytes());
        let mut piece = Vec::with_capacity(BITMAP_CONTAINER_BYTES);
        for bitmap in split_into_bitmaps(&self.containers) {
            let key = (bitmap[0].index / CONTAINERS_PER_BITMAP) as u32;
            piece.clear();
            piece.extend_from_slice(&key.to_le_bytes());
            write_header(bitmap, &mut piece);
            write(&piece);
            for container in bitmap {
                piece.clear();
                write_container(container, load, &mut piece);
                write(&piece);
            }
        }
    }
}

/// Write the header of the 32-bit bitmap of `containers` into `header`.
fn write_header(containers: &[PlannedContainer], header: &mut Vec<u8>) {
    let count = containers.len();
    let has_runs = containers
        .iter()
        .any(|container| container.kind == ContainerKind::Runs);
    if has_runs {
        let cookie = COOKIE_WITH_RUNS | ((count - 1) as u32) << 16;
        header.extend_from_slice(&cookie.to_le_bytes());
        let mut flags = vec![0u8; count.div_ceil(8)];
        for (index, container) in containers.iter().enumerate() {
            if container.kind == ContainerKind::Runs {
                flags[index / 8] |= 1 << (index % 8);
            }
        }
        header.extend_from_slice(&flags);
    } else {
        header.extend_from_slice(&COOKIE_WITHOUT_RUNS.to_le_bytes());
        header.extend_from_slice(&(count as u32).to_le_bytes());
    }
    for container in containers {
        let key = (container.index % CONTAINERS_PER_BITMAP) as u16;
        header.extend_from_slice(&key.to_le_bytes());
        header.extend_from_slice(&((container.cardinality - 1) as u16).to_le_bytes());
    }
    if !has_runs || count >= OFFSETS_FROM_CONTAINERS {
        // Each container's offset from the bitmap's cookie.
        let mut offset = count_header_bytes(containers);
        for container in containers {
            header.extend_from_slice(&(offset as u32).to_le_bytes());
            offset += container.count_bytes();
        }
    }
}

/// Write the positions of `container` into `values` in its form, reading
/// its words through `load`.
fn write_container(container: &PlannedContainer, load: impl Fn(u64) -> u64, values: &mut Vec<u8>) {
    let first_word = container.index * WORDS_PER_CONTAINER;
    let words = (0..WORDS_PER_CONTAINER).map(|offset| (offset, load(first_word + offset)));
    match container.kind {
        ContainerKind::Bitmap => {
            for (_, word) in words {
                values.extend_from_slice(&word.to_le_bytes());
            }
        }
        ContainerKind::Array => {
            for (offset, mut word) in words {
                while word != 0 {
                    let position = offset * WORD_BITS + word.trailing_zeros() as u64;
                    word &= word - 1;
                    values.extend_from_slice(&(position as u16).to_le_bytes());
                }
            }
        }
        ContainerKind::Runs => {
            values.extend_from_slice(&(container.run_count as u16).to_le_bytes());
            let mut run_start = None;
            let end_run = |values: &mut Vec<u8>, start: u64, end: u64| {
                values.extend_from_slice(&(start as u16).to_le_bytes());
                values.extend_from_slice(&((end - start - 1) as u16).to_le_bytes());
            };
            for (offset, word) in words {
                let base = offset * WORD_BITS;
                let mut bit = 0u64;
                // Walk the word by its stretches of equal bits.
                while bit < WORD_BITS {
                    let rest = word >> bit;
                    if run_start.is_none() {
                        if rest == 0 {
                            break;
                        }
                        bit += rest.trailing_zeros() as u64;
                        run_start = Some(base + bit);
                    } else {
                        let ones = (!rest).trailing_zeros() as u64;
                        bit += ones;
                        if bit < WORD_BITS {
                            end_run(values, run_start.take().expect("a run is open"), base + bit);
                        }
                    }
                }
            }
            if let Some(start) = run_start {
                end_run(values, start, CONTAINER_POSITIONS);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use roaring::RoaringTreemap;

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

    fn read(positions: &RoaringTreemap) -> RoaringPositions {
        let bytes = serialize(positions);
        let len = bytes.len();
        RoaringPositions::read(cut(&bytes, len), 0..len, None).unwrap()
    }

    /// Positions in an array container, a bitmap container and a run
    /// container, with a few past the first 32 bits.
    fn positions_of_every_container_kind() -> RoaringTreemap {
        let mut positions: RoaringTreemap = (0..70_000u64).filter(|p| p % 3 == 0).collect();
        positions.extend([200_000, 200_017, (1 << 32) + 5, (1 << 32) + 70_000]);
        positions.insert_range(300_000..300_500);
        positions.optimize();
        positions
    }

    /// The words of one bit per position below `row_count`, set for
    /// `positions`.
    fn words_of(positions: &RoaringTreemap, row_count: u64) -> Vec<u64> {
        let mut words = vec![0u64; row_count.div_ceil(WORD_BITS) as usize];
        for position in positions {
            words[(position / WORD_BITS) as usize] |= 1 << (position % WORD_BITS);
        }
        words
    }

    fn encode(words: &[u64]) -> Vec<u8> {
        let load = |index: u64| words[index as usize];
        let encoding = RoaringEncoding::plan(words.len() as u64, load);
        let mut bytes = Vec::new();
        encoding.write(load, |piece| bytes.extend_from_slice(piece));
        assert_eq!(bytes.len(), encoding.len());
        bytes
    }

    #[test]
    fn lists_the_positions_of_array_bitmap_and_run_containers() {
        let positions = positions_of_every_container_kind();

        let listed = read(&positions).list_deleted_in(0..u64::MAX);

        assert_eq!(listed, positions.iter().collect::<Vec<_>>());
    }

    #[test]
    fn answers_ranges_that_start_and_end_inside_containers() {
        let positions = positions_of_every_container_kind();
        let read = read(&positions);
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
            let live = read.live_rows_in(range.clone());
            let marked: Vec<u64> = (0..live.len())
                .filter(|&row| !live.value(row))
                .map(|row| range.start + row as u64)
                .collect();
            assert_eq!(read.list_deleted_in(range.clone()), expected, "{range:?}");
            assert_eq!(read.count_deleted_in(range.clone()), expected.len() as u64);
            assert_eq!(read.any_deleted_in(range.clone()), !expected.is_empty());
            assert_eq!(marked, expected, "{range:?}");
        }
        assert!(read.is_deleted(300_499) && !read.is_deleted(300_500));
    }

    #[test]
    fn reads_a_bitmap_whose_bytes_are_cut_at_every_length() {
        let positions = positions_of_every_container_kind();
        let bytes = serialize(&positions);
        let expected: Vec<u64> = positions.iter().collect();

        for segment_len in [1, 2, 3, 7, 1000, 8191, 8193] {
            let read = RoaringPositions::read(cut(&bytes, segment_len), 0..bytes.len(), None);
            let read = read.unwrap();
            let live = read.live_rows_in(60_000..70_000);

            assert_eq!(read.list_deleted_in(0..u64::MAX), expected, "{segment_len}");
            assert_eq!(live.count_set_bits(), 10_000 - 3_334, "{segment_len}");
        }
    }

    #[test]
    fn reads_a_bitmap_that_starts_inside_the_bytes() {
        let positions: RoaringTreemap = [3u64, 70_000].into_iter().collect();
        let mut bytes = vec![0xAB; 5];
        bytes.extend(serialize(&positions));
        let end = bytes.len();
        bytes.extend([0xCD; 4]);

        let read = RoaringPositions::read(cut(&bytes, 4), 5..end, Some(70_001)).unwrap();

        assert_eq!(read.list_deleted_in(0..100_000), [3, 70_000]);
    }

    #[test]
    fn refuses_a_position_outside_the_data_file_in_every_container_kind() {
        let array: RoaringTreemap = [3u64, 12].into_iter().collect();
        let bitmap: RoaringTreemap = (0..10_000u64).collect::<RoaringTreemap>();
        let mut runs = RoaringTreemap::new();
        runs.insert_range(100..10_000);
        runs.optimize();

        let outside = [(array, 12), (bitmap, 9_999), (runs, 9_999)].map(|(positions, last)| {
            let bytes = serialize(&positions);
            let len = bytes.len();
            let refused = RoaringPositions::read(cut(&bytes, len), 0..len, Some(last));
            let admitted = RoaringPositions::read(cut(&bytes, len), 0..len, Some(last + 1));
            (
                refused.err().map(|error| error.to_string()),
                admitted.is_ok(),
                last,
            )
        });

        for (refused, admitted, last) in outside {
            let refused = refused.unwrap();
            assert!(refused.contains(&format!("position {last} ")), "{refused}");
            assert!(admitted);
        }
    }

    #[test]
    fn refuses_bytes_that_end_short_or_run_on() {
        let bytes = serialize(&positions_of_every_container_kind());
        let len = bytes.len();

        let short = RoaringPositions::read(cut(&bytes, len), 0..len - 1, None);
        let mut longer = bytes.clone();
        longer.push(0);
        let long = RoaringPositions::read(cut(&longer, len), 0..len + 1, None);

        assert!(short.err().unwrap().to_string().contains("short"));
        assert!(long.err().unwrap().to_string().contains("follow"));
    }

    #[test]
    fn an_encoded_bitmap_reads_back_as_the_positions_it_was_planned_from() {
        let positions = positions_of_every_container_kind();
        let row_count = (1u64 << 32) + 70_001;
        let words = words_of(&positions, row_count);

        let bytes = encode(&words);

        let read = RoaringPositions::read(cut(&bytes, 4096), 0..bytes.len(), Some(row_count));
        let read = read.unwrap();
        let kinds: Vec<ContainerKind> = read.containers.iter().map(|c| c.kind).collect();
        assert_eq!(
            read.list_deleted_in(0..row_count),
            positions.iter().collect::<Vec<_>>()
        );
        assert_eq!(read.count_deleted_in(0..row_count), positions.len());
        assert!(kinds.contains(&ContainerKind::Array));
        assert!(kinds.contains(&ContainerKind::Bitmap));
        assert!(kinds.contains(&ContainerKind::Runs));
    }

    #[test]
    fn an_encoded_bitmap_is_one_the_roaring_crate_reads() {
        let positions = positions_of_every_container_kind();
        let words = words_of(&positions, (1u64 << 32) + 70_001);

        let bytes = encode(&words);

        let read = RoaringTreemap::deserialize_from(&bytes[..]).unwrap();
        assert_eq!(read, positions);
    }

    #[test]
    fn encodes_runs_that_end_at_a_word_a_container_and_the_last_position() {
        let mut positions = RoaringTreemap::new();
        positions.insert_range(60..64);
        positions.insert_range(64..200);
        positions.insert_range(65_000..65_536);
        positions.insert_range(65_536..65_540);
        positions.insert_range(131_000..131_072);
        let words = words_of(&positions, 131_072);

        let bytes = encode(&words);

        let read = RoaringPositions::read(cut(&bytes, bytes.len()), 0..bytes.len(), Some(131_072));
        let read = read.unwrap();
        assert_eq!(
            read.list_deleted_in(0..131_072),
            positions.iter().collect::<Vec<_>>()
        );
        assert!(
            read.containers
                .iter()
                .all(|c| c.kind == ContainerKind::Runs)
        );
    }

    #[test]
    fn encodes_no_position_as_a_bitmap_of_no_container() {
        let bytes = encode(&[0u64; 2000]);

        let read = RoaringPositions::read(cut(&bytes, 8), 0..bytes.len(), Some(1)).unwrap();

        assert_eq!(bytes.len(), 8);
        assert!(!read.any_deleted_in(0..u64::MAX));
    }

    #[test]
    fn encodes_few_runs_as_fewer_bytes_than_their_positions() {
        let mut positions = RoaringTreemap::new();
        for start in (0..60_000u64).step_by(100) {
            positions.insert_range(start..start + 4);
        }
        let scattered: RoaringTreemap = (0..60_000u64).step_by(25).collect();

        let in_runs = encode(&words_of(&positions, 65_536));
        let as_positions = encode(&words_of(&scattered, 65_536));

        assert_eq!(positions.len(), scattered.len());
        assert_eq!(in_runs.len(), 8 + 4 + 4 + 1 + 4 + 2 + 600 * 4);
        assert_eq!(as_positions.len(), 8 + 4 + 8 + 8 + 2400 * 2);
    }
}
