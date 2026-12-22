//! The rows deleted from a data file, by position in the file.
//!
//! A scan asks three things of a file's deleted rows, all over a range of
//! positions: whether any is deleted, how many are, and which rows are left
//! live, as a bit per row for the decoder.
//!
//! A scan reads them as a roaring bitmap, where its bytes are (see
//! [`crate::types::roaring_positions`]): the bytes a deletion vector is
//! stored as, held as the read through the compressed cache handed them
//! back, or the bytes the cache of deleted rows keeps of the positions a
//! scan gathered (see [`crate::reading::deleted_positions`]). A bitmap costs
//! what its deleted positions take in that form, not a bit per row.
//!
//! Positions are gathered a bit per position ([`DeletionBitmapBuilder`]),
//! which any number of threads fill side by side in whatever order the
//! positions come. Those words are ring memory, which is already mapped: they
//! are megabytes for a large file, and the heap hands memory of that size
//! back to the operating system once freed, to be mapped again, a page fault
//! at a time, for the next file. They are given back once the positions are
//! written as the roaring bitmap the scan reads.

use crate::types::roaring_positions::{
    RoaringEncoding, RoaringPositions, RoaringPositionsError, SegmentedBytes,
};
use arrow_buffer::{BooleanBuffer, Buffer};
use bytes::Bytes;
use dispatch::memory::{MultiSlabBuffer, SlabAllocator};
use roaring::RoaringTreemap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

const WORD_BITS: u64 = u64::BITS as u64;

/// The words of a bitmap being gathered, zero when none of their positions
/// is deleted. They are atomic for the threads gathering the positions to
/// set bits side by side, and are read once those are done.
enum Words {
    /// On the heap, for a bitmap gathered where there is no ring memory to
    /// take: on a thread that is not a worker's.
    Heap(Box<[AtomicU64]>),
    /// In ring memory, over as many of its buffers as the words take. The
    /// buffers go back to the ring when the words are dropped, which reaches
    /// the memory context of the thread dropping them: the last holder of the
    /// words has to drop them on a worker.
    Ring {
        words: MultiSlabBuffer<AtomicU64>,
        count: usize,
    },
}

impl Words {
    fn count(&self) -> usize {
        match self {
            Words::Heap(words) => words.len(),
            Words::Ring { count, .. } => *count,
        }
    }

    /// Word `index`, which is one of the words.
    fn at(&self, index: usize) -> &AtomicU64 {
        match self {
            Words::Heap(words) => &words[index],
            Words::Ring { words, count } => {
                assert!(index < *count, "word {index} of {count}");
                &words[index]
            }
        }
    }

    /// Word `index`, zero past the last.
    fn load(&self, index: u64) -> u64 {
        if index >= self.count() as u64 {
            return 0;
        }
        self.at(index as usize).load(Ordering::Relaxed)
    }
}

/// A position a table format names as deleted that no row of the data file
/// has.
#[derive(Debug, thiserror::Error)]
#[error("position {position} is deleted from a data file of {row_count} rows")]
pub struct PositionOutsideFile {
    pub position: i128,
    pub row_count: u64,
}

/// The positions deleted from a data file. A position past the last one
/// held is not deleted.
///
/// One holding [the words it was gathered in](DeletionBitmapBuilder::finish)
/// in ring memory holds that memory until it is dropped, and one reading
/// [a roaring bitmap](Self::from_roaring) the bytes of it: the last holder of
/// either has to drop it on a worker when those are a cache's or the ring's.
pub struct DeletionBitmap {
    positions: Positions,
}

enum Positions {
    /// A bit per position, as gathered.
    Words(Arc<Words>),
    /// A roaring bitmap, read where its bytes are.
    Roaring(RoaringPositions),
}

impl Default for DeletionBitmap {
    fn default() -> Self {
        Self {
            positions: Positions::Words(Arc::new(Words::Heap(Box::default()))),
        }
    }
}

impl std::fmt::Debug for DeletionBitmap {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let form = match &self.positions {
            Positions::Words(_) => "words",
            Positions::Roaring(_) => "roaring",
        };
        formatter
            .debug_struct("DeletionBitmap")
            .field("form", &form)
            .finish()
    }
}

impl DeletionBitmap {
    /// The bitmap of `positions`, read as the bytes they serialize to.
    pub fn from_treemap(positions: &RoaringTreemap) -> Self {
        let mut bytes = Vec::with_capacity(positions.serialized_size());
        positions
            .serialize_into(&mut bytes)
            .expect("writing to memory does not fail");
        let len = bytes.len();
        let bytes = SegmentedBytes::new(vec![Bytes::from(bytes)]);
        Self::from_roaring(bytes, 0..len, None).expect("a bitmap the roaring crate wrote")
    }

    /// The bitmap `vector` of `bytes` stores as a 64-bit roaring bitmap in
    /// the portable format, read where the bytes are: it holds them until it
    /// is dropped. With `row_count`, a bitmap holding a position no row of a
    /// file of that many rows has is refused.
    pub fn from_roaring(
        bytes: SegmentedBytes,
        vector: Range<usize>,
        row_count: Option<u64>,
    ) -> Result<Self, RoaringPositionsError> {
        Ok(Self {
            positions: Positions::Roaring(RoaringPositions::read(bytes, vector, row_count)?),
        })
    }

    /// How the positions of this bitmap, which holds the words it was
    /// gathered in, are written as a roaring bitmap.
    pub(crate) fn plan_roaring_encoding(&self) -> RoaringEncoding {
        let words = self.gathered_words();
        RoaringEncoding::plan(words.count() as u64, |index| words.load(index))
    }

    /// Hand `write` the bytes of `encoding`, which was planned from this
    /// bitmap, in order, a piece at a time.
    pub(crate) fn write_roaring_encoding(
        &self,
        encoding: &RoaringEncoding,
        write: impl FnMut(&[u8]),
    ) {
        let words = self.gathered_words();
        encoding.write(|index| words.load(index), write);
    }

    fn gathered_words(&self) -> &Words {
        match &self.positions {
            Positions::Words(words) => words,
            Positions::Roaring(_) => panic!("a bitmap read as roaring is not written as one"),
        }
    }

    /// Whether `position` is deleted.
    pub fn is_deleted(&self, position: u64) -> bool {
        match &self.positions {
            Positions::Words(words) => {
                words.load(position / WORD_BITS) >> (position % WORD_BITS) & 1 == 1
            }
            Positions::Roaring(roaring) => roaring.is_deleted(position),
        }
    }

    /// How many of `positions` are deleted.
    pub fn count_deleted_in(&self, positions: Range<u64>) -> u64 {
        match &self.positions {
            Positions::Words(words) => masked_words(words, positions)
                .map(|word| word.count_ones() as u64)
                .sum(),
            Positions::Roaring(roaring) => roaring.count_deleted_in(positions),
        }
    }

    /// Whether any of `positions` is deleted.
    pub fn any_deleted_in(&self, positions: Range<u64>) -> bool {
        match &self.positions {
            Positions::Words(words) => masked_words(words, positions).any(|word| word != 0),
            Positions::Roaring(roaring) => roaring.any_deleted_in(positions),
        }
    }

    /// The deleted positions among `positions`, ascending.
    pub fn deleted_positions_in(&self, positions: Range<u64>) -> impl Iterator<Item = u64> + '_ {
        let (in_words, in_roaring) = match &self.positions {
            Positions::Words(words) => (Some(list_set_positions(words, positions)), None),
            Positions::Roaring(roaring) => (None, Some(roaring.list_deleted_in(positions))),
        };
        in_words
            .into_iter()
            .flatten()
            .chain(in_roaring.into_iter().flatten())
    }

    /// One bit per position of `positions`, set for those not deleted.
    pub fn live_rows_in(&self, positions: Range<u64>) -> BooleanBuffer {
        let words = match &self.positions {
            Positions::Words(words) => words,
            Positions::Roaring(roaring) => return roaring.live_rows_in(positions),
        };
        let len = (positions.end - positions.start) as usize;
        let shift = positions.start % WORD_BITS;
        let first_word = positions.start / WORD_BITS;
        let word_count = len.div_ceil(WORD_BITS as usize) as u64;
        let live: Vec<u64> = if shift == 0 {
            (0..word_count)
                .map(|index| !words.load(first_word + index))
                .collect()
        } else {
            // Each word of the range is the end of one of the bitmap's words
            // and the start of the next, which is loaded once for both.
            let mut low = words.load(first_word);
            (1..=word_count)
                .map(|index| {
                    let high = words.load(first_word + index);
                    let deleted = low >> shift | high << (WORD_BITS - shift);
                    low = high;
                    !deleted
                })
                .collect()
        };
        BooleanBuffer::new(Buffer::from_vec(live), 0, len)
    }
}

/// The positions of `positions` whose bits are set in `words`, ascending.
fn list_set_positions(words: &Words, positions: Range<u64>) -> impl Iterator<Item = u64> + '_ {
    let first_word = positions.start / WORD_BITS;
    masked_words(words, positions)
        .enumerate()
        .flat_map(move |(index, mut word)| {
            let base = (first_word + index as u64) * WORD_BITS;
            std::iter::from_fn(move || {
                (word != 0).then(|| {
                    let bit = word.trailing_zeros() as u64;
                    word &= word - 1;
                    base + bit
                })
            })
        })
}

/// The words of `words` covering `positions`, with the bits outside it
/// cleared.
fn masked_words(words: &Words, positions: Range<u64>) -> impl Iterator<Item = u64> + '_ {
    let end = positions.end.min(words.count() as u64 * WORD_BITS);
    let covering = if end > positions.start {
        positions.start / WORD_BITS..end.div_ceil(WORD_BITS)
    } else {
        0..0
    };
    let (first_index, last_index) = (covering.start, covering.end.saturating_sub(1));
    covering.map(move |index| {
        let mut word = words.load(index);
        if index == first_index {
            word &= u64::MAX << (positions.start % WORD_BITS);
        }
        if index == last_index && !end.is_multiple_of(WORD_BITS) {
            word &= u64::MAX >> (WORD_BITS - end % WORD_BITS);
        }
        word
    })
}

/// The deleted positions of a data file of a known row count as they are
/// gathered, on any number of threads at once.
pub struct DeletionBitmapBuilder {
    words: Arc<Words>,
    row_count: u64,
}

impl DeletionBitmapBuilder {
    /// A builder for a data file of `row_count` rows, with none deleted,
    /// whose bitmap is held on the heap: for a thread that is not a worker's,
    /// which has no ring memory to take.
    pub fn new(row_count: u64) -> Self {
        let words = std::iter::repeat_with(|| AtomicU64::new(0))
            .take(Self::count_words(row_count))
            .collect();
        Self {
            words: Arc::new(Words::Heap(words)),
            row_count,
        }
    }

    /// A builder for a data file of `row_count` rows, with none deleted,
    /// whose bitmap is held in ring memory carved by `allocator`, on a
    /// worker. The bitmap of a file of more rows than one of the ring's
    /// buffers has bits takes as many buffers as it needs.
    pub fn new_in_ring_memory(row_count: u64, allocator: &mut SlabAllocator) -> Self {
        let count = Self::count_words(row_count);
        let words = Words::Ring {
            words: allocator.create_multi_slab_buffer(count, true),
            count,
        };
        Self {
            words: Arc::new(words),
            row_count,
        }
    }

    /// How many words hold a bit per row of a file of `row_count` rows.
    fn count_words(row_count: u64) -> usize {
        row_count.div_ceil(WORD_BITS) as usize
    }

    /// Mark `positions` deleted, in any order.
    pub fn add_positions(&self, positions: &[i64]) -> Result<(), PositionOutsideFile> {
        let mut word_index = usize::MAX;
        let mut bits = 0u64;
        for &position in positions {
            // A negative position wraps past every row count.
            if position as u64 >= self.row_count {
                return Err(PositionOutsideFile {
                    position: position as i128,
                    row_count: self.row_count,
                });
            }
            let index = (position as u64 / WORD_BITS) as usize;
            if index != word_index {
                self.set_bits(word_index, bits);
                word_index = index;
                bits = 0;
            }
            bits |= 1 << (position as u64 % WORD_BITS);
        }
        self.set_bits(word_index, bits);
        Ok(())
    }

    /// Mark every position of `positions` deleted.
    pub fn add_treemap(&self, positions: &RoaringTreemap) -> Result<(), PositionOutsideFile> {
        self.add_ascending_positions(positions.iter())
    }

    /// Mark the positions `positions` yields deleted, in any order; ascending
    /// ones share their words' updates.
    pub fn add_ascending_positions(
        &self,
        positions: impl IntoIterator<Item = u64>,
    ) -> Result<(), PositionOutsideFile> {
        let mut word_index = usize::MAX;
        let mut bits = 0u64;
        for position in positions {
            if position >= self.row_count {
                return Err(self.outside(position));
            }
            let index = (position / WORD_BITS) as usize;
            if index != word_index {
                self.set_bits(word_index, bits);
                word_index = index;
                bits = 0;
            }
            bits |= 1 << (position % WORD_BITS);
        }
        self.set_bits(word_index, bits);
        Ok(())
    }

    /// Mark the positions of `positions` deleted.
    pub fn add_range(&self, positions: Range<u64>) -> Result<(), PositionOutsideFile> {
        if positions.end > self.row_count {
            return Err(self.outside(positions.end - 1));
        }
        let mut position = positions.start;
        while position < positions.end {
            let in_word = position % WORD_BITS;
            let run = (WORD_BITS - in_word).min(positions.end - position);
            let bits = if run == WORD_BITS {
                u64::MAX
            } else {
                ((1u64 << run) - 1) << in_word
            };
            self.set_bits((position / WORD_BITS) as usize, bits);
            position += run;
        }
        Ok(())
    }

    /// Mark deleted the positions whose bits are set in `words`, 64-bit
    /// little-endian words of which the first holds positions
    /// `64 * first_word` on.
    pub fn add_words(&self, first_word: usize, words: &[u8]) -> Result<(), PositionOutsideFile> {
        let (words, rest) = words.as_chunks::<8>();
        assert!(rest.is_empty(), "whole words");
        for (offset, word) in words.iter().enumerate() {
            let index = first_word + offset;
            let bits = u64::from_le_bytes(*word);
            if bits == 0 {
                continue;
            }
            let last = index as u64 * WORD_BITS + (WORD_BITS - 1 - bits.leading_zeros() as u64);
            if last >= self.row_count {
                return Err(self.outside(last));
            }
            self.set_bits(index, bits);
        }
        Ok(())
    }

    /// Mark every position `deleted` holds deleted.
    pub fn add_bitmap(&self, deleted: &DeletionBitmap) -> Result<(), PositionOutsideFile> {
        self.add_ascending_positions(deleted.deleted_positions_in(0..u64::MAX))
    }

    /// The positions gathered, once no thread adds to them any longer. The
    /// bitmap reads the words this builder gathered them in.
    pub fn finish(&self) -> DeletionBitmap {
        DeletionBitmap {
            positions: Positions::Words(self.words.clone()),
        }
    }

    fn outside(&self, position: u64) -> PositionOutsideFile {
        PositionOutsideFile {
            position: position as i128,
            row_count: self.row_count,
        }
    }

    fn set_bits(&self, index: usize, bits: u64) {
        if bits != 0 {
            self.words.at(index).fetch_or(bits, Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dispatch::memory::{BUFFER_SIZE, init_test_free_pool, memory_ctx};

    /// How many positions the words of one of the ring's buffers hold.
    const POSITIONS_PER_BUFFER: u64 = BUFFER_SIZE as u64 * 8;

    fn bitmap_of(positions: &[u64]) -> DeletionBitmap {
        DeletionBitmap::from_treemap(&positions.iter().copied().collect())
    }

    /// Take every buffer the ring has free.
    fn take_free_buffers() -> Vec<usize> {
        std::iter::from_fn(|| memory_ctx().pop_free_idx(false)).collect()
    }

    #[test]
    fn counts_the_deleted_positions_of_a_range_across_words() {
        let bitmap = bitmap_of(&[3, 63, 64, 130, 200]);

        let counts = [
            bitmap.count_deleted_in(0..201),
            bitmap.count_deleted_in(4..130),
            bitmap.count_deleted_in(64..65),
            bitmap.count_deleted_in(201..1000),
        ];

        assert_eq!(counts, [5, 2, 1, 0]);
    }

    #[test]
    fn lists_the_deleted_positions_of_a_range() {
        let bitmap = bitmap_of(&[3, 63, 64, 130, 200]);

        let deleted: Vec<u64> = bitmap.deleted_positions_in(60..131).collect();

        assert_eq!(deleted, [63, 64, 130]);
    }

    #[test]
    fn marks_live_rows_of_a_range_starting_inside_a_word() {
        let bitmap = bitmap_of(&[3, 63, 64, 130]);

        let live = bitmap.live_rows_in(62..200);

        let deleted: Vec<usize> = (0..live.len()).filter(|&row| !live.value(row)).collect();
        assert_eq!(live.len(), 138);
        assert_eq!(deleted, [1, 2, 68]);
    }

    #[test]
    fn positions_past_the_last_deleted_are_live() {
        let bitmap = bitmap_of(&[5]);

        let live = bitmap.live_rows_in(0..300);

        assert_eq!(live.count_set_bits(), 299);
        assert!(!bitmap.is_deleted(1000) && bitmap.is_deleted(5));
        assert!(!bitmap.any_deleted_in(6..10_000));
    }

    #[test]
    fn a_builder_takes_unsorted_positions_from_several_threads() {
        let builder = DeletionBitmapBuilder::new(1000);

        std::thread::scope(|scope| {
            scope.spawn(|| builder.add_positions(&[900, 1, 65]).unwrap());
            scope.spawn(|| builder.add_positions(&[2, 999]).unwrap());
        });

        let deleted: Vec<u64> = builder.finish().deleted_positions_in(0..1000).collect();
        assert_eq!(deleted, [1, 2, 65, 900, 999]);
    }

    #[test]
    fn a_builder_refuses_a_position_outside_the_file() {
        let builder = DeletionBitmapBuilder::new(10);

        let past_end = builder.add_positions(&[3, 10]).unwrap_err();
        let negative = builder.add_positions(&[-1]).unwrap_err();
        let in_treemap = builder
            .add_treemap(&[2u64, 12].into_iter().collect())
            .unwrap_err();
        let in_bitmap = builder.add_bitmap(&bitmap_of(&[11])).unwrap_err();

        assert_eq!(past_end.position, 10);
        assert_eq!(negative.position, -1);
        assert_eq!(in_treemap.position, 12);
        assert_eq!(in_bitmap.position, 11);
    }

    #[test]
    fn a_builder_takes_ranges_and_words() {
        let builder = DeletionBitmapBuilder::new(300);
        let words: Vec<u8> = [0b1001u64, 1 << 63]
            .iter()
            .flat_map(|word| word.to_le_bytes())
            .collect();

        builder.add_range(60..70).unwrap();
        builder.add_words(2, &words).unwrap();
        builder.add_ascending_positions([250, 299]).unwrap();

        let deleted: Vec<u64> = builder.finish().deleted_positions_in(0..300).collect();
        let mut expected: Vec<u64> = (60..70).collect();
        expected.extend([128, 131, 255, 250, 299]);
        expected.sort();
        assert_eq!(deleted, expected);
    }

    #[test]
    fn a_builder_refuses_ranges_and_words_outside_the_file() {
        let builder = DeletionBitmapBuilder::new(100);

        let range = builder.add_range(90..101).unwrap_err();
        let word = builder
            .add_words(1, &(1u64 << 40).to_le_bytes())
            .unwrap_err();
        let in_last_word = builder.add_ascending_positions([100]).unwrap_err();

        assert_eq!(range.position, 100);
        assert_eq!(word.position, 104);
        assert_eq!(in_last_word.position, 100);
    }

    #[test]
    fn a_bitmap_in_ring_memory_holds_positions_on_both_sides_of_a_buffers_end() {
        init_test_free_pool(4);
        let mut allocator = SlabAllocator::new(true);
        let row_count = POSITIONS_PER_BUFFER + 300;
        let builder = DeletionBitmapBuilder::new_in_ring_memory(row_count, &mut allocator);
        let last_of_first_buffer = POSITIONS_PER_BUFFER - 1;
        let words_per_buffer = (POSITIONS_PER_BUFFER / WORD_BITS) as usize;
        let two_words: Vec<u8> = [1u64 << 62, 1 << 2]
            .iter()
            .flat_map(|word| word.to_le_bytes())
            .collect();

        builder
            .add_positions(&[5, last_of_first_buffer as i64, POSITIONS_PER_BUFFER as i64])
            .unwrap();
        builder
            .add_range(POSITIONS_PER_BUFFER - 70..POSITIONS_PER_BUFFER - 67)
            .unwrap();
        builder
            .add_range(POSITIONS_PER_BUFFER + 100..POSITIONS_PER_BUFFER + 103)
            .unwrap();
        builder.add_words(words_per_buffer - 1, &two_words).unwrap();
        builder.add_ascending_positions([row_count - 1]).unwrap();
        let bitmap = builder.finish();

        let deleted: Vec<u64> = bitmap.deleted_positions_in(6..row_count).collect();
        let live = bitmap.live_rows_in(POSITIONS_PER_BUFFER - 3..POSITIONS_PER_BUFFER + 4);
        let live: Vec<bool> = live.iter().collect();
        assert_eq!(
            deleted,
            [
                POSITIONS_PER_BUFFER - 70,
                POSITIONS_PER_BUFFER - 69,
                POSITIONS_PER_BUFFER - 68,
                POSITIONS_PER_BUFFER - 2,
                POSITIONS_PER_BUFFER - 1,
                POSITIONS_PER_BUFFER,
                POSITIONS_PER_BUFFER + 2,
                POSITIONS_PER_BUFFER + 100,
                POSITIONS_PER_BUFFER + 101,
                POSITIONS_PER_BUFFER + 102,
                row_count - 1,
            ]
        );
        assert_eq!(live, [true, false, false, false, true, false, true]);
        assert_eq!(bitmap.count_deleted_in(0..row_count), 12);
        assert!(!bitmap.any_deleted_in(POSITIONS_PER_BUFFER + 3..POSITIONS_PER_BUFFER + 100));
    }

    #[test]
    fn a_bitmap_in_ring_memory_some_other_data_was_in_starts_with_no_position_deleted() {
        init_test_free_pool(1);
        let mut allocator = SlabAllocator::new(false);
        allocator
            .get_slab_of_size(4096, false)
            .as_mut_slice()
            .fill(0xFF);

        let builder = DeletionBitmapBuilder::new_in_ring_memory(20_000, &mut allocator);

        assert!(!builder.finish().any_deleted_in(0..20_000));
    }

    #[test]
    fn a_builder_in_ring_memory_takes_positions_from_several_threads_and_refuses_one_outside() {
        init_test_free_pool(2);
        let mut allocator = SlabAllocator::new(true);
        let builder = DeletionBitmapBuilder::new_in_ring_memory(1000, &mut allocator);

        std::thread::scope(|scope| {
            scope.spawn(|| builder.add_positions(&[900, 1, 65]).unwrap());
            scope.spawn(|| builder.add_positions(&[2, 999]).unwrap());
        });
        let outside = builder.add_positions(&[1000]).unwrap_err();

        let deleted: Vec<u64> = builder.finish().deleted_positions_in(0..1000).collect();
        assert_eq!(deleted, [1, 2, 65, 900, 999]);
        assert_eq!(outside.position, 1000);
    }

    #[test]
    fn the_ring_has_every_buffer_of_a_bitmap_back_once_nothing_holds_the_bitmap() {
        init_test_free_pool(4);
        let mut allocator = SlabAllocator::new(true);
        let builder =
            DeletionBitmapBuilder::new_in_ring_memory(POSITIONS_PER_BUFFER + 300, &mut allocator);
        let bitmap = builder.finish();
        drop(allocator);

        drop(builder);
        let free_while_the_bitmap_is_held = take_free_buffers();
        for &buffer in &free_while_the_bitmap_is_held {
            memory_ctx().push_free_idx(buffer, false);
        }
        drop(bitmap);

        assert_eq!(free_while_the_bitmap_is_held.len(), 2);
        assert_eq!(take_free_buffers().len(), 4);
    }
}
