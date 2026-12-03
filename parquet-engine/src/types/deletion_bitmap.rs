//! The rows deleted from a data file, one bit per position in the file.
//!
//! A scan asks three things of a file's deleted rows, all over a range of
//! positions: whether any is deleted, how many are, and which rows are left
//! live, as a bit per row for the decoder. A bit per position answers each
//! with word operations, whatever the density of the deletes, and a file's
//! bitmap costs one bit per row it stores while the scan reads the file.

use arrow_buffer::{BooleanBuffer, Buffer};
use roaring::RoaringTreemap;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};

const WORD_BITS: u64 = u64::BITS as u64;

/// A position a table format names as deleted that no row of the data file
/// has.
#[derive(Debug, thiserror::Error)]
#[error("position {position} is deleted from a data file of {row_count} rows")]
pub struct PositionOutsideFile {
    pub position: i128,
    pub row_count: u64,
}

/// The positions deleted from a data file, a bit set per deleted position.
/// A position past the last word is not deleted.
#[derive(Debug, Default)]
pub struct DeletionBitmap {
    words: Box<[u64]>,
}

impl DeletionBitmap {
    /// The bitmap of `positions`.
    pub fn from_treemap(positions: &RoaringTreemap) -> Self {
        let Some(last) = positions.max() else {
            return Self::default();
        };
        let builder = DeletionBitmapBuilder::new(last + 1);
        builder
            .add_treemap(positions)
            .expect("every position is below the last one plus one");
        builder.finish()
    }

    /// Whether `position` is deleted.
    pub fn is_deleted(&self, position: u64) -> bool {
        self.word(position / WORD_BITS) >> (position % WORD_BITS) & 1 == 1
    }

    /// How many of `positions` are deleted.
    pub fn count_deleted_in(&self, positions: Range<u64>) -> u64 {
        self.masked_words(positions)
            .map(|word| word.count_ones() as u64)
            .sum()
    }

    /// Whether any of `positions` is deleted.
    pub fn any_deleted_in(&self, positions: Range<u64>) -> bool {
        self.masked_words(positions).any(|word| word != 0)
    }

    /// The deleted positions among `positions`, ascending.
    pub fn deleted_positions_in(&self, positions: Range<u64>) -> impl Iterator<Item = u64> + '_ {
        let first_word = positions.start / WORD_BITS;
        self.masked_words(positions)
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

    /// One bit per position of `positions`, set for those not deleted.
    pub fn live_rows_in(&self, positions: Range<u64>) -> BooleanBuffer {
        let len = (positions.end - positions.start) as usize;
        let shift = positions.start % WORD_BITS;
        let first_word = positions.start / WORD_BITS;
        let words: Vec<u64> = (0..len.div_ceil(WORD_BITS as usize) as u64)
            .map(|index| {
                let word = first_word + index;
                let deleted = if shift == 0 {
                    self.word(word)
                } else {
                    self.word(word) >> shift | self.word(word + 1) << (WORD_BITS - shift)
                };
                !deleted
            })
            .collect();
        BooleanBuffer::new(Buffer::from_vec(words), 0, len)
    }

    /// Word `index`, all live past the last.
    fn word(&self, index: u64) -> u64 {
        self.words.get(index as usize).copied().unwrap_or(0)
    }

    /// The words covering `positions`, with the bits outside it cleared.
    fn masked_words(&self, positions: Range<u64>) -> impl Iterator<Item = u64> + '_ {
        let end = positions.end.min(self.words.len() as u64 * WORD_BITS);
        let words = if end > positions.start {
            &self.words[(positions.start / WORD_BITS) as usize..end.div_ceil(WORD_BITS) as usize]
        } else {
            &[]
        };
        let last_index = words.len().saturating_sub(1);
        words.iter().enumerate().map(move |(index, &word)| {
            let mut word = word;
            if index == 0 {
                word &= u64::MAX << (positions.start % WORD_BITS);
            }
            if index == last_index && !end.is_multiple_of(WORD_BITS) {
                word &= u64::MAX >> (WORD_BITS - end % WORD_BITS);
            }
            word
        })
    }
}

/// The deleted positions of a data file of a known row count as they are
/// gathered, on any number of threads at once.
pub struct DeletionBitmapBuilder {
    words: Box<[AtomicU64]>,
    row_count: u64,
}

impl DeletionBitmapBuilder {
    /// A builder for a data file of `row_count` rows, with none deleted.
    pub fn new(row_count: u64) -> Self {
        let words = std::iter::repeat_with(|| AtomicU64::new(0))
            .take(row_count.div_ceil(WORD_BITS) as usize)
            .collect();
        Self { words, row_count }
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
        let held_bits = deleted.words.len() as u64 * WORD_BITS;
        if let Some(position) = deleted
            .deleted_positions_in(self.row_count..held_bits)
            .next()
        {
            return Err(PositionOutsideFile {
                position: position as i128,
                row_count: self.row_count,
            });
        }
        for (index, &bits) in deleted.words.iter().enumerate().take(self.words.len()) {
            self.set_bits(index, bits);
        }
        Ok(())
    }

    /// The positions gathered, once no thread adds to them any longer.
    pub fn finish(&self) -> DeletionBitmap {
        DeletionBitmap {
            words: self
                .words
                .iter()
                .map(|word| word.load(Ordering::Relaxed))
                .collect(),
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
            self.words[index].fetch_or(bits, Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bitmap_of(positions: &[u64]) -> DeletionBitmap {
        DeletionBitmap::from_treemap(&positions.iter().copied().collect())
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
}
