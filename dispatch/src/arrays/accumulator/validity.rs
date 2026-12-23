//! The validity bits of one accumulated column.

use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer};

use super::column::split_encoded_id;
use crate::arrays::pack::gather_bits;

/// Validity bits for the accumulated rows of one column, one bit per row.
/// All-ones until a null actually arrives, so null-free streams never touch it
/// beyond one flag check per append.
pub(super) struct ValidityMask {
    words: Vec<u64>,
    any_null: bool,
}

impl ValidityMask {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            words: vec![u64::MAX; capacity.div_ceil(64)],
            any_null: false,
        }
    }

    /// Record validity for indexed rows of one batch.
    pub(super) fn append_indices(
        &mut self,
        nulls: Option<&NullBuffer>,
        indices: &[u32],
        at: usize,
    ) {
        let Some(nulls) = nulls else {
            return;
        };
        if nulls.null_count() == 0 {
            return;
        }
        for (offset, &row) in indices.iter().enumerate() {
            let row = row as usize;
            if !nulls.is_valid(row) {
                let position = at + offset;
                self.words[position / 64] &= !(1 << (position % 64));
                self.any_null = true;
            }
        }
    }

    /// Record validity for a contiguous range of one batch.
    pub(super) fn append_range(
        &mut self,
        nulls: Option<&NullBuffer>,
        start: usize,
        len: usize,
        at: usize,
    ) {
        let Some(nulls) = nulls else {
            return;
        };
        if nulls.null_count() == 0 {
            return;
        }
        for (offset, row) in (start..start + len).enumerate() {
            if !nulls.is_valid(row) {
                let position = at + offset;
                self.words[position / 64] &= !(1 << (position % 64));
                self.any_null = true;
            }
        }
    }

    /// Record validity for the rows `mask` selects of one batch, landing at
    /// accumulated position `at` onward in row order.
    pub(super) fn append_mask(
        &mut self,
        nulls: Option<&NullBuffer>,
        mask: &BooleanBuffer,
        at: usize,
    ) {
        let Some(nulls) = nulls else {
            return;
        };
        if nulls.null_count() == 0 {
            return;
        }
        // A word of the mask at a time: the nulls among the rows it keeps
        // are gathered at the word's low end and cleared from where those
        // rows land.
        let mut at = at;
        let valid_words = nulls.inner().bit_chunks();
        let mask_words = mask.bit_chunks();
        for (valid, kept) in valid_words.iter_padded().zip(mask_words.iter_padded()) {
            let nulls_of_kept = gather_bits(!valid, kept);
            if nulls_of_kept != 0 {
                let shift = at % 64;
                self.words[at / 64] &= !(nulls_of_kept << shift);
                // The nulls past the word's end: none when nothing was
                // shifted, which a shift by 64 cannot say.
                let past_word = nulls_of_kept >> 1 >> (63 - shift);
                if past_word != 0 {
                    self.words[at / 64 + 1] &= !past_word;
                }
                self.any_null = true;
            }
            at += kept.count_ones() as usize;
        }
    }

    /// Record the validity of rows gathered by encoded id: id
    /// `batch << shift | row` reads the validity `batch_nulls(batch)` returns,
    /// landing at accumulated position `at` onward in id order.
    pub(super) fn append_by_ids<'n, I: Copy + Into<u64>>(
        &mut self,
        ids: &[I],
        shift: u32,
        at: usize,
        batch_nulls: impl Fn(usize) -> Option<&'n NullBuffer>,
    ) {
        for (offset, &id) in ids.iter().enumerate() {
            let (batch, row) = split_encoded_id(id, shift);
            let Some(nulls) = batch_nulls(batch) else {
                continue;
            };
            if !nulls.is_valid(row) {
                let position = at + offset;
                self.words[position / 64] &= !(1 << (position % 64));
                self.any_null = true;
            }
        }
    }

    /// The accumulated rows' null buffer (`None` when every row is valid),
    /// resetting for the next batch.
    pub(super) fn take(&mut self, len: usize) -> Option<NullBuffer> {
        if !self.any_null {
            return None;
        }
        let bits = BooleanBuffer::new(Buffer::from_slice_ref(&self.words), 0, len);
        self.words.fill(u64::MAX);
        self.any_null = false;
        Some(NullBuffer::new(bits))
    }
}
