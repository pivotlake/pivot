//! A cursor over a `DELTA_BINARY_PACKED` column chunk whose values ascend,
//! as the keys of a table stored in key order do.
//!
//! The values are walked a miniblock at a time. Ascending values that lie
//! close together have small differences, so a miniblock is kept as 16-bit
//! distances from the value before it, which are summed sixteen to a step,
//! and a value is found in it by counting the distances below it.

use bytes::Bytes;

use super::Error;
use super::bits::{MAX_WORD_WIDTH, read_bits, read_uvarint, read_zigzag_varint, unpack};
use super::scan::ColumnChunkPages;
use crate::thrift::general::Encoding;

/// The most miniblocks a block is cut into.
const MAX_MINIBLOCKS: usize = 64;

pub struct AscendingKeys {
    pages: std::vec::IntoIter<(Bytes, usize)>,
    /// What every key is counted from: keys are handled as their distance
    /// from it, in 32 bits.
    origin: u32,
    bytes: Bytes,
    /// Where the next miniblock, or the block header before it, starts.
    position: usize,
    values_per_miniblock: usize,
    miniblocks_per_block: usize,
    left_in_page: usize,
    min_delta: i64,
    widths: [u8; MAX_MINIBLOCKS],
    /// The next miniblock's place in its block; past the last one when a
    /// block header comes first.
    next_miniblock: usize,
    /// The row of the current miniblock's first value, and how many values
    /// it holds.
    first_row: usize,
    len: usize,
    /// The key before the current miniblock's first, or that first key
    /// itself at the start of a page.
    base: u32,
    /// The current miniblock's last key.
    last: u32,
    /// Whether the current miniblock's values are in `narrow`, not `wide`.
    is_narrow: bool,
    /// Each value's distance from the base, padded with `u16::MAX` to a
    /// multiple of sixteen.
    narrow: Vec<u16>,
    /// The last of every sixteen values of `narrow`, padded with `u16::MAX`
    /// to a multiple of eight.
    samples: Vec<u16>,
    /// Each value's distance from the base.
    wide: Vec<u32>,
    packed: Vec<u8>,
    is_done: bool,
}

impl AscendingKeys {
    /// A cursor before the first key of `chunk`. `origin` is a value no key
    /// of the chunk is below, and less than 2^31 below the largest. Fails
    /// for a chunk with a page in another encoding.
    pub fn new(chunk: &ColumnChunkPages, origin: i64) -> Result<Self, Error> {
        let mut pages = Vec::with_capacity(chunk.pages.len());
        for page in &chunk.pages {
            if page.header.encoding != Encoding::DELTA_BINARY_PACKED {
                return Err(Error::Unsupported(format!(
                    "expected delta-packed pages, found {}",
                    page.header.encoding
                )));
            }
            pages.push((
                chunk.slice_page_values(page),
                page.header.num_values as usize,
            ));
        }
        Ok(Self {
            pages: pages.into_iter(),
            origin: origin as u32,
            bytes: Bytes::new(),
            position: 0,
            values_per_miniblock: 0,
            miniblocks_per_block: 0,
            left_in_page: 0,
            min_delta: 0,
            widths: [0; MAX_MINIBLOCKS],
            next_miniblock: 0,
            first_row: 0,
            len: 0,
            base: 0,
            last: 0,
            is_narrow: true,
            narrow: Vec::new(),
            samples: Vec::new(),
            wide: Vec::new(),
            packed: Vec::new(),
            is_done: false,
        })
    }

    fn fail_descending() -> Error {
        Error::Unsupported("the keys of a row group do not ascend".into())
    }

    fn fail_wide() -> Error {
        Error::Unsupported("the keys of a row group span more than 31 bits".into())
    }

    /// Makes the next miniblock the current one. `false` once the chunk has
    /// no more.
    fn advance(&mut self) -> Result<bool, Error> {
        self.first_row += self.len;
        while self.left_in_page == 0 {
            let Some((bytes, _)) = self.pages.next() else {
                self.len = 0;
                self.is_done = true;
                return Ok(false);
            };
            // A page starts with its first value, which stands as a
            // miniblock of its own.
            let mut position = 0;
            let values_per_block = read_uvarint(&bytes, &mut position) as usize;
            let miniblocks_per_block = read_uvarint(&bytes, &mut position) as usize;
            let value_count = read_uvarint(&bytes, &mut position) as usize;
            let first = read_zigzag_varint(&bytes, &mut position);
            if !(1..=MAX_MINIBLOCKS).contains(&miniblocks_per_block)
                || values_per_block < miniblocks_per_block
            {
                return Err(Error::Unsupported(
                    "a delta-packed page with an unexpected block layout".into(),
                ));
            }
            self.bytes = bytes;
            self.position = position;
            self.values_per_miniblock = values_per_block / miniblocks_per_block;
            self.miniblocks_per_block = miniblocks_per_block;
            self.next_miniblock = miniblocks_per_block;
            let padded = self.values_per_miniblock.div_ceil(16) * 16;
            self.narrow.resize(padded, u16::MAX);
            self.samples.resize((padded / 16).div_ceil(8) * 8, u16::MAX);
            self.wide.resize(self.values_per_miniblock, 0);
            self.packed.resize(padded, 0);
            if value_count == 0 {
                continue;
            }
            let first = (first as u32).wrapping_sub(self.origin);
            if first >= 1 << 31 {
                return Err(Self::fail_wide());
            }
            if self.first_row > 0 && first < self.last {
                return Err(Self::fail_descending());
            }
            self.left_in_page = value_count - 1;
            self.len = 1;
            self.base = first;
            self.last = first;
            self.is_narrow = true;
            self.narrow.fill(u16::MAX);
            self.narrow[0] = 0;
            self.samples.fill(u16::MAX);
            return Ok(true);
        }

        if self.next_miniblock >= self.miniblocks_per_block {
            self.min_delta = read_zigzag_varint(&self.bytes, &mut self.position);
            self.widths[..self.miniblocks_per_block].copy_from_slice(
                &self.bytes[self.position..self.position + self.miniblocks_per_block],
            );
            self.position += self.miniblocks_per_block;
            self.next_miniblock = 0;
        }
        let width = u32::from(self.widths[self.next_miniblock]);
        self.next_miniblock += 1;
        let len = self.left_in_page.min(self.values_per_miniblock);
        let first_bit = self.position * 8;
        self.position += (self.values_per_miniblock * width as usize).div_ceil(8);
        self.left_in_page -= len;
        self.len = len;
        self.base = self.last;

        let largest_delta = self.min_delta.saturating_add((1i64 << width.min(62)) - 1);
        self.is_narrow = width <= 8
            && self.min_delta >= 0
            && largest_delta <= 255
            && largest_delta * self.values_per_miniblock as i64 <= i64::from(u16::MAX);
        let sum = if self.is_narrow {
            if len < self.packed.len() {
                self.packed.fill(0);
            }
            unpack::<u8>(&self.bytes, first_bit, width, &mut self.packed[..len]);
            Self::sum_narrow(
                &self.packed,
                self.min_delta as u8,
                &mut self.narrow,
                &mut self.samples,
            );
            let sum = u32::from(self.narrow[len - 1]);
            if len < self.narrow.len() {
                self.narrow[len..].fill(u16::MAX);
                self.samples[len / 16..].fill(u16::MAX);
            }
            sum
        } else {
            let mut sum = 0u32;
            for (index, distance) in self.wide[..len].iter_mut().enumerate() {
                let bit = first_bit + index * width as usize;
                let packed = if width == 0 {
                    0
                } else if width <= MAX_WORD_WIDTH {
                    read_bits(&self.bytes, bit, width)
                } else {
                    return Err(Self::fail_wide());
                };
                let delta = self.min_delta.wrapping_add(packed as i64);
                if delta < 0 {
                    return Err(Self::fail_descending());
                }
                sum = u32::try_from(delta)
                    .ok()
                    .and_then(|delta| sum.checked_add(delta))
                    .ok_or_else(Self::fail_wide)?;
                *distance = sum;
            }
            sum
        };
        self.last = self
            .base
            .checked_add(sum)
            .filter(|last| *last < 1 << 31)
            .ok_or_else(Self::fail_wide)?;
        Ok(true)
    }

    /// Writes to `sums` the running sums of `packed`, each raised by
    /// `min_delta`, and to `samples` every sixteenth sum. `packed` and
    /// `sums` hold the same multiple of sixteen values, `samples` at least
    /// one per sixteen, and no sum passes 16 bits.
    #[cfg(target_arch = "aarch64")]
    fn sum_narrow(packed: &[u8], min_delta: u8, sums: &mut [u16], samples: &mut [u16]) {
        use std::arch::aarch64::*;
        assert!(
            packed.len() % 16 == 0
                && sums.len() == packed.len()
                && samples.len() >= packed.len() / 16
        );
        // SAFETY: every load and store is inside `packed`, `sums` and
        // `samples`, whose lengths are checked above.
        unsafe {
            let zero = vdupq_n_u16(0);
            let raise = vdupq_n_u8(min_delta);
            let mut carry = zero;
            for sixteen in 0..packed.len() / 16 {
                let start = sixteen * 16;
                let deltas = vaddq_u8(vld1q_u8(packed.as_ptr().add(start)), raise);
                let mut low = vmovl_u8(vget_low_u8(deltas));
                let mut high = vmovl_high_u8(deltas);
                low = vaddq_u16(low, vextq_u16::<7>(zero, low));
                high = vaddq_u16(high, vextq_u16::<7>(zero, high));
                low = vaddq_u16(low, vextq_u16::<6>(zero, low));
                high = vaddq_u16(high, vextq_u16::<6>(zero, high));
                low = vaddq_u16(low, vextq_u16::<4>(zero, low));
                high = vaddq_u16(high, vextq_u16::<4>(zero, high));
                let low_total = vdupq_laneq_u16::<7>(low);
                let both_total = vaddq_u16(low_total, vdupq_laneq_u16::<7>(high));
                vst1q_u16(sums.as_mut_ptr().add(start), vaddq_u16(low, carry));
                vst1q_u16(
                    sums.as_mut_ptr().add(start + 8),
                    vaddq_u16(vaddq_u16(high, low_total), carry),
                );
                carry = vaddq_u16(carry, both_total);
                vst1q_lane_u16::<0>(samples.as_mut_ptr().add(sixteen), carry);
            }
        }
    }

    #[cfg(not(target_arch = "aarch64"))]
    fn sum_narrow(packed: &[u8], min_delta: u8, sums: &mut [u16], samples: &mut [u16]) {
        let mut sum = 0u16;
        for (index, (packed, out)) in packed.iter().zip(sums).enumerate() {
            sum = sum.wrapping_add(u16::from(*packed) + u16::from(min_delta));
            *out = sum;
            if index % 16 == 15 {
                samples[index / 16] = sum;
            }
        }
    }

    /// How many of `values`, a multiple of eight of them, are below `bound`.
    #[inline(always)]
    fn count_values_below(values: &[u16], bound: u16) -> usize {
        debug_assert!(values.len() % 8 == 0);
        #[cfg(target_arch = "aarch64")]
        {
            use std::arch::aarch64::*;
            // SAFETY: `values` holds a multiple of eight values, read eight
            // at a time.
            unsafe {
                let bound = vdupq_n_u16(bound);
                let mut below = vdupq_n_u16(0);
                for start in (0..values.len()).step_by(8) {
                    let eight = vld1q_u16(values.as_ptr().add(start));
                    below = vsubq_u16(below, vcltq_u16(eight, bound));
                }
                usize::from(vaddvq_u16(below))
            }
        }
        #[cfg(not(target_arch = "aarch64"))]
        {
            values.iter().filter(|value| **value < bound).count()
        }
    }

    /// How many of the current miniblock's values are less than `distance`
    /// above its base.
    #[inline(always)]
    fn count_below(&self, distance: u32) -> usize {
        if !self.is_narrow {
            return self.wide[..self.len].partition_point(|value| *value < distance);
        }
        let Ok(distance) = u16::try_from(distance) else {
            return self.len;
        };
        // The values ascend, so those below are the sixteens that end below,
        // then the start of the next sixteen.
        let sixteens = Self::count_values_below(&self.samples, distance);
        let Some(next) = self.narrow.get(sixteens * 16..sixteens * 16 + 16) else {
            return self.len;
        };
        sixteens * 16 + Self::count_values_below(next, distance)
    }

    #[inline]
    fn read_distance(&self, index: usize) -> u32 {
        if self.is_narrow {
            u32::from(self.narrow[index])
        } else {
            self.wide[index]
        }
    }

    /// Moves to the first row whose key is at least `key`, given as its
    /// distance from the origin, and returns that row and how many rows hold
    /// exactly `key`. Keys must be asked for in ascending order. Past the
    /// last key, the row is the chunk's row count.
    #[inline]
    pub fn seek(&mut self, key: u32) -> Result<(usize, usize), Error> {
        while self.is_done || key > self.last || self.len == 0 {
            if self.is_done || !self.advance()? {
                return Ok((self.first_row, 0));
            }
        }
        let mut distance = key.saturating_sub(self.base);
        let mut index = self.count_below(distance);
        let first_row = self.first_row + index;
        if key < self.base {
            return Ok((first_row, 0));
        }
        let mut lines = 0;
        loop {
            while index < self.len && self.read_distance(index) == distance {
                index += 1;
                lines += 1;
            }
            // Rows with this key may go on in the next miniblock.
            if index < self.len || !self.advance()? {
                return Ok((first_row, lines));
            }
            if self.base != key {
                return Ok((first_row, lines));
            }
            distance = 0;
            index = 0;
        }
    }

    /// The key at `row`, as its distance from the origin. Rows must be asked
    /// for in ascending order, and the chunk must hold `row`.
    #[inline]
    pub fn read_at(&mut self, row: usize) -> Result<u32, Error> {
        while row >= self.first_row + self.len {
            if !self.advance()? {
                return Err(Error::Unsupported(
                    "a column chunk holds fewer rows than its row group".into(),
                ));
            }
        }
        Ok(self.base + self.read_distance(row - self.first_row))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Blocks of 64 values in 2 miniblocks of 32, every miniblock `width`
    /// bits wide.
    fn encode(values: &[i64], width: u32) -> Vec<u8> {
        let push_zigzag = |page: &mut Vec<u8>, value: i64| {
            let mut zigzagged = ((value << 1) ^ (value >> 63)) as u64;
            while zigzagged >= 0x80 {
                page.push(zigzagged as u8 | 0x80);
                zigzagged >>= 7;
            }
            page.push(zigzagged as u8);
        };
        let mut page = vec![64u8, 2, values.len() as u8];
        push_zigzag(&mut page, values[0]);
        let deltas: Vec<i64> = values.windows(2).map(|pair| pair[1] - pair[0]).collect();
        for block in deltas.chunks(64) {
            let min_delta = *block.iter().min().unwrap();
            push_zigzag(&mut page, min_delta);
            page.extend_from_slice(&[width as u8, width as u8]);
            let mut bits = 0u128;
            let mut bit_count = 0;
            for index in 0..block.len().div_ceil(32) * 32 {
                let packed = block
                    .get(index)
                    .map_or(0, |delta| (delta - min_delta) as u128);
                bits |= packed << bit_count;
                bit_count += width;
                while bit_count >= 8 {
                    page.push(bits as u8);
                    bits >>= 8;
                    bit_count -= 8;
                }
            }
        }
        page
    }

    fn open(values: &[i64], width: u32) -> AscendingKeys {
        let page = encode(values, width);
        let chunk = ColumnChunkPages::from_page_bodies(vec![(
            Encoding::DELTA_BINARY_PACKED,
            values.len(),
            page,
        )]);
        AscendingKeys::new(&chunk, values[0]).unwrap()
    }

    #[test]
    fn a_key_is_found_with_every_row_that_holds_it() {
        // Key 107 fills rows 3 to 72, which lie in three miniblocks.
        let values = [vec![100, 100, 103], vec![107; 70], vec![110, 135]].concat();
        let mut keys = open(&values, 5);

        let found = [0, 3, 7, 8, 35, 36].map(|key| keys.seek(key).unwrap());

        assert_eq!(found, [(0, 2), (2, 1), (3, 70), (73, 0), (74, 1), (75, 0)]);
    }

    #[test]
    fn keys_far_apart_are_found_too() {
        let values = [5, 70_000, 70_001, 9_000_000, 9_000_000, 9_500_000];
        let mut keys = open(&values, 24);

        let found = [69_995, 8_999_995, 9_499_996].map(|key| keys.seek(key).unwrap());

        assert_eq!(found, [(1, 1), (3, 2), (6, 0)]);
    }

    #[test]
    fn the_key_of_a_row_is_read() {
        let values: Vec<i64> = (0..40).map(|index| 1000 + index * index).collect();
        let mut keys = open(&values, 7);

        let read = [0, 4, 33, 39].map(|row| keys.read_at(row).unwrap());

        assert_eq!(read, [0, 16, 1089, 1521]);
    }

    #[test]
    fn keys_that_descend_are_refused() {
        let mut keys = open(&[10, 12, 11, 15], 4);

        let found = keys.seek(5);

        assert!(found.is_err());
    }
}
