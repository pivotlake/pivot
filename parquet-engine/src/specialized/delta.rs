//! Reads a `DELTA_BINARY_PACKED` page of 64-bit integers a batch at a time.

use super::bits::{
    MAX_WORD_WIDTH, prefetch_range, read_bits, read_uvarint, read_zigzag_varint, unpack,
};
use bytes::Bytes;

/// The most miniblocks a block of a page this decoder reads is cut into.
const MAX_MINIBLOCKS: usize = 64;

/// The values of one `DELTA_BINARY_PACKED` page.
pub struct DeltaDecoder {
    bytes: Bytes,
    /// Where the next block header or miniblock starts.
    position: usize,
    values_per_miniblock: usize,
    miniblocks_per_block: usize,
    /// Values not yet returned, the first value included.
    remaining: usize,
    /// The value the next difference adds to.
    last: i64,
    is_first_value_pending: bool,
    min_delta: i64,
    widths: [u8; MAX_MINIBLOCKS],
    /// The miniblock being read, within its block.
    miniblock: usize,
    /// Differences of that miniblock not yet returned.
    left_in_miniblock: usize,
    /// Where its next difference starts, in bits from `position`.
    bit_in_miniblock: usize,
    lanes: NarrowLanes,
}

impl DeltaDecoder {
    /// A decoder over the body of a `DELTA_BINARY_PACKED` data page with no
    /// levels.
    pub fn new(page_body: Bytes) -> Self {
        let mut position = 0;
        let values_per_block = read_uvarint(&page_body, &mut position) as usize;
        let miniblocks_per_block = read_uvarint(&page_body, &mut position) as usize;
        let total = read_uvarint(&page_body, &mut position) as usize;
        let first = read_zigzag_varint(&page_body, &mut position);
        assert!(
            (1..=MAX_MINIBLOCKS).contains(&miniblocks_per_block),
            "a block of {miniblocks_per_block} miniblocks"
        );
        Self {
            bytes: page_body,
            position,
            values_per_miniblock: values_per_block / miniblocks_per_block,
            miniblocks_per_block,
            remaining: total,
            last: first,
            is_first_value_pending: true,
            min_delta: 0,
            widths: [0; MAX_MINIBLOCKS],
            // Past the last miniblock, so the first read starts a block.
            miniblock: miniblocks_per_block,
            left_in_miniblock: 0,
            bit_in_miniblock: 0,
            lanes: NarrowLanes::new(),
        }
    }

    fn start_next_miniblock(&mut self) {
        if self.left_in_miniblock == 0 && self.bit_in_miniblock > 0 {
            self.position += self.bit_in_miniblock / 8;
        }
        self.miniblock += 1;
        if self.miniblock >= self.miniblocks_per_block {
            self.min_delta = read_zigzag_varint(&self.bytes, &mut self.position);
            self.widths[..self.miniblocks_per_block].copy_from_slice(
                &self.bytes[self.position..self.position + self.miniblocks_per_block],
            );
            self.position += self.miniblocks_per_block;
            self.miniblock = 0;
        }
        self.left_in_miniblock = self.values_per_miniblock;
        self.bit_in_miniblock = 0;
    }

    /// Decodes the next `out.len()` values. The page must hold them.
    #[inline]
    pub fn read(&mut self, out: &mut [i64]) {
        debug_assert!(out.len() <= self.remaining);
        self.remaining -= out.len();
        let mut filled = 0;
        if self.is_first_value_pending && !out.is_empty() {
            out[0] = self.last;
            self.is_first_value_pending = false;
            filled = 1;
        }
        while filled < out.len() {
            if self.left_in_miniblock == 0 {
                self.start_next_miniblock();
            }
            let count = (out.len() - filled).min(self.left_in_miniblock);
            let width = u32::from(self.widths[self.miniblock]);
            let batch = &mut out[filled..filled + count];
            let source = &self.bytes[self.position..];
            let mut last = self.last;
            if width == 0 {
                for value in batch.iter_mut() {
                    last = last.wrapping_add(self.min_delta);
                    *value = last;
                }
            } else if width <= MAX_WORD_WIDTH {
                // SAFETY: i64 and u64 have the same layout.
                let packed = unsafe {
                    std::slice::from_raw_parts_mut(batch.as_mut_ptr() as *mut u64, batch.len())
                };
                unpack(source, self.bit_in_miniblock, width, packed);
                let min_delta = self.min_delta;
                for value in batch.iter_mut() {
                    // The sum with the smallest difference stays off the
                    // chain every value waits on.
                    let delta = min_delta.wrapping_add(*value);
                    last = last.wrapping_add(delta);
                    *value = last;
                }
            } else {
                let mut bit = self.bit_in_miniblock;
                for value in batch.iter_mut() {
                    last = last
                        .wrapping_add(self.min_delta)
                        .wrapping_add(DeltaDecoder::read_wide_bits(source, bit, width) as i64);
                    *value = last;
                    bit += width as usize;
                }
            }
            self.last = last;
            self.left_in_miniblock -= count;
            self.bit_in_miniblock += count * width as usize;
            filled += count;
        }
    }
}

/// The widest difference the 32-bit lanes take: with up to seven bits of
/// offset inside its first byte, a difference still ends inside four bytes.
const MAX_LANE_WIDTH: u32 = 25;

/// The shuffles and shifts that place eight consecutive differences of one
/// width, the first starting on a byte, into two vectors of four 32-bit
/// lanes.
struct NarrowLanes {
    width: u32,
    /// The byte each vector is loaded from, counted from the first
    /// difference's byte.
    load_byte: [usize; 2],
    byte_of_lane: [[u8; 16]; 2],
    shift_of_lane: [[i32; 4]; 2],
}

impl NarrowLanes {
    fn new() -> Self {
        Self {
            width: 0,
            load_byte: [0; 2],
            byte_of_lane: [[0; 16]; 2],
            shift_of_lane: [[0; 4]; 2],
        }
    }

    fn set_width(&mut self, width: u32) {
        if self.width == width {
            return;
        }
        self.width = width;
        let width = width as usize;
        for half in 0..2 {
            let half_bit = half * 4 * width;
            self.load_byte[half] = half_bit >> 3;
            for lane in 0..4 {
                let offset = (half_bit & 7) + lane * width;
                for index in 0..4 {
                    self.byte_of_lane[half][4 * lane + index] = ((offset >> 3) + index) as u8;
                }
                self.shift_of_lane[half][lane] = -((offset & 7) as i32);
            }
        }
    }

    /// Writes to `out` the running sums of `last` and the differences packed
    /// `width` bits each from bit `first_bit` of `source`, each raised by
    /// `min_delta`, wrapping at 32 bits. Returns the last sum.
    #[inline]
    fn sum_deltas(
        &mut self,
        source: &[u8],
        first_bit: usize,
        width: u32,
        min_delta: u32,
        mut last: u32,
        out: &mut [u32],
    ) -> u32 {
        let width_bits = width as usize;
        let mut done = 0;
        #[cfg(target_arch = "aarch64")]
        if width <= MAX_LANE_WIDTH {
            use std::arch::aarch64::*;
            while (first_bit + done * width_bits) & 7 != 0 && done < out.len() {
                let delta = read_bits(source, first_bit + done * width_bits, width) as u32;
                last = last.wrapping_add(min_delta).wrapping_add(delta);
                out[done] = last;
                done += 1;
            }
            self.set_width(width);
            let mut byte = (first_bit + done * width_bits) >> 3;
            // SAFETY: each iteration loads two vectors of 16 bytes, the
            // later one checked to end inside `source`, and stores eight
            // values at `done`, checked to lie inside `out`.
            unsafe {
                let low_bytes = vld1q_u8(self.byte_of_lane[0].as_ptr());
                let high_bytes = vld1q_u8(self.byte_of_lane[1].as_ptr());
                let low_shifts = vld1q_s32(self.shift_of_lane[0].as_ptr());
                let high_shifts = vld1q_s32(self.shift_of_lane[1].as_ptr());
                let high_load = self.load_byte[1];
                let mask = vdupq_n_u32((1u32 << width) - 1);
                let raise = vdupq_n_u32(min_delta);
                let zero = vdupq_n_u32(0);
                let mut carry = vdupq_n_u32(last);
                while done + 8 <= out.len() && byte + high_load + 16 <= source.len() {
                    let low = vld1q_u8(source.as_ptr().add(byte));
                    let high = vld1q_u8(source.as_ptr().add(byte + high_load));
                    let low = vreinterpretq_u32_u8(vqtbl1q_u8(low, low_bytes));
                    let high = vreinterpretq_u32_u8(vqtbl1q_u8(high, high_bytes));
                    let low = vaddq_u32(vandq_u32(vshlq_u32(low, low_shifts), mask), raise);
                    let high = vaddq_u32(vandq_u32(vshlq_u32(high, high_shifts), mask), raise);
                    // Each lane becomes the sum of its vector's lanes up to
                    // it. What passes from one iteration to the next is one
                    // addition: the carry plus the eight differences' sum.
                    let low = vaddq_u32(low, vextq_u32::<3>(zero, low));
                    let high = vaddq_u32(high, vextq_u32::<3>(zero, high));
                    let low = vaddq_u32(low, vextq_u32::<2>(zero, low));
                    let high = vaddq_u32(high, vextq_u32::<2>(zero, high));
                    let low_sum = vdupq_laneq_u32::<3>(low);
                    let high = vaddq_u32(high, low_sum);
                    let both_sum = vdupq_laneq_u32::<3>(high);
                    let low = vaddq_u32(low, carry);
                    let high = vaddq_u32(high, carry);
                    carry = vaddq_u32(carry, both_sum);
                    vst1q_u32(out.as_mut_ptr().add(done), low);
                    vst1q_u32(out.as_mut_ptr().add(done + 4), high);
                    done += 8;
                    byte += width_bits;
                }
                last = vgetq_lane_u32::<0>(carry);
            }
        }
        while done < out.len() {
            let bit = first_bit + done * width_bits;
            let delta = if width <= MAX_WORD_WIDTH {
                read_bits(source, bit, width)
            } else {
                DeltaDecoder::read_wide_bits(source, bit, width)
            } as u32;
            last = last.wrapping_add(min_delta).wrapping_add(delta);
            out[done] = last;
            done += 1;
        }
        last
    }
}

impl DeltaDecoder {
    /// Decodes the low 32 bits of the next `out.len()` values, which are the
    /// values themselves in a page whose values all lie in `0..=u32::MAX`.
    /// The page must hold them. A page is read with this or with
    /// [`Self::read`], not both.
    #[inline]
    pub fn read_u32(&mut self, out: &mut [u32]) {
        debug_assert!(out.len() <= self.remaining);
        self.remaining -= out.len();
        let mut filled = 0;
        if self.is_first_value_pending && !out.is_empty() {
            out[0] = self.last as u32;
            self.is_first_value_pending = false;
            filled = 1;
        }
        while filled < out.len() {
            if self.left_in_miniblock == 0 {
                self.start_next_miniblock();
            }
            let count = (out.len() - filled).min(self.left_in_miniblock);
            let width = u32::from(self.widths[self.miniblock]);
            let last = if width == 0 {
                let mut last = self.last as u32;
                for value in &mut out[filled..filled + count] {
                    last = last.wrapping_add(self.min_delta as u32);
                    *value = last;
                }
                last
            } else {
                self.lanes.sum_deltas(
                    &self.bytes[self.position..],
                    self.bit_in_miniblock,
                    width,
                    self.min_delta as u32,
                    self.last as u32,
                    &mut out[filled..filled + count],
                )
            };
            self.last = i64::from(last);
            self.left_in_miniblock -= count;
            self.bit_in_miniblock += count * width as usize;
            filled += count;
        }
    }

    /// Reads `width` bits (up to 64) starting at bit `bit`, a byte at a time.
    fn read_wide_bits(bytes: &[u8], bit: usize, width: u32) -> u64 {
        let mut value = 0u128;
        let first_byte = bit >> 3;
        let byte_count = ((bit & 7) + width as usize).div_ceil(8);
        for (index, byte) in bytes[first_byte..first_byte + byte_count]
            .iter()
            .enumerate()
        {
            value |= u128::from(*byte) << (8 * index);
        }
        let mask = if width == 64 {
            u128::from(u64::MAX)
        } else {
            (1u128 << width) - 1
        };
        ((value >> (bit & 7)) & mask) as u64
    }

    /// Where the bytes after the page's packed values start. Meaningful once
    /// every value has been read.
    pub fn find_end(&self) -> usize {
        if self.miniblock >= self.miniblocks_per_block {
            return self.position;
        }
        let width = usize::from(self.widths[self.miniblock]);
        self.position + (self.values_per_miniblock * width).div_ceil(8)
    }

    /// Prefetches the bytes the next `count` values are packed in, taking
    /// them to be as wide as the miniblock being read.
    #[inline]
    pub fn prefetch_next(&self, count: usize) {
        let width = usize::from(self.widths[self.miniblock.min(MAX_MINIBLOCKS - 1)]);
        let start = self.position + self.bit_in_miniblock / 8;
        prefetch_range(&self.bytes, start, (count * width) / 8 + 64);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Blocks of 8 values in 2 miniblocks of 4; every miniblock 8 bits wide.
    fn encode(values: &[i64]) -> Vec<u8> {
        let mut page = vec![8u8, 2, values.len() as u8, zigzag(values[0])];
        let deltas: Vec<i64> = values.windows(2).map(|pair| pair[1] - pair[0]).collect();
        for block in deltas.chunks(8) {
            let min_delta = *block.iter().min().unwrap();
            page.push(zigzag(min_delta));
            page.extend_from_slice(&[8, 8]);
            let mut packed: Vec<u8> = block
                .iter()
                .map(|delta| (delta - min_delta) as u8)
                .collect();
            packed.resize(packed.len().div_ceil(4) * 4, 0);
            page.extend_from_slice(&packed);
        }
        page
    }

    fn zigzag(value: i64) -> u8 {
        ((value << 1) ^ (value >> 63)) as u8
    }

    #[test]
    fn values_decode_across_blocks_and_batches() {
        let values: Vec<i64> = (0..21).map(|index| index * index - 30 * index).collect();
        let page = encode(&values);
        let mut decoder = DeltaDecoder::new(Bytes::copy_from_slice(&page));
        let mut first = vec![0i64; 6];
        let mut second = vec![0i64; 15];

        decoder.read(&mut first);
        decoder.read(&mut second);

        assert_eq!([first, second].concat(), values);
    }

    /// Blocks of 64 values in 2 miniblocks of 32; every miniblock `width`
    /// bits wide.
    fn encode_packed(values: &[i64], width: u32) -> Vec<u8> {
        let mut page = vec![64u8, 2, values.len() as u8, zigzag(values[0])];
        let deltas: Vec<i64> = values.windows(2).map(|pair| pair[1] - pair[0]).collect();
        for block in deltas.chunks(64) {
            let min_delta = *block.iter().min().unwrap();
            let mut zigzagged = ((min_delta << 1) ^ (min_delta >> 63)) as u64;
            while zigzagged >= 0x80 {
                page.push(zigzagged as u8 | 0x80);
                zigzagged >>= 7;
            }
            page.push(zigzagged as u8);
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

    #[test]
    fn values_that_fit_32_bits_decode_into_32_bits() {
        let values: Vec<i64> = (0..100).map(|index| (index * 37) % 1000).collect();
        let page = encode_packed(&values, 11);
        let mut decoder = DeltaDecoder::new(Bytes::copy_from_slice(&page));
        let mut first = vec![0u32; 5];
        let mut second = vec![0u32; 95];

        decoder.read_u32(&mut first);
        decoder.read_u32(&mut second);

        let expected: Vec<u32> = values.iter().map(|&value| value as u32).collect();
        assert_eq!([first, second].concat(), expected);
    }

    #[test]
    fn the_bytes_after_the_packed_values_are_found() {
        let values: Vec<i64> = (0..21).map(|index| index * index).collect();
        let mut page = encode(&values);
        let packed_len = page.len();
        page.extend_from_slice(b"what follows");
        let mut decoder = DeltaDecoder::new(Bytes::copy_from_slice(&page));

        decoder.read(&mut [0i64; 21]);

        assert_eq!(decoder.find_end(), packed_len);
    }

    #[test]
    fn a_page_of_one_value_has_no_block() {
        let page = [8u8, 2, 1, zigzag(-7)];
        let mut decoder = DeltaDecoder::new(Bytes::copy_from_slice(&page));
        let mut values = [0i64; 1];

        decoder.read(&mut values);

        assert_eq!(values, [-7]);
    }
}
