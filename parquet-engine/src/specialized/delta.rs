//! Reads a `DELTA_BINARY_PACKED` page of 64-bit integers a batch at a time.

use super::Error;
use super::bits::{
    MAX_WORD_WIDTH, prefetch_range, read_bits, read_uvarint, read_zigzag_varint, unpack,
};
use super::scan::ColumnChunkPages;
use crate::thrift::general::Encoding;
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

/// The widest difference the 64-bit lanes take.
const MAX_WIDE_LANE_WIDTH: u32 = 32;

/// The shuffles and shifts that place eight consecutive differences of one
/// width above [`MAX_LANE_WIDTH`], the first starting on a byte, into four
/// vectors of two 64-bit lanes.
struct WideLanes {
    /// The byte each vector is loaded from, counted from the first
    /// difference's byte.
    load_byte: [usize; 4],
    byte_of_lane: [[u8; 16]; 4],
    shift_of_lane: [[i64; 2]; 4],
}

/// The wide lanes of every width they take, the narrowest first.
static WIDE_LANES: [WideLanes; (MAX_WIDE_LANE_WIDTH - MAX_LANE_WIDTH) as usize] =
    WideLanes::place_every_width();

impl WideLanes {
    const fn place_every_width() -> [WideLanes; (MAX_WIDE_LANE_WIDTH - MAX_LANE_WIDTH) as usize] {
        const UNPLACED: WideLanes = WideLanes {
            load_byte: [0; 4],
            byte_of_lane: [[0; 16]; 4],
            shift_of_lane: [[0; 2]; 4],
        };
        let mut every_width = [UNPLACED; (MAX_WIDE_LANE_WIDTH - MAX_LANE_WIDTH) as usize];
        let mut index = 0;
        while index < every_width.len() {
            let width = MAX_LANE_WIDTH as usize + 1 + index;
            let lanes = &mut every_width[index];
            let mut pair = 0;
            while pair < 4 {
                let pair_bit = pair * 2 * width;
                lanes.load_byte[pair] = pair_bit >> 3;
                let mut lane = 0;
                while lane < 2 {
                    let offset = (pair_bit & 7) + lane * width;
                    let mut byte = 0;
                    while byte < 8 {
                        lanes.byte_of_lane[pair][8 * lane + byte] = ((offset >> 3) + byte) as u8;
                        byte += 1;
                    }
                    lanes.shift_of_lane[pair][lane] = -((offset & 7) as i64);
                    lane += 1;
                }
                pair += 1;
            }
            index += 1;
        }
        every_width
    }
}

/// The shuffles and shifts that place eight consecutive differences of one
/// width, the first starting on a byte, into two vectors of four 32-bit
/// lanes.
struct NarrowLanes {
    /// The byte each vector is loaded from, counted from the first
    /// difference's byte.
    load_byte: [usize; 2],
    byte_of_lane: [[u8; 16]; 2],
    shift_of_lane: [[i32; 4]; 2],
}

/// The lanes of every width they take, by width.
static NARROW_LANES: [NarrowLanes; MAX_LANE_WIDTH as usize + 1] = NarrowLanes::place_every_width();

impl NarrowLanes {
    const fn place_every_width() -> [NarrowLanes; MAX_LANE_WIDTH as usize + 1] {
        const UNPLACED: NarrowLanes = NarrowLanes {
            load_byte: [0; 2],
            byte_of_lane: [[0; 16]; 2],
            shift_of_lane: [[0; 4]; 2],
        };
        let mut every_width = [UNPLACED; MAX_LANE_WIDTH as usize + 1];
        let mut width = 0;
        while width <= MAX_LANE_WIDTH as usize {
            let lanes = &mut every_width[width];
            let mut half = 0;
            while half < 2 {
                let half_bit = half * 4 * width;
                lanes.load_byte[half] = half_bit >> 3;
                let mut lane = 0;
                while lane < 4 {
                    let offset = (half_bit & 7) + lane * width;
                    let mut index = 0;
                    while index < 4 {
                        lanes.byte_of_lane[half][4 * lane + index] = ((offset >> 3) + index) as u8;
                        index += 1;
                    }
                    lanes.shift_of_lane[half][lane] = -((offset & 7) as i32);
                    lane += 1;
                }
                half += 1;
            }
            width += 1;
        }
        every_width
    }

    /// Adds onto `value`, wrapping at 32 bits, the `count` differences
    /// packed `width` bits each from byte `first_byte` of `source`, each
    /// raised by `min_delta`. Appends to `bases` what the sum was before
    /// each [`BASED_VALUES`] of them, and returns what it is after them all.
    #[inline]
    fn sum_between_bases(
        source: &[u8],
        first_byte: usize,
        width: u32,
        min_delta: u32,
        count: usize,
        mut value: u32,
        bases: &mut Vec<u32>,
    ) -> u32 {
        let width_bits = width as usize;
        let mut done = 0;
        #[cfg(target_arch = "aarch64")]
        if (1..=MAX_LANE_WIDTH).contains(&width) {
            use std::arch::aarch64::*;
            let lanes = &NARROW_LANES[width as usize];
            let raise = min_delta.wrapping_mul(BASED_VALUES as u32);
            // The differences between two bases fill whole bytes.
            let based_bytes = BASED_VALUES / 8 * width_bits;
            let mut byte = first_byte;
            // SAFETY: each iteration loads two vectors of 16 bytes, and the
            // last of them between two bases is checked to end inside
            // `source`.
            unsafe {
                let low_bytes = vld1q_u8(lanes.byte_of_lane[0].as_ptr());
                let high_bytes = vld1q_u8(lanes.byte_of_lane[1].as_ptr());
                let low_shifts = vld1q_s32(lanes.shift_of_lane[0].as_ptr());
                let high_shifts = vld1q_s32(lanes.shift_of_lane[1].as_ptr());
                let high_load = lanes.load_byte[1];
                let mask = vdupq_n_u32((1u32 << width) - 1);
                while done + BASED_VALUES <= count
                    && byte + based_bytes + high_load + 16 <= source.len()
                {
                    bases.push(value);
                    let mut low_sums = vdupq_n_u32(0);
                    let mut high_sums = vdupq_n_u32(0);
                    for _ in 0..BASED_VALUES / 8 {
                        let low = vld1q_u8(source.as_ptr().add(byte));
                        let high = vld1q_u8(source.as_ptr().add(byte + high_load));
                        let low = vreinterpretq_u32_u8(vqtbl1q_u8(low, low_bytes));
                        let high = vreinterpretq_u32_u8(vqtbl1q_u8(high, high_bytes));
                        low_sums = vaddq_u32(low_sums, vandq_u32(vshlq_u32(low, low_shifts), mask));
                        high_sums =
                            vaddq_u32(high_sums, vandq_u32(vshlq_u32(high, high_shifts), mask));
                        byte += width_bits;
                    }
                    value = value
                        .wrapping_add(vaddvq_u32(vaddq_u32(low_sums, high_sums)))
                        .wrapping_add(raise);
                    done += BASED_VALUES;
                }
            }
        }
        while done < count {
            bases.push(value);
            let based = (count - done).min(BASED_VALUES);
            let first_bit = first_byte * 8 + done * width_bits;
            value = value
                .wrapping_add(Self::sum_packed(source, first_bit, width, based))
                .wrapping_add(min_delta.wrapping_mul(based as u32));
            done += based;
        }
        value
    }

    /// The sum, wrapping at 32 bits, of the `count` differences packed
    /// `width` bits each from bit `first_bit` of `source`.
    #[inline(always)]
    fn sum_packed(source: &[u8], first_bit: usize, width: u32, count: usize) -> u32 {
        if width == 0 {
            return 0;
        }
        let width_bits = width as usize;
        let mut done = 0;
        let mut sum = 0u32;
        #[cfg(target_arch = "aarch64")]
        if width <= MAX_LANE_WIDTH && first_bit & 7 == 0 {
            use std::arch::aarch64::*;
            let lanes = &NARROW_LANES[width as usize];
            let mut byte = first_bit >> 3;
            // SAFETY: each iteration loads two vectors of 16 bytes, the
            // later one checked to end inside `source`.
            unsafe {
                let low_bytes = vld1q_u8(lanes.byte_of_lane[0].as_ptr());
                let high_bytes = vld1q_u8(lanes.byte_of_lane[1].as_ptr());
                let low_shifts = vld1q_s32(lanes.shift_of_lane[0].as_ptr());
                let high_shifts = vld1q_s32(lanes.shift_of_lane[1].as_ptr());
                let high_load = lanes.load_byte[1];
                let mask = vdupq_n_u32((1u32 << width) - 1);
                let mut low_sums = vdupq_n_u32(0);
                let mut high_sums = vdupq_n_u32(0);
                while done + 8 <= count && byte + high_load + 16 <= source.len() {
                    let low = vld1q_u8(source.as_ptr().add(byte));
                    let high = vld1q_u8(source.as_ptr().add(byte + high_load));
                    let low = vreinterpretq_u32_u8(vqtbl1q_u8(low, low_bytes));
                    let high = vreinterpretq_u32_u8(vqtbl1q_u8(high, high_bytes));
                    low_sums = vaddq_u32(low_sums, vandq_u32(vshlq_u32(low, low_shifts), mask));
                    high_sums = vaddq_u32(high_sums, vandq_u32(vshlq_u32(high, high_shifts), mask));
                    done += 8;
                    byte += width_bits;
                }
                sum = vaddvq_u32(vaddq_u32(low_sums, high_sums));
            }
        }
        while done < count {
            let bit = first_bit + done * width_bits;
            let packed = if width <= MAX_WORD_WIDTH {
                read_bits(source, bit, width)
            } else {
                DeltaDecoder::read_wide_bits(source, bit, width)
            };
            sum = sum.wrapping_add(packed as u32);
            done += 1;
        }
        sum
    }

    /// Stores at `out` the sums of `carry` and the differences in `low` and
    /// `high` up to each of the eight, and returns the carry after them: in
    /// every lane, the last of the sums.
    ///
    /// # Safety
    ///
    /// `out` is valid for eight values.
    #[cfg(target_arch = "aarch64")]
    #[inline(always)]
    unsafe fn store_running_sums(
        low: std::arch::aarch64::uint32x4_t,
        high: std::arch::aarch64::uint32x4_t,
        carry: std::arch::aarch64::uint32x4_t,
        out: *mut u32,
    ) -> std::arch::aarch64::uint32x4_t {
        use std::arch::aarch64::*;
        // SAFETY: the caller's.
        unsafe {
            let zero = vdupq_n_u32(0);
            // Each lane becomes the sum of its vector's lanes up to it. What
            // passes from one eight to the next is one addition: the carry
            // plus the eight differences' sum.
            let low = vaddq_u32(low, vextq_u32::<3>(zero, low));
            let high = vaddq_u32(high, vextq_u32::<3>(zero, high));
            let low = vaddq_u32(low, vextq_u32::<2>(zero, low));
            let high = vaddq_u32(high, vextq_u32::<2>(zero, high));
            let low_sum = vdupq_laneq_u32::<3>(low);
            let high = vaddq_u32(high, low_sum);
            let both_sum = vdupq_laneq_u32::<3>(high);
            vst1q_u32(out, vaddq_u32(low, carry));
            vst1q_u32(out.add(4), vaddq_u32(high, carry));
            vaddq_u32(carry, both_sum)
        }
    }

    /// Writes to `out` the running sums of `last` and the differences packed
    /// `width` bits each from bit `first_bit` of `source`, each raised by
    /// `min_delta`, wrapping at 32 bits. Returns the last sum.
    #[inline]
    fn sum_deltas(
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
        if width <= MAX_WIDE_LANE_WIDTH {
            use std::arch::aarch64::*;
            while (first_bit + done * width_bits) & 7 != 0 && done < out.len() {
                let delta = read_bits(source, first_bit + done * width_bits, width) as u32;
                last = last.wrapping_add(min_delta).wrapping_add(delta);
                out[done] = last;
                done += 1;
            }
            let mut byte = (first_bit + done * width_bits) >> 3;
            let mask = u32::MAX >> (32 - width.max(1));
            // SAFETY: each iteration loads vectors of 16 bytes, the last of
            // them checked to end inside `source`, and stores eight values
            // at `done`, checked to lie inside `out`.
            unsafe {
                let mask = vdupq_n_u32(mask);
                let raise = vdupq_n_u32(min_delta);
                let mut carry = vdupq_n_u32(last);
                if width <= MAX_LANE_WIDTH {
                    let lanes = &NARROW_LANES[width as usize];
                    let low_bytes = vld1q_u8(lanes.byte_of_lane[0].as_ptr());
                    let high_bytes = vld1q_u8(lanes.byte_of_lane[1].as_ptr());
                    let low_shifts = vld1q_s32(lanes.shift_of_lane[0].as_ptr());
                    let high_shifts = vld1q_s32(lanes.shift_of_lane[1].as_ptr());
                    let high_load = lanes.load_byte[1];
                    while done + 8 <= out.len() && byte + high_load + 16 <= source.len() {
                        let low = vld1q_u8(source.as_ptr().add(byte));
                        let high = vld1q_u8(source.as_ptr().add(byte + high_load));
                        let low = vreinterpretq_u32_u8(vqtbl1q_u8(low, low_bytes));
                        let high = vreinterpretq_u32_u8(vqtbl1q_u8(high, high_bytes));
                        let low = vaddq_u32(vandq_u32(vshlq_u32(low, low_shifts), mask), raise);
                        let high = vaddq_u32(vandq_u32(vshlq_u32(high, high_shifts), mask), raise);
                        carry =
                            Self::store_running_sums(low, high, carry, out.as_mut_ptr().add(done));
                        done += 8;
                        byte += width_bits;
                    }
                } else {
                    let lanes = &WIDE_LANES[(width - MAX_LANE_WIDTH - 1) as usize];
                    let bytes_of_pair = [
                        vld1q_u8(lanes.byte_of_lane[0].as_ptr()),
                        vld1q_u8(lanes.byte_of_lane[1].as_ptr()),
                        vld1q_u8(lanes.byte_of_lane[2].as_ptr()),
                        vld1q_u8(lanes.byte_of_lane[3].as_ptr()),
                    ];
                    let shifts_of_pair = [
                        vld1q_s64(lanes.shift_of_lane[0].as_ptr()),
                        vld1q_s64(lanes.shift_of_lane[1].as_ptr()),
                        vld1q_s64(lanes.shift_of_lane[2].as_ptr()),
                        vld1q_s64(lanes.shift_of_lane[3].as_ptr()),
                    ];
                    let last_load = lanes.load_byte[3];
                    while done + 8 <= out.len() && byte + last_load + 16 <= source.len() {
                        // Two differences a vector, each in 64 bits, of
                        // which the low 32 hold it once shifted down.
                        let mut pairs = [vdup_n_u32(0); 4];
                        for pair in 0..4 {
                            let loaded =
                                vld1q_u8(source.as_ptr().add(byte + lanes.load_byte[pair]));
                            let placed =
                                vreinterpretq_u64_u8(vqtbl1q_u8(loaded, bytes_of_pair[pair]));
                            pairs[pair] = vmovn_u64(vshlq_u64(placed, shifts_of_pair[pair]));
                        }
                        let low = vcombine_u32(pairs[0], pairs[1]);
                        let high = vcombine_u32(pairs[2], pairs[3]);
                        let low = vaddq_u32(vandq_u32(low, mask), raise);
                        let high = vaddq_u32(vandq_u32(high, mask), raise);
                        carry =
                            Self::store_running_sums(low, high, carry, out.as_mut_ptr().add(done));
                        done += 8;
                        byte += width_bits;
                    }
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
                NarrowLanes::sum_deltas(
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

/// How many values lie between one base of a [`DeltaDirectory`] and the
/// next: a multiple of 8, so that the differences after a base start on a
/// byte.
const BASED_VALUES: usize = 64;

/// One miniblock of a [`DeltaDirectory`].
struct PlacedDeltas {
    first_row: u32,
    len: u32,
    /// Where the directory's bases have the miniblock's first.
    first_base: u32,
    /// Where in its page the miniblock's differences are packed.
    packed_byte: u32,
    page: u32,
    width: u32,
    /// What each difference is raised by.
    min_delta: u32,
}

/// Where the values of a `DELTA_BINARY_PACKED` column chunk lie: the value
/// of any row is read without decoding the rows before it. Making one adds
/// up the chunk's differences, a fraction of the work of decoding them. For
/// a chunk whose values all lie in `0..=u32::MAX`: values are handled as
/// their low 32 bits.
pub struct DeltaDirectory {
    pages: Vec<Bytes>,
    miniblocks: Vec<PlacedDeltas>,
    /// Per miniblock, the value before each [`BASED_VALUES`] of its
    /// values. A page's first value stands as a miniblock of its own, with
    /// no differences: its one base is that value.
    bases: Vec<u32>,
    row_count: usize,
}

impl DeltaDirectory {
    /// Fails for a chunk with a page in another encoding.
    pub fn new(chunk: &ColumnChunkPages) -> Result<Self, Error> {
        let mut pages = Vec::with_capacity(chunk.pages.len());
        let mut miniblocks = Vec::new();
        let mut bases = Vec::new();
        let mut row = 0;
        for page in &chunk.pages {
            if page.header.encoding != Encoding::DELTA_BINARY_PACKED {
                return Err(Error::Unsupported(format!(
                    "expected delta-packed pages, found {}",
                    page.header.encoding
                )));
            }
            let bytes = chunk.slice_page_values(page);
            let page_index = pages.len() as u32;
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
            let values_per_miniblock = values_per_block / miniblocks_per_block;
            if value_count > 0 {
                miniblocks.reserve(value_count / values_per_miniblock + 2);
                bases.reserve(value_count / BASED_VALUES + miniblocks_per_block + 2);
                miniblocks.push(PlacedDeltas {
                    first_row: row as u32,
                    len: 1,
                    first_base: bases.len() as u32,
                    packed_byte: 0,
                    page: page_index,
                    width: 0,
                    min_delta: 0,
                });
                bases.push(first as u32);
                row += 1;
            }
            let mut value = first as u32;
            let mut left_in_page = value_count.saturating_sub(1);
            while left_in_page > 0 {
                let min_delta = read_zigzag_varint(&bytes, &mut position) as u32;
                let mut widths = [0u8; MAX_MINIBLOCKS];
                widths[..miniblocks_per_block]
                    .copy_from_slice(&bytes[position..position + miniblocks_per_block]);
                position += miniblocks_per_block;
                for width in &widths[..miniblocks_per_block] {
                    if left_in_page == 0 {
                        break;
                    }
                    let width = u32::from(*width);
                    if width > 64 {
                        return Err(Error::Unsupported(
                            "differences more than 64 bits wide".into(),
                        ));
                    }
                    let len = left_in_page.min(values_per_miniblock);
                    miniblocks.push(PlacedDeltas {
                        first_row: row as u32,
                        len: len as u32,
                        first_base: bases.len() as u32,
                        packed_byte: position as u32,
                        page: page_index,
                        width,
                        min_delta,
                    });
                    value = NarrowLanes::sum_between_bases(
                        &bytes, position, width, min_delta, len, value, &mut bases,
                    );
                    position += (values_per_miniblock * width as usize).div_ceil(8);
                    row += len;
                    left_in_page -= len;
                }
            }
            pages.push(bytes);
        }
        Ok(Self {
            pages,
            miniblocks,
            bases,
            row_count: row,
        })
    }

    /// Writes to `out` the values of the rows from `first_row` on, which the
    /// chunk must hold.
    #[inline]
    pub fn read_u32(&self, first_row: usize, out: &mut [u32]) {
        if out.is_empty() {
            return;
        }
        // Miniblocks hold much the same number of rows each.
        let mut index = first_row * self.miniblocks.len() / self.row_count;
        while self.miniblocks[index].first_row as usize > first_row {
            index -= 1;
        }
        while (self.miniblocks[index].first_row + self.miniblocks[index].len) as usize <= first_row
        {
            index += 1;
        }
        let mut placed = &self.miniblocks[index];
        // The differences between the base before the first value and that
        // value's own are added up, not unpacked one by one.
        let mut offset = first_row - placed.first_row as usize;
        let based = offset / BASED_VALUES * BASED_VALUES;
        let differences_before = NarrowLanes::sum_packed(
            &self.pages[placed.page as usize],
            placed.packed_byte as usize * 8 + based * placed.width as usize,
            placed.width,
            offset - based,
        );
        let mut value = self.bases[placed.first_base as usize + based / BASED_VALUES]
            .wrapping_add(differences_before)
            .wrapping_add(placed.min_delta.wrapping_mul((offset - based) as u32));
        for out_value in out {
            if offset == placed.len as usize {
                index += 1;
                placed = &self.miniblocks[index];
                offset = 0;
                value = self.bases[placed.first_base as usize];
            }
            let bytes = &self.pages[placed.page as usize];
            let bit = placed.packed_byte as usize * 8 + offset * placed.width as usize;
            let packed = match placed.width {
                0 => 0,
                width if width <= MAX_WORD_WIDTH => read_bits(bytes, bit, width),
                width => DeltaDecoder::read_wide_bits(bytes, bit, width),
            };
            value = value
                .wrapping_add(placed.min_delta)
                .wrapping_add(packed as u32);
            *out_value = value;
            offset += 1;
        }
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
    fn values_with_differences_wider_than_25_bits_decode_into_32_bits() {
        let values: Vec<i64> = (0..120)
            .map(|index| (index * 2_654_435_761) % 400_000_000)
            .collect();
        let page = encode_packed(&values, 29);
        let mut decoder = DeltaDecoder::new(Bytes::copy_from_slice(&page));
        let mut decoded = vec![0u32; 120];

        decoder.read_u32(&mut decoded);

        let expected: Vec<u32> = values.iter().map(|value| *value as u32).collect();
        assert_eq!(decoded, expected);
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

    fn place(values: &[i64], width: u32) -> DeltaDirectory {
        let chunk = ColumnChunkPages::from_page_bodies(vec![(
            Encoding::DELTA_BINARY_PACKED,
            values.len(),
            encode_packed(values, width),
        )]);
        DeltaDirectory::new(&chunk).unwrap()
    }

    #[test]
    fn a_directory_reads_values_across_miniblocks() {
        let values: Vec<i64> = (0..120).map(|index| (index * 7919) % 5000 + 3).collect();
        let directory = place(&values, 14);
        let mut read = [0u32; 40];

        directory.read_u32(27, &mut read);

        let expected: Vec<u32> = values[27..67].iter().map(|value| *value as u32).collect();
        assert_eq!(read.as_slice(), expected);
    }

    #[test]
    fn a_directory_reads_the_first_and_the_last_value() {
        let values: Vec<i64> = (0..120)
            .map(|index| (index * 104_729) % 9_000_000)
            .collect();
        let directory = place(&values, 25);
        let mut first = [0u32; 1];
        let mut last = [0u32; 1];

        directory.read_u32(0, &mut first);
        directory.read_u32(119, &mut last);

        assert_eq!([first[0], last[0]], [values[0] as u32, values[119] as u32]);
    }
}
