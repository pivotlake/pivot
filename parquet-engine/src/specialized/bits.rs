//! Bit unpacking of little-endian, LSB-first packed values, the layout both
//! the RLE/bit-packed hybrid and the delta miniblocks use.
//!
//! The unpackers read one unaligned 8-byte word per value. The values whose
//! word would reach past the source are unpacked from a zero-padded copy of
//! its last bytes, so a source needs no padding of its own.

/// The widest value one unaligned 8-byte load can hold at any bit offset.
pub const MAX_WORD_WIDTH: u32 = 57;

#[inline(always)]
fn load_word(bytes: &[u8], byte: usize) -> u64 {
    debug_assert!(byte + 8 <= bytes.len());
    // SAFETY: `unpack` only sends here the values whose word lies inside
    // `bytes`.
    unsafe { std::ptr::read_unaligned(bytes.as_ptr().add(byte) as *const u64) }.to_le()
}

/// Asks the processor to bring `bytes[start..start + len]`, clipped to the
/// slice, into its first-level cache.
#[inline(always)]
pub fn prefetch_range(bytes: &[u8], start: usize, len: usize) {
    const LINE: usize = 64;
    let end = (start + len).min(bytes.len());
    let mut offset = start;
    while offset < end {
        // SAFETY: `offset` is inside `bytes`, and a prefetch reads nothing.
        #[cfg(target_arch = "aarch64")]
        unsafe {
            std::arch::asm!(
                "prfm pldl1keep, [{address}]",
                address = in(reg) bytes.as_ptr().add(offset),
                options(nostack, preserves_flags, readonly)
            );
        }
        offset += LINE;
    }
}

/// Asks the processor to bring `values[index]` into its first-level cache.
/// Does nothing for an index past the slice.
#[inline(always)]
pub fn prefetch_at<T>(values: &[T], index: usize) {
    if index < values.len() {
        // SAFETY: `index` is inside `values`, and a prefetch reads nothing.
        #[cfg(target_arch = "aarch64")]
        unsafe {
            std::arch::asm!(
                "prfm pldl1keep, [{address}]",
                address = in(reg) values.as_ptr().add(index),
                options(nostack, preserves_flags, readonly)
            );
        }
    }
}

/// Asks the processor to bring `values[index]` into its first-level cache
/// to be written. Does nothing for an index past the slice.
#[inline(always)]
pub fn prefetch_to_write_at<T>(values: &[T], index: usize) {
    if index < values.len() {
        // SAFETY: `index` is inside `values`, and a prefetch reads nothing.
        #[cfg(target_arch = "aarch64")]
        unsafe {
            std::arch::asm!(
                "prfm pstl1keep, [{address}]",
                address = in(reg) values.as_ptr().add(index),
                options(nostack, preserves_flags, readonly)
            );
        }
    }
}

/// A value an unpacker writes.
pub trait Unpacked: Copy + Default {
    fn from_word(word: u64) -> Self;

    /// Unpacks a prefix of `out`, or all of it, with whatever is faster than
    /// a word load per value, and returns how many values that was. The rest
    /// is left to the word-per-value unpacker.
    #[inline(always)]
    fn unpack_prefix(_bytes: &[u8], _first_bit: usize, _width: u32, _out: &mut [Self]) -> usize {
        0
    }
}

impl Unpacked for u8 {
    #[inline(always)]
    fn from_word(word: u64) -> Self {
        word as u8
    }

    #[cfg(target_arch = "aarch64")]
    #[inline(always)]
    fn unpack_prefix(bytes: &[u8], first_bit: usize, width: u32, out: &mut [Self]) -> usize {
        if width > 8 {
            return 0;
        }
        vector::unpack_bytes(bytes, first_bit, width as usize, out)
    }
}

impl Unpacked for u16 {
    #[inline(always)]
    fn from_word(word: u64) -> Self {
        word as u16
    }

    #[cfg(target_arch = "aarch64")]
    #[inline(always)]
    fn unpack_prefix(bytes: &[u8], first_bit: usize, width: u32, out: &mut [Self]) -> usize {
        if width > 16 {
            return 0;
        }
        vector::unpack_shorts(bytes, first_bit, width as usize, out)
    }
}

impl Unpacked for u32 {
    #[inline(always)]
    fn from_word(word: u64) -> Self {
        word as u32
    }
}

impl Unpacked for u64 {
    #[inline(always)]
    fn from_word(word: u64) -> Self {
        word
    }
}

/// The `width` bits (57 at most) at bit `bit` of `bytes`.
#[inline(always)]
pub fn read_bits(bytes: &[u8], bit: usize, width: u32) -> u64 {
    let byte = bit >> 3;
    let mask = (1u64 << width) - 1;
    if let Some(word) = bytes.get(byte..byte + 8) {
        return (u64::from_le_bytes(word.try_into().unwrap()) >> (bit & 7)) & mask;
    }
    let mut word = 0u64;
    for (index, source) in bytes[byte..].iter().enumerate() {
        word |= u64::from(*source) << (8 * index);
    }
    (word >> (bit & 7)) & mask
}

/// Unpackers that shuffle the bytes each value lies in into one vector lane
/// per value, then shift and mask all lanes at once.
#[cfg(target_arch = "aarch64")]
pub use vector::SixteenUnpacker;

#[cfg(target_arch = "aarch64")]
mod vector {
    use std::arch::aarch64::*;

    use super::read_bits;

    /// For sixteen values of one width packed from the start of a byte: the
    /// two bytes each value lies in, and how far it sits from the bottom of
    /// them.
    struct ByteLanes {
        byte_of_lane: [u8; 32],
        shift_of_lane: [i16; 16],
    }

    const fn build_byte_lanes(width: usize) -> ByteLanes {
        let mut lanes = ByteLanes {
            byte_of_lane: [0; 32],
            shift_of_lane: [0; 16],
        };
        let mut lane = 0;
        while lane < 16 {
            let offset = lane * width;
            lanes.byte_of_lane[2 * lane] = (offset >> 3) as u8;
            lanes.byte_of_lane[2 * lane + 1] = (offset >> 3) as u8 + 1;
            lanes.shift_of_lane[lane] = -((offset & 7) as i16);
            lane += 1;
        }
        lanes
    }

    static BYTE_LANES: [ByteLanes; 9] = [
        build_byte_lanes(0),
        build_byte_lanes(1),
        build_byte_lanes(2),
        build_byte_lanes(3),
        build_byte_lanes(4),
        build_byte_lanes(5),
        build_byte_lanes(6),
        build_byte_lanes(7),
        build_byte_lanes(8),
    ];

    /// For eight values of one width packed from the start of a byte: the
    /// three bytes each value lies in (a fourth index selects nothing), and
    /// how far it sits from the bottom of them.
    struct ShortLanes {
        byte_of_lane: [u8; 32],
        shift_of_lane: [i32; 8],
    }

    const fn build_short_lanes(width: usize) -> ShortLanes {
        let mut lanes = ShortLanes {
            byte_of_lane: [0xff; 32],
            shift_of_lane: [0; 8],
        };
        let mut lane = 0;
        while lane < 8 {
            let offset = lane * width;
            let mut index = 0;
            while index < 3 {
                lanes.byte_of_lane[4 * lane + index] = (offset >> 3) as u8 + index as u8;
                index += 1;
            }
            lanes.shift_of_lane[lane] = -((offset & 7) as i32);
            lane += 1;
        }
        lanes
    }

    static SHORT_LANES: [ShortLanes; 8] = [
        build_short_lanes(9),
        build_short_lanes(10),
        build_short_lanes(11),
        build_short_lanes(12),
        build_short_lanes(13),
        build_short_lanes(14),
        build_short_lanes(15),
        build_short_lanes(16),
    ];

    /// Unpacks values of up to 8 bits, 16 at a time, and returns how many.
    #[inline]
    pub fn unpack_bytes(bytes: &[u8], first_bit: usize, width: usize, out: &mut [u8]) -> usize {
        let mut done = 0;
        let mut bit = first_bit;
        // A run starts on a byte, so at most seven values precede the next
        // byte boundary.
        while bit & 7 != 0 && done < out.len() {
            out[done] = read_bits(bytes, bit, width as u32) as u8;
            done += 1;
            bit += width;
        }
        let lanes = &BYTE_LANES[width];
        let mut byte = bit >> 3;
        // SAFETY: each iteration loads 16 bytes at `byte`, checked to lie
        // inside `bytes`, and stores 16 bytes at `done`, checked to lie
        // inside `out`. A table index of 16, which only the last lane of
        // width 8 forms, yields zero for bits the value does not use.
        unsafe {
            let low_bytes = vld1q_u8(lanes.byte_of_lane.as_ptr());
            let high_bytes = vld1q_u8(lanes.byte_of_lane.as_ptr().add(16));
            let low_shifts = vld1q_s16(lanes.shift_of_lane.as_ptr());
            let high_shifts = vld1q_s16(lanes.shift_of_lane.as_ptr().add(8));
            let mask = vdupq_n_u16((1u16 << width) - 1);
            while done + 16 <= out.len() && byte + 16 <= bytes.len() {
                let source = vld1q_u8(bytes.as_ptr().add(byte));
                let low = vreinterpretq_u16_u8(vqtbl1q_u8(source, low_bytes));
                let high = vreinterpretq_u16_u8(vqtbl1q_u8(source, high_bytes));
                let low = vandq_u16(vshlq_u16(low, low_shifts), mask);
                let high = vandq_u16(vshlq_u16(high, high_shifts), mask);
                let values = vuzp1q_u8(vreinterpretq_u8_u16(low), vreinterpretq_u8_u16(high));
                vst1q_u8(out.as_mut_ptr().add(done), values);
                done += 16;
                byte += 2 * width;
            }
            // Fewer than sixteen values are left: unpack the last sixteen
            // again, when they start on a byte, rather than one at a time.
            let last_start = out.len().wrapping_sub(16);
            let last_bit = first_bit.wrapping_add(last_start.wrapping_mul(width));
            if done < out.len()
                && done >= 16
                && last_bit & 7 == 0
                && (last_bit >> 3) + 16 <= bytes.len()
            {
                let source = vld1q_u8(bytes.as_ptr().add(last_bit >> 3));
                let low = vreinterpretq_u16_u8(vqtbl1q_u8(source, low_bytes));
                let high = vreinterpretq_u16_u8(vqtbl1q_u8(source, high_bytes));
                let low = vandq_u16(vshlq_u16(low, low_shifts), mask);
                let high = vandq_u16(vshlq_u16(high, high_shifts), mask);
                let values = vuzp1q_u8(vreinterpretq_u8_u16(low), vreinterpretq_u8_u16(high));
                vst1q_u8(out.as_mut_ptr().add(last_start), values);
                done = out.len();
            }
        }
        done
    }

    /// Unpacks values of 9 to 16 bits, 8 at a time, and returns how many.
    #[inline]
    pub fn unpack_shorts(bytes: &[u8], first_bit: usize, width: usize, out: &mut [u16]) -> usize {
        if width <= 8 {
            return 0;
        }
        let mut done = 0;
        let mut bit = first_bit;
        while bit & 7 != 0 && done < out.len() {
            out[done] = read_bits(bytes, bit, width as u32) as u16;
            done += 1;
            bit += width;
        }
        let lanes = &SHORT_LANES[width - 9];
        let mut byte = bit >> 3;
        // SAFETY: each iteration loads 16 bytes at `byte`, checked to lie
        // inside `bytes`, and stores 8 values at `done`, checked to lie
        // inside `out`. A table index of 16, which only the last lane of
        // width 16 forms, yields zero for bits the value does not use.
        unsafe {
            let low_bytes = vld1q_u8(lanes.byte_of_lane.as_ptr());
            let high_bytes = vld1q_u8(lanes.byte_of_lane.as_ptr().add(16));
            let low_shifts = vld1q_s32(lanes.shift_of_lane.as_ptr());
            let high_shifts = vld1q_s32(lanes.shift_of_lane.as_ptr().add(4));
            let mask = vdupq_n_u32((1u32 << width) - 1);
            while done + 8 <= out.len() && byte + 16 <= bytes.len() {
                let source = vld1q_u8(bytes.as_ptr().add(byte));
                let low = vreinterpretq_u32_u8(vqtbl1q_u8(source, low_bytes));
                let high = vreinterpretq_u32_u8(vqtbl1q_u8(source, high_bytes));
                let low = vandq_u32(vshlq_u32(low, low_shifts), mask);
                let high = vandq_u32(vshlq_u32(high, high_shifts), mask);
                let values = vuzp1q_u16(vreinterpretq_u16_u32(low), vreinterpretq_u16_u32(high));
                vst1q_u16(out.as_mut_ptr().add(done), values);
                done += 8;
                byte += width;
            }
            // Fewer than eight values are left: unpack the last eight again,
            // when they start on a byte, rather than one at a time.
            let last_start = out.len().wrapping_sub(8);
            let last_bit = first_bit.wrapping_add(last_start.wrapping_mul(width));
            if done < out.len()
                && done >= 8
                && last_bit & 7 == 0
                && (last_bit >> 3) + 16 <= bytes.len()
            {
                let source = vld1q_u8(bytes.as_ptr().add(last_bit >> 3));
                let low = vreinterpretq_u32_u8(vqtbl1q_u8(source, low_bytes));
                let high = vreinterpretq_u32_u8(vqtbl1q_u8(source, high_bytes));
                let low = vandq_u32(vshlq_u32(low, low_shifts), mask);
                let high = vandq_u32(vshlq_u32(high, high_shifts), mask);
                let values = vuzp1q_u16(vreinterpretq_u16_u32(low), vreinterpretq_u16_u32(high));
                vst1q_u16(out.as_mut_ptr().add(last_start), values);
                done = out.len();
            }
        }
        done
    }

    /// Unpacks sixteen values of one width of 1 to 8 bits, the first
    /// starting on a byte, into two vectors of eight.
    pub struct SixteenUnpacker {
        low_bytes: uint8x16_t,
        high_bytes: uint8x16_t,
        low_shifts: int16x8_t,
        high_shifts: int16x8_t,
        mask: uint16x8_t,
    }

    impl SixteenUnpacker {
        pub fn new(width: usize) -> Self {
            let lanes = &BYTE_LANES[width];
            // SAFETY: the loads lie inside the lanes' two arrays.
            unsafe {
                Self {
                    low_bytes: vld1q_u8(lanes.byte_of_lane.as_ptr()),
                    high_bytes: vld1q_u8(lanes.byte_of_lane.as_ptr().add(16)),
                    low_shifts: vld1q_s16(lanes.shift_of_lane.as_ptr()),
                    high_shifts: vld1q_s16(lanes.shift_of_lane.as_ptr().add(8)),
                    mask: vdupq_n_u16((1u16 << width) - 1),
                }
            }
        }

        /// The first eight and the last eight of the sixteen values packed
        /// from `source`.
        ///
        /// # Safety
        ///
        /// `source` is valid for sixteen bytes.
        #[inline(always)]
        pub unsafe fn unpack(&self, source: *const u8) -> (uint16x8_t, uint16x8_t) {
            // SAFETY: the caller vouches for the sixteen bytes loaded.
            unsafe {
                let packed = vld1q_u8(source);
                let low = vreinterpretq_u16_u8(vqtbl1q_u8(packed, self.low_bytes));
                let high = vreinterpretq_u16_u8(vqtbl1q_u8(packed, self.high_bytes));
                (
                    vandq_u16(vshlq_u16(low, self.low_shifts), self.mask),
                    vandq_u16(vshlq_u16(high, self.high_shifts), self.mask),
                )
            }
        }
    }

    /// For as many whole sixteens of values of 1 to 8 bits, packed from
    /// byte `first_byte`, as `sums` has places and `bytes` lets load: writes
    /// the running total after each sixteen, every value raised by `raise`.
    /// Returns how many sixteens that was and the last total.
    #[inline]
    pub fn sum_sixteens(
        bytes: &[u8],
        first_byte: usize,
        width: usize,
        raise: u16,
        sums: &mut [u16],
    ) -> (usize, u16) {
        let lanes = &BYTE_LANES[width];
        let loadable = match bytes.len().checked_sub(first_byte + 16) {
            Some(spare) => spare / (2 * width) + 1,
            None => 0,
        };
        let sixteens = sums.len().min(loadable);
        let raise = raise.wrapping_mul(16);
        let mut total = 0u16;
        // SAFETY: sixteen `sixteen` loads 16 bytes at `first_byte + sixteen *
        // 2 * width`, and `loadable` counts the sixteens for which those
        // lie inside `bytes`.
        unsafe {
            let low_bytes = vld1q_u8(lanes.byte_of_lane.as_ptr());
            let high_bytes = vld1q_u8(lanes.byte_of_lane.as_ptr().add(16));
            let low_shifts = vld1q_s16(lanes.shift_of_lane.as_ptr());
            let high_shifts = vld1q_s16(lanes.shift_of_lane.as_ptr().add(8));
            let mask = vdupq_n_u16((1u16 << width) - 1);
            let mut source = bytes.as_ptr().add(first_byte);
            for sum in &mut sums[..sixteens] {
                let packed = vld1q_u8(source);
                let low = vreinterpretq_u16_u8(vqtbl1q_u8(packed, low_bytes));
                let high = vreinterpretq_u16_u8(vqtbl1q_u8(packed, high_bytes));
                let low = vandq_u16(vshlq_u16(low, low_shifts), mask);
                let high = vandq_u16(vshlq_u16(high, high_shifts), mask);
                total = total
                    .wrapping_add(vaddvq_u16(vaddq_u16(low, high)))
                    .wrapping_add(raise);
                *sum = total;
                source = source.add(2 * width);
            }
        }
        (sixteens, total)
    }

    /// For as many whole sixteens of values of 1 to 8 bits, packed from
    /// byte `first_byte`, as `masks` has places and `bytes` lets load: writes
    /// a mask whose bit `place` says the sixteen's value at `place` is not
    /// zero. Returns how many sixteens that was and the sum of their values.
    #[inline]
    pub fn mark_nonzero_sixteens(
        bytes: &[u8],
        first_byte: usize,
        width: usize,
        masks: &mut [u16],
    ) -> (usize, u32) {
        const BIT_OF_PLACE: [u8; 16] = [1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128];
        // Sixteen lanes of 8-bit values a sixteen fit a 16-bit lane sum for
        // this many sixteens.
        const SIXTEENS_PER_SUM: usize = 64;
        let lanes = &BYTE_LANES[width];
        let loadable = match bytes.len().checked_sub(first_byte + 16) {
            Some(spare) => spare / (2 * width) + 1,
            None => 0,
        };
        let sixteens = masks.len().min(loadable);
        let mut total = 0u32;
        // SAFETY: sixteen `sixteen` loads 16 bytes at `first_byte + sixteen *
        // 2 * width`, and `loadable` counts the sixteens for which those
        // lie inside `bytes`.
        unsafe {
            let low_bytes = vld1q_u8(lanes.byte_of_lane.as_ptr());
            let high_bytes = vld1q_u8(lanes.byte_of_lane.as_ptr().add(16));
            let low_shifts = vld1q_s16(lanes.shift_of_lane.as_ptr());
            let high_shifts = vld1q_s16(lanes.shift_of_lane.as_ptr().add(8));
            let mask = vdupq_n_u16((1u16 << width) - 1);
            let bit_of_place = vld1q_u8(BIT_OF_PLACE.as_ptr());
            let mut source = bytes.as_ptr().add(first_byte);
            for masks in masks[..sixteens].chunks_mut(SIXTEENS_PER_SUM) {
                let mut sums = vdupq_n_u16(0);
                for nonzero in masks {
                    let packed = vld1q_u8(source);
                    let low = vreinterpretq_u16_u8(vqtbl1q_u8(packed, low_bytes));
                    let high = vreinterpretq_u16_u8(vqtbl1q_u8(packed, high_bytes));
                    let low = vandq_u16(vshlq_u16(low, low_shifts), mask);
                    let high = vandq_u16(vshlq_u16(high, high_shifts), mask);
                    sums = vaddq_u16(sums, vaddq_u16(low, high));
                    let lanes = vuzp1q_u8(
                        vreinterpretq_u8_u16(vtstq_u16(low, low)),
                        vreinterpretq_u8_u16(vtstq_u16(high, high)),
                    );
                    let bits = vandq_u8(lanes, bit_of_place);
                    let low_bits = u16::from(vaddv_u8(vget_low_u8(bits)));
                    let high_bits = u16::from(vaddv_u8(vget_high_u8(bits)));
                    *nonzero = low_bits | high_bits << 8;
                    source = source.add(2 * width);
                }
                total += vaddlvq_u16(sums);
            }
        }
        (sixteens, total)
    }

    /// [`mark_heavy_pairs`](super::mark_heavy_pairs) for as many whole
    /// blocks as `marks` has places and `values` holds with `HEAVY_SPAN`
    /// places after them; returns how many those are.
    #[inline]
    pub fn mark_heavy_pairs(values: &[u32], limit: u32, marks: &mut [u32]) -> usize {
        const BIT_OF_LANE: [u32; 4] = [1, 2, 4, 8];
        let whole_blocks = values.len().saturating_sub(super::HEAVY_SPAN) / super::HEAVY_BLOCK;
        let whole_blocks = whole_blocks.min(marks.len());
        if whole_blocks == 0 {
            return 0;
        }
        // SAFETY: the last load of block `block` reads the 8 values from
        // `64 * (block + 1)`, and `whole_blocks` counts no block without
        // that many values after it.
        unsafe {
            let limit = vdupq_n_u32(limit);
            let mut place = values.as_ptr();
            // The sums of the pairs of values from every even place: four
            // pairs in a row are the eight values from the first one's place.
            let mut pairs_here = vpaddq_u32(vld1q_u32(place), vld1q_u32(place.add(4)));
            for mark in &mut marks[..whole_blocks] {
                let mut heavy = vdupq_n_u32(0);
                let mut bit_of_lane = vld1q_u32(BIT_OF_LANE.as_ptr());
                for _ in 0..super::HEAVY_BLOCK / 8 {
                    place = place.add(8);
                    let pairs_ahead = vpaddq_u32(vld1q_u32(place), vld1q_u32(place.add(4)));
                    let two_pairs = vaddq_u32(pairs_here, vextq_u32::<1>(pairs_here, pairs_ahead));
                    let later_pairs = vaddq_u32(
                        vextq_u32::<2>(pairs_here, pairs_ahead),
                        vextq_u32::<3>(pairs_here, pairs_ahead),
                    );
                    let is_heavy = vcgeq_u32(vaddq_u32(two_pairs, later_pairs), limit);
                    heavy = vorrq_u32(heavy, vandq_u32(is_heavy, bit_of_lane));
                    bit_of_lane = vshlq_n_u32::<4>(bit_of_lane);
                    pairs_here = pairs_ahead;
                }
                let halves = vorr_u32(vget_low_u32(heavy), vget_high_u32(heavy));
                *mark = vget_lane_u32::<0>(halves) | vget_lane_u32::<1>(halves);
            }
        }
        whole_blocks
    }

    /// Of the running totals of the 32 values of 1 to 8 bits packed from
    /// byte `first_byte`, every value raised by `raise`, starting from
    /// `carry`: how many are below `bound`, and how many are not above it.
    /// Totals wrap at 16 bits. `bytes` holds `2 * width + 16` bytes from
    /// `first_byte` on.
    #[inline(always)]
    pub fn count_running_sums(
        bytes: &[u8],
        first_byte: usize,
        width: usize,
        raise: u16,
        carry: u16,
        bound: u16,
    ) -> (usize, usize) {
        assert!(first_byte + 2 * width + 16 <= bytes.len());
        let lanes = &BYTE_LANES[width];
        // SAFETY: each of the two loads of 16 bytes lies inside `bytes`, as
        // checked above.
        unsafe {
            let zero = vdupq_n_u16(0);
            let mask = vdupq_n_u16((1u16 << width) - 1);
            let raise = vdupq_n_u16(raise);
            let bound = vdupq_n_u16(bound);
            let low_bytes = vld1q_u8(lanes.byte_of_lane.as_ptr());
            let high_bytes = vld1q_u8(lanes.byte_of_lane.as_ptr().add(16));
            let low_shifts = vld1q_s16(lanes.shift_of_lane.as_ptr());
            let high_shifts = vld1q_s16(lanes.shift_of_lane.as_ptr().add(8));
            let mut carry = vdupq_n_u16(carry);
            // A lane goes down by one for each total counted.
            let mut below = zero;
            let mut not_above = zero;
            for sixteen in 0..2 {
                let packed = vld1q_u8(bytes.as_ptr().add(first_byte + sixteen * 2 * width));
                let low = vshlq_u16(
                    vreinterpretq_u16_u8(vqtbl1q_u8(packed, low_bytes)),
                    low_shifts,
                );
                let high = vshlq_u16(
                    vreinterpretq_u16_u8(vqtbl1q_u8(packed, high_bytes)),
                    high_shifts,
                );
                let mut low = vaddq_u16(vandq_u16(low, mask), raise);
                let mut high = vaddq_u16(vandq_u16(high, mask), raise);
                low = vaddq_u16(low, vextq_u16::<7>(zero, low));
                high = vaddq_u16(high, vextq_u16::<7>(zero, high));
                low = vaddq_u16(low, vextq_u16::<6>(zero, low));
                high = vaddq_u16(high, vextq_u16::<6>(zero, high));
                low = vaddq_u16(low, vextq_u16::<4>(zero, low));
                high = vaddq_u16(high, vextq_u16::<4>(zero, high));
                let low = vaddq_u16(low, carry);
                let high = vaddq_u16(high, vdupq_laneq_u16::<7>(low));
                carry = vdupq_laneq_u16::<7>(high);
                below = vaddq_u16(below, vcltq_u16(low, bound));
                below = vaddq_u16(below, vcltq_u16(high, bound));
                not_above = vaddq_u16(not_above, vcleq_u16(low, bound));
                not_above = vaddq_u16(not_above, vcleq_u16(high, bound));
            }
            (
                usize::from(vaddvq_u16(below).wrapping_neg()),
                usize::from(vaddvq_u16(not_above).wrapping_neg()),
            )
        }
    }

    /// Writes the running totals of the sixteen values of 1 to 8 bits
    /// packed from byte `first_byte`, every value raised by `raise`,
    /// starting from `carry`. `bytes` holds 16 bytes from `first_byte` on.
    #[inline]
    pub fn sum_running_sixteen(
        bytes: &[u8],
        first_byte: usize,
        width: usize,
        raise: u16,
        carry: u16,
        sums: &mut [u16; 16],
    ) {
        assert!(first_byte + 16 <= bytes.len());
        let lanes = &BYTE_LANES[width];
        // SAFETY: the 16 bytes loaded lie inside `bytes`, as checked above,
        // and `sums` holds the sixteen totals stored.
        unsafe {
            let zero = vdupq_n_u16(0);
            let mask = vdupq_n_u16((1u16 << width) - 1);
            let raise = vdupq_n_u16(raise);
            let packed = vld1q_u8(bytes.as_ptr().add(first_byte));
            let low = vqtbl1q_u8(packed, vld1q_u8(lanes.byte_of_lane.as_ptr()));
            let high = vqtbl1q_u8(packed, vld1q_u8(lanes.byte_of_lane.as_ptr().add(16)));
            let low = vshlq_u16(
                vreinterpretq_u16_u8(low),
                vld1q_s16(lanes.shift_of_lane.as_ptr()),
            );
            let high = vshlq_u16(
                vreinterpretq_u16_u8(high),
                vld1q_s16(lanes.shift_of_lane.as_ptr().add(8)),
            );
            let mut low = vaddq_u16(vandq_u16(low, mask), raise);
            let mut high = vaddq_u16(vandq_u16(high, mask), raise);
            low = vaddq_u16(low, vextq_u16::<7>(zero, low));
            high = vaddq_u16(high, vextq_u16::<7>(zero, high));
            low = vaddq_u16(low, vextq_u16::<6>(zero, low));
            high = vaddq_u16(high, vextq_u16::<6>(zero, high));
            low = vaddq_u16(low, vextq_u16::<4>(zero, low));
            high = vaddq_u16(high, vextq_u16::<4>(zero, high));
            let carry = vdupq_n_u16(carry);
            let low = vaddq_u16(low, carry);
            let high = vaddq_u16(high, vdupq_laneq_u16::<7>(low));
            vst1q_u16(sums.as_mut_ptr(), low);
            vst1q_u16(sums.as_mut_ptr().add(8), high);
        }
    }
}

/// Writes to `sums` the running total of `count` values of `width` bits (8
/// at most) packed from bit `first_bit`, each raised by `raise`: the total
/// after every sixteenth value and after the last one. `sums` holds a place
/// per sixteen values begun. Returns the last total. Totals wrap at 16 bits.
#[inline]
pub fn sum_sixteens(
    bytes: &[u8],
    first_bit: usize,
    width: u32,
    raise: u16,
    count: usize,
    sums: &mut [u16],
) -> u16 {
    let sums = &mut sums[..count.div_ceil(16)];
    let mut total = 0u16;
    let mut summed = 0;
    #[cfg(target_arch = "aarch64")]
    if (1..=8).contains(&width) && first_bit & 7 == 0 {
        (summed, total) = vector::sum_sixteens(
            bytes,
            first_bit >> 3,
            width as usize,
            raise,
            &mut sums[..count / 16],
        );
    }
    let mut values = [0u8; 16];
    for (sixteen, sum) in sums.iter_mut().enumerate().skip(summed) {
        let values = &mut values[..(count - sixteen * 16).min(16)];
        unpack(
            bytes,
            first_bit + sixteen * 16 * width as usize,
            width,
            values,
        );
        for value in values.iter() {
            total = total.wrapping_add(u16::from(*value)).wrapping_add(raise);
        }
        *sum = total;
    }
    total
}

/// Writes to `masks` which of `count` values of `width` bits (8 at most)
/// packed from bit `first_bit` are not zero: bit `place % 16` of mask
/// `place / 16` is the value's at `place`. `masks` holds a mask per sixteen
/// values begun; bits past `count` are zero. Returns the sum of the values.
#[inline]
pub fn mark_nonzero(
    bytes: &[u8],
    first_bit: usize,
    width: u32,
    count: usize,
    masks: &mut [u16],
) -> u32 {
    let masks = &mut masks[..count.div_ceil(16)];
    let mut marked = 0;
    let mut total = 0u32;
    #[cfg(target_arch = "aarch64")]
    if (1..=8).contains(&width) && first_bit & 7 == 0 {
        (marked, total) = vector::mark_nonzero_sixteens(
            bytes,
            first_bit >> 3,
            width as usize,
            &mut masks[..count / 16],
        );
    }
    let mut values = [0u8; 16];
    for (sixteen, mask) in masks.iter_mut().enumerate().skip(marked) {
        let values = &mut values[..(count - sixteen * 16).min(16)];
        unpack(
            bytes,
            first_bit + sixteen * 16 * width as usize,
            width,
            values,
        );
        *mask = 0;
        for (place, value) in values.iter().enumerate() {
            *mask |= u16::from(*value != 0) << place;
            total += u32::from(*value);
        }
    }
    total
}

/// How many values in a row [`mark_heavy_pairs`] adds up.
pub const HEAVY_SPAN: usize = 8;

/// How many places a mark of [`mark_heavy_pairs`] answers for.
pub const HEAVY_BLOCK: usize = 64;

/// Writes to `marks` from which even places of `values` on `HEAVY_SPAN`
/// values in a row add up to `limit` or more: bit `pair` of mark `block`
/// answers for place `HEAVY_BLOCK * block + 2 * pair`. The sums wrap at 32
/// bits. `values` holds `HEAVY_SPAN` places after the last one answered
/// for.
#[inline]
pub fn mark_heavy_pairs(values: &[u32], limit: u32, marks: &mut [u32]) {
    #[cfg(target_arch = "aarch64")]
    let marked = vector::mark_heavy_pairs(values, limit, marks);
    #[cfg(not(target_arch = "aarch64"))]
    let marked = 0;
    for (block, mark) in marks.iter_mut().enumerate().skip(marked) {
        *mark = 0;
        for pair in 0..HEAVY_BLOCK / 2 {
            let place = block * HEAVY_BLOCK + 2 * pair;
            let eight = &values[place..place + HEAVY_SPAN];
            let sum = eight
                .iter()
                .fold(0u32, |sum, value| sum.wrapping_add(*value));
            *mark |= u32::from(sum >= limit) << pair;
        }
    }
}

/// Of the running totals of the 32 values of `width` bits (8 at most) packed
/// from bit `first_bit`, each raised by `raise`, starting from `carry`: how
/// many are below `bound`, and how many are not above it. Totals wrap at 16
/// bits.
#[inline(always)]
pub fn count_running_sums(
    bytes: &[u8],
    first_bit: usize,
    width: u32,
    raise: u16,
    carry: u16,
    bound: u16,
) -> (usize, usize) {
    #[cfg(target_arch = "aarch64")]
    if (1..=8).contains(&width)
        && first_bit & 7 == 0
        && (first_bit >> 3) + 2 * width as usize + 16 <= bytes.len()
    {
        return vector::count_running_sums(
            bytes,
            first_bit >> 3,
            width as usize,
            raise,
            carry,
            bound,
        );
    }
    let mut values = [0u8; 32];
    unpack(bytes, first_bit, width, &mut values);
    let mut total = carry;
    let mut below = 0;
    let mut not_above = 0;
    for value in values {
        total = total.wrapping_add(u16::from(value)).wrapping_add(raise);
        below += usize::from(total < bound);
        not_above += usize::from(total <= bound);
    }
    (below, not_above)
}

/// Writes to `sums` the running totals of the `count` values (16 at most) of
/// `width` bits (8 at most) packed from bit `first_bit`, each raised by
/// `raise`, starting from `carry`. The places past `count` get `u16::MAX`.
/// Totals wrap at 16 bits.
#[inline]
pub fn sum_running_sixteen(
    bytes: &[u8],
    first_bit: usize,
    width: u32,
    raise: u16,
    carry: u16,
    count: usize,
    sums: &mut [u16; 16],
) {
    #[cfg(target_arch = "aarch64")]
    if count == 16
        && (1..=8).contains(&width)
        && first_bit & 7 == 0
        && (first_bit >> 3) + 16 <= bytes.len()
    {
        vector::sum_running_sixteen(bytes, first_bit >> 3, width as usize, raise, carry, sums);
        return;
    }
    let mut values = [0u8; 16];
    unpack(bytes, first_bit, width, &mut values[..count]);
    let mut total = carry;
    sums.fill(u16::MAX);
    for (sum, value) in sums.iter_mut().zip(&values[..count]) {
        total = total.wrapping_add(u16::from(*value)).wrapping_add(raise);
        *sum = total;
    }
}

#[inline(always)]
fn unpack_with_width<T: Unpacked, const WIDTH: usize>(
    bytes: &[u8],
    first_bit: usize,
    out: &mut [T],
) {
    let mask = if WIDTH == 64 {
        u64::MAX
    } else {
        (1u64 << WIDTH) - 1
    };
    let mut bit = first_bit;
    let mut chunks = out.chunks_exact_mut(8);
    for chunk in &mut chunks {
        for (lane, slot) in chunk.iter_mut().enumerate() {
            let position = bit + lane * WIDTH;
            *slot = T::from_word((load_word(bytes, position >> 3) >> (position & 7)) & mask);
        }
        bit += 8 * WIDTH;
    }
    for slot in chunks.into_remainder() {
        *slot = T::from_word((load_word(bytes, bit >> 3) >> (bit & 7)) & mask);
        bit += WIDTH;
    }
}

/// Unpacks `out.len()` values whose every word load lies inside `bytes`.
#[inline]
fn unpack_inside<T: Unpacked>(bytes: &[u8], first_bit: usize, width: u32, out: &mut [T]) {
    macro_rules! dispatch_width {
        ($($width:literal)*) => {
            match width {
                $($width => unpack_with_width::<T, $width>(bytes, first_bit, out),)*
                _ => panic!("bit width {width} is wider than one word holds"),
            }
        };
    }
    dispatch_width!(1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29
        30 31 32 33 34 35 36 37 38 39 40 41 42 43 44 45 46 47 48 49 50 51 52 53 54 55 56 57);
}

/// Unpacks `out.len()` values of `width` bits each, the first starting at bit
/// `first_bit` of `bytes`. `width` is at most [`MAX_WORD_WIDTH`].
#[inline]
pub fn unpack<T: Unpacked>(bytes: &[u8], first_bit: usize, width: u32, out: &mut [T]) {
    if width == 0 {
        out.fill(T::default());
        return;
    }
    let width_bits = width as usize;
    let prefix = T::unpack_prefix(bytes, first_bit, width, out);
    let out = &mut out[prefix..];
    let first_bit = first_bit + prefix * width_bits;
    // A value starting in byte `b` loads bytes `b..b + 8`.
    let inside = if bytes.len() < 8 {
        0
    } else {
        let last_loadable_bit = (bytes.len() - 8) * 8 + 7;
        if first_bit > last_loadable_bit {
            0
        } else {
            ((last_loadable_bit - first_bit) / width_bits + 1).min(out.len())
        }
    };
    let (bulk, tail) = out.split_at_mut(inside);
    unpack_inside(bytes, first_bit, width, bulk);
    if tail.is_empty() {
        return;
    }
    let tail_bit = first_bit + inside * width_bits;
    let tail_byte = tail_bit >> 3;
    let remaining = &bytes[tail_byte..];
    // The tail starts in the last seven bytes, so it is a few values long.
    let mut padded = [0u8; 32];
    assert!(
        ((tail_bit & 7) + tail.len() * width_bits).div_ceil(8) <= remaining.len(),
        "the source holds every value asked for"
    );
    padded[..remaining.len()].copy_from_slice(remaining);
    unpack_inside(&padded, tail_bit & 7, width, tail);
}

/// Reads an unsigned LEB128 integer at `*position`, advancing it.
#[inline]
pub fn read_uvarint(bytes: &[u8], position: &mut usize) -> u64 {
    let mut value = 0u64;
    let mut shift = 0;
    loop {
        let byte = bytes[*position];
        *position += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return value;
        }
        shift += 7;
    }
}

/// Reads a zigzag LEB128 integer at `*position`, advancing it.
#[inline]
pub fn read_zigzag_varint(bytes: &[u8], position: &mut usize) -> i64 {
    let raw = read_uvarint(bytes, position);
    ((raw >> 1) as i64) ^ -((raw & 1) as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_places_eight_heavy_values_in_a_row_start_at_are_marked() {
        // Ones, but for a 50 at place 71 and one at place 135.
        let values: Vec<u32> = (0..3 * HEAVY_BLOCK + HEAVY_SPAN)
            .map(|place| if [71, 135].contains(&place) { 50 } else { 1 })
            .collect();
        let mut marks = [u32::MAX; 3];

        mark_heavy_pairs(&values, 50, &mut marks);

        // Places 64 to 70 and 128 to 134, the even ones.
        assert_eq!(marks, [0, 0b1111, 0b1111]);
    }

    #[test]
    fn the_values_that_are_not_zero_are_marked() {
        let values: Vec<u64> = (0..37)
            .map(|place| u64::from(place % 3 == 0) * 21)
            .collect();
        let bytes = pack(&values, 5);
        let mut masks = [0u16; 3];

        let sum = mark_nonzero(&bytes, 0, 5, 37, &mut masks);

        assert_eq!(
            masks,
            [0b1001_0010_0100_1001, 0b0100_1001_0010_0100, 0b1_0010]
        );
        assert_eq!(sum, 13 * 21);
    }

    fn pack(values: &[u64], width: u32) -> Vec<u8> {
        let mut bytes = vec![0u8; (values.len() * width as usize).div_ceil(8)];
        for (index, value) in values.iter().enumerate() {
            for bit in 0..width as usize {
                if value >> bit & 1 == 1 {
                    let position = index * width as usize + bit;
                    bytes[position >> 3] |= 1 << (position & 7);
                }
            }
        }
        bytes
    }

    #[test]
    fn values_of_every_width_unpack_to_what_was_packed() {
        for width in 1..=MAX_WORD_WIDTH {
            let values: Vec<u64> = (0..37u64)
                .map(|index| (index * 0x9e37_79b9_7f4a_7c15) & ((1 << width) - 1))
                .collect();
            let packed = pack(&values, width);
            let mut unpacked = vec![0u64; values.len()];

            unpack(&packed, 0, width, &mut unpacked);

            assert_eq!(unpacked, values, "width {width}");
        }
    }

    #[test]
    fn narrow_values_unpack_the_same_into_bytes_and_shorts() {
        for width in 1..=16u32 {
            let values: Vec<u64> = (0..1000u64)
                .map(|index| (index * 0x9e37_79b9_7f4a_7c15 >> 7) & ((1 << width) - 1))
                .collect();
            let packed = pack(&values, width);
            let mut shorts = vec![0u16; values.len() - 3];
            let mut bytes = vec![0u8; values.len() - 3];
            let mut whole_run = vec![0u8; 504];

            unpack(&packed, 3 * width as usize, width, &mut shorts);
            if width <= 8 {
                unpack(&packed, 3 * width as usize, width, &mut bytes);
                unpack(&packed, 0, width, &mut whole_run);
            }

            let expected: Vec<u16> = values[3..].iter().map(|&value| value as u16).collect();
            assert_eq!(shorts, expected, "width {width}");
            if width <= 8 {
                let expected: Vec<u8> = values.iter().map(|&value| value as u8).collect();
                assert_eq!(bytes, expected[3..], "width {width}");
                assert_eq!(whole_run, expected[..504], "width {width}");
            }
        }
    }

    #[test]
    fn unpacking_can_start_inside_a_byte() {
        let values: Vec<u64> = (0..20).map(|index| index % 8).collect();
        let packed = pack(&values, 3);
        let mut unpacked = vec![0u8; 15];

        unpack(&packed, 5 * 3, 3, &mut unpacked);

        let expected: Vec<u8> = values[5..].iter().map(|&value| value as u8).collect();
        assert_eq!(unpacked, expected);
    }

    #[test]
    fn a_zigzag_varint_reads_negative_values() {
        let bytes = [0x03, 0xac, 0x02];
        let mut position = 0;

        let first = read_zigzag_varint(&bytes, &mut position);
        let second = read_zigzag_varint(&bytes, &mut position);

        assert_eq!((first, second, position), (-2, 150, 3));
    }
}
