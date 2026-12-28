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

/// The bytes of a page that memory holds in one part or in several, read
/// from the start on. Where what is read next ends in a later part, the few
/// bytes around the seam are copied together, never the page.
struct PageBytes {
    /// The bytes being read: a part, or the end of one part and the start
    /// of the next, copied together.
    current: Bytes,
    /// Where in the page the bytes being read start.
    current_start: usize,
    /// For bytes copied together, how many of them come before the start of
    /// `parts[next_part]`.
    copied_before_part: Option<usize>,
    parts: Vec<Bytes>,
    /// The part after the one being read; the part being read into, for
    /// bytes copied together.
    next_part: usize,
}

impl PageBytes {
    fn new(parts: Vec<Bytes>) -> Self {
        Self {
            current: parts.first().cloned().unwrap_or_default(),
            current_start: 0,
            copied_before_part: None,
            parts,
            next_part: 1,
        }
    }

    /// Makes the `needed` bytes from `position` of the bytes being read lie
    /// in them, or as many as the page has left, and moves `position` to
    /// where the same byte lies now.
    fn make_contiguous(&mut self, position: &mut usize, needed: usize) {
        if let Some(copied) = self.copied_before_part
            && *position >= copied
        {
            // Past the bytes of the part before: on in the part itself.
            self.current = self.parts[self.next_part].clone();
            self.current_start = self.parts[..self.next_part].iter().map(Bytes::len).sum();
            *position -= copied;
            self.copied_before_part = None;
            self.next_part += 1;
        }
        if self.current.len() - *position >= needed || self.next_part >= self.parts.len() {
            return;
        }
        // What is left to read of the part being left; bytes copied
        // together for a shorter read are copied again for this one.
        let end_of_part = match self.copied_before_part {
            Some(copied) => &self.current[*position..copied],
            None => &self.current[*position..],
        };
        let later_parts = &self.parts[self.next_part..];
        let mut joined = end_of_part.to_vec();
        if later_parts.iter().any(|part| part.len() < 2 * needed) {
            // A part too short to be read into and out of again: the rest
            // of the page in one piece.
            for part in later_parts {
                joined.extend_from_slice(part);
            }
            self.copied_before_part = None;
            self.next_part = self.parts.len();
        } else {
            self.copied_before_part = Some(joined.len());
            joined.extend_from_slice(&later_parts[0][..2 * needed]);
        }
        self.current = Bytes::from(joined);
        self.current_start += *position;
        *position = 0;
    }
}

/// The values of one `DELTA_BINARY_PACKED` page.
pub struct DeltaDecoder {
    bytes: PageBytes,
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
        Self::new_from_parts(vec![page_body])
    }

    /// A decoder over the body of a `DELTA_BINARY_PACKED` data page with no
    /// levels, which memory holds in `parts`, one after the other.
    pub fn new_from_parts(parts: Vec<Bytes>) -> Self {
        /// More bytes than the numbers a page starts with take.
        const MAX_PAGE_HEADER_BYTES: usize = 64;
        let mut page_bytes = PageBytes::new(parts);
        let mut position = 0;
        page_bytes.make_contiguous(&mut position, MAX_PAGE_HEADER_BYTES);
        let page_body = &page_bytes.current;
        let values_per_block = read_uvarint(page_body, &mut position) as usize;
        let miniblocks_per_block = read_uvarint(page_body, &mut position) as usize;
        let total = read_uvarint(page_body, &mut position) as usize;
        let first = read_zigzag_varint(page_body, &mut position);
        assert!(
            (1..=MAX_MINIBLOCKS).contains(&miniblocks_per_block),
            "a block of {miniblocks_per_block} miniblocks"
        );
        Self {
            bytes: page_bytes,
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
        // A block's header and a miniblock of the widest differences, with
        // room for the sixteen bytes at a time they are read by.
        let longest_read = 10 + self.miniblocks_per_block + self.values_per_miniblock * 8 + 32;
        self.bytes.make_contiguous(&mut self.position, longest_read);
        if self.miniblock >= self.miniblocks_per_block {
            self.min_delta = read_zigzag_varint(&self.bytes.current, &mut self.position);
            self.widths[..self.miniblocks_per_block].copy_from_slice(
                &self.bytes.current[self.position..self.position + self.miniblocks_per_block],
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
            let source = &self.bytes.current[self.position..];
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

/// The widest difference the five-byte lanes take: four of them, the first
/// starting up to seven bits inside a byte, still end inside sixteen bytes.
const MAX_MIDDLE_LANE_WIDTH: u32 = 30;

/// The widest difference the 64-bit lanes take.
const MAX_WIDE_LANE_WIDTH: u32 = 32;

/// By how many of eight values come first, the mask that keeps those.
static FIRST_OF_EIGHT: [[u32; 8]; 8] = {
    let mut masks = [[0u32; 8]; 8];
    let mut last = 0;
    while last < 8 {
        let mut index = 0;
        while index <= last {
            masks[last][index] = u32::MAX;
            index += 1;
        }
        last += 1;
    }
    masks
};

/// The shuffles and shifts that place eight consecutive differences of one
/// width above [`MAX_LANE_WIDTH`] and up to [`MAX_MIDDLE_LANE_WIDTH`], the
/// first starting on a byte, into two vectors of four 32-bit lanes. Such a
/// difference may lie in five bytes: a lane is put together from the first
/// four of them, shifted down, and the last four, shifted up.
struct MiddleLanes {
    /// The byte each vector is loaded from, counted from the first
    /// difference's byte.
    load_byte: [usize; 2],
    first_bytes_of_lane: [[u8; 16]; 2],
    /// A byte past the sixteen loaded is one the difference does not reach,
    /// and is placed as zero.
    last_bytes_of_lane: [[u8; 16]; 2],
    down_shift_of_lane: [[i32; 4]; 2],
    up_shift_of_lane: [[i32; 4]; 2],
}

/// The five-byte lanes of every width they take, the narrowest first.
static MIDDLE_LANES: [MiddleLanes; (MAX_MIDDLE_LANE_WIDTH - MAX_LANE_WIDTH) as usize] =
    MiddleLanes::place_every_width();

impl MiddleLanes {
    const fn place_every_width() -> [MiddleLanes; (MAX_MIDDLE_LANE_WIDTH - MAX_LANE_WIDTH) as usize]
    {
        const UNPLACED: MiddleLanes = MiddleLanes {
            load_byte: [0; 2],
            first_bytes_of_lane: [[0; 16]; 2],
            last_bytes_of_lane: [[0; 16]; 2],
            down_shift_of_lane: [[0; 4]; 2],
            up_shift_of_lane: [[0; 4]; 2],
        };
        let mut every_width = [UNPLACED; (MAX_MIDDLE_LANE_WIDTH - MAX_LANE_WIDTH) as usize];
        let mut index = 0;
        while index < every_width.len() {
            let width = MAX_LANE_WIDTH as usize + 1 + index;
            let lanes = &mut every_width[index];
            let mut half = 0;
            while half < 2 {
                let half_bit = half * 4 * width;
                lanes.load_byte[half] = half_bit >> 3;
                let mut lane = 0;
                while lane < 4 {
                    let offset = (half_bit & 7) + lane * width;
                    let mut byte = 0;
                    while byte < 4 {
                        lanes.first_bytes_of_lane[half][4 * lane + byte] =
                            ((offset >> 3) + byte) as u8;
                        lanes.last_bytes_of_lane[half][4 * lane + byte] =
                            ((offset >> 3) + byte + 1) as u8;
                        byte += 1;
                    }
                    lanes.down_shift_of_lane[half][lane] = -((offset & 7) as i32);
                    lanes.up_shift_of_lane[half][lane] = 8 - (offset & 7) as i32;
                    lane += 1;
                }
                half += 1;
            }
            index += 1;
        }
        every_width
    }
}

/// Unpacks eight consecutive differences of one width, the first starting
/// on a byte, into two vectors of four.
#[cfg(target_arch = "aarch64")]
trait EightUnpacker {
    /// How many bytes an unpacking reads, from the first difference's byte.
    fn find_read_extent(&self) -> usize;

    /// # Safety
    ///
    /// `source` is valid for [`Self::find_read_extent`] bytes.
    unsafe fn unpack_eight(
        &self,
        source: *const u8,
    ) -> (
        std::arch::aarch64::uint32x4_t,
        std::arch::aarch64::uint32x4_t,
    );

    /// Sums, wrapping at 32 bits, the differences from byte `first_byte`
    /// of `source`, eight at a time, for as many eights of `count` as can
    /// be read whole. Returns how many differences that is, and their sum.
    #[inline(always)]
    fn sum_eights(
        &self,
        source: &[u8],
        first_byte: usize,
        width_bits: usize,
        count: usize,
    ) -> (usize, u32) {
        use std::arch::aarch64::*;
        let extent = self.find_read_extent();
        let mut byte = first_byte;
        let mut done = 0;
        // SAFETY: an unpacking is checked to end inside `source`.
        unsafe {
            let mut low_sums = vdupq_n_u32(0);
            let mut high_sums = vdupq_n_u32(0);
            while done + 8 <= count && byte + extent <= source.len() {
                let (low, high) = self.unpack_eight(source.as_ptr().add(byte));
                low_sums = vaddq_u32(low_sums, low);
                high_sums = vaddq_u32(high_sums, high);
                done += 8;
                byte += width_bits;
            }
            (done, vaddvq_u32(vaddq_u32(low_sums, high_sums)))
        }
    }

    /// Writes to `out` the running sums of `last` and the differences from
    /// byte `first_byte` of `source`, each raised by `min_delta`, wrapping
    /// at 32 bits, for as many eights of `out` as can be read whole.
    /// Returns how many values that is, and the last of them.
    #[inline(always)]
    fn store_sums_of_eights(
        &self,
        source: &[u8],
        first_byte: usize,
        width_bits: usize,
        min_delta: u32,
        last: u32,
        out: &mut [u32],
    ) -> (usize, u32) {
        use std::arch::aarch64::*;
        let extent = self.find_read_extent();
        let mut byte = first_byte;
        let mut done = 0;
        // SAFETY: an unpacking is checked to end inside `source`, and the
        // eight values stored at `done` to lie inside `out`.
        unsafe {
            let raise = vdupq_n_u32(min_delta);
            let mut carry = vdupq_n_u32(last);
            while done + 8 <= out.len() && byte + extent <= source.len() {
                let (low, high) = self.unpack_eight(source.as_ptr().add(byte));
                carry = NarrowLanes::store_running_sums(
                    vaddq_u32(low, raise),
                    vaddq_u32(high, raise),
                    carry,
                    out.as_mut_ptr().add(done),
                );
                done += 8;
                byte += width_bits;
            }
            (done, vgetq_lane_u32::<0>(carry))
        }
    }

    /// Appends to `out` the running sums of `last` and the differences
    /// from byte `first_byte` of `source`, each raised by `min_delta`,
    /// wrapping at 32 bits, at `rows` only: rows in strictly ascending
    /// order, the first difference being that of row `first_row`. Goes
    /// through as many eights of `count` as can be read whole, and returns
    /// how many differences that is, how many of `rows` lie among them,
    /// and the running sum after them.
    ///
    /// The differences are added up without a running sum each; a row's
    /// sum is put together from the sums of the eights before it and the
    /// differences of its own eight up to it.
    #[inline(always)]
    #[allow(clippy::too_many_arguments)]
    fn pick_sums_of_eights(
        &self,
        source: &[u8],
        first_byte: usize,
        width_bits: usize,
        min_delta: u32,
        mut last: u32,
        count: usize,
        rows: &[usize],
        first_row: usize,
        out: &mut Vec<u32>,
    ) -> (usize, usize, u32) {
        use std::arch::aarch64::*;
        /// How many eights are unpacked before their rows are picked.
        const EIGHTS: usize = 32;
        let extent = self.find_read_extent();
        let mut deltas = [0u32; EIGHTS * 8];
        // Per eight, four partial sums of the eights before it.
        let mut sums_before = [0u32; EIGHTS * 4];
        let mut byte = first_byte;
        let mut done = 0;
        let mut picked = 0;
        loop {
            let mut eights = 0;
            // SAFETY: an unpacking is checked to end inside `source`; the
            // stores and loads lie inside the two arrays, `eights` staying
            // below `EIGHTS` and a row's eight below `eights`.
            unsafe {
                let mut running = vdupq_n_u32(0);
                while eights < EIGHTS
                    && done + (eights + 1) * 8 <= count
                    && byte + extent <= source.len()
                {
                    let (low, high) = self.unpack_eight(source.as_ptr().add(byte));
                    vst1q_u32(deltas.as_mut_ptr().add(eights * 8), low);
                    vst1q_u32(deltas.as_mut_ptr().add(eights * 8 + 4), high);
                    vst1q_u32(sums_before.as_mut_ptr().add(eights * 4), running);
                    running = vaddq_u32(running, vaddq_u32(low, high));
                    eights += 1;
                    byte += width_bits;
                }
                if eights == 0 {
                    break;
                }
                let row_of_first = first_row + done;
                while let Some(row) = rows.get(picked)
                    && *row < row_of_first + eights * 8
                {
                    let place = row - row_of_first;
                    let eight = place / 8;
                    let firsts = FIRST_OF_EIGHT[place % 8].as_ptr();
                    let low =
                        vandq_u32(vld1q_u32(deltas.as_ptr().add(eight * 8)), vld1q_u32(firsts));
                    let high = vandq_u32(
                        vld1q_u32(deltas.as_ptr().add(eight * 8 + 4)),
                        vld1q_u32(firsts.add(4)),
                    );
                    let before = vld1q_u32(sums_before.as_ptr().add(eight * 4));
                    let differences = vaddvq_u32(vaddq_u32(before, vaddq_u32(low, high)));
                    out.push(
                        last.wrapping_add(differences)
                            .wrapping_add(min_delta.wrapping_mul(place as u32 + 1)),
                    );
                    picked += 1;
                }
                last = last
                    .wrapping_add(vaddvq_u32(running))
                    .wrapping_add(min_delta.wrapping_mul((eights * 8) as u32));
            }
            done += eights * 8;
        }
        (done, picked, last)
    }
}

/// Unpacks differences of a width up to [`MAX_LANE_WIDTH`].
#[cfg(target_arch = "aarch64")]
struct NarrowUnpacker {
    load_byte: usize,
    bytes: [std::arch::aarch64::uint8x16_t; 2],
    shifts: [std::arch::aarch64::int32x4_t; 2],
    mask: std::arch::aarch64::uint32x4_t,
}

#[cfg(target_arch = "aarch64")]
impl NarrowUnpacker {
    #[inline(always)]
    fn new(width: u32) -> Self {
        use std::arch::aarch64::*;
        let lanes = &NARROW_LANES[width as usize];
        // SAFETY: each load reads one of the tables' arrays whole.
        unsafe {
            Self {
                load_byte: lanes.load_byte[1],
                bytes: [
                    vld1q_u8(lanes.byte_of_lane[0].as_ptr()),
                    vld1q_u8(lanes.byte_of_lane[1].as_ptr()),
                ],
                shifts: [
                    vld1q_s32(lanes.shift_of_lane[0].as_ptr()),
                    vld1q_s32(lanes.shift_of_lane[1].as_ptr()),
                ],
                mask: vdupq_n_u32(u32::MAX >> (32 - width.max(1))),
            }
        }
    }
}

#[cfg(target_arch = "aarch64")]
impl EightUnpacker for NarrowUnpacker {
    #[inline(always)]
    fn find_read_extent(&self) -> usize {
        self.load_byte + 16
    }

    #[inline(always)]
    unsafe fn unpack_eight(
        &self,
        source: *const u8,
    ) -> (
        std::arch::aarch64::uint32x4_t,
        std::arch::aarch64::uint32x4_t,
    ) {
        use std::arch::aarch64::*;
        // SAFETY: the caller's.
        unsafe {
            let low = vld1q_u8(source);
            let high = vld1q_u8(source.add(self.load_byte));
            let low = vreinterpretq_u32_u8(vqtbl1q_u8(low, self.bytes[0]));
            let high = vreinterpretq_u32_u8(vqtbl1q_u8(high, self.bytes[1]));
            (
                vandq_u32(vshlq_u32(low, self.shifts[0]), self.mask),
                vandq_u32(vshlq_u32(high, self.shifts[1]), self.mask),
            )
        }
    }
}

/// Unpacks differences of a width above [`MAX_LANE_WIDTH`] and up to
/// [`MAX_MIDDLE_LANE_WIDTH`].
#[cfg(target_arch = "aarch64")]
struct MiddleUnpacker {
    load_byte: usize,
    first_bytes: [std::arch::aarch64::uint8x16_t; 2],
    last_bytes: [std::arch::aarch64::uint8x16_t; 2],
    down_shifts: [std::arch::aarch64::int32x4_t; 2],
    up_shifts: [std::arch::aarch64::int32x4_t; 2],
    mask: std::arch::aarch64::uint32x4_t,
}

#[cfg(target_arch = "aarch64")]
impl MiddleUnpacker {
    #[inline(always)]
    fn new(width: u32) -> Self {
        use std::arch::aarch64::*;
        let lanes = &MIDDLE_LANES[(width - MAX_LANE_WIDTH - 1) as usize];
        // SAFETY: each load reads one of the tables' arrays whole.
        unsafe {
            Self {
                load_byte: lanes.load_byte[1],
                first_bytes: [
                    vld1q_u8(lanes.first_bytes_of_lane[0].as_ptr()),
                    vld1q_u8(lanes.first_bytes_of_lane[1].as_ptr()),
                ],
                last_bytes: [
                    vld1q_u8(lanes.last_bytes_of_lane[0].as_ptr()),
                    vld1q_u8(lanes.last_bytes_of_lane[1].as_ptr()),
                ],
                down_shifts: [
                    vld1q_s32(lanes.down_shift_of_lane[0].as_ptr()),
                    vld1q_s32(lanes.down_shift_of_lane[1].as_ptr()),
                ],
                up_shifts: [
                    vld1q_s32(lanes.up_shift_of_lane[0].as_ptr()),
                    vld1q_s32(lanes.up_shift_of_lane[1].as_ptr()),
                ],
                mask: vdupq_n_u32(u32::MAX >> (32 - width)),
            }
        }
    }

    /// # Safety
    ///
    /// `source` is valid for sixteen bytes.
    #[inline(always)]
    unsafe fn unpack_four(&self, source: *const u8, half: usize) -> std::arch::aarch64::uint32x4_t {
        use std::arch::aarch64::*;
        // SAFETY: the caller's.
        unsafe {
            let loaded = vld1q_u8(source);
            let first = vreinterpretq_u32_u8(vqtbl1q_u8(loaded, self.first_bytes[half]));
            let last = vreinterpretq_u32_u8(vqtbl1q_u8(loaded, self.last_bytes[half]));
            vandq_u32(
                vorrq_u32(
                    vshlq_u32(first, self.down_shifts[half]),
                    vshlq_u32(last, self.up_shifts[half]),
                ),
                self.mask,
            )
        }
    }
}

#[cfg(target_arch = "aarch64")]
impl EightUnpacker for MiddleUnpacker {
    #[inline(always)]
    fn find_read_extent(&self) -> usize {
        self.load_byte + 16
    }

    #[inline(always)]
    unsafe fn unpack_eight(
        &self,
        source: *const u8,
    ) -> (
        std::arch::aarch64::uint32x4_t,
        std::arch::aarch64::uint32x4_t,
    ) {
        // SAFETY: the caller's.
        unsafe {
            (
                self.unpack_four(source, 0),
                self.unpack_four(source.add(self.load_byte), 1),
            )
        }
    }
}

/// Unpacks differences of a width above [`MAX_MIDDLE_LANE_WIDTH`] and up
/// to [`MAX_WIDE_LANE_WIDTH`].
#[cfg(target_arch = "aarch64")]
struct WideUnpacker {
    load_bytes: [usize; 4],
    bytes: [std::arch::aarch64::uint8x16_t; 4],
    shifts: [std::arch::aarch64::int64x2_t; 4],
    mask: std::arch::aarch64::uint32x4_t,
}

#[cfg(target_arch = "aarch64")]
impl WideUnpacker {
    #[inline(always)]
    fn new(width: u32) -> Self {
        use std::arch::aarch64::*;
        let lanes = &WIDE_LANES[(width - MAX_LANE_WIDTH - 1) as usize];
        // SAFETY: each load reads one of the tables' arrays whole.
        unsafe {
            Self {
                load_bytes: lanes.load_byte,
                bytes: [
                    vld1q_u8(lanes.byte_of_lane[0].as_ptr()),
                    vld1q_u8(lanes.byte_of_lane[1].as_ptr()),
                    vld1q_u8(lanes.byte_of_lane[2].as_ptr()),
                    vld1q_u8(lanes.byte_of_lane[3].as_ptr()),
                ],
                shifts: [
                    vld1q_s64(lanes.shift_of_lane[0].as_ptr()),
                    vld1q_s64(lanes.shift_of_lane[1].as_ptr()),
                    vld1q_s64(lanes.shift_of_lane[2].as_ptr()),
                    vld1q_s64(lanes.shift_of_lane[3].as_ptr()),
                ],
                mask: vdupq_n_u32(u32::MAX >> (32 - width)),
            }
        }
    }

    /// Two differences, each in 64 bits of which the low 32 hold it once
    /// shifted down.
    ///
    /// # Safety
    ///
    /// `source` is valid for the bytes of pair `pair`.
    #[inline(always)]
    unsafe fn unpack_two(&self, source: *const u8, pair: usize) -> std::arch::aarch64::uint32x2_t {
        use std::arch::aarch64::*;
        // SAFETY: the caller's.
        unsafe {
            let loaded = vld1q_u8(source.add(self.load_bytes[pair]));
            let placed = vreinterpretq_u64_u8(vqtbl1q_u8(loaded, self.bytes[pair]));
            vmovn_u64(vshlq_u64(placed, self.shifts[pair]))
        }
    }
}

#[cfg(target_arch = "aarch64")]
impl EightUnpacker for WideUnpacker {
    #[inline(always)]
    fn find_read_extent(&self) -> usize {
        self.load_bytes[3] + 16
    }

    #[inline(always)]
    unsafe fn unpack_eight(
        &self,
        source: *const u8,
    ) -> (
        std::arch::aarch64::uint32x4_t,
        std::arch::aarch64::uint32x4_t,
    ) {
        use std::arch::aarch64::*;
        // SAFETY: the caller's.
        unsafe {
            let low = vcombine_u32(self.unpack_two(source, 0), self.unpack_two(source, 1));
            let high = vcombine_u32(self.unpack_two(source, 2), self.unpack_two(source, 3));
            (vandq_u32(low, self.mask), vandq_u32(high, self.mask))
        }
    }
}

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
        if width <= MAX_WIDE_LANE_WIDTH && first_bit & 7 == 0 {
            let first_byte = first_bit >> 3;
            (done, sum) = if width <= MAX_LANE_WIDTH {
                NarrowUnpacker::new(width).sum_eights(source, first_byte, width_bits, count)
            } else if width <= MAX_MIDDLE_LANE_WIDTH {
                MiddleUnpacker::new(width).sum_eights(source, first_byte, width_bits, count)
            } else {
                WideUnpacker::new(width).sum_eights(source, first_byte, width_bits, count)
            };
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

    /// Appends to `out` the running sums of `last` and the `count`
    /// differences packed `width` bits each from bit `first_bit` of
    /// `source`, each raised by `min_delta`, wrapping at 32 bits, at `rows`
    /// only: rows in strictly ascending order, the first difference being
    /// that of row `first_row`. Returns the running sum after them all.
    #[inline]
    #[allow(clippy::too_many_arguments)]
    fn pick_sums(
        source: &[u8],
        first_bit: usize,
        width: u32,
        min_delta: u32,
        mut last: u32,
        count: usize,
        rows: &[usize],
        first_row: usize,
        out: &mut Vec<u32>,
    ) -> u32 {
        let width_bits = width as usize;
        let mut done = 0;
        let mut picked = 0;
        #[cfg(target_arch = "aarch64")]
        if (1..=MAX_WIDE_LANE_WIDTH).contains(&width) && first_bit & 7 == 0 {
            let first_byte = first_bit >> 3;
            (done, picked, last) = if width <= MAX_LANE_WIDTH {
                NarrowUnpacker::new(width).pick_sums_of_eights(
                    source, first_byte, width_bits, min_delta, last, count, rows, first_row, out,
                )
            } else if width <= MAX_MIDDLE_LANE_WIDTH {
                MiddleUnpacker::new(width).pick_sums_of_eights(
                    source, first_byte, width_bits, min_delta, last, count, rows, first_row, out,
                )
            } else {
                WideUnpacker::new(width).pick_sums_of_eights(
                    source, first_byte, width_bits, min_delta, last, count, rows, first_row, out,
                )
            };
        }
        while done < count {
            let bit = first_bit + done * width_bits;
            let delta = if width == 0 {
                0
            } else if width <= MAX_WORD_WIDTH {
                read_bits(source, bit, width)
            } else {
                DeltaDecoder::read_wide_bits(source, bit, width)
            } as u32;
            last = last.wrapping_add(min_delta).wrapping_add(delta);
            if rows.get(picked) == Some(&(first_row + done)) {
                out.push(last);
                picked += 1;
            }
            done += 1;
        }
        last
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
                } else if width <= MAX_MIDDLE_LANE_WIDTH {
                    let (stored, last_stored) = MiddleUnpacker::new(width).store_sums_of_eights(
                        source,
                        byte,
                        width_bits,
                        min_delta,
                        vgetq_lane_u32::<0>(carry),
                        &mut out[done..],
                    );
                    done += stored;
                    carry = vdupq_n_u32(last_stored);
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
                    &self.bytes.current[self.position..],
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

    /// Appends to `out` the low 32 bits of the values at `rows`: rows of
    /// the page in strictly ascending order, counted so that the decoder's
    /// next value is row `first_row`. Reads up to the last of them, which
    /// the page must hold, and leaves the decoder after it. The values in
    /// between are added up without being told apart, which is most of the
    /// work of decoding them saved.
    pub fn read_u32_rows(&mut self, rows: &[usize], first_row: usize, out: &mut Vec<u32>) {
        let Some(&last_row) = rows.last() else {
            return;
        };
        debug_assert!(rows[0] >= first_row && last_row - first_row < self.remaining);
        self.remaining -= last_row + 1 - first_row;
        let mut row = first_row;
        let mut picked = 0;
        if self.is_first_value_pending {
            if rows[0] == row {
                out.push(self.last as u32);
                picked = 1;
            }
            self.is_first_value_pending = false;
            row += 1;
        }
        while row <= last_row {
            if self.left_in_miniblock == 0 {
                self.start_next_miniblock();
            }
            let count = (last_row + 1 - row).min(self.left_in_miniblock);
            let wanted = rows[picked..]
                .iter()
                .take_while(|wanted| **wanted < row + count)
                .count();
            let width = u32::from(self.widths[self.miniblock]);
            let source = &self.bytes.current[self.position..];
            let min_delta = self.min_delta as u32;
            let last = if wanted == 0 {
                (self.last as u32)
                    .wrapping_add(NarrowLanes::sum_packed(
                        source,
                        self.bit_in_miniblock,
                        width,
                        count,
                    ))
                    .wrapping_add(min_delta.wrapping_mul(count as u32))
            } else {
                NarrowLanes::pick_sums(
                    source,
                    self.bit_in_miniblock,
                    width,
                    min_delta,
                    self.last as u32,
                    count,
                    &rows[picked..picked + wanted],
                    row,
                    out,
                )
            };
            self.last = i64::from(last);
            self.left_in_miniblock -= count;
            self.bit_in_miniblock += count * width as usize;
            row += count;
            picked += wanted;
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

    /// Where in the page the bytes after its packed values start.
    /// Meaningful once every value has been read.
    pub fn find_end(&self) -> usize {
        let position = self.bytes.current_start + self.position;
        if self.miniblock >= self.miniblocks_per_block {
            return position;
        }
        let width = usize::from(self.widths[self.miniblock]);
        position + (self.values_per_miniblock * width).div_ceil(8)
    }

    /// Prefetches the bytes the next `count` values are packed in, taking
    /// them to be as wide as the miniblock being read.
    #[inline]
    pub fn prefetch_next(&self, count: usize) {
        let width = usize::from(self.widths[self.miniblock.min(MAX_MINIBLOCKS - 1)]);
        let start = self.position + self.bit_in_miniblock / 8;
        prefetch_range(&self.bytes.current, start, (count * width) / 8 + 64);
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
        let mut page = vec![64u8, 2];
        let mut count = values.len();
        while count >= 0x80 {
            page.push(count as u8 | 0x80);
            count >>= 7;
        }
        page.extend_from_slice(&[count as u8, zigzag(values[0])]);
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
    fn chosen_rows_decode_into_32_bits_at_every_kind_of_width() {
        let rows = [0, 1, 7, 8, 31, 32, 33, 64, 70, 100, 119];
        let narrow: Vec<i64> = (0..120).map(|index| (index * 37) % 1000).collect();
        let middle: Vec<i64> = (0..120)
            .map(|index| (index * 2_654_435_761) % 400_000_000)
            .collect();
        let wide: Vec<i64> = (0..120)
            .map(|index| (index % 2) * 2_000_000_000 + index)
            .collect();

        let picked = [(&narrow, 11), (&middle, 29), (&wide, 32)].map(|(values, width)| {
            let page = encode_packed(values, width);
            let mut decoder = DeltaDecoder::new(Bytes::copy_from_slice(&page));
            let mut picked = Vec::new();
            decoder.read_u32_rows(&rows, 0, &mut picked);
            picked
        });

        let expected =
            [&narrow, &middle, &wide].map(|values| rows.map(|row| values[row] as u32).to_vec());
        assert_eq!(picked, expected);
    }

    #[test]
    fn a_page_in_parts_decodes_as_in_one() {
        let values: Vec<i64> = (0..700)
            .map(|index| (index * 2_654_435_761) % 400_000_000)
            .collect();
        let page = Bytes::from(encode_packed(&values, 29));
        let decoded_for_every_cut: Vec<Vec<u32>> = (1..page.len())
            .map(|cut| {
                let parts = vec![page.slice(..cut), page.slice(cut..)];
                let mut decoder = DeltaDecoder::new_from_parts(parts);
                let mut decoded = vec![0u32; 700];
                decoder.read_u32(&mut decoded);
                decoded
            })
            .collect();

        let expected: Vec<u32> = values.iter().map(|value| *value as u32).collect();
        assert!(
            decoded_for_every_cut
                .iter()
                .all(|decoded| *decoded == expected)
        );
    }

    #[test]
    fn the_bytes_after_the_packed_values_are_found_in_a_page_in_parts() {
        let values: Vec<i64> = (0..700)
            .map(|index| (index * 2_654_435_761) % 400_000_000)
            .collect();
        let mut page = encode_packed(&values, 29);
        let packed_len = page.len();
        page.extend_from_slice(&[0xAB; 5000]);
        let page = Bytes::from(page);
        let mut decoder =
            DeltaDecoder::new_from_parts(vec![page.slice(..1500), page.slice(1500..)]);
        let mut decoded = vec![0u32; 700];

        decoder.read_u32(&mut decoded);

        assert_eq!(decoder.find_end(), packed_len);
    }

    #[test]
    fn chosen_rows_are_read_on_from_where_the_last_were() {
        let values: Vec<i64> = (0..120)
            .map(|index| (index * 2_654_435_761) % 400_000_000)
            .collect();
        let page = encode_packed(&values, 29);
        let mut decoder = DeltaDecoder::new(Bytes::copy_from_slice(&page));
        let mut picked = Vec::new();

        decoder.read_u32_rows(&[3, 20], 0, &mut picked);
        decoder.read_u32_rows(&[21, 90, 118], 21, &mut picked);

        let expected = [3, 20, 21, 90, 118].map(|row: usize| values[row] as u32);
        assert_eq!(picked, expected);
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
