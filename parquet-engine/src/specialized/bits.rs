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
