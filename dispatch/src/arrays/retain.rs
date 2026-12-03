//! Keeping the values a bit mask marks, in place: the rows a decoder has just
//! written, of which a table format deleted some.
//!
//! The values move to the front in order. A value of four, eight or sixteen
//! bytes moves with table lookups over 32 bytes at a time on aarch64: the
//! bits of the group pick a shuffle that packs its kept values to the front
//! of the 32 bytes, which are stored whole where the kept values end so far,
//! and the next group's land over the bytes past them. A group the mask keeps
//! whole is stored as it was loaded. Other widths, and other targets, move
//! one value at a time.

use arrow_buffer::BooleanBuffer;

/// Keeps the values of `values` whose bit of `live` is set, one bit per
/// value, at the front of `values` in their order, and returns how many
/// there are. The values past them are left unspecified.
pub fn retain_live_values<T: Copy>(values: &mut [T], live: &BooleanBuffer) -> usize {
    assert_eq!(values.len(), live.len(), "one bit per value");
    #[cfg(target_arch = "aarch64")]
    {
        // SAFETY: a value is moved by its bytes, which `T: Copy` allows, and
        // the pointer covers `values.len()` values of `size_of::<T>()` bytes.
        let bytes = values.as_mut_ptr() as *mut u8;
        match size_of::<T>() {
            4 => return unsafe { neon::retain::<4, 8>(bytes, live, &neon::SHUFFLES_OF_8) },
            8 => return unsafe { neon::retain::<8, 4>(bytes, live, &neon::SHUFFLES_OF_4) },
            16 => return unsafe { neon::retain::<16, 2>(bytes, live, &neon::SHUFFLES_OF_2) },
            _ => {}
        }
    }
    retain_one_at_a_time(values, live)
}

/// Keeps the bits of `bits` whose bit of `live` is set, of the first
/// `live.len()` bits, packed at the front in order, and returns how many
/// there are. The bits past them are cleared up to `live.len()`.
pub fn retain_live_bits(bits: &mut [u8], live: &BooleanBuffer) -> usize {
    let mut kept = 0;
    for row in live.set_indices() {
        let value = bits[row / 8] >> (row % 8) & 1;
        let byte = &mut bits[kept / 8];
        *byte = *byte & !(1 << (kept % 8)) | value << (kept % 8);
        kept += 1;
    }
    for row in kept..live.len() {
        bits[row / 8] &= !(1 << (row % 8));
    }
    kept
}

/// The portable way: a group of eight values the mask keeps whole moves as
/// one copy, any other value by value.
fn retain_one_at_a_time<T: Copy>(values: &mut [T], live: &BooleanBuffer) -> usize {
    let mut kept = 0;
    let chunks = live.bit_chunks();
    for (chunk_index, chunk) in chunks.iter().enumerate() {
        for byte_index in 0..8 {
            let first = chunk_index * 64 + byte_index * 8;
            let byte = (chunk >> (byte_index * 8)) as u8;
            if byte == u8::MAX {
                values.copy_within(first..first + 8, kept);
                kept += 8;
                continue;
            }
            for bit in 0..8 {
                values[kept] = values[first + bit];
                kept += (byte >> bit & 1) as usize;
            }
        }
    }
    let first = chunks.chunk_len() * 64;
    let remainder = chunks.remainder_bits();
    for bit in 0..chunks.remainder_len() {
        values[kept] = values[first + bit];
        kept += (remainder >> bit & 1) as usize;
    }
    kept
}

#[cfg(target_arch = "aarch64")]
mod neon {
    use arrow_buffer::BooleanBuffer;
    use std::arch::aarch64::{uint8x16x2_t, vld1q_u8, vqtbl2q_u8, vst1q_u8};
    use std::sync::LazyLock;

    /// The bytes a group moves through the table lookup at a time.
    const GROUP_BYTES: usize = 32;

    /// For each pattern of `GROUP` kept bits, the byte of the group each byte
    /// of the packed group comes from.
    pub(super) type Shuffles = LazyLock<Vec<[u8; GROUP_BYTES]>>;

    pub(super) static SHUFFLES_OF_8: Shuffles = LazyLock::new(|| shuffles(8));
    pub(super) static SHUFFLES_OF_4: Shuffles = LazyLock::new(|| shuffles(4));
    pub(super) static SHUFFLES_OF_2: Shuffles = LazyLock::new(|| shuffles(2));

    fn shuffles(group: usize) -> Vec<[u8; GROUP_BYTES]> {
        let width = GROUP_BYTES / group;
        (0..1usize << group)
            .map(|pattern| {
                let mut shuffle = [0u8; GROUP_BYTES];
                let kept = (0..group).filter(|value| pattern >> value & 1 == 1);
                for (packed, value) in kept.enumerate() {
                    for byte in 0..width {
                        shuffle[packed * width + byte] = (value * width + byte) as u8;
                    }
                }
                shuffle
            })
            .collect()
    }

    /// Keeps the values of `WIDTH` bytes at `bytes` whose bit of `live` is
    /// set, `GROUP` values (32 bytes) at a time.
    ///
    /// # Safety
    ///
    /// `bytes` points at `live.len()` values of `WIDTH` bytes, and
    /// `WIDTH * GROUP == 32`.
    pub(super) unsafe fn retain<const WIDTH: usize, const GROUP: usize>(
        bytes: *mut u8,
        live: &BooleanBuffer,
        shuffles: &Shuffles,
    ) -> usize {
        debug_assert_eq!(WIDTH * GROUP, GROUP_BYTES);
        let mut kept = 0;
        let chunks = live.bit_chunks();
        for (chunk_index, chunk) in chunks.iter().enumerate() {
            let chunk_bytes = unsafe { bytes.add(chunk_index * 64 * WIDTH) };
            for byte_index in 0..8 {
                let source = unsafe { chunk_bytes.add(byte_index * 8 * WIDTH) };
                let byte = (chunk >> (byte_index * 8)) as u8;
                // Every store lands at or before the bytes it was loaded
                // from, and past every byte loaded before it, so nothing is
                // overwritten before it is read.
                if byte == u8::MAX {
                    for group in 0..8 / GROUP {
                        unsafe {
                            let from = source.add(group * GROUP_BYTES);
                            let to = bytes.add((kept + group * GROUP) * WIDTH);
                            let low = vld1q_u8(from);
                            let high = vld1q_u8(from.add(16));
                            vst1q_u8(to, low);
                            vst1q_u8(to.add(16), high);
                        }
                    }
                    kept += 8;
                    continue;
                }
                for group in 0..8 / GROUP {
                    let pattern = (byte >> (group * GROUP)) as usize & ((1 << GROUP) - 1);
                    unsafe {
                        let from = source.add(group * GROUP_BYTES);
                        let table = uint8x16x2_t(vld1q_u8(from), vld1q_u8(from.add(16)));
                        let shuffle = shuffles.get_unchecked(pattern).as_ptr();
                        let to = bytes.add(kept * WIDTH);
                        vst1q_u8(to, vqtbl2q_u8(table, vld1q_u8(shuffle)));
                        vst1q_u8(to.add(16), vqtbl2q_u8(table, vld1q_u8(shuffle.add(16))));
                    }
                    kept += pattern.count_ones() as usize;
                }
            }
        }
        let first = chunks.chunk_len() * 64;
        let remainder = chunks.remainder_bits();
        for bit in 0..chunks.remainder_len() {
            unsafe {
                std::ptr::copy(
                    bytes.add((first + bit) * WIDTH),
                    bytes.add(kept * WIDTH),
                    WIDTH,
                );
            }
            kept += (remainder >> bit & 1) as usize;
        }
        kept
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A mask over `len` values keeping those `keep` says.
    fn mask(len: usize, keep: impl Fn(usize) -> bool) -> BooleanBuffer {
        BooleanBuffer::collect_bool(len, keep)
    }

    fn expected<T: Copy>(values: &[T], live: &BooleanBuffer) -> Vec<T> {
        live.set_indices().map(|index| values[index]).collect()
    }

    fn check<T: Copy + PartialEq + std::fmt::Debug>(values: Vec<T>, live: BooleanBuffer) {
        let want = expected(&values, &live);
        let mut values = values;

        let kept = retain_live_values(&mut values, &live);

        assert_eq!(&values[..kept], &want[..]);
    }

    #[test]
    fn keeps_the_marked_values_of_every_width_in_order() {
        let len = 1000;
        let live = mask(len, |index| (index * 7919) % 13 > 2 || index % 64 < 9);

        check((0..len).map(|value| value as u8).collect(), live.clone());
        check((0..len).map(|value| value as u16).collect(), live.clone());
        check((0..len).map(|value| value as u32).collect(), live.clone());
        check(
            (0..len)
                .map(|value| (value as u64) << 33 | value as u64)
                .collect(),
            live.clone(),
        );
        check(
            (0..len)
                .map(|value| (value as u128) << 70 | value as u128)
                .collect(),
            live,
        );
    }

    #[test]
    fn keeps_a_mask_that_starts_inside_a_byte() {
        let values: Vec<u64> = (0..300).collect();
        let whole = mask(301, |index| index % 5 != 0);

        check(values, whole.slice(1, 300));
    }

    #[test]
    fn keeps_all_or_none() {
        check((0..200u32).collect(), mask(200, |_| true));
        check((0..200u32).collect(), mask(200, |_| false));
    }

    #[test]
    fn keeps_the_marked_bits() {
        let values = mask(150, |index| index % 3 == 0);
        let live = mask(150, |index| index % 2 == 0);
        let mut bits = values.values().to_vec();

        let kept = retain_live_bits(&mut bits, &live);

        let packed = BooleanBuffer::new(bits.into(), 0, kept);
        let want: Vec<bool> = live
            .set_indices()
            .map(|index| values.value(index))
            .collect();
        assert_eq!(packed.iter().collect::<Vec<_>>(), want);
    }
}
