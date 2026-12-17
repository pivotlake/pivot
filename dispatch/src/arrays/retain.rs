//! Keeping the values a bit mask marks, in place: the rows a decoder has just
//! written, of which a table format deleted some.
//!
//! The values move to the front in order. Eight values in a row that the
//! mask keeps whole move as one copy, any other value by value.

use arrow_buffer::BooleanBuffer;

/// Keeps the values of `values` whose bit of `live` is set, one bit per
/// value, at the front of `values` in their order, and returns how many
/// there are. The values past them are left unspecified.
pub fn retain_live_values<T: Copy>(values: &mut [T], live: &BooleanBuffer) -> usize {
    assert_eq!(values.len(), live.len(), "one bit per value");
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
            // Every value is written where the kept ones end so far, and
            // stays there only when its bit moves that end past it.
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
