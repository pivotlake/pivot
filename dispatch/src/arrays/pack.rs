//! Copying the values a bit mask keeps, packed in their order: the rows of a
//! batch a filter selected, into the batch that gathers them.
//!
//! The values are copied a word of the mask (64 values) at a time. A word
//! that keeps every value is one copy, and a word that keeps none is passed
//! over. Any other word is packed by the width of its values: where the
//! target has a shuffle for values that narrow, a few at a time by a shuffle
//! looked up from their bits of the mask; otherwise eight in one copy where
//! a byte of the mask keeps all eight, and in pairs or one by one where it
//! does not.
//!
//! Bits are packed a word at a time as well: the bits a word of the mask
//! keeps are gathered at its low end (see [`gather_bits`]).

use arrow_buffer::BooleanBuffer;

/// Copies the values of `source` whose bit of `mask` is set, one bit per
/// value, to the front of `destination` in their order, and returns how many
/// there are. Slots of `destination` past them, up to `room`, may be
/// written with values of no meaning.
///
/// # Safety
///
/// `source` points at `mask.len()` values, `destination` at `room` slots no
/// value of `source` is in, and `mask` keeps at most `room` values.
pub(super) unsafe fn pack_kept_values<const WIDTH: usize>(
    source: *const [u8; WIDTH],
    mask: &BooleanBuffer,
    destination: *mut [u8; WIDTH],
    room: usize,
) -> usize {
    let chunks = mask.bit_chunks();
    let mut kept = 0;
    let mut first = 0;
    for word in chunks.iter() {
        if word == u64::MAX {
            // SAFETY: the word's 64 values are of the source, and the mask
            // keeps them, so the destination has their 64 slots from `kept`.
            unsafe { std::ptr::copy_nonoverlapping(source.add(first), destination.add(kept), 64) };
            kept += 64;
        } else if word != 0 {
            // SAFETY: the word's 64 values are of the source, from `first`,
            // and the destination has room for the values the word keeps,
            // which is `room - kept` slots.
            kept = unsafe { pack_word(source.add(first), destination, kept, room - kept, word) };
        }
        first += 64;
    }
    // SAFETY: the remainder's values are the source's last, and the
    // destination has room for the values the mask keeps.
    unsafe {
        pack_word_one_by_one(
            source.add(first),
            destination,
            kept,
            chunks.remainder_bits(),
            |value| value,
        )
    }
}

/// [`pack_kept_values`] with each kept value changed by `change` on its way
/// to `destination`.
///
/// # Safety
///
/// As [`pack_kept_values`].
pub(super) unsafe fn pack_changed_values<T: Copy>(
    source: *const T,
    mask: &BooleanBuffer,
    destination: *mut T,
    room: usize,
    change: impl Fn(T) -> T + Copy,
) -> usize {
    let chunks = mask.bit_chunks();
    let mut kept = 0;
    let mut first = 0;
    for word in chunks.iter() {
        if word == u64::MAX {
            for value in 0..64 {
                // SAFETY: the word's 64 values are of the source, and the
                // mask keeps them, so the destination has their 64 slots
                // from `kept`.
                unsafe { *destination.add(kept + value) = change(*source.add(first + value)) };
            }
            kept += 64;
        } else if word != 0 && room - kept < 64 {
            // SAFETY: the word's 64 values are of the source, from `first`,
            // and the destination has a slot for every value it keeps.
            kept =
                unsafe { pack_word_one_by_one(source.add(first), destination, kept, word, change) };
        } else if word != 0 {
            // SAFETY: as above, with 64 slots of room.
            kept = unsafe {
                pack_word_of_any_width(source.add(first), destination, kept, word, change)
            };
        }
        first += 64;
    }
    // SAFETY: the remainder's values are the source's last, and the
    // destination has room for the values the mask keeps.
    unsafe {
        pack_word_one_by_one(
            source.add(first),
            destination,
            kept,
            chunks.remainder_bits(),
            change,
        )
    }
}

/// Copies the values `word` keeps of the 64 at `source` to `destination`
/// from slot `kept` on, and returns the slot after the last of them. A word
/// with 64 slots of room is packed by its width, which may write the slots
/// past the kept values, up to the 64th; any other one value at a time.
///
/// # Safety
///
/// `source` points at 64 values, and `destination` has `room` slots from
/// slot `kept` on, at least as many as `word` keeps values, none of them in
/// `source`.
#[inline(always)]
unsafe fn pack_word<const WIDTH: usize>(
    source: *const [u8; WIDTH],
    destination: *mut [u8; WIDTH],
    kept: usize,
    room: usize,
    word: u64,
) -> usize {
    if room < 64 {
        // SAFETY: the caller's.
        return unsafe { pack_word_one_by_one(source, destination, kept, word, |value| value) };
    }
    #[cfg(all(target_arch = "x86_64", target_feature = "avx2"))]
    match WIDTH {
        // SAFETY: the caller's, with 64 slots of room and values of the
        // width each takes.
        1 => {
            return unsafe {
                avx2::pack_word_of_1_byte_values(source.cast(), destination.cast(), kept, word)
            };
        }
        2 => {
            return unsafe {
                avx2::pack_word_of_2_byte_values(source.cast(), destination.cast(), kept, word)
            };
        }
        4 => {
            return unsafe {
                avx2::pack_word_of_4_byte_values(source.cast(), destination.cast(), kept, word)
            };
        }
        8 => {
            return unsafe {
                avx2::pack_word_of_8_byte_values(source.cast(), destination.cast(), kept, word)
            };
        }
        _ => {}
    }
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    match WIDTH {
        // SAFETY: the caller's, with 64 slots of room and values of the
        // width each takes.
        1 => {
            return unsafe {
                neon::pack_word_of_1_byte_values(source.cast(), destination.cast(), kept, word)
            };
        }
        2 => {
            return unsafe {
                neon::pack_word_of_2_byte_values(source.cast(), destination.cast(), kept, word)
            };
        }
        4 => {
            return unsafe {
                neon::pack_word_of_4_byte_values(source.cast(), destination.cast(), kept, word)
            };
        }
        _ => {}
    }
    // SAFETY: the caller's, with 64 slots of room.
    unsafe { pack_word_of_any_width(source, destination, kept, word, |value| value) }
}

/// [`pack_word`] one value at a time, each found by its bit and changed by
/// `change`: no slot past the kept values is written.
///
/// # Safety
///
/// `source` points at the values `word` has bits for, and `destination` has
/// a slot from slot `kept` on for every value `word` keeps, none of them in
/// `source`.
#[inline(always)]
unsafe fn pack_word_one_by_one<T: Copy>(
    source: *const T,
    destination: *mut T,
    mut kept: usize,
    word: u64,
    change: impl Fn(T) -> T,
) -> usize {
    let mut left = word;
    while left != 0 {
        let bit = left.trailing_zeros() as usize;
        // SAFETY: the value at `bit` is one `word` has a bit for, and the
        // slot at `kept` is one of those its kept values have.
        unsafe { *destination.add(kept) = change(*source.add(bit)) };
        kept += 1;
        left &= left - 1;
    }
    kept
}

/// The most values a word keeps for them to be copied one by one, each found
/// by its bit: past a quarter of the word, going through the word's bytes is
/// faster.
const MOST_KEPT_ONE_BY_ONE: u32 = 16;

/// [`pack_word`] with no shuffle, for values of any width, each changed by
/// `change`.
///
/// # Safety
///
/// As [`pack_word`], with 64 slots of room.
#[inline(always)]
unsafe fn pack_word_of_any_width<T: Copy>(
    source: *const T,
    destination: *mut T,
    mut kept: usize,
    word: u64,
    change: impl Fn(T) -> T,
) -> usize {
    if word.count_ones() <= MOST_KEPT_ONE_BY_ONE {
        // SAFETY: the caller's.
        return unsafe { pack_word_one_by_one(source, destination, kept, word, change) };
    }
    for byte in 0..8 {
        let mask = (word >> (byte * 8)) as usize & 0xff;
        let from = byte * 8;
        if mask == 0xff {
            for value in 0..8 {
                // SAFETY: the byte's eight values are of the word's 64, and
                // the eight slots from `kept` are of the 64 the word has
                // room for.
                unsafe { *destination.add(kept + value) = change(*source.add(from + value)) };
            }
            kept += 8;
            continue;
        }
        for pair in 0..4 {
            let keeps_first = mask >> (pair * 2) & 1;
            let keeps_second = mask >> (pair * 2 + 1) & 1;
            // Each value is written where the kept ones end, and stays
            // there only when its bit moves that end past it.
            //
            // SAFETY: the pair's two values are of the word's 64. The word
            // has kept at most as many values as come before the pair, so
            // the two slots written are of the 64 it has room for.
            unsafe {
                *destination.add(kept) = change(*source.add(from + pair * 2));
                *destination.add(kept + keeps_first) = change(*source.add(from + pair * 2 + 1));
            }
            kept += keeps_first + keeps_second;
        }
    }
    kept
}

/// For every mask of `SLOTS / width` values, each taking `width` slots, the
/// slots of the values it keeps, in order, from the front.
#[cfg(any(
    all(target_arch = "x86_64", target_feature = "avx2"),
    all(target_arch = "aarch64", target_feature = "neon")
))]
const fn list_kept_slots<const MASKS: usize, const SLOTS: usize>(
    width: usize,
) -> [[u8; SLOTS]; MASKS] {
    let mut slots = [[0; SLOTS]; MASKS];
    let mut mask = 0;
    while mask < MASKS {
        let mut kept = 0;
        let mut value = 0;
        while value < SLOTS / width {
            if mask >> value & 1 == 1 {
                let mut slot = 0;
                while slot < width {
                    slots[mask][kept * width + slot] = (value * width + slot) as u8;
                    slot += 1;
                }
                kept += 1;
            }
            value += 1;
        }
        mask += 1;
    }
    slots
}

/// For every mask of eight values, the positions of the values it keeps, in
/// order, from the front.
#[cfg(any(
    all(target_arch = "x86_64", target_feature = "avx2"),
    all(target_arch = "aarch64", target_feature = "neon")
))]
static KEPT_POSITIONS_OF_EIGHT: [[u8; 8]; 256] = list_kept_slots(1);

/// [`pack_word`] by the shuffles of AVX2, each looked up from the bits of
/// the mask over the values it packs. Every shuffle writes as many slots as
/// it reads values, from where the kept ones end, which is at most as far
/// into the word's 64 slots as those values are into its 64 values.
#[cfg(all(target_arch = "x86_64", target_feature = "avx2"))]
mod avx2 {
    use super::{KEPT_POSITIONS_OF_EIGHT, list_kept_slots};
    use std::arch::x86_64::{
        __m128i, __m256i, _mm_add_epi8, _mm_loadl_epi64, _mm_loadu_si128, _mm_set1_epi8,
        _mm_shuffle_epi8, _mm_storel_epi64, _mm_storeu_si128, _mm_unpacklo_epi8,
        _mm256_cvtepu8_epi32, _mm256_loadu_si256, _mm256_permutevar8x32_epi32, _mm256_storeu_si256,
    };

    /// For every mask of four 8-byte values, the 4-byte halves of the values
    /// it keeps, in order, from the front.
    static KEPT_HALVES_OF_FOUR: [[u32; 8]; 16] = {
        let narrow: [[u8; 8]; 16] = list_kept_slots(2);
        let mut halves = [[0; 8]; 16];
        let mut mask = 0;
        while mask < 16 {
            let mut half = 0;
            while half < 8 {
                halves[mask][half] = narrow[mask][half] as u32;
                half += 1;
            }
            mask += 1;
        }
        halves
    };

    /// Eight values per shuffle.
    ///
    /// # Safety
    ///
    /// As [`pack_word`](super::pack_word), with 64 slots of room.
    #[inline(always)]
    pub(super) unsafe fn pack_word_of_1_byte_values(
        source: *const u8,
        destination: *mut u8,
        mut kept: usize,
        word: u64,
    ) -> usize {
        for byte in 0..8 {
            let mask = (word >> (byte * 8)) as u8;
            // SAFETY: the table holds eight positions for every mask; the
            // eight values read are of the word's 64, and the eight slots
            // written are of the 64 it has room for.
            unsafe {
                let positions = KEPT_POSITIONS_OF_EIGHT[mask as usize].as_ptr() as *const __m128i;
                let positions = _mm_loadl_epi64(positions);
                let read = _mm_loadl_epi64(source.add(byte * 8) as *const __m128i);
                let packed = _mm_shuffle_epi8(read, positions);
                _mm_storel_epi64(destination.add(kept) as *mut __m128i, packed);
            }
            kept += mask.count_ones() as usize;
        }
        kept
    }

    /// Eight values per shuffle.
    ///
    /// # Safety
    ///
    /// As [`pack_word`](super::pack_word), with 64 slots of room, in values
    /// of 2 bytes.
    #[inline(always)]
    pub(super) unsafe fn pack_word_of_2_byte_values(
        source: *const [u8; 2],
        destination: *mut [u8; 2],
        mut kept: usize,
        word: u64,
    ) -> usize {
        for byte in 0..8 {
            let mask = (word >> (byte * 8)) as u8;
            // SAFETY: the table holds eight positions for every mask; the
            // eight values read are of the word's 64, and the eight slots
            // written are of the 64 it has room for.
            unsafe {
                let positions = KEPT_POSITIONS_OF_EIGHT[mask as usize].as_ptr() as *const __m128i;
                let low_bytes = _mm_loadl_epi64(positions);
                let low_bytes = _mm_add_epi8(low_bytes, low_bytes);
                let high_bytes = _mm_add_epi8(low_bytes, _mm_set1_epi8(1));
                let bytes = _mm_unpacklo_epi8(low_bytes, high_bytes);
                let read = _mm_loadu_si128(source.add(byte * 8) as *const __m128i);
                let packed = _mm_shuffle_epi8(read, bytes);
                _mm_storeu_si128(destination.add(kept) as *mut __m128i, packed);
            }
            kept += mask.count_ones() as usize;
        }
        kept
    }

    /// Eight values per shuffle.
    ///
    /// # Safety
    ///
    /// As [`pack_word`](super::pack_word), with 64 slots of room, in values
    /// of 4 bytes.
    #[inline(always)]
    pub(super) unsafe fn pack_word_of_4_byte_values(
        source: *const [u8; 4],
        destination: *mut [u8; 4],
        mut kept: usize,
        word: u64,
    ) -> usize {
        for byte in 0..8 {
            let mask = (word >> (byte * 8)) as u8;
            // SAFETY: the table holds eight positions for every mask; the
            // eight values read are of the word's 64, and the eight slots
            // written are of the 64 it has room for.
            unsafe {
                let positions = KEPT_POSITIONS_OF_EIGHT[mask as usize].as_ptr() as *const __m128i;
                let positions = _mm256_cvtepu8_epi32(_mm_loadl_epi64(positions));
                let read = _mm256_loadu_si256(source.add(byte * 8) as *const __m256i);
                let packed = _mm256_permutevar8x32_epi32(read, positions);
                _mm256_storeu_si256(destination.add(kept) as *mut __m256i, packed);
            }
            kept += mask.count_ones() as usize;
        }
        kept
    }

    /// Eight values in one copy where a byte of the mask keeps all eight,
    /// and four per shuffle where it does not.
    ///
    /// # Safety
    ///
    /// As [`pack_word`](super::pack_word), with 64 slots of room, in values
    /// of 8 bytes.
    #[inline(always)]
    pub(super) unsafe fn pack_word_of_8_byte_values(
        source: *const [u8; 8],
        destination: *mut [u8; 8],
        mut kept: usize,
        word: u64,
    ) -> usize {
        for byte in 0..8 {
            let mask_of_eight = (word >> (byte * 8)) as usize & 0xff;
            let from = byte * 8;
            if mask_of_eight == 0xff {
                // SAFETY: the byte's eight values are of the word's 64, and
                // the eight slots from `kept` are of the 64 it has room for.
                unsafe {
                    std::ptr::copy_nonoverlapping(source.add(from), destination.add(kept), 8)
                };
                kept += 8;
                continue;
            }
            for half in 0..2 {
                let mask = mask_of_eight >> (half * 4) & 0xf;
                // SAFETY: the table holds eight halves for every mask; the
                // four values read are of the word's 64, and the four slots
                // written are of the 64 it has room for.
                unsafe {
                    let halves = KEPT_HALVES_OF_FOUR[mask].as_ptr() as *const __m256i;
                    let halves = _mm256_loadu_si256(halves);
                    let read = _mm256_loadu_si256(source.add(from + half * 4) as *const __m256i);
                    let packed = _mm256_permutevar8x32_epi32(read, halves);
                    _mm256_storeu_si256(destination.add(kept) as *mut __m256i, packed);
                }
                kept += mask.count_ones() as usize;
            }
        }
        kept
    }
}

/// [`pack_word`] by the table lookups of NEON, each looked up from the bits
/// of the mask over the values it packs. Every lookup writes as many slots
/// as it reads values, from where the kept ones end, which is at most as far
/// into the word's 64 slots as those values are into its 64 values.
#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
mod neon {
    use super::{KEPT_POSITIONS_OF_EIGHT, list_kept_slots};
    use std::arch::aarch64::{
        vadd_u8, vcombine_u8, vdup_n_u8, vld1_u8, vld1q_u8, vqtbl1q_u8, vst1_u8, vst1q_u8,
        vtbl1_u8, vzip1_u8, vzip2_u8,
    };

    /// For every mask of four 4-byte values, the bytes of the values it
    /// keeps, in order, from the front.
    static KEPT_BYTES_OF_FOUR: [[u8; 16]; 16] = list_kept_slots(4);

    /// Eight values per lookup.
    ///
    /// # Safety
    ///
    /// As [`pack_word`](super::pack_word), with 64 slots of room.
    #[inline(always)]
    pub(super) unsafe fn pack_word_of_1_byte_values(
        source: *const u8,
        destination: *mut u8,
        mut kept: usize,
        word: u64,
    ) -> usize {
        for byte in 0..8 {
            let mask = (word >> (byte * 8)) as u8;
            // SAFETY: the table holds eight positions for every mask; the
            // eight values read are of the word's 64, and the eight slots
            // written are of the 64 it has room for.
            unsafe {
                let positions = vld1_u8(KEPT_POSITIONS_OF_EIGHT[mask as usize].as_ptr());
                let read = vld1_u8(source.add(byte * 8));
                vst1_u8(destination.add(kept), vtbl1_u8(read, positions));
            }
            kept += mask.count_ones() as usize;
        }
        kept
    }

    /// Eight values per lookup.
    ///
    /// # Safety
    ///
    /// As [`pack_word`](super::pack_word), with 64 slots of room, in values
    /// of 2 bytes.
    #[inline(always)]
    pub(super) unsafe fn pack_word_of_2_byte_values(
        source: *const [u8; 2],
        destination: *mut [u8; 2],
        mut kept: usize,
        word: u64,
    ) -> usize {
        for byte in 0..8 {
            let mask = (word >> (byte * 8)) as u8;
            // SAFETY: the table holds eight positions for every mask; the
            // eight values read are of the word's 64, and the eight slots
            // written are of the 64 it has room for.
            unsafe {
                let positions = vld1_u8(KEPT_POSITIONS_OF_EIGHT[mask as usize].as_ptr());
                let low_bytes = vadd_u8(positions, positions);
                let high_bytes = vadd_u8(low_bytes, vdup_n_u8(1));
                let bytes = vcombine_u8(
                    vzip1_u8(low_bytes, high_bytes),
                    vzip2_u8(low_bytes, high_bytes),
                );
                let read = vld1q_u8(source.add(byte * 8) as *const u8);
                vst1q_u8(destination.add(kept) as *mut u8, vqtbl1q_u8(read, bytes));
            }
            kept += mask.count_ones() as usize;
        }
        kept
    }

    /// Eight values in one copy where a byte of the mask keeps all eight,
    /// and four per lookup where it does not.
    ///
    /// # Safety
    ///
    /// As [`pack_word`](super::pack_word), with 64 slots of room, in values
    /// of 4 bytes.
    #[inline(always)]
    pub(super) unsafe fn pack_word_of_4_byte_values(
        source: *const [u8; 4],
        destination: *mut [u8; 4],
        mut kept: usize,
        word: u64,
    ) -> usize {
        for byte in 0..8 {
            let mask_of_eight = (word >> (byte * 8)) as usize & 0xff;
            let from = byte * 8;
            if mask_of_eight == 0xff {
                // SAFETY: the byte's eight values are of the word's 64, and
                // the eight slots from `kept` are of the 64 it has room for.
                unsafe {
                    std::ptr::copy_nonoverlapping(source.add(from), destination.add(kept), 8)
                };
                kept += 8;
                continue;
            }
            for half in 0..2 {
                let mask = mask_of_eight >> (half * 4) & 0xf;
                // SAFETY: the table holds sixteen bytes for every mask; the
                // four values read are of the word's 64, and the four slots
                // written are of the 64 it has room for.
                unsafe {
                    let bytes = vld1q_u8(KEPT_BYTES_OF_FOUR[mask].as_ptr());
                    let read = vld1q_u8(source.add(from + half * 4) as *const u8);
                    vst1q_u8(destination.add(kept) as *mut u8, vqtbl1q_u8(read, bytes));
                }
                kept += mask.count_ones() as usize;
            }
        }
        kept
    }
}

/// The bits of `word` at the set bits of `mask`, in order, from the lowest
/// bit up, and zeros past them.
#[cfg(all(target_arch = "x86_64", target_feature = "bmi2"))]
#[inline(always)]
pub(super) fn gather_bits(word: u64, mask: u64) -> u64 {
    // SAFETY: this function is compiled only where the whole build has BMI2.
    unsafe { std::arch::x86_64::_pext_u64(word, mask) }
}

/// The most clear bits of a mask for the gaps they leave to be closed one
/// by one: past that many, moving every bit a power of two at a time is
/// faster.
#[cfg(not(all(target_arch = "x86_64", target_feature = "bmi2")))]
const MOST_GAPS_CLOSED_ONE_BY_ONE: u32 = 8;

/// The bits of `word` at the set bits of `mask`, in order, from the lowest
/// bit up, and zeros past them.
#[cfg(not(all(target_arch = "x86_64", target_feature = "bmi2")))]
#[inline(always)]
pub(super) fn gather_bits(word: u64, mask: u64) -> u64 {
    if (!mask).count_ones() <= MOST_GAPS_CLOSED_ONE_BY_ONE {
        // The bit at each clear bit of the mask is dropped and those above
        // it move down by one, from the highest clear bit to the lowest, so
        // the positions of the ones still to drop stay as the mask has them.
        let mut word = word;
        let mut dropped = !mask;
        while dropped != 0 {
            let below = (1 << dropped.ilog2()) - 1;
            word = word & below | word >> 1 & !below;
            dropped &= below;
        }
        return word;
    }
    // Every bit moves down by the number of clear bits of the mask below
    // it, a power of two at a time: each round finds the bits with an odd
    // number of clear bits below them still to cross, by a prefix XOR of
    // the clear bits, and moves them.
    let mut word = word & mask;
    let mut mask = mask;
    let mut clear_below = !mask << 1;
    for round in 0..6 {
        let mut odd = clear_below ^ clear_below << 1;
        odd ^= odd << 2;
        odd ^= odd << 4;
        odd ^= odd << 8;
        odd ^= odd << 16;
        odd ^= odd << 32;
        let moving = odd & mask;
        mask = mask ^ moving | moving >> (1 << round);
        let moved = word & moving;
        word = word ^ moved | moved >> (1 << round);
        clear_below &= !odd;
    }
    word
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Whether a mask that keeps one value in `one_in`, scattered, keeps the
    /// one at `index`.
    fn keeps_scattered(index: usize, one_in: u64) -> bool {
        let mixed = (index as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        (mixed >> 32).is_multiple_of(one_in)
    }

    /// The masks the tests keep by. Over every length up to 200 and a few
    /// longer, each starting at every bit of a byte: all, none, few, most,
    /// every other, runs, all but the first, and scattered ones that keep
    /// and that drop one value in two, in eight and in fifty. And every
    /// mask of eight values, over and over along three words.
    fn list_masks() -> impl Iterator<Item = BooleanBuffer> {
        let keeps: [fn(usize) -> bool; 13] = [
            |_| true,
            |_| false,
            |index| index % 97 == 5,
            |index| index % 97 != 5,
            |index| index % 2 == 0,
            |index| index / 70 % 2 == 0,
            |index| index != 0,
            |index| keeps_scattered(index, 2),
            |index| keeps_scattered(index, 8),
            |index| !keeps_scattered(index, 8),
            |index| keeps_scattered(index, 50),
            |index| !keeps_scattered(index, 50),
            |index| index / 70 % 2 == 0 && !keeps_scattered(index, 8),
        ];
        let lengths = (0..=200).chain([1000, 4099, 8192]);
        let sliced = lengths.flat_map(move |len| {
            (0..8).flat_map(move |offset| {
                keeps.into_iter().map(move |keep| {
                    let keep_past_offset = |bit| bit >= offset && keep(bit - offset);
                    BooleanBuffer::collect_bool(offset + len, keep_past_offset).slice(offset, len)
                })
            })
        });
        let of_one_byte =
            (0..=u8::MAX).map(|mask| BooleanBuffer::new(vec![mask; 24].into(), 0, 192));
        sliced.chain(of_one_byte)
    }

    /// The bytes of the value at `index`: no two of them alike, nor like
    /// the bytes of the values near it.
    fn spread_bytes<const WIDTH: usize>(index: usize) -> [u8; WIDTH] {
        std::array::from_fn(|byte| (index * 31 + byte * 97 + index / 251 + 1) as u8)
    }

    /// Packs the values every mask keeps into a destination with `spare`
    /// slots of room past them, and checks them and the slots past the room.
    fn check_values<const WIDTH: usize>(spare: usize) {
        const PAST_ROOM: u8 = 0xa5;
        for mask in list_masks() {
            let source: Vec<[u8; WIDTH]> = (0..mask.len()).map(spread_bytes).collect();
            let expected: Vec<[u8; WIDTH]> =
                mask.set_indices().map(|index| source[index]).collect();
            let room = expected.len() + spare;
            let mut destination = vec![[PAST_ROOM; WIDTH]; room + 8];

            // SAFETY: one value per bit of the mask, and a slot of room for
            // every value it keeps.
            let kept =
                unsafe { pack_kept_values(source.as_ptr(), &mask, destination.as_mut_ptr(), room) };

            assert_eq!(&destination[..kept], &expected[..], "{} values", mask.len());
            assert!(
                destination[room..]
                    .iter()
                    .all(|slot| *slot == [PAST_ROOM; WIDTH]),
                "{} values",
                mask.len()
            );
        }
    }

    #[test]
    fn packs_the_kept_values_of_1_byte() {
        check_values::<1>(64);
    }

    #[test]
    fn packs_the_kept_values_of_2_bytes() {
        check_values::<2>(64);
    }

    #[test]
    fn packs_the_kept_values_of_4_bytes() {
        check_values::<4>(64);
    }

    #[test]
    fn packs_the_kept_values_of_8_bytes() {
        check_values::<8>(64);
    }

    #[test]
    fn packs_the_kept_values_of_16_bytes() {
        check_values::<16>(64);
    }

    #[test]
    fn packs_the_kept_values_into_room_for_no_more() {
        check_values::<1>(0);
        check_values::<2>(0);
        check_values::<4>(0);
        check_values::<8>(0);
        check_values::<16>(0);
    }

    #[test]
    fn packs_the_kept_values_changed_on_their_way() {
        const PAST_ROOM: u64 = 0xa5a5;
        for (mask, spare) in list_masks().flat_map(|mask| [(mask.clone(), 64), (mask, 0)]) {
            let source: Vec<u64> = (0..mask.len() as u64).map(|index| index * 31 + 7).collect();
            let expected: Vec<u64> = mask.set_indices().map(|index| !source[index]).collect();
            let room = expected.len() + spare;
            let mut destination = vec![PAST_ROOM; room + 8];

            // SAFETY: one value per bit of the mask, and a slot of room for
            // every value it keeps.
            let kept = unsafe {
                pack_changed_values(
                    source.as_ptr(),
                    &mask,
                    destination.as_mut_ptr(),
                    room,
                    |value| !value,
                )
            };

            assert_eq!(&destination[..kept], &expected[..], "{} values", mask.len());
            assert!(
                destination[room..].iter().all(|slot| *slot == PAST_ROOM),
                "{} values",
                mask.len()
            );
        }
    }

    #[test]
    fn gathers_the_bits_at_the_set_bits_of_a_mask() {
        for mask in list_masks().filter(|mask| mask.len() >= 64) {
            let mask_word = mask.bit_chunks().iter().next().unwrap();
            let word = 0x9e37_79b9_7f4a_7c15u64.rotate_left(mask.len() as u32);
            let kept_bits = (0..64).filter(|bit| mask_word >> bit & 1 == 1);
            let expected = kept_bits.enumerate().fold(0, |gathered, (to, from)| {
                gathered | (word >> from & 1) << to
            });

            let gathered = gather_bits(word, mask_word);

            assert_eq!(gathered, expected, "mask {mask_word:#x}");
        }
    }
}
