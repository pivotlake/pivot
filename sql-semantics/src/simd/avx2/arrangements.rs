//! Instructions that move lanes to other places, and those that move bits to the places of others.

use super::*;
#[cfg(any(test, verus_only))]
use crate::simd::bits::{are_packed, are_unpacked, bits_of_u64};
#[cfg(any(test, verus_only))]
use crate::simd::instructions::LaneNumber;

promise_turns! {
    __m256i as u8x32[32], 16 in a part: _mm256_unpacklo_epi8, _mm256_unpackhi_epi8;
    __m256i as u16x16[16], 8 in a part: _mm256_unpacklo_epi16, _mm256_unpackhi_epi16;
    __m256i as u32x8[8], 4 in a part: _mm256_unpacklo_epi32, _mm256_unpackhi_epi32;
    __m256i as u64x4[4], 2 in a part: _mm256_unpacklo_epi64, _mm256_unpackhi_epi64;
}

promise_bytes_at_positions! {
    __m256i as u8x32[32]: _mm256_shuffle_epi8;
}

promise_lanes! {
    /// The lanes of `value` at the positions in `positions`, of which the last three bits count.
    fn _mm256_permutevar8x32_epi32(value: __m256i, positions: __m256i) -> __m256i: u32x8[i < 8] = {
        u32x8(value)[(u32x8(positions)[i] % 8) as LaneNumber]
    }
}

promise_constants! {
    /// Puts any lane in each place. Two bits of `LANES` say which one, with the least significant
    /// ones for the first place.
    fn _mm256_permute4x64_epi64(value: __m256i) -> __m256i: u64x4[i < 4] = {
        u64x4(value)[((LANES >> (2 * i) as i32) & 3) as LaneNumber]
    } for LANES: i32 in 0..256, like [0, 27, 78, 177, 228, 255]
    /// The same for the four lanes of each part.
    fn _mm256_shuffle_epi32(value: __m256i) -> __m256i: u32x8[i < 8] = {
        u32x8(value)[i / 4 * 4 + ((LANES >> (2 * (i % 4)) as i32) & 3) as LaneNumber]
    } for LANES: i32 in 0..256, like [0, 27, 78, 177, 228, 255]
    /// Puts a part of `left` or of `right` in each part. Four bits of `PARTS` say which one: the
    /// two parts of `left` are 0 and 1, and those of `right` 2 and 3. The bit for 8 gives zeros.
    fn _mm256_permute2x128_si256(left: __m256i, right: __m256i) -> __m256i: u64x4[i < 4] = {
        let part = (PARTS >> (4 * (i / 2)) as i32) & 15;
        if part >= 8 {
            0
        } else if part % 4 < 2 {
            u64x4(left)[2 * (part % 4) as LaneNumber + i % 2]
        } else {
            u64x4(right)[2 * (part % 4 - 2) as LaneNumber + i % 2]
        }
    } for PARTS: i32 in 0..256, like [1, 32, 49, 19, 129]
}

promise_following_bytes! {
    __m256i as u8x32[32]: _mm256_alignr_epi8 for i32, like [0, 5, 15];
}

verus! {

/// Reads 16 bytes, from the one at `start` on, into each part. Nothing checks the bounds while the
/// query runs.
#[verifier::external_body]
#[inline(always)]
pub fn _mm256_broadcastsi128_epu8(bytes: &[u8], start: usize) -> (result: __m256i)
    requires
        start + 16 <= bytes.len(),
    ensures
        forall|i: int|
            0 <= i < 32 ==> #[trigger] u8x32(result)[i] == bytes[start + i % 16],
{
    // SAFETY: the bytes are there, as every caller proves.
    trusted_body!(
        unsafe {
            debug_assert!(start + 16 <= bytes.len());
            let from = bytes.as_ptr().add(start).cast::<arch::__m128i>();
            arch::_mm256_broadcastsi128_si256(from.read_unaligned())
        }
    )
}

/// Reads 16 bytes, from the one at `low` on, into the first part, and as many from the one at
/// `high` on into the second. Nothing checks the bounds while the query runs.
#[verifier::external_body]
#[inline(always)]
pub fn _mm256_loadu2_epu8(bytes: &[u8], high: usize, low: usize) -> (result: __m256i)
    requires
        low + 16 <= bytes.len(),
        high + 16 <= bytes.len(),
    ensures
        forall|i: int| 0 <= i < 16 ==> #[trigger] u8x32(result)[i] == bytes[low + i],
        forall|i: int| 16 <= i < 32 ==> #[trigger] u8x32(result)[i] == bytes[high + (i - 16)],
{
    // SAFETY: the bytes are there, as every caller proves.
    trusted_body!(
        unsafe {
            debug_assert!(low + 16 <= bytes.len() && high + 16 <= bytes.len());
            let first = bytes.as_ptr();
            arch::_mm256_loadu2_m128i(first.add(high).cast(), first.add(low).cast())
        }
    )
}

/// Moves the bits of `value` where `places` has a bit set next to each other, to the least
/// significant end. The other bits are 0.
#[verifier::external_body]
#[inline(always)]
pub fn _pext_u64(value: u64, places: u64) -> (packed: u64)
    ensures
        are_packed(bits_of_u64(packed), bits_of_u64(value), bits_of_u64(places), false),
{
    trusted_body!(unsafe { arch::_pext_u64(value, places) })
}

/// Moves the bits of `packed`, from the least significant one on, to where `places` has a bit
/// set. The other bits are 0.
#[verifier::external_body]
#[inline(always)]
pub fn _pdep_u64(packed: u64, places: u64) -> (value: u64)
    ensures
        are_unpacked(bits_of_u64(value), bits_of_u64(packed), bits_of_u64(places), false),
{
    trusted_body!(unsafe { arch::_pdep_u64(packed, places) })
}

} // verus!
#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_values::{ROUNDS, Random};

    #[test]
    fn reads_the_same_bytes_into_both_parts() {
        let bytes: [u8; 19] = std::array::from_fn(|i| i as u8);

        let read = u8x32(_mm256_broadcastsi128_epu8(&bytes, 2));

        assert_eq!(read[..16], bytes[2..18]);
        assert_eq!(read[16..], bytes[2..18]);
    }

    #[test]
    fn reads_bytes_from_two_places() {
        let bytes: [u8; 64] = std::array::from_fn(|i| i as u8);

        let read = u8x32(_mm256_loadu2_epu8(&bytes, 48, 3));

        assert_eq!(read[..16], bytes[3..19]);
        assert_eq!(read[16..], bytes[48..64]);
    }

    #[test]
    fn moves_bits_to_places_and_back() {
        let mut random = Random::new();
        for _ in 0..ROUNDS {
            let [value, places]: [u64; 2] = random.create_value();
            let places_as_bits = bits_of_u64(places);

            let packed = _pext_u64(value, places);
            let unpacked = _pdep_u64(value, places);

            assert!(are_packed(
                bits_of_u64(packed),
                bits_of_u64(value),
                places_as_bits,
                false
            ));
            assert!(are_unpacked(
                bits_of_u64(unpacked),
                bits_of_u64(value),
                places_as_bits,
                false
            ));
        }
    }
}
