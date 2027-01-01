//! Unpacks one group of eight numbers after the other, always with the same few instructions, also
//! if the compiler does not know how many bits the numbers have. This is for runs so short that a
//! function for each number of bits takes longer to call than to run.
//!
//! The instructions are not the same for each processor, so `neon` and `avx2` both have a
//! `GroupReader`, which promise the same.

#[cfg(target_arch = "x86_64")]
mod avx2;
#[cfg(target_arch = "aarch64")]
mod neon;

#[cfg(verus_only)]
use crate::facts::packed_bits::{
    bits_are_shifted_out, number_at_bit, number_is_in_window, number_of_two_parts,
};
#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
#[cfg(target_arch = "x86_64")]
pub use avx2::GroupReader;
#[cfg(target_arch = "aarch64")]
pub use neon::GroupReader;
#[cfg(verus_only)]
use vstd::bits::low_bits_mask;
use vstd::prelude::*;

verus! {

/// The most bits that the numbers of a `GroupReader` can have. The four bytes that it takes for a
/// number are then all in the 16 bytes from the start of the group on.
pub const MOST_BITS: u32 = 14;

/// How many bytes are loaded for a group.
pub const LOADED_BYTES: usize = 16;

/// The byte where the number at `i` of a group starts.
spec fn first_byte(width: u32, i: int) -> int {
    i * width / 8
}

/// How many bits of this byte are before the number.
spec fn bits_before(width: u32, i: int) -> int {
    i * width % 8
}

/// Where the four bytes for each number of a group are, one after the other.
fn find_places(width: u32) -> (places: [u8; 32])
    requires
        width <= MOST_BITS,
    ensures
        forall|i: int, byte: int|
            0 <= i < 8 && 0 <= byte < 4 ==> #[trigger] places[4 * i + byte] == first_byte(width, i)
                + byte < LOADED_BYTES,
{
    let mut places = [0u8;32];
    for at in 0..32usize
        invariant
            width <= MOST_BITS,
            forall|earlier: int|
                0 <= earlier < at ==> #[trigger] places[earlier] == first_byte(width, earlier / 4)
                    + earlier % 4 < LOADED_BYTES,
    {
        proof {
            number_is_in_loaded_bytes(width, at as int / 4);
        }
        places[at] = (at / 4 * width as usize / 8 + at % 4) as u8;
    }
    proof {
        assert forall|i: int, byte: int| 0 <= i < 8 && 0 <= byte < 4 implies #[trigger] places[4 * i
            + byte] == first_byte(width, i) + byte < LOADED_BYTES by {
            let at = 4 * i + byte;
            assert(at / 4 == i && at % 4 == byte);
        }
    }
    places
}

proof fn number_is_in_loaded_bytes(width: u32, i: int)
    requires
        width <= MOST_BITS,
        0 <= i < 8,
    ensures
        0 <= i * width <= 7 * MOST_BITS,
        0 <= first_byte(width, i) <= 12,
        first_byte(width, i) <= width,
{
    assert(0 <= i * width <= 7 * width) by (nonlinear_arith)
        requires
            0 <= i <= 7,
    ;
}

/// Four bytes are enough to read a number, if its first bit is in the first of them.
proof fn number_is_in_four_bytes(
    bytes: Seq<u8>,
    start: int,
    width: u32,
    i: int,
    four: u32,
    mask: u32,
)
    requires
        0 <= start,
        start + width + LOADED_BYTES <= bytes.len(),
        width <= MOST_BITS,
        0 <= i < 8,
        mask == low_bits_mask(width as nat),
        ({
            let first = start + first_byte(width, i);
            four == number_of(bytes.subrange(first, first + 4))
        }),
    ensures
        (four >> bits_before(width, i) as u32) & mask == number_at_bit(
            bytes,
            (8 * start + i * width) as nat,
            width as nat,
        ),
{
    number_is_in_loaded_bytes(width, i);
    let first = start + first_byte(width, i);
    let shift = bits_before(width, i) as u64;
    let window = bytes.subrange(first, first + 8);
    let first_bit = (8 * start + i * width) as nat;
    number_is_in_window(bytes, width as nat, first_bit, first as nat, window);
    number_of_two_parts(window, 4);
    vstd::arithmetic::power2::lemma2_to64();
    vstd::arithmetic::power2::lemma2_to64_rest();
    assert(window.take(4) =~= bytes.subrange(first, first + 4));
    crate::facts::packed_bits::number_is_bounded(window);
    crate::facts::packed_bits::number_is_bounded(window.skip(4));
    let eight = number_of(window) as u64;
    let later = number_of(window.skip(4)) as u64;
    bits_are_shifted_out(eight, shift, width as nat);
    vstd::bits::lemma_low_bits_mask_values();
    vstd::bits::lemma_u64_low_bits_mask_is_mod(eight, width as nat);
    let long_mask = mask as u64;
    mask_is_small(width);
    assert((four >> shift as u32) & mask == (eight >> shift) & long_mask) by (bit_vector)
        requires
            shift < 8,
            mask <= 0x3fff,
            long_mask == mask as u64,
            later <= 0xffff_ffff,
            eight == add(four as u64, mul(0x1_0000_0000, later)),
    ;
}

proof fn mask_is_small(width: u32)
    requires
        width <= MOST_BITS,
    ensures
        low_bits_mask(width as nat) <= 0x3fff,
{
    vstd::arithmetic::power2::lemma2_to64();
    if width < 14 {
        vstd::arithmetic::power2::lemma_pow2_strictly_increases(width as nat, 14);
    }
}

} // verus!
#[cfg(test)]
mod tests {
    use super::*;
    use crate::scan::decoding::packed_numbers::read_packed_number;
    use crate::test_values::Random;

    #[test]
    fn reads_what_is_read_one_by_one() {
        let bytes: [u8; 64] = std::array::from_fn(|_| Random::new().create_value());
        for width in 1..=MOST_BITS {
            for most in [u32::MAX, 1, (1 << width) / 2] {
                let reader = GroupReader::new(width, most);
                let mut numbers = [0; 16];

                let are_small = reader.read(&bytes, 3, &mut numbers, 5);

                let expected = [0, 1, 2, 3, 4, 5, 6, 7];
                let expected = expected.map(|i| read_packed_number(&bytes[3..], width, i));
                assert_eq!(are_small, expected.iter().all(|number| *number <= most));
                assert_eq!(numbers[5..13], expected.map(|number| number.min(most)));
            }
        }
    }
}
