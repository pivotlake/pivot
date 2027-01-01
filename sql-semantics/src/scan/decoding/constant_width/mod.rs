//! Reads eight numbers at once if the compiler knows how many bits they have.
//!
//! The instructions are not the same for each processor, so `neon` and `avx2` both have a
//! `ConstantWidthReader`, which promise the same.

#[cfg(target_arch = "x86_64")]
mod avx2;
#[cfg(target_arch = "aarch64")]
mod neon;

#[cfg(verus_only)]
use crate::facts::packed_bits::{number_at_bit, number_is_in_four_bytes};
#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
use crate::scan::decoding::packed_numbers::GROUP_LEN;
#[cfg(target_arch = "x86_64")]
pub use avx2::ConstantWidthReader;
#[cfg(target_arch = "aarch64")]
pub use neon::ConstantWidthReader;
#[cfg(verus_only)]
use vstd::arithmetic::power2::{lemma_pow2_strictly_increases, lemma2_to64};
#[cfg(verus_only)]
use vstd::bits::low_bits_mask;
use vstd::prelude::*;

verus! {

/// The number at `i` of the group that starts with the byte at `start`.
pub open spec fn number_of_group(bytes: Seq<u8>, width: u32, start: usize, i: int) -> int {
    number_at_bit(bytes, (8 * start + i * width) as nat, width as nat) as int
}

/// How many bytes are loaded for the first four numbers of a group, and for the last four.
pub const LOADED_BYTES: usize = 16;

/// Whether a `ConstantWidthReader` can read numbers with so many bits. Each of them then ends in
/// the four bytes from the one that it starts in on.
#[inline(always)]
pub fn can_read_at_once(width: u32) -> (can_read: bool)
    ensures
        can_read == are_in_four_bytes(width),
{
    0 < width && width <= 26 || width == 28 || width == 32
}

pub open spec fn are_in_four_bytes(width: u32) -> bool {
    0 < width <= 26 || width == 28 || width == 32
}

/// Where the first byte of the number at `i` of a group is in the bytes that are loaded for it.
/// For the last four, these start in the middle of the group.
spec fn place_of(width: u32, i: int) -> int {
    i * width / 8 - i / 4 * (width as int / 2)
}

proof fn number_is_in_loaded_bytes(width: u32, i: int)
    requires
        are_in_four_bytes(width),
        0 <= i < GROUP_LEN,
    ensures
        0 <= i * width <= 7 * width,
        0 <= place_of(width, i) <= LOADED_BYTES - 4,
        i * width % 8 + width <= 32,
        i / 4 * (width as int / 2) == if i < 4 {
            0
        } else {
            width as int / 2
        },
{
    let product = i * width;
    assert(i == 0 ==> product == 0) by (nonlinear_arith)
        requires
            product == i * width,
    ;
    assert(i == 1 ==> product == width) by (nonlinear_arith)
        requires
            product == i * width,
    ;
    assert(i == 2 ==> product == 2 * width);
    assert(i == 3 ==> product == 3 * width);
    assert(i == 4 ==> product == 4 * width);
    assert(i == 5 ==> product == 5 * width);
    assert(i == 6 ==> product == 6 * width);
    assert(i == 7 ==> product == 7 * width);
    let (quarter, half) = (i / 4, width as int / 2);
    assert(quarter == 0 ==> quarter * half == 0);
    assert(quarter == 1 ==> quarter * half == half);
}

/// Where the four bytes for each number of a group are, one after the other.
#[inline(always)]
fn find_places(width: u32) -> (places: [u8; 32])
    requires
        are_in_four_bytes(width),
    ensures
        forall|i: int, byte: int|
            0 <= i < GROUP_LEN && 0 <= byte < 4 ==> #[trigger] places[4 * i + byte] == place_of(
                width,
                i,
            ) + byte < LOADED_BYTES,
{
    let mut places = [0u8;32];
    // The compiler knows all places before the query runs, as long as this loop has few rounds.
    for i in 0..GROUP_LEN
        invariant
            are_in_four_bytes(width),
            forall|earlier: int, byte: int|
                0 <= earlier < i && 0 <= byte < 4 ==> #[trigger] places[4 * earlier + byte]
                    == place_of(width, earlier) + byte < LOADED_BYTES,
    {
        proof {
            number_is_in_loaded_bytes(width, i as int);
        }
        let ghost before = places;
        let place = (i * width as usize / 8 - i / 4 * (width as usize / 2)) as u8;
        places[4 * i] = place;
        places[4 * i + 1] = place + 1;
        places[4 * i + 2] = place + 2;
        places[4 * i + 3] = place + 3;
        proof {
            assert forall|earlier: int, byte: int|
                0 <= earlier < i + 1 && 0 <= byte < 4 implies #[trigger] places[4 * earlier + byte]
                == place_of(width, earlier) + byte < LOADED_BYTES by {
                if earlier < i {
                    assert(places[4 * earlier + byte] == before[4 * earlier + byte]);
                } else {
                    assert(byte == 0 || byte == 1 || byte == 2 || byte == 3);
                }
            }
        }
    }
    places
}

/// The `four` bytes that are found for a number have it behind the bits that it starts after.
proof fn four_bytes_have_number(
    bytes: Seq<u8>,
    width: u32,
    start: usize,
    i: int,
    four: u32,
    mask: u32,
)
    requires
        are_in_four_bytes(width),
        0 <= i < GROUP_LEN,
        start + width + 8 <= bytes.len(),
        mask == low_bits_mask(width as nat),
        ({
            let first = start + i / 4 * (width as int / 2) + place_of(width, i);
            four == number_of(bytes.subrange(first, first + 4))
        }),
    ensures
        (four >> (i * width % 8) as u32) & mask == number_of_group(bytes, width, start, i),
{
    number_is_in_loaded_bytes(width, i);
    let first_bit = (8 * start + i * width) as nat;
    assert(first_bit / 8 == start + i * width / 8 && first_bit % 8 == i * width % 8);
    number_is_in_four_bytes(bytes, width as nat, first_bit, four, mask);
}

proof fn mask_is_short(width: u32)
    requires
        width <= 32,
    ensures
        low_bits_mask(width as nat) <= u32::MAX,
{
    lemma2_to64();
    if width < 32 {
        lemma_pow2_strictly_increases(width as nat, 32);
    }
}

} // verus!
