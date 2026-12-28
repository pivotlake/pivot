//! What the instructions of several processors do with single bits and bytes. A test of an
//! instruction uses the function of the same name for tests.

#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
#[cfg(test)]
use crate::simd::instructions::registers::SameBits;
use vstd::prelude::*;
#[cfg(verus_only)]
use vstd::std_specs::bits::{
    u8_leading_zeros, u16_leading_zeros, u32_leading_zeros, u64_leading_zeros,
};

verus! {

/// The number that two bytes are, the least significant one of which comes first.
pub open spec fn find_u16<const N: usize>(bytes: [u8; N], i: int) -> u16 {
    number_of(bytes@.subrange(2 * i, 2 * i + 2)) as u16
}

/// The number that four bytes are, the least significant one of which comes first.
pub open spec fn find_u32<const N: usize>(bytes: [u8; N], i: int) -> u32 {
    number_of(bytes@.subrange(4 * i, 4 * i + 4)) as u32
}

/// The number that eight bytes are, the least significant one of which comes first.
pub open spec fn find_u64<const N: usize>(bytes: [u8; N], i: int) -> u64 {
    number_of(bytes@.subrange(8 * i, 8 * i + 8)) as u64
}

/// How many of the bits before `end` are set.
pub open spec fn count_set(bits: Seq<bool>, end: int) -> int
    decreases end,
{
    if end <= 0 {
        0
    } else if bits[end - 1] {
        count_set(bits, end - 1) + 1
    } else {
        count_set(bits, end - 1)
    }
}

/// Whether `packed` has those of `values` that are marked, in the same order and next to each
/// other, and then only `rest`.
pub open spec fn are_packed<T>(packed: Seq<T>, values: Seq<T>, marks: Seq<bool>, rest: T) -> bool {
    &&& forall|i: int|
        0 <= i < values.len() && marks[i] ==> #[trigger] values[i] == packed[count_set(marks, i)]
    &&& forall|i: int|
        count_set(marks, values.len() as int) <= i < packed.len() ==> #[trigger] packed[i] == rest
}

/// Whether `values` has those of `packed`, in the same order, where it is marked, and `rest`
/// elsewhere.
pub open spec fn are_unpacked<T>(
    values: Seq<T>,
    packed: Seq<T>,
    marks: Seq<bool>,
    rest: T,
) -> bool {
    forall|i: int|
        0 <= i < values.len() ==> #[trigger] values[i] == if marks[i] {
            packed[count_set(marks, i)]
        } else {
            rest
        }
}

/// What is left of `rest` after the checksum CRC-32C has taken in its last `count` bits.
pub open spec fn take_into_checksum(rest: u64, count: int) -> u64
    decreases count,
{
    if count <= 0 {
        rest
    } else if rest & 1 == 1 {
        take_into_checksum((rest >> 1) ^ 0x82f6_3b78, count - 1)
    } else {
        take_into_checksum(rest >> 1, count - 1)
    }
}

} // verus!
#[cfg(all(test, target_arch = "aarch64"))]
pub(crate) fn find_u16<const N: usize>(bytes: [u8; N], i: usize) -> u16 {
    u16::from_le_bytes(*bytes[2 * i..].first_chunk().unwrap())
}

#[cfg(test)]
pub(crate) fn find_u32<const N: usize>(bytes: [u8; N], i: usize) -> u32 {
    u32::from_le_bytes(*bytes[4 * i..].first_chunk().unwrap())
}

#[cfg(test)]
pub(crate) fn find_u64<const N: usize>(bytes: [u8; N], i: usize) -> u64 {
    u64::from_le_bytes(*bytes[8 * i..].first_chunk().unwrap())
}

#[cfg(test)]
pub(crate) fn take_into_checksum(rest: u64, count: usize) -> u64 {
    (0..count).fold(rest, |rest, _| {
        (rest >> 1) ^ if rest & 1 == 1 { 0x82f6_3b78 } else { 0 }
    })
}

#[cfg(test)]
fn count_set(bits: &[bool], end: usize) -> usize {
    bits[..end].iter().filter(|bit| **bit).count()
}

#[cfg(test)]
pub(crate) fn are_packed<T: Copy + SameBits, const N: usize>(
    packed: [T; N],
    values: [T; N],
    marks: [bool; N],
    rest: T,
) -> bool {
    let is_there = |i: usize| !marks[i] || values[i].has_same_bits(packed[count_set(&marks, i)]);
    let mut others = packed[count_set(&marks, N)..].iter();
    (0..N).all(is_there) && others.all(|other| other.has_same_bits(rest))
}

#[cfg(test)]
pub(crate) fn are_unpacked<T: Copy + SameBits, const N: usize>(
    values: [T; N],
    packed: [T; N],
    marks: [bool; N],
    rest: T,
) -> bool {
    (0..N).all(|i| match marks[i] {
        true => values[i].has_same_bits(packed[count_set(&marks, i)]),
        false => values[i].has_same_bits(rest),
    })
}

macro_rules! define_for_numbers {
    ($($number:ident: $width:literal, $bits:ident, $zeros:ident, $spec_zeros:ident;)+) => {
        $(verus! {

        /// The bits of a number, with the least significant one first.
        pub open spec fn $bits(number: $number) -> Seq<bool> {
            Seq::new($width, |i: int| (number >> i as $number) & 1 == 1)
        }

        /// How many bits before the first one that is set are not, from the most significant on.
        pub open spec fn $zeros(number: $number) -> $number {
            $spec_zeros(number) as $number
        }

        } // verus!
        #[cfg(test)]
        pub(crate) fn $bits(number: $number) -> [bool; $width] {
            std::array::from_fn(|i| (number >> i) & 1 == 1)
        }

        #[cfg(test)]
        pub(crate) fn $zeros(number: $number) -> $number {
            number.leading_zeros() as $number
        }
        )+
    };
}

define_for_numbers! {
    u8: 8, bits_of_u8, zeros_before_u8, u8_leading_zeros;
    u16: 16, bits_of_u16, zeros_before_u16, u16_leading_zeros;
    u32: 32, bits_of_u32, zeros_before_u32, u32_leading_zeros;
    u64: 64, bits_of_u64, zeros_before_u64, u64_leading_zeros;
}
