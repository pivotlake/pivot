//! Hashes and compares texts, and reads numbers, many bytes at a time.

#[cfg(not(verus_only))]
use ahash::RandomState;
use vstd::prelude::*;

/// Every worker has to hash a text the same way, so the seeds are fixed.
#[cfg(not(verus_only))]
static HASHER: RandomState = RandomState::with_seeds(
    0x243f_6a88_85a3_08d3,
    0x1319_8a2e_0370_7344,
    0xa409_3822_299f_31d0,
    0x082e_fa98_ec4e_6c89,
);

verus! {

/// The hash of `bytes`. All that is known about it is that the same bytes have the same hash.
/// Others can have it too.
pub uninterp spec fn hash_of_bytes(bytes: Seq<u8>) -> u64;

#[verifier::external_body]
pub fn hash_bytes(bytes: &[u8]) -> (hash: u64)
    ensures
        hash == hash_of_bytes(bytes@),
{
    trusted_body!(HASHER.hash_one(bytes))
}

#[verifier::external_body]
pub fn are_same_bytes(left: &[u8], right: &[u8]) -> (is_same: bool)
    ensures
        is_same == (left@ == right@),
{
    trusted_body!(left == right)
}

/// `bytes` as one number, with the least significant byte first.
pub open spec fn number_of(bytes: Seq<u8>) -> nat
    decreases bytes.len(),
{
    if bytes.len() == 0 {
        0
    } else {
        bytes[0] as nat + 256 * number_of(bytes.drop_first())
    }
}

/// The number that the 4 bytes from `start` on are. Nothing checks the bounds while the query runs.
#[verifier::external_body]
#[inline(always)]
pub fn read_u32(bytes: &[u8], start: usize) -> (number: u32)
    requires
        start + 4 <= bytes.len(),
    ensures
        number == number_of(bytes@.subrange(start as int, start + 4)),
{
    // SAFETY: the bytes are there, as every caller proves.
    trusted_body!(u32::from_le(unsafe { bytes.as_ptr().add(start).cast::<u32>().read_unaligned() }))
}

/// The same for 2 bytes.
#[verifier::external_body]
#[inline(always)]
pub fn read_u16(bytes: &[u8], start: usize) -> (number: u16)
    requires
        start + 2 <= bytes.len(),
    ensures
        number == number_of(bytes@.subrange(start as int, start + 2)),
{
    // SAFETY: the bytes are there, as every caller proves.
    trusted_body!(u16::from_le(unsafe { bytes.as_ptr().add(start).cast::<u16>().read_unaligned() }))
}

/// The same for 8 bytes.
#[verifier::external_body]
#[inline(always)]
pub fn read_u64(bytes: &[u8], start: usize) -> (number: u64)
    requires
        start + 8 <= bytes.len(),
    ensures
        number == number_of(bytes@.subrange(start as int, start + 8)),
{
    // SAFETY: the bytes are there, as every caller proves.
    trusted_body!(u64::from_le(unsafe { bytes.as_ptr().add(start).cast::<u64>().read_unaligned() }))
}

/// Writes `number` as the 8 bytes from `start` on. Nothing checks the bounds while the query runs.
#[verifier::external_body]
#[inline(always)]
pub fn write_u64(bytes: &mut [u8], start: usize, number: u64)
    requires
        start + 8 <= old(bytes).len(),
    ensures
        final(bytes).len() == old(bytes).len(),
        number_of(final(bytes)@.subrange(start as int, start + 8)) == number,
        forall|i: int|
            0 <= i < final(bytes).len() && !(start <= i < start + 8)
                ==> #[trigger] final(bytes)[i] == old(bytes)[i],
{
    // SAFETY: the bytes are there, as every caller proves.
    trusted_body!(unsafe {
        bytes.as_mut_ptr().add(start).cast::<u64>().write_unaligned(number.to_le())
    })
}

/// The number that the 8 bytes from `start` on are, where the first one is the most significant.
/// Nothing checks the bounds while the query runs.
#[verifier::external_body]
#[inline(always)]
pub fn read_reversed_u64(bytes: &[u8], start: usize) -> (number: u64)
    requires
        start + 8 <= bytes.len(),
    ensures
        number == number_of(bytes@.subrange(start as int, start + 8).reverse()),
{
    // SAFETY: the bytes are there, as every caller proves.
    trusted_body!(u64::from_be(unsafe { bytes.as_ptr().add(start).cast::<u64>().read_unaligned() }))
}

/// The number that the 16 bytes from `start` on are, where the first one is the most significant.
/// Nothing checks the bounds while the query runs.
#[verifier::external_body]
#[inline(always)]
pub fn read_reversed_u128(bytes: &[u8], start: usize) -> (number: u128)
    requires
        start + 16 <= bytes.len(),
    ensures
        number == number_of(bytes@.subrange(start as int, start + 16).reverse()),
{
    // SAFETY: the bytes are there, as every caller proves.
    trusted_body!(
        u128::from_be(unsafe { bytes.as_ptr().add(start).cast::<u128>().read_unaligned() })
    )
}

} // verus!
