//! Hashes and compares texts, many bytes at a time.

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

} // verus!
