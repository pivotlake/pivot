//! Reads numbers that are stored in as many bytes as they need.

use crate::pipeline::operator::create_error;
#[cfg(verus_only)]
use crate::scan::delta_encoding::signed_varint;
#[cfg(verus_only)]
use crate::scan::page_encoding::{after, varint};
use dispatch::UnaryError;
use vstd::prelude::*;

verus! {

/// `bytes` without the first `count`.
#[inline(always)]
pub fn skip_bytes(bytes: &[u8], count: usize) -> (rest: &[u8])
    requires
        count <= bytes.len(),
    ensures
        rest@ == after(bytes@, count as nat),
{
    vstd::slice::slice_subrange(bytes, count, bytes.len())
}

/// Reads the number at the start of `bytes`, and returns in how many bytes it is.
#[inline(always)]
pub fn read_varint(bytes: &[u8]) -> (result: Result<(u64, usize), UnaryError>)
    ensures
        result matches Ok((number, len)) ==> {
            &&& varint(bytes@) == Some((number as nat, len as nat))
            &&& 0 < len <= bytes.len()
        },
{
    if !bytes.is_empty() && bytes[0] < 128 {
        return Ok((bytes[0] as u64, 1));
    }
    read_long_varint(bytes)
}

/// The same for a number of any length.
fn read_long_varint(bytes: &[u8]) -> (result: Result<(u64, usize), UnaryError>)
    ensures
        result matches Ok((number, len)) ==> {
            &&& varint(bytes@) == Some((number as nat, len as nat))
            &&& 0 < len <= bytes.len()
        },
{
    let mut len = 0;
    // Counts the bytes up to the one that ends the number.
    loop
        invariant
            len <= bytes.len(),
            forall|i: int| 0 <= i < len ==> bytes[i] >= 128,
        ensures
            len < bytes.len(),
            bytes[len as int] < 128,
            forall|i: int| 0 <= i < len ==> bytes[i] >= 128,
        decreases bytes.len() - len,
    {
        if len == bytes.len() {
            return Err(create_error("a page ends before a number does"));
        }
        if bytes[len] < 128 {
            break ;
        }
        len += 1;
    }
    // Goes back to the start, where the least significant bits are.
    let mut number = bytes[len] as u64;
    let mut next = len;
    proof {
        assert(varint(bytes@.skip(len as int)) == Some((bytes[len as int] as nat, 1nat)));
    }
    while next > 0
        invariant
            next <= len < bytes.len(),
            forall|i: int| 0 <= i < len ==> bytes[i] >= 128,
            varint(bytes@.skip(next as int)) == Some((number as nat, (len - next + 1) as nat)),
        decreases next,
    {
        let ghost later = bytes@.skip(next as int);
        next -= 1;
        proof {
            assert(bytes@.skip(next as int).drop_first() =~= later);
        }
        if number > (u64::MAX - 127) / 128 {
            return Err(create_error("a number has more than 64 bits"));
        }
        number = number * 128 + (bytes[next] - 128) as u64;
    }
    proof {
        assert(bytes@.skip(0) =~= bytes@);
    }
    Ok((number, len + 1))
}

/// The same for a number that can be negative.
#[inline]
pub fn read_signed_varint(bytes: &[u8]) -> (result: Result<(i64, usize), UnaryError>)
    ensures
        result matches Ok((number, len)) ==> {
            &&& signed_varint(bytes@) == Some((number as int, len as nat))
            &&& 0 < len <= bytes.len()
        },
{
    let (number, len) = read_varint(bytes)?;
    let half = (number / 2) as i64;
    Ok(
        (
            if number % 2 == 0 {
                half
            } else {
                -half - 1
            },
            len,
        ),
    )
}

} // verus!
