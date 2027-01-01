//! Finds empty texts that follow each other. Each of them only has its length in the page.

use super::kinds::TextKind;
#[cfg(verus_only)]
use super::{has_text_of_part, is_part_at};
#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
use crate::pipeline::bytes::read_u64;
#[cfg(verus_only)]
use crate::scan::page_encoding::{text_at, text_start};
use vstd::prelude::*;

verus! {

/// So many texts are looked at together.
const TEXTS_AT_ONCE: usize = 8;

/// The bytes that the lengths of these have.
const BYTES_AT_ONCE: usize = 4 * TEXTS_AT_ONCE;

/// Whether the `count` texts from `start` on are empty.
pub open spec fn are_empty_texts(bytes: Seq<u8>, start: int, count: nat) -> bool {
    &&& start + 4 * count <= bytes.len()
    &&& forall|i: int| start <= i < start + 4 * count ==> #[trigger] bytes[i] == 0
}

/// How many of the next texts are empty, where the first of them starts at `start`. There can be
/// more than these, as it stops if one of the next `TEXTS_AT_ONCE` is not.
pub fn count_empty_texts(bytes: &[u8], start: usize, most: usize, kind: TextKind) -> (count: usize)
    requires
        start <= bytes.len(),
    ensures
        count <= most,
        are_empty_texts(bytes@, start as int, count as nat),
{
    let mut count = 0;
    let mut next = start;
    while TEXTS_AT_ONCE <= most - count && BYTES_AT_ONCE <= bytes.len() - next
        && are_next_bytes_zero(bytes, next)
        invariant
            count <= most,
            next == start + 4 * count,
            are_empty_texts(bytes@, start as int, count as nat),
        decreases most - count,
    {
        kind.load_ahead(bytes, next);
        count += TEXTS_AT_ONCE;
        next += BYTES_AT_ONCE;
    }
    count
}

#[inline(always)]
fn are_next_bytes_zero(bytes: &[u8], start: usize) -> (are_zero: bool)
    requires
        start + BYTES_AT_ONCE <= bytes.len(),
    ensures
        are_zero ==> forall|i: int|
            start <= i < start + BYTES_AT_ONCE ==> #[trigger] bytes[i] == 0,
{
    let first = read_u64(bytes, start);
    let second = read_u64(bytes, start + 8);
    let third = read_u64(bytes, start + 16);
    let fourth = read_u64(bytes, start + 24);
    let all = first | second | third | fourth;
    proof {
        if all == 0 {
            assert(first == 0 && second == 0 && third == 0 && fourth == 0) by (bit_vector)
                requires
                    first | second | third | fourth == 0,
            ;
            let start = start as int;
            zero_has_zero_bytes(bytes@.subrange(start, start + 8));
            zero_has_zero_bytes(bytes@.subrange(start + 8, start + 16));
            zero_has_zero_bytes(bytes@.subrange(start + 16, start + 24));
            zero_has_zero_bytes(bytes@.subrange(start + 24, start + 32));
            assert forall|i: int| start <= i < start + BYTES_AT_ONCE implies #[trigger] bytes[i]
                == 0 by {
                let part = start + (i - start) / 8 * 8;
                assert(bytes@.subrange(part, part + 8)[i - part] == bytes@[i]);
            }
        }
    }
    all == 0
}

proof fn zero_has_zero_bytes(bytes: Seq<u8>)
    requires
        number_of(bytes) == 0,
    ensures
        forall|i: int| 0 <= i < bytes.len() ==> #[trigger] bytes[i] == 0,
    decreases bytes.len(),
{
    if bytes.len() > 0 {
        let rest = bytes.drop_first();
        zero_has_zero_bytes(rest);
        assert forall|i: int| 0 <= i < bytes.len() implies #[trigger] bytes[i] == 0 by {
            if i > 0 {
                assert(rest[i - 1] == bytes[i]);
            }
        }
    }
}

proof fn zero_bytes_are_zero(bytes: Seq<u8>)
    requires
        forall|i: int| 0 <= i < bytes.len() ==> #[trigger] bytes[i] == 0,
    ensures
        number_of(bytes) == 0,
    decreases bytes.len(),
{
    if bytes.len() > 0 {
        zero_bytes_are_zero(bytes.drop_first());
    }
}

/// `bytes` have these empty texts from the one at `first` in `all` on, where they are the part at
/// `part_start`.
pub proof fn has_empty_texts(
    all: Seq<u8>,
    bytes: Seq<u8>,
    part_start: int,
    start: int,
    first: nat,
    count: nat,
)
    requires
        is_part_at(all, bytes, part_start),
        0 <= start,
        are_empty_texts(bytes, start, count),
        text_start(all, first) == Some((part_start + start) as nat),
    ensures
        text_start(all, first + count) == Some((part_start + start + 4 * count) as nat),
        forall|i: nat|
            first <= i < first + count ==> #[trigger] text_at(all, i) == Some(Seq::<u8>::empty()),
    decreases count,
{
    if count > 0 {
        let fewer = (count - 1) as nat;
        has_empty_texts(all, bytes, part_start, start, first, fewer);
        let last = start + 4 * fewer;
        let len = bytes.subrange(last, last + 4);
        zero_bytes_are_zero(len);
        has_text_of_part(all, bytes, part_start, last, first + fewer);
        assert(bytes.subrange(last + 4, last + 4) =~= Seq::<u8>::empty());
    }
}

} // verus!
