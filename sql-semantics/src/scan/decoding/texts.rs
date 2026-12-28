//! Finds the texts of a page that has them one after the other.

use crate::pipeline::bytes::read_u32;
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::{RingVec, SlabAllocator};
#[cfg(verus_only)]
use crate::scan::page_encoding::{text_at, text_end, text_start};
use dispatch::UnaryError;
use vstd::prelude::*;

verus! {

/// Where the bytes of a text are.
#[derive(Clone, Copy)]
pub struct TextPlace {
    pub start: usize,
    pub end: usize,
}

/// Whether the text at `i` of `bytes` is at `place`.
pub open spec fn is_place_of(place: TextPlace, bytes: Seq<u8>, i: nat) -> bool {
    &&& place.start <= place.end <= bytes.len()
    &&& text_at(bytes, i) == Some(bytes.subrange(place.start as int, place.end as int))
}

/// Finds the texts in `bytes`. Fails if the last one is cut short.
pub fn find_texts(allocator: &mut SlabAllocator, bytes: &[u8]) -> (result: Result<
    RingVec<TextPlace>,
    UnaryError,
>)
    ensures
        result matches Ok(places) ==> {
            &&& text_start(bytes@, places@.len()) == Some(bytes@.len())
            &&& forall|i: int|
                0 <= i < places@.len() ==> is_place_of(#[trigger] places@[i], bytes@, i as nat)
        },
{
    let mut places = RingVec::new();
    let mut next = 0;
    while next < bytes.len()
        invariant
            next <= bytes.len(),
            text_start(bytes@, places@.len()) == Some(next as nat),
            forall|i: int|
                0 <= i < places@.len() ==> is_place_of(#[trigger] places@[i], bytes@, i as nat),
        decreases bytes.len() - next,
    {
        if bytes.len() - next < 4 {
            return Err(create_error("a page ends before the length of a text does"));
        }
        let len = read_u32(bytes, next) as usize;
        let start = next + 4;
        if bytes.len() - start < len {
            return Err(create_error("a page ends before a text does"));
        }
        let end = start + len;
        proof {
            assert(text_end(bytes@, next as nat) == Some(end as nat));
            assert(text_start(bytes@, (places@.len() + 1) as nat) == Some(end as nat));
        }
        places.push(allocator, TextPlace { start, end });
        next = end;
    }
    Ok(places)
}

} // verus!
