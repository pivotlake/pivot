//! Finds the texts of a page.

use crate::pipeline::bytes::read_u32;
use crate::pipeline::operator::create_error;
#[cfg(verus_only)]
use crate::pipeline::ring_memory::SlabValues;
use crate::pipeline::ring_memory::{SlabAllocator, create_slab_column};
use crate::scan::decoding::differences::read_numbers_from_differences;
#[cfg(verus_only)]
use crate::scan::delta_encoding::{len_of_texts, numbers_from_differences, text_after_lengths};
#[cfg(verus_only)]
use crate::scan::page_encoding::{text_at, text_end, text_start};
use dispatch::UnaryError;
use dispatch::arrays::SlabColumn;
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

/// Finds the texts in `bytes`, each of which follows its length. Fails if there are more than
/// `most`, or if the last one is cut short.
pub fn find_texts(allocator: &mut SlabAllocator, bytes: &[u8], most: usize) -> (result: Result<
    SlabColumn<TextPlace>,
    UnaryError,
>)
    ensures
        result matches Ok(places) ==> {
            &&& text_start(bytes@, places.values().len()) == Some(bytes@.len())
            &&& forall|i: int|
                0 <= i < places.values().len() ==> is_place_of(
                    #[trigger] places.values()[i],
                    bytes@,
                    i as nat,
                )
        },
{
    let mut places = create_slab_column(allocator, most)?;
    let mut next = 0;
    while next < bytes.len()
        invariant
            next <= bytes.len(),
            places.values().len() <= most == places.capacity(),
            text_start(bytes@, places.values().len()) == Some(next as nat),
            forall|i: int|
                0 <= i < places.values().len() ==> is_place_of(
                    #[trigger] places.values()[i],
                    bytes@,
                    i as nat,
                ),
        decreases bytes.len() - next,
    {
        if places.len() == most {
            return Err(create_error("a page has more texts than it says"));
        }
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
            assert(text_start(bytes@, (places.values().len() + 1) as nat) == Some(end as nat));
        }
        places.push(TextPlace { start, end });
        next = end;
    }
    Ok(places)
}

/// Whether the text at `i` of `bytes`, which start with the lengths of all texts, is at `place`.
pub open spec fn is_place_after_lengths(place: TextPlace, bytes: Seq<u8>, i: nat) -> bool {
    &&& place.start <= place.end <= bytes.len()
    &&& text_after_lengths(bytes, i) == Some(
        bytes.subrange(place.start as int, place.end as int),
    )
}

/// Finds the texts in `bytes`, which start with the lengths of all of them. Fails if there are more
/// than `most`, or if one is cut short.
pub fn find_texts_after_lengths(allocator: &mut SlabAllocator, bytes: &[u8], most: usize) -> (result:
    Result<SlabColumn<TextPlace>, UnaryError>)
    ensures
        result matches Ok(places) ==> {
            &&& numbers_from_differences(bytes@) matches Some((lengths, _)) && lengths.len()
                == places.values().len()
            &&& forall|i: int|
                0 <= i < places.values().len() ==> is_place_after_lengths(
                    #[trigger] places.values()[i],
                    bytes@,
                    i as nat,
                )
        },
{
    let read = read_numbers_from_differences(allocator, bytes, most)?;
    let lengths = read.numbers;
    let mut places = create_slab_column(allocator, lengths.len())?;
    let mut next = read.end;
    if next > bytes.len() {
        return Err(create_error("a page ends before the lengths of its texts do"));
    }
    for i in 0..lengths.len()
        invariant
            read.end <= next <= bytes.len(),
            next == read.end + len_of_texts(lengths.values(), i as nat),
            numbers_from_differences(bytes@) == Some((lengths.values(), read.end as nat)),
            places.values().len() == i,
            places.capacity() == lengths.values().len(),
            forall|i: int|
                0 <= i < places.values().len() ==> is_place_after_lengths(
                    #[trigger] places.values()[i],
                    bytes@,
                    i as nat,
                ),
    {
        let len = lengths.as_slice()[i] as u32 as usize;
        if bytes.len() - next < len {
            return Err(create_error("a page ends before a text does"));
        }
        let place = TextPlace { start: next, end: next + len };
        proof {
            assert(is_place_after_lengths(place, bytes@, i as nat));
        }
        places.push(place);
        next += len;
    }
    Ok(places)
}

} // verus!
