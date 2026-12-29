//! Reads the texts of a page as the views that a column has of them. This does not copy a text, as
//! the page becomes a buffer of the column.

use crate::pipeline::bytes::read_u32;
use crate::pipeline::operator::create_error;
#[cfg(verus_only)]
use crate::pipeline::views::text_of_view;
use crate::pipeline::views::{MOST_BYTES_IN_VIEW, create_view};
#[cfg(verus_only)]
use crate::scan::delta_encoding::{len_of_texts, numbers_from_differences, text_after_lengths};
#[cfg(verus_only)]
use crate::scan::page_encoding::{text_at, text_end, text_start};
use crate::simd::prefetch::prefetch;
use dispatch::UnaryError;
use vstd::prelude::*;

verus! {

/// How far ahead of the next text its page is loaded. The place of a text is only known once the
/// one before it was read, so the processor cannot do this itself.
const PREFETCHED_BYTES: usize = 2048;

/// Whether `bytes` are the buffer with this number, or can become it as the next one.
pub open spec fn can_be_buffer(buffers: Seq<Seq<u8>>, number: int, bytes: Seq<u8>) -> bool {
    &&& 0 <= number <= buffers.len()
    &&& number < buffers.len() ==> buffers[number] == bytes
}

/// The buffers of a column that also has `bytes` as the one with this number, if it needs them.
pub open spec fn with_buffer(
    buffers: Seq<Seq<u8>>,
    number: int,
    bytes: Seq<u8>,
    is_needed: bool,
) -> Seq<Seq<u8>> {
    if is_needed && number == buffers.len() {
        buffers.push(bytes)
    } else {
        buffers
    }
}

/// Whether there is such a text, and it is that of the view.
pub open spec fn is_view_of(view: u128, text: Option<Seq<u8>>, buffers: Seq<Seq<u8>>) -> bool {
    text is Some && text_of_view(view, buffers) == text
}

/// Creates the views of the texts in `bytes` from the one at `first` on, each of which follows its
/// length, for a column that has `bytes` as `buffer`. That text starts at `start`. Returns where
/// the text after the last one starts, and whether the column needs the buffer. Fails if there are
/// less texts than places.
pub fn read_texts(
    bytes: &[u8],
    start: usize,
    places: &mut [u128],
    buffer: u32,
    first: Ghost<int>,
    buffers: Ghost<Seq<Seq<u8>>>,
) -> (result: Result<(usize, bool), UnaryError>)
    requires
        0 <= first@,
        start <= bytes.len(),
        text_start(bytes@, first@ as nat) == Some(start as nat),
        can_be_buffer(buffers@, buffer as int, bytes@),
    ensures
        final(places).len() == old(places).len(),
        result matches Ok((end, is_needed)) ==> {
            &&& end <= bytes.len()
            &&& text_start(bytes@, (first@ + final(places).len()) as nat) == Some(end as nat)
            &&& forall|i: int|
                0 <= i < final(places).len() ==> is_view_of(
                    #[trigger] final(places)[i],
                    text_at(bytes@, (first@ + i) as nat),
                    with_buffer(buffers@, buffer as int, bytes@, is_needed),
                )
        },
{
    if bytes.len() > u32::MAX as usize {
        return Err(create_error("a page has more bytes than a column can have in a buffer"));
    }
    let mut next = start;
    let mut is_needed = false;
    let ghost all_buffers = with_buffer(buffers@, buffer as int, bytes@, true);
    for i in 0..places.len()
        invariant
            0 <= first@,
            places.len() == old(places).len(),
            bytes.len() <= u32::MAX,
            next <= bytes.len(),
            text_start(bytes@, (first@ + i) as nat) == Some(next as nat),
            can_be_buffer(buffers@, buffer as int, bytes@),
            all_buffers == with_buffer(buffers@, buffer as int, bytes@, true),
            forall|earlier: int|
                #![trigger places[earlier]]
                0 <= earlier < i ==> {
                    let text = text_at(bytes@, (first@ + earlier) as nat);
                    &&& is_view_of(places[earlier], text, all_buffers)
                    &&& is_needed || is_view_of(places[earlier], text, buffers@)
                },
    {
        if bytes.len() - next < 4 {
            return Err(create_error("a page has less texts than values"));
        }
        if bytes.len() - next > PREFETCHED_BYTES {
            prefetch(bytes, next + PREFETCHED_BYTES);
        }
        let len = read_u32(bytes, next);
        let start = next + 4;
        if bytes.len() - start < len as usize {
            return Err(create_error("a page ends before a text does"));
        }
        let end = start + len as usize;
        proof {
            assert(text_end(bytes@, next as nat) == Some(end as nat));
            assert(text_start(bytes@, (first@ + i + 1) as nat) == Some(end as nat));
        }
        places[i] = create_view(bytes, start, len, buffer);
        if len > MOST_BYTES_IN_VIEW {
            is_needed = true;
        }
        next = end;
    }
    Ok((next, is_needed))
}

/// Leaves out `count` texts, and returns where the one after them starts.
pub fn skip_texts(bytes: &[u8], start: usize, count: usize, first: Ghost<int>) -> (result: Result<
    usize,
    UnaryError,
>)
    requires
        0 <= first@,
        start <= bytes.len(),
        text_start(bytes@, first@ as nat) == Some(start as nat),
    ensures
        result matches Ok(end) ==> {
            &&& end <= bytes.len()
            &&& text_start(bytes@, (first@ + count) as nat) == Some(end as nat)
        },
{
    let mut next = start;
    for i in 0..count
        invariant
            0 <= first@,
            next <= bytes.len(),
            text_start(bytes@, (first@ + i) as nat) == Some(next as nat),
    {
        if bytes.len() - next < 4 {
            return Err(create_error("a page has less texts than values"));
        }
        let len = read_u32(bytes, next) as usize;
        if bytes.len() - next - 4 < len {
            return Err(create_error("a page ends before a text does"));
        }
        proof {
            assert(text_end(bytes@, next as nat) == Some((next + 4 + len) as nat));
            assert(text_start(bytes@, (first@ + i + 1) as nat) == Some((next + 4 + len) as nat));
        }
        next += 4 + len;
    }
    Ok(next)
}

/// Whether the text at `i` of `bytes`, which start with these lengths of all texts, starts at
/// `start`.
pub open spec fn starts_after_lengths(
    bytes: Seq<u8>,
    lengths: Seq<u64>,
    i: int,
    start: int,
) -> bool {
    &&& 0 <= i <= lengths.len()
    &&& start <= bytes.len()
    &&& numbers_from_differences(bytes) matches Some((all, end)) && all == lengths && start == end
        + len_of_texts(lengths, i as nat)
}

/// The same as `read_texts` for `bytes` that start with the lengths of all texts.
pub fn read_texts_after_lengths(
    bytes: &[u8],
    lengths: &[u64],
    start: usize,
    places: &mut [u128],
    buffer: u32,
    first: usize,
    buffers: Ghost<Seq<Seq<u8>>>,
) -> (result: Result<(usize, bool), UnaryError>)
    requires
        starts_after_lengths(bytes@, lengths@, first as int, start as int),
        can_be_buffer(buffers@, buffer as int, bytes@),
    ensures
        final(places).len() == old(places).len(),
        result matches Ok((end, is_needed)) ==> {
            &&& starts_after_lengths(
                bytes@,
                lengths@,
                first + final(places).len(),
                end as int,
            )
            &&& forall|i: int|
                0 <= i < final(places).len() ==> is_view_of(
                    #[trigger] final(places)[i],
                    text_after_lengths(bytes@, (first + i) as nat),
                    with_buffer(buffers@, buffer as int, bytes@, is_needed),
                )
        },
{
    if bytes.len() > u32::MAX as usize {
        return Err(create_error("a page has more bytes than a column can have in a buffer"));
    }
    if lengths.len() - first < places.len() {
        return Err(create_error("a page has less texts than values"));
    }
    let mut next = start;
    let mut is_needed = false;
    let ghost all_buffers = with_buffer(buffers@, buffer as int, bytes@, true);
    for i in 0..places.len()
        invariant
            places.len() == old(places).len(),
            first + places.len() <= lengths.len(),
            bytes.len() <= u32::MAX,
            starts_after_lengths(bytes@, lengths@, first + i, next as int),
            can_be_buffer(buffers@, buffer as int, bytes@),
            all_buffers == with_buffer(buffers@, buffer as int, bytes@, true),
            forall|earlier: int|
                #![trigger places[earlier]]
                0 <= earlier < i ==> {
                    let text = text_after_lengths(bytes@, (first + earlier) as nat);
                    &&& is_view_of(places[earlier], text, all_buffers)
                    &&& is_needed || is_view_of(places[earlier], text, buffers@)
                },
    {
        let len = lengths[first + i] as u32;
        if bytes.len() - next < len as usize {
            return Err(create_error("a page ends before a text does"));
        }
        places[i] = create_view(bytes, next, len, buffer);
        if len > MOST_BYTES_IN_VIEW {
            is_needed = true;
        }
        next += len as usize;
    }
    Ok((next, is_needed))
}

/// The same as `skip_texts` for `bytes` that start with the lengths of all texts.
pub fn skip_texts_after_lengths(
    bytes: &[u8],
    lengths: &[u64],
    start: usize,
    first: usize,
    count: usize,
) -> (result: Result<usize, UnaryError>)
    requires
        starts_after_lengths(bytes@, lengths@, first as int, start as int),
    ensures
        result matches Ok(end) ==> starts_after_lengths(
            bytes@,
            lengths@,
            first + count,
            end as int,
        ),
{
    if lengths.len() - first < count {
        return Err(create_error("a page has less texts than values"));
    }
    let mut next = start;
    for i in 0..count
        invariant
            first + count <= lengths.len(),
            starts_after_lengths(bytes@, lengths@, first + i, next as int),
    {
        let len = lengths[first + i] as u32 as usize;
        if bytes.len() - next < len {
            return Err(create_error("a page ends before a text does"));
        }
        next += len;
    }
    Ok(next)
}

} // verus!
