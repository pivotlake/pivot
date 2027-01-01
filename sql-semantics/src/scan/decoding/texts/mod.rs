//! Reads the texts of a page as the views that a column has of them. This does not copy the texts,
//! as the buffers of the page become buffers of the column.

mod empty;

#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
use crate::pipeline::bytes::read_u32;
use crate::pipeline::operator::create_error;
use crate::pipeline::views::{MOST_BYTES_IN_VIEW, create_view, create_view_of_any_length};
#[cfg(verus_only)]
use crate::pipeline::views::{
    a_text_stays_with_more_buffers, bytes_of_buffers, text_of_view, zero_is_an_empty_text,
};
use crate::scan::decoding::runs::fill_places;
use crate::scan::decoding::split_bytes::SplitBytes;
#[cfg(verus_only)]
use crate::scan::decoding::split_bytes::is_part_at;
use crate::scan::decoding::text_lengths::add_lengths;
#[cfg(verus_only)]
use crate::scan::decoding::text_lengths::{are_lengths_from, starts_after_lengths};
#[cfg(verus_only)]
use crate::scan::delta_encoding::text_after_lengths;
#[cfg(verus_only)]
use crate::scan::page_encoding::{text_at, text_end, text_start};
#[cfg(verus_only)]
use crate::scan::stored_pages::buffer_bytes;
use crate::scan::stored_pages::is_same_buffer;
use crate::simd::prefetch::prefetch;
use bytes::Bytes;
use dispatch::UnaryError;
use empty::count_empty_texts;
#[cfg(verus_only)]
use empty::has_empty_texts;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

/// How far ahead of the next text its page is loaded. The place of a text is only known once the
/// one before it was read, so the processor cannot do this itself.
const PREFETCHED_BYTES: usize = if PREFETCHES_MORE {
    8192
} else {
    4096
};

/// Whether that also loads the 64 bytes after these. A processor that can wait for more places of
/// its memory at the same time gains from this.
const PREFETCHES_MORE: bool = cfg!(target_arch = "x86_64");

/// If the lengths of all texts are known, this is the number of texts that are left out between the
/// next one and the one to load. Only processors that gain from `PREFETCHES_MORE` do this.
const TEXTS_AHEAD: usize = 128;

/// If so many texts that follow each other are empty, the next ones are likely to be empty too.
const MANY_EMPTY: usize = 16;

/// Loads the page ahead of the text that starts at `next`.
#[inline(always)]
fn load_ahead(bytes: &[u8], next: usize)
    requires
        next <= bytes.len(),
{
    if bytes.len() - next > PREFETCHED_BYTES + 64 {
        prefetch(bytes, next + PREFETCHED_BYTES);
        if PREFETCHES_MORE {
            prefetch(bytes, next + PREFETCHED_BYTES + 64);
        }
    }
}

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

/// Whether a column with these `buffers` had the `earlier` ones before it got the others.
pub open spec fn has_buffers_of(buffers: Seq<Seq<u8>>, earlier: Seq<Seq<u8>>) -> bool {
    &&& earlier.len() <= buffers.len()
    &&& buffers.take(earlier.len() as int) == earlier
}

pub proof fn keeps_buffers(buffers: Seq<Seq<u8>>)
    ensures
        has_buffers_of(buffers, buffers),
{
    assert(buffers.take(buffers.len() as int) =~= buffers);
}

pub proof fn a_text_stays(view: u128, earlier: Seq<Seq<u8>>, buffers: Seq<Seq<u8>>)
    requires
        has_buffers_of(buffers, earlier),
        text_of_view(view, earlier) is Some,
    ensures
        text_of_view(view, buffers) == text_of_view(view, earlier),
{
    let more = buffers.skip(earlier.len() as int);
    assert(earlier + more =~= buffers);
    a_text_stays_with_more_buffers(view, earlier, more);
}

pub proof fn has_buffers_of_all_before(
    buffers: Seq<Seq<u8>>,
    earlier: Seq<Seq<u8>>,
    first: Seq<Seq<u8>>,
)
    requires
        has_buffers_of(buffers, earlier),
        has_buffers_of(earlier, first),
    ensures
        has_buffers_of(buffers, first),
{
    assert(buffers.take(first.len() as int) =~= earlier.take(first.len() as int));
}

/// The number that a column has for `buffer`, or the one it gets as the next one.
pub fn find_buffer_number(buffers: &Vec<Bytes>, buffer: &Bytes) -> (result: Result<
    u32,
    UnaryError,
>)
    ensures
        result matches Ok(number) ==> can_be_buffer(
            bytes_of_buffers(buffers@),
            number as int,
            buffer_bytes(*buffer),
        ),
{
    let count = buffers.len();
    let number = if count > 0 && is_same_buffer(&buffers[count - 1], buffer) {
        count - 1
    } else {
        count
    };
    if number > u32::MAX as usize {
        return Err(create_error("a column has more buffers than it can have"));
    }
    Ok(number as u32)
}

/// Adds `buffer` if the column does not have it yet.
pub fn add_buffer(buffers: &mut Vec<Bytes>, number: u32, buffer: &Bytes)
    requires
        can_be_buffer(
            bytes_of_buffers(old(buffers)@),
            number as int,
            buffer_bytes(*buffer),
        ),
    ensures
        ({
            let before = bytes_of_buffers(old(buffers)@);
            let after = bytes_of_buffers(final(buffers)@);
            &&& after == with_buffer(before, number as int, buffer_bytes(*buffer), true)
            &&& has_buffers_of(after, before)
        }),
{
    let ghost before = bytes_of_buffers(buffers@);
    if number as usize == buffers.len() {
        buffers.push(buffer.clone());
    }
    proof {
        let after = bytes_of_buffers(buffers@);
        assert(after =~= with_buffer(before, number as int, buffer_bytes(*buffer), true));
        assert(after.take(before.len() as int) =~= before);
    }
}

/// Creates the views of the texts in `bytes` from the one at `first` on, each of which follows its
/// length, for a column with these `buffers`. That text starts at `start`. Returns where the text
/// after the last one starts. Fails if there are less texts than places.
///
/// The column gets the buffers of `bytes` that have its longer texts. It only copies a text that
/// is split over several of them.
pub fn read_texts(
    bytes: &SplitBytes,
    start: usize,
    places: &mut [u128],
    buffers: &mut Vec<Bytes>,
    first: Ghost<int>,
) -> (result: Result<usize, UnaryError>)
    requires
        0 <= first@,
        text_start(bytes.bytes(), first@ as nat) == Some(start as nat),
    ensures
        final(places).len() == old(places).len(),
        result matches Ok(end) ==> {
            let all = bytes.bytes();
            let buffers_after = bytes_of_buffers(final(buffers)@);
            &&& text_start(all, (first@ + final(places).len()) as nat) == Some(end as nat)
            &&& has_buffers_of(buffers_after, bytes_of_buffers(old(buffers)@))
            &&& forall|i: int|
                0 <= i < final(places).len() ==> is_view_of(
                    #[trigger] final(places)[i],
                    text_at(all, (first@ + i) as nat),
                    buffers_after,
                )
        },
{
    let ghost all = bytes.bytes();
    let ghost first_buffers = bytes_of_buffers(buffers@);
    let len = places.len();
    let mut next = start;
    let mut done = 0;
    proof {
        keeps_buffers(first_buffers);
    }
    while done < len
        invariant
            0 <= first@,
            all == bytes.bytes(),
            done <= len == places.len() == old(places).len(),
            text_start(all, (first@ + done) as nat) == Some(next as nat),
            has_buffers_of(bytes_of_buffers(buffers@), first_buffers),
            first_buffers == bytes_of_buffers(old(buffers)@),
            forall|i: int|
                0 <= i < done ==> is_view_of(
                    #[trigger] places[i],
                    text_at(all, (first@ + i) as nat),
                    bytes_of_buffers(buffers@),
                ),
        decreases len - done, all.len() - next,
    {
        let Some((buffer, offset)) = bytes.find_buffer(next) else {
            return Err(create_error("a page has less texts than values"));
        };
        let number = find_buffer_number(buffers, buffer)?;
        let ghost places_before = places@;
        let ghost buffers_before = bytes_of_buffers(buffers@);
        let (_, rest) = places.split_at_mut(done);
        let read = read_texts_in_buffer(
            buffer,
            offset,
            rest,
            number,
            Ghost(all),
            Ghost(next - offset),
            Ghost(first@ + done),
            Ghost(buffers_before),
        )?;
        if read.needs_buffer {
            add_buffer(buffers, number, buffer);
        }
        proof {
            let buffers = bytes_of_buffers(buffers@);
            keeps_buffers(buffers_before);
            has_buffers_of_all_before(buffers, buffers_before, first_buffers);
            assert forall|i: int| 0 <= i < done + read.count implies is_view_of(
                #[trigger] places[i],
                text_at(all, (first@ + i) as nat),
                buffers,
            ) by {
                if i < done {
                    assert(places[i] == places_before[i]);
                    a_text_stays(places[i], buffers_before, buffers);
                } else {
                    assert(places[i] == rest[i - done]);
                }
            }
        }
        next = add_to_position(next - offset, read.end)?;
        done += read.count;
        if done < len && read.end < buffer.len() {
            let ghost buffers_before = bytes_of_buffers(buffers@);
            let ghost places_before = places@;
            let (view, end) = read_split_text(bytes, next, buffers, Ghost(first@ + done))?;
            places[done] = view;
            proof {
                let buffers = bytes_of_buffers(buffers@);
                has_buffers_of_all_before(buffers, buffers_before, first_buffers);
                assert forall|i: int| 0 <= i < done + 1 implies is_view_of(
                    #[trigger] places[i],
                    text_at(all, (first@ + i) as nat),
                    buffers,
                ) by {
                    if i < done {
                        assert(places[i] == places_before[i]);
                        a_text_stays(places[i], buffers_before, buffers);
                    }
                }
            }
            next = end;
            done += 1;
        }
    }
    Ok(next)
}

/// The texts that were read from a buffer.
struct TextsRead {
    count: usize,
    /// Where the next one starts.
    end: usize,
    /// Whether one of them is too long to be in its view.
    needs_buffer: bool,
}

/// `bytes` have the text that starts at `start` in `all`, of which they are the part at
/// `part_start`.
proof fn has_text_of_part(all: Seq<u8>, bytes: Seq<u8>, part_start: int, start: int, i: nat)
    requires
        is_part_at(all, bytes, part_start),
        0 <= start,
        start + 4 <= bytes.len(),
        text_start(all, i) == Some((part_start + start) as nat),
    ensures
        ({
            let end = start + 4 + number_of(bytes.subrange(start, start + 4));
            end <= bytes.len() ==> {
                &&& text_start(all, i + 1) == Some((part_start + end) as nat)
                &&& text_at(all, i) == Some(bytes.subrange(start + 4, end))
            }
        }),
{
    let at = part_start + start;
    assert(bytes.subrange(start, start + 4) =~= all.subrange(at, at + 4));
    let end = start + 4 + number_of(bytes.subrange(start, start + 4));
    if end <= bytes.len() {
        assert(text_end(all, at as nat) == Some((part_start + end) as nat));
        assert(bytes.subrange(start + 4, end) =~= all.subrange(at + 4, part_start + end));
    }
}

/// Reads the texts for `read_texts` that are completely in `bytes`, which are the part of `all` at
/// `part_start`. The column has them as the buffer with this number, or can get them as that.
fn read_texts_in_buffer(
    bytes: &[u8],
    start: usize,
    places: &mut [u128],
    buffer: u32,
    all: Ghost<Seq<u8>>,
    part_start: Ghost<int>,
    first: Ghost<int>,
    buffers: Ghost<Seq<Seq<u8>>>,
) -> (result: Result<TextsRead, UnaryError>)
    requires
        0 <= first@,
        start <= bytes.len(),
        is_part_at(all@, bytes@, part_start@),
        text_start(all@, first@ as nat) == Some((part_start@ + start) as nat),
        can_be_buffer(buffers@, buffer as int, bytes@),
    ensures
        final(places).len() == old(places).len(),
        result matches Ok(read) ==> {
            &&& read.count <= final(places).len()
            &&& start <= read.end <= bytes.len()
            &&& text_start(all@, (first@ + read.count) as nat) == Some(
                (part_start@ + read.end) as nat,
            )
            &&& forall|i: int|
                0 <= i < read.count ==> is_view_of(
                    #[trigger] final(places)[i],
                    text_at(all@, (first@ + i) as nat),
                    with_buffer(buffers@, buffer as int, bytes@, read.needs_buffer),
                )
        },
{
    if bytes.len() > u32::MAX as usize {
        return Err(create_error("a page has more bytes than a column can have in a buffer"));
    }
    let mut next = start;
    let mut needs_buffer = false;
    let ghost all_buffers = with_buffer(buffers@, buffer as int, bytes@, true);
    let len = places.len();
    let mut done = 0;
    while done < len
        invariant
            0 <= first@,
            done <= len == places.len() == old(places).len(),
            bytes.len() <= u32::MAX,
            start <= next <= bytes.len(),
            is_part_at(all@, bytes@, part_start@),
            text_start(all@, (first@ + done) as nat) == Some((part_start@ + next) as nat),
            can_be_buffer(buffers@, buffer as int, bytes@),
            all_buffers == with_buffer(buffers@, buffer as int, bytes@, true),
            forall|earlier: int|
                #![trigger places[earlier]]
                0 <= earlier < done ==> {
                    let text = text_at(all@, (first@ + earlier) as nat);
                    &&& is_view_of(places[earlier], text, all_buffers)
                    &&& needs_buffer || is_view_of(places[earlier], text, buffers@)
                },
        decreases len - done,
    {
        let end_of_block = if len - done < MANY_EMPTY {
            len
        } else {
            done + MANY_EMPTY
        };
        let start_of_block = next;
        for i in done..end_of_block
            invariant
                0 <= first@,
                end_of_block <= len == places.len() == old(places).len(),
                bytes.len() <= u32::MAX,
                start <= start_of_block <= next <= bytes.len(),
                is_part_at(all@, bytes@, part_start@),
                text_start(all@, (first@ + i) as nat) == Some((part_start@ + next) as nat),
                can_be_buffer(buffers@, buffer as int, bytes@),
                all_buffers == with_buffer(buffers@, buffer as int, bytes@, true),
                forall|earlier: int|
                    #![trigger places[earlier]]
                    0 <= earlier < i ==> {
                        let text = text_at(all@, (first@ + earlier) as nat);
                        &&& is_view_of(places[earlier], text, all_buffers)
                        &&& needs_buffer || is_view_of(places[earlier], text, buffers@)
                    },
        {
            if bytes.len() - next < 4 {
                return Ok(TextsRead { count: i, end: next, needs_buffer });
            }
            load_ahead(bytes, next);
            let len = read_u32(bytes, next);
            let start = next + 4;
            if bytes.len() - start < len as usize {
                return Ok(TextsRead { count: i, end: next, needs_buffer });
            }
            let end = start + len as usize;
            proof {
                has_text_of_part(all@, bytes@, part_start@, next as int, (first@ + i) as nat);
            }
            places[i] = create_view_of_any_length(bytes, start, len, buffer);
            if len > MOST_BYTES_IN_VIEW {
                needs_buffer = true;
            }
            next = end;
        }
        done = end_of_block;
        if next - start_of_block == 4 * MANY_EMPTY {
            let count = count_empty_texts(bytes, next, len - done);
            let ghost before = places@;
            let (_, rest) = places.split_at_mut(done);
            let (empty, _) = rest.split_at_mut(count);
            fill_places(empty, 0);
            proof {
                let next_text = (first@ + done) as nat;
                has_empty_texts(all@, bytes@, part_start@, next as int, next_text, count as nat);
                zero_is_an_empty_text(buffers@);
                zero_is_an_empty_text(all_buffers);
                assert forall|earlier: int|
                    #![trigger places[earlier]]
                    0 <= earlier < done + count implies {
                    let text = text_at(all@, (first@ + earlier) as nat);
                    &&& is_view_of(places[earlier], text, all_buffers)
                    &&& needs_buffer || is_view_of(places[earlier], text, buffers@)
                } by {
                    if earlier < done {
                        assert(places[earlier] == before[earlier]);
                    } else {
                        assert(places[earlier] == empty[earlier - done]);
                    }
                }
            }
            next += 4 * count;
            done += count;
        }
    }
    Ok(TextsRead { count: len, end: next, needs_buffer })
}

/// Reads the text at `i`, which starts at `start` and can be split over several buffers. Returns
/// its view and where the next one starts. The column gets a buffer with the text if it is a longer
/// one.
#[cold]
fn read_split_text(
    bytes: &SplitBytes,
    start: usize,
    buffers: &mut Vec<Bytes>,
    i: Ghost<int>,
) -> (result: Result<(u128, usize), UnaryError>)
    requires
        0 <= i@,
        start <= bytes.bytes().len(),
        text_start(bytes.bytes(), i@ as nat) == Some(start as nat),
    ensures
        result matches Ok((view, end)) ==> {
            let buffers_after = bytes_of_buffers(final(buffers)@);
            &&& text_start(bytes.bytes(), (i@ + 1) as nat) == Some(end as nat)
            &&& has_buffers_of(buffers_after, bytes_of_buffers(old(buffers)@))
            &&& is_view_of(view, text_at(bytes.bytes(), i@ as nat), buffers_after)
        },
{
    let (len, end) = read_split_len(bytes, start)?;
    let text = bytes.get(start + 4, len as usize)?;
    proof {
        assert(text_end(bytes.bytes(), start as nat) == Some(end as nat));
    }
    Ok((create_view_of_buffer(text, buffers)?, end))
}

/// Creates the view of a `text` that no buffer of the column has. If it is a longer one, the column
/// gets it as a buffer.
pub fn create_view_of_buffer(text: Bytes, buffers: &mut Vec<Bytes>) -> (result: Result<
    u128,
    UnaryError,
>)
    ensures
        result matches Ok(view) ==> {
            let buffers_after = bytes_of_buffers(final(buffers)@);
            &&& has_buffers_of(buffers_after, bytes_of_buffers(old(buffers)@))
            &&& is_view_of(view, Some(buffer_bytes(text)), buffers_after)
        },
{
    let ghost before = bytes_of_buffers(buffers@);
    let number = buffers.len();
    if number > u32::MAX as usize || text.len() > u32::MAX as usize {
        return Err(create_error("a column has more buffers than it can have"));
    }
    let len = text.len() as u32;
    let view = create_view(&text, 0, len, number as u32);
    proof {
        assert(buffer_bytes(text).subrange(0, len as int) =~= buffer_bytes(text));
        keeps_buffers(before);
        assert(before.push(buffer_bytes(text)).take(before.len() as int) =~= before);
    }
    if len > MOST_BYTES_IN_VIEW {
        buffers.push(text);
        proof {
            assert(bytes_of_buffers(buffers@) =~= before.push(buffer_bytes(text)));
        }
    }
    Ok(view)
}

/// Reads how long the text is that starts at `start`, and where it ends.
fn read_split_len(bytes: &SplitBytes, start: usize) -> (result: Result<(u32, usize), UnaryError>)
    requires
        start <= bytes.bytes().len(),
    ensures
        result matches Ok((len, end)) ==> {
            &&& start + 4 <= bytes.bytes().len()
            &&& len == number_of(bytes.bytes().subrange(start as int, start + 4))
            &&& end == start + 4 + len
        },
{
    let header = bytes.get(start, 4)?;
    let len = read_u32(&header, 0);
    proof {
        assert(buffer_bytes(header).subrange(0, 4) =~= buffer_bytes(header));
    }
    let end = add_to_position(start, 4 + len as usize)?;
    Ok((len, end))
}

fn add_to_position(position: usize, count: usize) -> (result: Result<usize, UnaryError>)
    ensures
        result matches Ok(sum) ==> sum == position + count,
{
    match position.checked_add(count) {
        Some(sum) => Ok(sum),
        None => Err(create_error("a page has more bytes than there can be")),
    }
}

/// Leaves out `count` texts, and returns where the one after them starts.
pub fn skip_texts(bytes: &SplitBytes, start: usize, count: usize, first: Ghost<int>) -> (result:
    Result<usize, UnaryError>)
    requires
        0 <= first@,
        text_start(bytes.bytes(), first@ as nat) == Some(start as nat),
    ensures
        result matches Ok(end) ==> text_start(bytes.bytes(), (first@ + count) as nat) == Some(
            end as nat,
        ),
{
    let ghost all = bytes.bytes();
    let mut next = start;
    let mut done = 0;
    while done < count
        invariant
            0 <= first@,
            all == bytes.bytes(),
            done <= count,
            text_start(all, (first@ + done) as nat) == Some(next as nat),
        decreases count - done, all.len() - next,
    {
        let Some((buffer, offset)) = bytes.find_buffer(next) else {
            return Err(create_error("a page has less texts than values"));
        };
        let (skipped, end) = skip_texts_in_buffer(
            buffer,
            offset,
            count - done,
            Ghost(all),
            Ghost(next - offset),
            Ghost(first@ + done),
        );
        next = add_to_position(next - offset, end)?;
        done += skipped;
        if done < count && end < buffer.len() {
            let (len, text_end) = read_split_len(bytes, next)?;
            // Fails if the page does not have all of it.
            bytes.get(next + 4, len as usize)?;
            next = text_end;
            done += 1;
        }
    }
    Ok(next)
}

/// Leaves out the texts that are completely in `bytes`, which are the part of `all` at
/// `part_start`. Returns how many these are, and where the next one starts.
fn skip_texts_in_buffer(
    bytes: &[u8],
    start: usize,
    most: usize,
    all: Ghost<Seq<u8>>,
    part_start: Ghost<int>,
    first: Ghost<int>,
) -> (skipped: (usize, usize))
    requires
        0 <= first@,
        start <= bytes.len(),
        is_part_at(all@, bytes@, part_start@),
        text_start(all@, first@ as nat) == Some((part_start@ + start) as nat),
    ensures
        skipped.0 <= most,
        start <= skipped.1 <= bytes.len(),
        text_start(all@, (first@ + skipped.0) as nat) == Some((part_start@ + skipped.1) as nat),
{
    let mut next = start;
    let mut done = 0;
    while done < most
        invariant
            0 <= first@,
            done <= most,
            start <= next <= bytes.len(),
            is_part_at(all@, bytes@, part_start@),
            text_start(all@, (first@ + done) as nat) == Some((part_start@ + next) as nat),
        decreases most - done,
    {
        let end_of_block = if most - done < MANY_EMPTY {
            most
        } else {
            done + MANY_EMPTY
        };
        let start_of_block = next;
        for i in done..end_of_block
            invariant
                0 <= first@,
                end_of_block <= most,
                start <= start_of_block <= next <= bytes.len(),
                is_part_at(all@, bytes@, part_start@),
                text_start(all@, (first@ + i) as nat) == Some((part_start@ + next) as nat),
        {
            if bytes.len() - next < 4 {
                return (i, next);
            }
            load_ahead(bytes, next);
            let len = read_u32(bytes, next) as usize;
            let start = next + 4;
            if bytes.len() - start < len {
                return (i, next);
            }
            proof {
                has_text_of_part(all@, bytes@, part_start@, next as int, (first@ + i) as nat);
            }
            next = start + len;
        }
        done = end_of_block;
        if next - start_of_block == 4 * MANY_EMPTY {
            let count = count_empty_texts(bytes, next, most - done);
            proof {
                let next_text = (first@ + done) as nat;
                has_empty_texts(all@, bytes@, part_start@, next as int, next_text, count as nat);
            }
            next += 4 * count;
            done += count;
        }
    }
    (most, next)
}

/// The same as `read_texts` for `bytes` that start with the lengths of all texts. These `lengths`
/// are those of the texts to read.
pub fn read_texts_after_lengths(
    bytes: &SplitBytes,
    lengths: &[u32],
    start: usize,
    places: &mut [u128],
    buffers: &mut Vec<Bytes>,
    first: Ghost<int>,
) -> (result: Result<usize, UnaryError>)
    requires
        lengths.len() == old(places).len(),
        are_lengths_from(bytes.bytes(), lengths@, first@),
        starts_after_lengths(bytes.bytes(), first@, start as int),
    ensures
        final(places).len() == old(places).len(),
        result matches Ok(end) ==> {
            let all = bytes.bytes();
            let buffers_after = bytes_of_buffers(final(buffers)@);
            &&& starts_after_lengths(all, first@ + final(places).len(), end as int)
            &&& has_buffers_of(buffers_after, bytes_of_buffers(old(buffers)@))
            &&& forall|i: int|
                0 <= i < final(places).len() ==> is_view_of(
                    #[trigger] final(places)[i],
                    text_after_lengths(all, (first@ + i) as nat),
                    buffers_after,
                )
        },
{
    let ghost all = bytes.bytes();
    let ghost first_buffers = bytes_of_buffers(buffers@);
    let len = places.len();
    let byte_count = bytes.count_bytes()?;
    let mut next = start;
    let mut done = 0;
    proof {
        keeps_buffers(first_buffers);
    }
    while done < len
        invariant
            all == bytes.bytes(),
            done <= len == places.len() == old(places).len(),
            byte_count == all.len(),
            len == lengths.len(),
            are_lengths_from(all, lengths@, first@),
            starts_after_lengths(all, first@ + done, next as int),
            has_buffers_of(bytes_of_buffers(buffers@), first_buffers),
            first_buffers == bytes_of_buffers(old(buffers)@),
            forall|i: int|
                0 <= i < done ==> is_view_of(
                    #[trigger] places[i],
                    text_after_lengths(all, (first@ + i) as nat),
                    bytes_of_buffers(buffers@),
                ),
        decreases len - done,
    {
        let ghost places_before = places@;
        let ghost buffers_before = bytes_of_buffers(buffers@);
        let ghost done_before = done;
        if let Some((buffer, offset)) = bytes.find_buffer(next) {
            let number = find_buffer_number(buffers, buffer)?;
            let (_, rest) = places.split_at_mut(done);
            let read = create_views_after_lengths(
                buffer,
                slice_subrange(lengths, done, len),
                offset,
                rest,
                number,
                Ghost(first@ + done),
                Ghost(all),
                Ghost(next - offset),
                Ghost(buffers_before),
            )?;
            if read.needs_buffer {
                add_buffer(buffers, number, buffer);
            }
            next = next - offset + read.end;
            done += read.count;
        }
        proof {
            let buffers = bytes_of_buffers(buffers@);
            keeps_buffers(buffers_before);
            has_buffers_of_all_before(buffers, buffers_before, first_buffers);
            assert forall|i: int| 0 <= i < done implies is_view_of(
                #[trigger] places[i],
                text_after_lengths(all, (first@ + i) as nat),
                buffers,
            ) by {
                if i < done_before {
                    assert(places[i] == places_before[i]);
                    a_text_stays(places[i], buffers_before, buffers);
                }
            }
        }
        if done < len {
            // The next text is split over several buffers, or it is an empty one at the end.
            let text_len = lengths[done] as usize;
            let text = bytes.get(next, text_len)?;
            let ghost places_before = places@;
            let ghost buffers_before = bytes_of_buffers(buffers@);
            places[done] = create_view_of_buffer(text, buffers)?;
            next += text_len;
            proof {
                let buffers = bytes_of_buffers(buffers@);
                has_buffers_of_all_before(buffers, buffers_before, first_buffers);
                assert forall|i: int| 0 <= i < done + 1 implies is_view_of(
                    #[trigger] places[i],
                    text_after_lengths(all, (first@ + i) as nat),
                    buffers,
                ) by {
                    if i < done {
                        assert(places[i] == places_before[i]);
                        a_text_stays(places[i], buffers_before, buffers);
                    }
                }
            }
            done += 1;
        }
    }
    Ok(next)
}

/// So many lengths are looked at to find out whether those of a page are mixed.
const LENGTHS_LOOKED_AT: usize = 256;

/// Whether more than one of eight texts is in its view, and more than one of eight is not. This
/// only looks at the first few.
fn have_mixed_lengths(lengths: &[u32]) -> bool {
    let count = if lengths.len() < LENGTHS_LOOKED_AT {
        lengths.len()
    } else {
        LENGTHS_LOOKED_AT
    };
    let mut longer_count = 0;
    for i in 0..count
        invariant
            count <= lengths.len(),
            longer_count <= i,
    {
        if lengths[i] > MOST_BYTES_IN_VIEW {
            longer_count += 1;
        }
    }
    let most_of_a_kind = count - count / 8;
    longer_count < most_of_a_kind && count - longer_count < most_of_a_kind
}

/// Creates the views for `read_texts_after_lengths` of the texts that are completely in `bytes`,
/// which are the part of `all` at `part_start`. The first one is at `start` of them.
fn create_views_after_lengths(
    bytes: &[u8],
    lengths: &[u32],
    start: usize,
    places: &mut [u128],
    buffer: u32,
    first: Ghost<int>,
    all: Ghost<Seq<u8>>,
    part_start: Ghost<int>,
    buffers: Ghost<Seq<Seq<u8>>>,
) -> (result: Result<TextsRead, UnaryError>)
    requires
        start <= bytes.len(),
        lengths.len() == old(places).len(),
        is_part_at(all@, bytes@, part_start@),
        are_lengths_from(all@, lengths@, first@),
        starts_after_lengths(all@, first@, part_start@ + start),
        can_be_buffer(buffers@, buffer as int, bytes@),
    ensures
        final(places).len() == old(places).len(),
        result matches Ok(read) ==> {
            &&& read.count <= final(places).len()
            &&& start <= read.end <= bytes.len()
            &&& starts_after_lengths(all@, first@ + read.count, part_start@ + read.end)
            &&& forall|i: int|
                0 <= i < read.count ==> is_view_of(
                    #[trigger] final(places)[i],
                    text_after_lengths(all@, (first@ + i) as nat),
                    with_buffer(buffers@, buffer as int, bytes@, read.needs_buffer),
                )
        },
{
    if have_mixed_lengths(lengths) {
        create_views_one_by_one::<true>(
            bytes,
            lengths,
            start,
            places,
            buffer,
            first,
            all,
            part_start,
            buffers,
        )
    } else {
        create_views_one_by_one::<false>(
            bytes,
            lengths,
            start,
            places,
            buffer,
            first,
            all,
            part_start,
            buffers,
        )
    }
}

/// Does the same. This takes less time if `ARE_MIXED` is what `have_mixed_lengths` says.
fn create_views_one_by_one<const ARE_MIXED: bool>(
    bytes: &[u8],
    lengths: &[u32],
    start: usize,
    places: &mut [u128],
    buffer: u32,
    first: Ghost<int>,
    all: Ghost<Seq<u8>>,
    part_start: Ghost<int>,
    buffers: Ghost<Seq<Seq<u8>>>,
) -> (result: Result<TextsRead, UnaryError>)
    requires
        start <= bytes.len(),
        lengths.len() == old(places).len(),
        is_part_at(all@, bytes@, part_start@),
        are_lengths_from(all@, lengths@, first@),
        starts_after_lengths(all@, first@, part_start@ + start),
        can_be_buffer(buffers@, buffer as int, bytes@),
    ensures
        final(places).len() == old(places).len(),
        result matches Ok(read) ==> {
            &&& read.count <= final(places).len()
            &&& start <= read.end <= bytes.len()
            &&& starts_after_lengths(all@, first@ + read.count, part_start@ + read.end)
            &&& forall|i: int|
                0 <= i < read.count ==> is_view_of(
                    #[trigger] final(places)[i],
                    text_after_lengths(all@, (first@ + i) as nat),
                    with_buffer(buffers@, buffer as int, bytes@, read.needs_buffer),
                )
        },
{
    if bytes.len() > u32::MAX as usize {
        return Err(create_error("a page has more bytes than a column can have in a buffer"));
    }
    let mut next = start;
    let mut needs_buffer = false;
    let ghost all_buffers = with_buffer(buffers@, buffer as int, bytes@, true);
    let mut loaded = start;
    if PREFETCHES_MORE && TEXTS_AHEAD < places.len() {
        for i in 0..TEXTS_AHEAD
            invariant
                TEXTS_AHEAD < lengths.len(),
        {
            loaded = loaded.wrapping_add(lengths[i] as usize);
        }
    }
    for i in 0..places.len()
        invariant
            places.len() == old(places).len() == lengths.len(),
            are_lengths_from(all@, lengths@, first@),
            bytes.len() <= u32::MAX,
            start <= next <= bytes.len(),
            is_part_at(all@, bytes@, part_start@),
            starts_after_lengths(all@, first@ + i, part_start@ + next),
            can_be_buffer(buffers@, buffer as int, bytes@),
            all_buffers == with_buffer(buffers@, buffer as int, bytes@, true),
            forall|earlier: int|
                #![trigger places[earlier]]
                0 <= earlier < i ==> {
                    let text = text_after_lengths(all@, (first@ + earlier) as nat);
                    &&& is_view_of(places[earlier], text, all_buffers)
                    &&& needs_buffer || is_view_of(places[earlier], text, buffers@)
                },
    {
        if PREFETCHES_MORE && TEXTS_AHEAD < places.len() - i {
            prefetch(bytes, loaded);
            loaded = loaded.wrapping_add(lengths[i + TEXTS_AHEAD] as usize);
        }
        let len = lengths[i];
        if bytes.len() - next < len as usize {
            return Ok(TextsRead { count: i, end: next, needs_buffer });
        }
        proof {
            let at = part_start@ + next;
            assert(bytes@.subrange(next as int, next + len) =~= all@.subrange(at, at + len));
        }
        places[i] = if ARE_MIXED {
            create_view_of_any_length(bytes, next, len, buffer)
        } else {
            create_view(bytes, next, len, buffer)
        };
        if len > MOST_BYTES_IN_VIEW {
            needs_buffer = true;
        }
        next += len as usize;
    }
    Ok(TextsRead { count: places.len(), end: next, needs_buffer })
}

/// The same as `skip_texts` for `bytes` that start with the lengths of all texts. These `lengths`
/// are those of the texts to leave out.
pub fn skip_texts_after_lengths(
    bytes: &SplitBytes,
    lengths: &[u32],
    start: usize,
    first: Ghost<int>,
) -> (result: Result<usize, UnaryError>)
    requires
        are_lengths_from(bytes.bytes(), lengths@, first@),
        starts_after_lengths(bytes.bytes(), first@, start as int),
    ensures
        result matches Ok(end) ==> starts_after_lengths(
            bytes.bytes(),
            first@ + lengths.len(),
            end as int,
        ),
{
    if lengths.len() > u32::MAX as usize {
        return Err(create_error("more texts are left out at once than rows can be"));
    }
    let len = add_lengths(lengths, Ghost(bytes.bytes()), first);
    if len > (bytes.count_bytes()? - start) as u64 {
        return Err(create_error("a page ends before a text does"));
    }
    Ok(start + len as usize)
}

} // verus!
