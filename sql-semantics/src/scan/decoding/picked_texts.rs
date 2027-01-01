//! Reads the texts of selected rows from a page that has the lengths of all texts first. These say
//! where each text is, so it is not necessary to go to the texts of other rows.

#[cfg(verus_only)]
use crate::facts::row_bags::is_ascending;
use crate::pipeline::operator::create_error;
#[cfg(verus_only)]
use crate::pipeline::views::bytes_of_buffers;
use crate::pipeline::views::{MOST_BYTES_IN_VIEW, create_view};
use crate::scan::decoding::split_bytes::SplitBytes;
#[cfg(verus_only)]
use crate::scan::decoding::split_bytes::is_part_at;
use crate::scan::decoding::text_lengths::add_lengths;
#[cfg(verus_only)]
use crate::scan::decoding::text_lengths::{are_lengths_from, starts_after_lengths};
#[cfg(verus_only)]
use crate::scan::decoding::texts::{
    a_text_stays, can_be_buffer, has_buffers_of, has_buffers_of_all_before, is_view_of,
    keeps_buffers, with_buffer,
};
use crate::scan::decoding::texts::{add_buffer, create_view_of_buffer, find_buffer_number};
#[cfg(verus_only)]
use crate::scan::delta_encoding::text_after_lengths;
#[cfg(verus_only)]
use crate::scan::stored_pages::buffer_bytes;
use crate::simd::prefetch::prefetch;
use bytes::Bytes;
use dispatch::UnaryError;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

/// So many texts are loaded at once before their views are created. The processor waits less for
/// them than if it went from one to the next.
const TEXTS_AT_ONCE: usize = 64;

/// Whether at most three of four rows are picked, from the first to the last of `picked`. Going
/// from one to the next takes less time then than reading all rows and leaving out some.
pub fn are_few_picked(picked: &[u32]) -> bool
    requires
        0 < picked.len(),
        is_ascending(picked@),
{
    let row_count = (picked[picked.len() - 1] - picked[0]) as usize + 1;
    picked.len() <= row_count - row_count / 4
}

/// Where a text is in the bytes of its page.
#[derive(Clone, Copy)]
struct TextPlace {
    start: usize,
    len: u32,
}

impl TextPlace {
    spec fn end(self) -> int {
        self.start + self.len
    }

    spec fn text_in(self, bytes: Seq<u8>) -> Option<Seq<u8>> {
        if self.end() <= bytes.len() {
            Some(bytes.subrange(self.start as int, self.end()))
        } else {
            None
        }
    }
}

/// Which text the row at `picked[i]` has if the first of these rows has the one at `first`.
pub open spec fn picked_text(first: nat, picked: Seq<u32>, i: int) -> nat {
    (first + (picked[i] - picked[0])) as nat
}

/// Whether the texts are all there, and each of them starts after the ones before it.
spec fn are_places_in(texts: Seq<TextPlace>, bytes: Seq<u8>) -> bool {
    &&& forall|i: int| 0 <= i < texts.len() ==> (#[trigger] texts[i]).text_in(bytes) is Some
    &&& forall|i: int, j: int| 0 <= i < j < texts.len() ==> texts[i].end() <= texts[j].start
}

/// Creates the views of the texts for the rows at `picked`, where the first of them has the text at
/// `first`, for a column with these `buffers`. That text starts at `start`, and its length is the
/// first of `lengths`. Returns where the text after the last one starts. Fails if there are less
/// texts.
///
/// The column gets the buffers of `bytes` that have its longer texts. It only copies a text that
/// is split over several of them.
pub fn pick_texts_after_lengths(
    bytes: &SplitBytes,
    lengths: &[u32],
    start: usize,
    picked: &[u32],
    places: &mut [u128],
    buffers: &mut Vec<Bytes>,
    first: Ghost<nat>,
) -> (result: Result<usize, UnaryError>)
    requires
        are_lengths_from(bytes.bytes(), lengths@, first@ as int),
        starts_after_lengths(bytes.bytes(), first@ as int, start as int),
        0 < picked.len() == old(places).len(),
        is_ascending(picked@),
    ensures
        final(places).len() == old(places).len(),
        result matches Ok(end) ==> {
            let all = bytes.bytes();
            let buffers_after = bytes_of_buffers(final(buffers)@);
            let row_count = picked[picked.len() - 1] - picked[0] + 1;
            &&& starts_after_lengths(all, first@ + row_count, end as int)
            &&& has_buffers_of(buffers_after, bytes_of_buffers(old(buffers)@))
            &&& forall|i: int|
                0 <= i < final(places).len() ==> is_view_of(
                    #[trigger] final(places)[i],
                    text_after_lengths(all, picked_text(first@, picked@, i)),
                    buffers_after,
                )
        },
{
    let ghost all = bytes.bytes();
    let ghost first_buffers = bytes_of_buffers(buffers@);
    let len = picked.len();
    let byte_count = bytes.count_bytes()?;
    let mut texts = [TextPlace { start: 0, len: 0 };TEXTS_AT_ONCE];
    let mut next = start;
    let mut done = 0;
    proof {
        keeps_buffers(first_buffers);
    }
    while done < len
        invariant
            all == bytes.bytes(),
            byte_count == all.len(),
            done <= len == picked.len() == places.len() == old(places).len(),
            is_ascending(picked@),
            are_lengths_from(all, lengths@, first@ as int),
            starts_after_lengths(all, first@ + rows_before(picked@, done as int), next as int),
            has_buffers_of(bytes_of_buffers(buffers@), first_buffers),
            first_buffers == bytes_of_buffers(old(buffers)@),
            forall|i: int|
                0 <= i < done ==> is_view_of(
                    #[trigger] places[i],
                    text_after_lengths(all, picked_text(first@, picked@, i)),
                    bytes_of_buffers(buffers@),
                ),
        decreases len - done,
    {
        let count = if len - done < TEXTS_AT_ONCE {
            len - done
        } else {
            TEXTS_AT_ONCE
        };
        next = find_texts(
            lengths,
            picked,
            done,
            next,
            byte_count,
            &mut texts,
            count,
            Ghost(all),
            first,
        )?;
        let ghost earlier = places@;
        let ghost buffers_before = bytes_of_buffers(buffers@);
        let (_, rest) = places.split_at_mut(done);
        let (places_here, _) = rest.split_at_mut(count);
        let found = slice_subrange(texts.as_slice(), 0, count);
        proof {
            assert(found@ =~= texts@.take(count as int));
        }
        create_views(bytes, found, places_here, buffers)?;
        proof {
            let buffers = bytes_of_buffers(buffers@);
            has_buffers_of_all_before(buffers, buffers_before, first_buffers);
            assert forall|i: int| 0 <= i < done + count implies is_view_of(
                #[trigger] places[i],
                text_after_lengths(all, picked_text(first@, picked@, i)),
                buffers,
            ) by {
                if i < done {
                    assert(places[i] == earlier[i]);
                    a_text_stays(places[i], buffers_before, buffers);
                } else {
                    assert(places[i] == places_here[i - done]);
                    assert(found[i - done] == texts[i - done]);
                }
            }
        }
        done += count;
    }
    Ok(next)
}

/// How many rows there are before the one after `picked[done - 1]`, from the first of them on.
spec fn rows_before(picked: Seq<u32>, done: int) -> int {
    if done == 0 {
        0
    } else {
        picked[done - 1] - picked[0] + 1
    }
}

/// Finds the first `count` of `texts`, which are those for the rows from `picked[done]` on. The
/// text of the row after the one before them starts at `next`. Returns the same for the last of
/// them.
fn find_texts(
    lengths: &[u32],
    picked: &[u32],
    done: usize,
    next: usize,
    byte_count: usize,
    texts: &mut [TextPlace; TEXTS_AT_ONCE],
    count: usize,
    all: Ghost<Seq<u8>>,
    first: Ghost<nat>,
) -> (result: Result<usize, UnaryError>)
    requires
        byte_count == all@.len(),
        count <= TEXTS_AT_ONCE,
        done + count <= picked.len(),
        is_ascending(picked@),
        are_lengths_from(all@, lengths@, first@ as int),
        starts_after_lengths(all@, first@ + rows_before(picked@, done as int), next as int),
    ensures
        result matches Ok(end) ==> {
            &&& starts_after_lengths(all@, first@ + rows_before(picked@, done + count), end as int)
            &&& are_places_in(final(texts)@.take(count as int), all@)
            &&& forall|k: int|
                0 <= k < count ==> (#[trigger] final(texts)[k]).text_in(all@)
                    == text_after_lengths(all@, picked_text(first@, picked@, done + k))
        },
{
    let mut next = next;
    let mut passed = if done == 0 {
        0
    } else {
        proof {
            assert(done > 1 ==> picked[0] < picked[done - 1]);
        }
        (picked[done - 1] - picked[0]) as usize + 1
    };
    for i in 0..count
        invariant
            byte_count == all@.len(),
            count <= TEXTS_AT_ONCE,
            done + count <= picked.len(),
            is_ascending(picked@),
            passed == rows_before(picked@, done + i),
            are_lengths_from(all@, lengths@, first@ as int),
            starts_after_lengths(all@, first@ + passed, next as int),
            are_places_in(texts@.take(i as int), all@),
            i > 0 ==> texts[i - 1].end() == next,
            forall|k: int|
                0 <= k < i ==> (#[trigger] texts[k]).text_in(all@) == text_after_lengths(
                    all@,
                    picked_text(first@, picked@, done + k),
                ),
    {
        proof {
            assert(done + i > 0 ==> picked[0] <= picked[done + i - 1] < picked[done + i]);
        }
        let row = (picked[done + i] - picked[0]) as usize;
        let ghost before = texts@.take(i as int);
        let text = find_text(lengths, passed, row, next, byte_count, all, first)?;
        texts[i] = text;
        next = text.start + text.len as usize;
        passed = row + 1;
        proof {
            let after = texts@.take(i + 1);
            assert(after =~= before.push(text));
            assert forall|a: int, b: int| 0 <= a < b < after.len() implies after[a].end()
                <= after[b].start by {
                if a < i - 1 {
                    assert(before[a].end() <= before[i - 1].start);
                }
            }
        }
    }
    Ok(next)
}

/// Finds the text of the row at `row`, where the one of the row at `passed` starts at `next`. The
/// first of `lengths` is for the first row, which has the text at `first`.
#[inline(always)]
fn find_text(
    lengths: &[u32],
    passed: usize,
    row: usize,
    next: usize,
    byte_count: usize,
    all: Ghost<Seq<u8>>,
    first: Ghost<nat>,
) -> (result: Result<TextPlace, UnaryError>)
    requires
        byte_count == all@.len(),
        are_lengths_from(all@, lengths@, first@ as int),
        starts_after_lengths(all@, first@ + passed, next as int),
        passed <= row <= u32::MAX,
    ensures
        result matches Ok(text) ==> {
            &&& next <= text.start
            &&& text.text_in(all@) is Some
            &&& text.text_in(all@) == text_after_lengths(all@, (first@ + row) as nat)
            &&& starts_after_lengths(all@, first@ + row + 1, text.end())
        },
{
    if lengths.len() <= row {
        return Err(create_error("a page has less texts than values"));
    }
    let skipped_lengths = slice_subrange(lengths, passed, row);
    let skipped = add_lengths(skipped_lengths, all, Ghost(first@ + passed));
    let len = lengths[row];
    proof {
        assert((row - passed) * u32::MAX + u32::MAX <= u64::MAX) by (nonlinear_arith)
            requires
                row - passed <= u32::MAX,
        ;
    }
    if skipped + len as u64 > (byte_count - next) as u64 {
        return Err(create_error("a page ends before a text does"));
    }
    Ok(TextPlace { start: next + skipped as usize, len })
}

/// Creates the views of these texts, and adds the buffers that they need.
fn create_views(
    bytes: &SplitBytes,
    texts: &[TextPlace],
    places: &mut [u128],
    buffers: &mut Vec<Bytes>,
) -> (result: Result<(), UnaryError>)
    requires
        texts.len() == old(places).len(),
        are_places_in(texts@, bytes.bytes()),
    ensures
        final(places).len() == old(places).len(),
        result is Ok ==> {
            let buffers_after = bytes_of_buffers(final(buffers)@);
            &&& has_buffers_of(buffers_after, bytes_of_buffers(old(buffers)@))
            &&& forall|i: int|
                0 <= i < final(places).len() ==> is_view_of(
                    #[trigger] final(places)[i],
                    texts[i].text_in(bytes.bytes()),
                    buffers_after,
                )
        },
{
    let ghost all = bytes.bytes();
    let ghost first_buffers = bytes_of_buffers(buffers@);
    let len = texts.len();
    let mut done = 0;
    proof {
        keeps_buffers(first_buffers);
    }
    while done < len
        invariant
            all == bytes.bytes(),
            done <= len == texts.len() == places.len() == old(places).len(),
            are_places_in(texts@, all),
            has_buffers_of(bytes_of_buffers(buffers@), first_buffers),
            first_buffers == bytes_of_buffers(old(buffers)@),
            forall|i: int|
                0 <= i < done ==> is_view_of(
                    #[trigger] places[i],
                    texts[i].text_in(all),
                    bytes_of_buffers(buffers@),
                ),
        decreases len - done,
    {
        let ghost places_before = places@;
        let ghost buffers_before = bytes_of_buffers(buffers@);
        let mut count = 0;
        if let Some((buffer, offset)) = bytes.find_buffer(texts[done].start) {
            let number = find_buffer_number(buffers, buffer)?;
            let (_, rest) = places.split_at_mut(done);
            let texts_left = slice_subrange(texts, done, len);
            let (created, needs_buffer) = create_views_in_buffer(
                buffer,
                texts[done].start - offset,
                texts_left,
                rest,
                number,
                Ghost(all),
                Ghost(buffers_before),
            )?;
            if needs_buffer {
                add_buffer(buffers, number, buffer);
            }
            count = created;
            proof {
                keeps_buffers(buffers_before);
                assert forall|i: int| 0 <= i < count implies is_view_of(
                    #[trigger] rest[i],
                    texts[done + i].text_in(all),
                    bytes_of_buffers(buffers@),
                ) by {
                    assert(texts_left[i] == texts[done + i]);
                }
            }
        }
        if count == 0 {
            // It is split over several buffers, or it is an empty one at the end.
            let ghost buffers_here = bytes_of_buffers(buffers@);
            let TextPlace { start, len } = texts[done];
            let text = bytes.get(start, len as usize)?;
            places[done] = create_view_of_buffer(text, buffers)?;
            count = 1;
            proof {
                keeps_buffers(buffers_before);
                has_buffers_of_all_before(
                    bytes_of_buffers(buffers@),
                    buffers_here,
                    buffers_before,
                );
            }
        }
        proof {
            let buffers = bytes_of_buffers(buffers@);
            has_buffers_of_all_before(buffers, buffers_before, first_buffers);
            assert forall|i: int| 0 <= i < done + count implies is_view_of(
                #[trigger] places[i],
                texts[i].text_in(all),
                buffers,
            ) by {
                if i < done {
                    assert(places[i] == places_before[i]);
                    a_text_stays(places[i], buffers_before, buffers);
                }
            }
        }
        done += count;
    }
    Ok(())
}

/// Creates the views of the first texts, up to one that is not completely in `bytes`. These are the
/// part of `all` at `part_start`, and the column has them as the buffer with this number, or can
/// get them as that. Returns how many views it created, and whether one of them needs the buffer.
#[inline(always)]
fn create_views_in_buffer(
    bytes: &[u8],
    part_start: usize,
    texts: &[TextPlace],
    places: &mut [u128],
    buffer: u32,
    all: Ghost<Seq<u8>>,
    buffers: Ghost<Seq<Seq<u8>>>,
) -> (result: Result<(usize, bool), UnaryError>)
    requires
        texts.len() == old(places).len(),
        are_places_in(texts@, all@),
        texts.len() > 0 ==> part_start <= texts[0].start,
        is_part_at(all@, bytes@, part_start as int),
        can_be_buffer(buffers@, buffer as int, bytes@),
    ensures
        final(places).len() == old(places).len(),
        result matches Ok((count, needs_buffer)) ==> {
            &&& count <= texts.len()
            &&& forall|i: int|
                0 <= i < count ==> is_view_of(
                    #[trigger] final(places)[i],
                    texts[i].text_in(all@),
                    with_buffer(buffers@, buffer as int, bytes@, needs_buffer),
                )
        },
{
    if bytes.len() > u32::MAX as usize {
        return Err(create_error("a page has more bytes than a column can have in a buffer"));
    }
    let count = texts.len();
    for i in 0..count
        invariant
            count == texts.len(),
            are_places_in(texts@, all@),
            count > 0 ==> part_start <= texts[0].start,
    {
        prefetch(bytes, texts[i].start - part_start);
    }
    let mut needs_buffer = false;
    let ghost all_buffers = with_buffer(buffers@, buffer as int, bytes@, true);
    for i in 0..count
        invariant
            count == texts.len() == places.len() == old(places).len(),
            are_places_in(texts@, all@),
            count > 0 ==> part_start <= texts[0].start,
            bytes.len() <= u32::MAX,
            is_part_at(all@, bytes@, part_start as int),
            can_be_buffer(buffers@, buffer as int, bytes@),
            all_buffers == with_buffer(buffers@, buffer as int, bytes@, true),
            forall|earlier: int|
                #![trigger places[earlier]]
                0 <= earlier < i ==> {
                    let text = texts[earlier].text_in(all@);
                    &&& is_view_of(places[earlier], text, all_buffers)
                    &&& needs_buffer || is_view_of(places[earlier], text, buffers@)
                },
    {
        let TextPlace { start, len } = texts[i];
        let start = start - part_start;
        if start > bytes.len() || bytes.len() - start < len as usize {
            return Ok((i, needs_buffer));
        }
        proof {
            let at = part_start + start;
            assert(bytes@.subrange(start as int, start + len) =~= all@.subrange(at, at + len));
        }
        places[i] = create_view(bytes, start, len, buffer);
        if len > MOST_BYTES_IN_VIEW {
            needs_buffer = true;
        }
    }
    Ok((count, needs_buffer))
}

} // verus!
