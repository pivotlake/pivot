//! Goes through a page that has the lengths of all its texts first. It reads some of these lengths,
//! and then the texts that have them.

use super::picked_positions::count_rows_before;
#[cfg(verus_only)]
use super::selected_rows::positions_are_apart;
#[cfg(verus_only)]
use crate::facts::row_bags::is_ascending;
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::pipeline::views::bytes_of_buffers;
use crate::scan::decoding::picked_texts::pick_texts_after_lengths;
#[cfg(verus_only)]
use crate::scan::decoding::picked_texts::picked_text;
use crate::scan::decoding::pieces::BytesToRead;
use crate::scan::decoding::split_bytes::SplitBytes;
use crate::scan::decoding::text_lengths::TextLengths;
#[cfg(verus_only)]
use crate::scan::decoding::text_lengths::starts_after_lengths;
#[cfg(verus_only)]
use crate::scan::decoding::texts::{
    a_text_stays, has_buffers_of, has_buffers_of_all_before, is_view_of, keeps_buffers,
};
use crate::scan::decoding::texts::{read_texts_after_lengths, skip_texts_after_lengths};
#[cfg(verus_only)]
use crate::scan::delta_encoding::text_after_lengths;
use bytes::Bytes;
use dispatch::UnaryError;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

/// Where the next text of the page is.
pub struct TextsAfterLengths {
    lengths: TextLengths,
    /// Where it starts.
    start: usize,
}

impl TextsAfterLengths {
    /// Whether the text at `next` is the next one of these `bytes`.
    pub closed spec fn is_at(&self, bytes: Seq<u8>, next: int) -> bool {
        &&& self.lengths.is_in(bytes, next)
        &&& starts_after_lengths(bytes, next, self.start as int)
    }

    /// Starts with the first text. Fails if there are more than `most`.
    pub fn new(allocator: &mut SlabAllocator, bytes: &SplitBytes, most: usize) -> (result: Result<
        Self,
        UnaryError,
    >)
        ensures
            result matches Ok(texts) ==> texts.is_at(bytes.bytes(), 0),
    {
        let (lengths, start) = TextLengths::new(allocator, BytesToRead::Split(bytes), most)?;
        Ok(TextsAfterLengths { lengths, start })
    }

    /// Leaves out the next `count` texts, from the one at `first` on.
    pub fn skip(&mut self, bytes: &SplitBytes, first: usize, count: usize) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            old(self).is_at(bytes.bytes(), first as int),
            first + count <= usize::MAX,
        ensures
            result is Ok ==> final(self).is_at(bytes.bytes(), first + count),
    {
        let mut done = 0;
        while done < count
            invariant
                done <= count,
                first + count <= usize::MAX,
                self.is_at(bytes.bytes(), first + done),
            decreases count - done,
        {
            let next = first + done;
            let lengths = self.lengths.get_from(BytesToRead::Split(bytes), next)?;
            let count_here = if lengths.len() < count - done {
                lengths.len()
            } else {
                count - done
            };
            let lengths = slice_subrange(lengths, 0, count_here);
            self.start = skip_texts_after_lengths(bytes, lengths, self.start, Ghost(next as int))?;
            done += count_here;
        }
        Ok(())
    }

    /// Creates the views of the next texts, one for each of the `places`, for a column with these
    /// `buffers`. It gets the buffers of the page that these texts need. The first of them is the
    /// one at `first`. Fails if there are less.
    pub fn read(
        &mut self,
        bytes: &SplitBytes,
        first: usize,
        places: &mut [u128],
        buffers: &mut Vec<Bytes>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_at(bytes.bytes(), first as int),
            first + old(places).len() <= usize::MAX,
        ensures
            final(places).len() == old(places).len(),
            result is Ok ==> {
                let buffers_after = bytes_of_buffers(final(buffers)@);
                &&& final(self).is_at(bytes.bytes(), first + final(places).len())
                &&& has_buffers_of(buffers_after, bytes_of_buffers(old(buffers)@))
                &&& forall|i: int|
                    0 <= i < final(places).len() ==> is_view_of(
                        #[trigger] final(places)[i],
                        text_after_lengths(bytes.bytes(), (first + i) as nat),
                        buffers_after,
                    )
            },
    {
        let ghost all = bytes.bytes();
        let ghost first_buffers = bytes_of_buffers(buffers@);
        let len = places.len();
        let mut done = 0;
        proof {
            keeps_buffers(first_buffers);
        }
        while done < len
            invariant
                all == bytes.bytes(),
                done <= len == places.len() == old(places).len(),
                first + len <= usize::MAX,
                self.is_at(all, first + done),
                has_buffers_of(bytes_of_buffers(buffers@), first_buffers),
                first_buffers == bytes_of_buffers(old(buffers)@),
                forall|i: int|
                    0 <= i < done ==> is_view_of(
                        #[trigger] places[i],
                        text_after_lengths(all, (first + i) as nat),
                        bytes_of_buffers(buffers@),
                    ),
            decreases len - done,
        {
            let next = first + done;
            let lengths = self.lengths.get_from(BytesToRead::Split(bytes), next)?;
            let count = if lengths.len() < len - done {
                lengths.len()
            } else {
                len - done
            };
            let lengths = slice_subrange(lengths, 0, count);
            let ghost earlier = places@;
            let ghost buffers_before = bytes_of_buffers(buffers@);
            let (_, rest) = places.split_at_mut(done);
            let (places_here, _) = rest.split_at_mut(count);
            self.start = read_texts_after_lengths(
                bytes,
                lengths,
                self.start,
                places_here,
                buffers,
                Ghost(next as int),
            )?;
            proof {
                let buffers = bytes_of_buffers(buffers@);
                has_buffers_of_all_before(buffers, buffers_before, first_buffers);
                assert forall|i: int| 0 <= i < done + count implies is_view_of(
                    #[trigger] places[i],
                    text_after_lengths(all, (first + i) as nat),
                    buffers,
                ) by {
                    if i < done {
                        assert(places[i] == earlier[i]);
                        a_text_stays(places[i], buffers_before, buffers);
                    } else {
                        assert(places[i] == places_here[i - done]);
                    }
                }
            }
            done += count;
        }
        Ok(())
    }

    /// The same for the rows at `picked`. The next text is that of the first of them, which is the
    /// one at `first` of the page.
    pub fn read_picked(
        &mut self,
        bytes: &SplitBytes,
        first: usize,
        picked: &[u32],
        places: &mut [u128],
        buffers: &mut Vec<Bytes>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_at(bytes.bytes(), first as int),
            0 < picked.len() == old(places).len(),
            is_ascending(picked@),
            first + (picked[picked.len() - 1] - picked[0]) < usize::MAX,
        ensures
            final(places).len() == old(places).len(),
            result is Ok ==> {
                let buffers_after = bytes_of_buffers(final(buffers)@);
                &&& final(self).is_at(
                    bytes.bytes(),
                    first + (picked[picked.len() - 1] - picked[0]) + 1,
                )
                &&& has_buffers_of(buffers_after, bytes_of_buffers(old(buffers)@))
                &&& forall|i: int|
                    0 <= i < final(places).len() ==> is_view_of(
                        #[trigger] final(places)[i],
                        text_after_lengths(
                            bytes.bytes(),
                            picked_text(first as nat, picked@, i),
                        ),
                        buffers_after,
                    )
            },
    {
        let ghost all = bytes.bytes();
        let ghost first_buffers = bytes_of_buffers(buffers@);
        let len = picked.len();
        let mut done = 0;
        // How many rows there are before the next text, from the first picked one on.
        let mut passed: usize = 0;
        proof {
            keeps_buffers(first_buffers);
        }
        while done < len
            invariant
                all == bytes.bytes(),
                done <= len == picked.len() == places.len() == old(places).len(),
                is_ascending(picked@),
                first + (picked[len - 1] - picked[0]) < usize::MAX,
                if done < len {
                    passed <= picked[done as int] - picked[0]
                } else {
                    passed == picked[len - 1] - picked[0] + 1
                },
                self.is_at(all, first + passed),
                has_buffers_of(bytes_of_buffers(buffers@), first_buffers),
                first_buffers == bytes_of_buffers(old(buffers)@),
                forall|i: int|
                    0 <= i < done ==> is_view_of(
                        #[trigger] places[i],
                        text_after_lengths(all, picked_text(first as nat, picked@, i)),
                        bytes_of_buffers(buffers@),
                    ),
            decreases len - done, u32::MAX - passed,
        {
            let ghost earlier = places@;
            let ghost buffers_before = bytes_of_buffers(buffers@);
            let (_, rest) = places.split_at_mut(done);
            let (count, passed_then) = self.read_some_picked(
                bytes,
                first,
                passed,
                picked,
                done,
                rest,
                buffers,
            )?;
            proof {
                let buffers = bytes_of_buffers(buffers@);
                has_buffers_of_all_before(buffers, buffers_before, first_buffers);
                assert forall|i: int| 0 <= i < done + count implies is_view_of(
                    #[trigger] places[i],
                    text_after_lengths(all, picked_text(first as nat, picked@, i)),
                    buffers,
                ) by {
                    if i < done {
                        assert(places[i] == earlier[i]);
                        a_text_stays(places[i], buffers_before, buffers);
                    } else {
                        assert(places[i] == rest[i - done]);
                    }
                }
            }
            passed = passed_then;
            done += count;
        }
        Ok(())
    }

    /// Does a part of what `read_picked` does, for the rows from `picked[done]` on, for which there
    /// are these `places`. The next text is that of the row after the first `passed` ones. Returns
    /// how many of the places got a view, and how many rows were passed then.
    fn read_some_picked(
        &mut self,
        bytes: &SplitBytes,
        first: usize,
        passed: usize,
        picked: &[u32],
        done: usize,
        places: &mut [u128],
        buffers: &mut Vec<Bytes>,
    ) -> (result: Result<(usize, usize), UnaryError>)
        requires
            old(self).is_at(bytes.bytes(), first + passed),
            done < picked.len() == done + old(places).len(),
            is_ascending(picked@),
            passed <= picked[done as int] - picked[0],
            first + (picked[picked.len() - 1] - picked[0]) < usize::MAX,
        ensures
            final(places).len() == old(places).len(),
            result matches Ok((count, passed_then)) ==> {
                let buffers_after = bytes_of_buffers(final(buffers)@);
                &&& count <= final(places).len()
                &&& final(self).is_at(bytes.bytes(), first + passed_then)
                &&& passed < passed_then
                &&& if done + count < picked.len() {
                    passed_then <= picked[done + count] - picked[0]
                } else {
                    passed_then == picked[picked.len() - 1] - picked[0] + 1
                }
                &&& has_buffers_of(buffers_after, bytes_of_buffers(old(buffers)@))
                &&& forall|i: int|
                    0 <= i < count ==> is_view_of(
                        #[trigger] final(places)[i],
                        text_after_lengths(
                            bytes.bytes(),
                            picked_text(first as nat, picked@, done + i),
                        ),
                        buffers_after,
                    )
            },
    {
        proof {
            positions_are_apart(picked@, 0, done as int);
            positions_are_apart(picked@, done as int, picked.len() - 1);
        }
        let next = first + passed;
        let lengths = self.lengths.get_from(BytesToRead::Split(bytes), next)?;
        let limit = passed + lengths.len();
        let count = count_rows_before(picked, done, limit);
        if count == 0 {
            self.start = skip_texts_after_lengths(bytes, lengths, self.start, Ghost(next as int))?;
            proof {
                keeps_buffers(bytes_of_buffers(buffers@));
            }
            return Ok((0, limit));
        }
        let skipped = (picked[done] - picked[0]) as usize - passed;
        proof {
            positions_are_apart(picked@, 0, done + count - 1);
            positions_are_apart(picked@, done as int, done + count - 1);
            positions_are_apart(picked@, done + count - 1, picked.len() - 1);
        }
        let skipped_lengths = slice_subrange(lengths, 0, skipped);
        let lengths = slice_subrange(lengths, skipped, lengths.len());
        let start = skip_texts_after_lengths(
            bytes,
            skipped_lengths,
            self.start,
            Ghost(next as int),
        )?;
        let picked_here = slice_subrange(picked, done, done + count);
        let (places_here, _) = places.split_at_mut(count);
        self.start = pick_texts_after_lengths(
            bytes,
            lengths,
            start,
            picked_here,
            places_here,
            buffers,
            Ghost((next + skipped) as nat),
        )?;
        proof {
            assert forall|i: int| 0 <= i < count implies is_view_of(
                #[trigger] places[i],
                text_after_lengths(
                    bytes.bytes(),
                    picked_text(first as nat, picked@, done + i),
                ),
                bytes_of_buffers(buffers@),
            ) by {
                positions_are_apart(picked@, done as int, done + i);
                assert(places[i] == places_here[i]);
                assert(picked_here[i] == picked[done + i]);
            }
        }
        Ok((count, (picked[done + (count - 1)] - picked[0]) as usize + 1))
    }
}

} // verus!
