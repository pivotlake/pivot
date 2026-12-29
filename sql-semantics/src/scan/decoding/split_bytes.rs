//! The bytes of a page, which can be split over several buffers of the ring.

use crate::pipeline::operator::create_error;
#[cfg(verus_only)]
use crate::scan::page_encoding::after;
#[cfg(verus_only)]
use crate::scan::stored_pages::{buffer_bytes, joined};
use crate::scan::stored_pages::{skip_in_buffer, slice_buffer};
use bytes::Bytes;
use dispatch::UnaryError;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

pub struct SplitBytes {
    buffers: Vec<Bytes>,
    /// How many bytes they have together. `None` if these are more than there can be.
    len: Option<usize>,
}

impl SplitBytes {
    #[verifier::type_invariant]
    spec fn has_len(self) -> bool {
        self.len matches Some(len) ==> len == joined(self.buffers@).len()
    }

    /// All of them, one buffer after the other.
    pub closed spec fn bytes(&self) -> Seq<u8> {
        joined(self.buffers@)
    }

    pub fn in_one_buffer(buffer: Bytes) -> (bytes: Self)
        ensures
            bytes.bytes() == buffer_bytes(buffer),
    {
        let mut buffers = Vec::new();
        proof {
            joined_with_next(buffers@, buffer);
            nothing_is_joined();
        }
        buffers.push(buffer);
        proof {
            assert(joined(buffers@) =~= buffer_bytes(buffer));
        }
        let len = Some(buffers[0].len());
        SplitBytes { buffers, len }
    }

    /// Those of all `buffers`, without the first `skipped` ones. This does not copy them.
    pub fn new(buffers: &[Bytes], skipped: usize) -> (bytes: Self)
        ensures
            bytes.bytes() == after(joined(buffers@), skipped as nat),
    {
        let mut kept: Vec<Bytes> = Vec::with_capacity(buffers.len());
        let mut left = skipped;
        proof {
            nothing_is_joined();
            assert(buffers@.take(0) =~= Seq::empty());
            assert(kept@ =~= Seq::empty());
            assert(after(Seq::<u8>::empty(), skipped as nat) =~= Seq::empty());
        }
        for i in 0..buffers.len()
            invariant
                joined(kept@) == after(joined(buffers@.take(i as int)), skipped as nat),
                left <= skipped,
                left == 0 || skipped - left == joined(buffers@.take(i as int)).len(),
                left == 0 ==> skipped <= joined(buffers@.take(i as int)).len(),
        {
            let buffer = &buffers[i];
            let len = buffer.len();
            let ghost before = joined(buffers@.take(i as int));
            let ghost kept_before = kept@;
            proof {
                joined_up_to(buffers@, i as int);
            }
            if left > len {
                left -= len;
                proof {
                    let all = before + buffer_bytes(*buffer);
                    assert(after(all, skipped as nat) =~= after(before, skipped as nat));
                }
            } else {
                let rest = skip_in_buffer(buffer, left);
                proof {
                    joined_with_next(kept_before, rest);
                    let all = before + buffer_bytes(*buffer);
                    assert(after(before, skipped as nat) + buffer_bytes(rest) =~= after(
                        all,
                        skipped as nat,
                    ));
                }
                kept.push(rest);
                left = 0;
            }
        }
        proof {
            assert(buffers@.take(buffers.len() as int) =~= buffers@);
        }
        let len = count_bytes_of(&kept);
        SplitBytes { buffers: kept, len }
    }

    /// Without the first `count` bytes.
    pub fn skip(&self, count: usize) -> (rest: Self)
        ensures
            rest.bytes() == after(self.bytes(), count as nat),
    {
        SplitBytes::new(self.buffers.as_slice(), count)
    }

    /// The buffer with all bytes. Fails if there are several.
    pub fn get_only_buffer(&self) -> (result: Result<&Bytes, UnaryError>)
        ensures
            result matches Ok(buffer) ==> buffer_bytes(*buffer) == self.bytes(),
    {
        if self.buffers.len() != 1 {
            return Err(create_error("the values of a page are not in one buffer"));
        }
        proof {
            let none = Seq::<Bytes>::empty();
            joined_with_next(none, self.buffers[0]);
            nothing_is_joined();
            assert(none.push(self.buffers[0]) =~= self.buffers@);
            assert(self.bytes() =~= buffer_bytes(self.buffers[0]));
        }
        Ok(&self.buffers[0])
    }

    pub fn count_bytes(&self) -> (result: Result<usize, UnaryError>)
        ensures
            result matches Ok(count) ==> count == self.bytes().len(),
    {
        proof {
            use_type_invariant(self);
        }
        match self.len {
            Some(len) => Ok(len),
            None => Err(create_error("a page has more bytes than there can be")),
        }
    }

    /// The buffer that has the byte at `position`, and where. `None` if there are less bytes.
    pub fn find_buffer(&self, position: usize) -> (found: Option<(&Bytes, usize)>)
        ensures
            match found {
                Some((buffer, offset)) => {
                    &&& offset < buffer_bytes(*buffer).len()
                    &&& offset <= position
                    &&& is_part_at(self.bytes(), buffer_bytes(*buffer), position - offset)
                },
                None => position >= self.bytes().len(),
            },
    {
        let mut offset = position;
        proof {
            nothing_is_joined();
            assert(self.buffers@.take(0) =~= Seq::empty());
        }
        for i in 0..self.buffers.len()
            invariant
                position == joined(self.buffers@.take(i as int)).len() + offset,
        {
            let buffer = &self.buffers[i];
            proof {
                joined_up_to(self.buffers@, i as int);
            }
            if offset < buffer.len() {
                proof {
                    a_buffer_is_a_part(self.buffers@, i as int);
                }
                return Some((buffer, offset));
            }
            offset -= buffer.len();
        }
        proof {
            assert(self.buffers@.take(self.buffers.len() as int) =~= self.buffers@);
        }
        None
    }

    /// The `count` bytes from `start` on. Copies them if they are in several buffers. Fails if
    /// there are less.
    pub fn get(&self, start: usize, count: usize) -> (result: Result<Bytes, UnaryError>)
        requires
            start <= self.bytes().len(),
        ensures
            result matches Ok(bytes) ==> {
                &&& start + count <= self.bytes().len()
                &&& buffer_bytes(bytes) == self.bytes().subrange(start as int, start + count)
            },
    {
        if let Some((buffer, offset)) = self.find_buffer(start) {
            if count <= buffer.len() - offset {
                let bytes = slice_buffer(buffer, offset, offset + count);
                proof {
                    assert(buffer_bytes(bytes) =~= self.bytes().subrange(
                        start as int,
                        start + count,
                    ));
                }
                return Ok(bytes);
            }
        }
        let mut copied: Vec<u8> = Vec::with_capacity(count);
        proof {
            assert(copied@ =~= self.bytes().subrange(start as int, start as int));
        }
        while copied.len() < count
            invariant
                copied.len() <= count,
                start + copied.len() <= self.bytes().len(),
                copied@ == self.bytes().subrange(start as int, start + copied.len()),
            decreases count - copied.len(),
        {
            let Some(position) = start.checked_add(copied.len()) else {
                return Err(create_error("a page has less bytes than it should"));
            };
            let Some((buffer, offset)) = self.find_buffer(position) else {
                return Err(create_error("a page has less bytes than it should"));
            };
            let bytes_left = count - copied.len();
            let end = if bytes_left < buffer.len() - offset {
                offset + bytes_left
            } else {
                buffer.len()
            };
            copied.extend_from_slice(slice_subrange(buffer, offset, end));
            proof {
                assert(copied@ =~= self.bytes().subrange(start as int, start + copied.len()));
            }
        }
        Ok(Bytes::from(copied))
    }
}

/// How many bytes `buffers` have together. `None` if these are more than there can be.
fn count_bytes_of(buffers: &Vec<Bytes>) -> (count: Option<usize>)
    ensures
        count matches Some(count) ==> count == joined(buffers@).len(),
{
    let mut count: usize = 0;
    proof {
        nothing_is_joined();
        assert(buffers@.take(0) =~= Seq::empty());
    }
    for i in 0..buffers.len()
        invariant
            count == joined(buffers@.take(i as int)).len(),
    {
        proof {
            joined_up_to(buffers@, i as int);
        }
        count = count.checked_add(buffers[i].len())?;
    }
    proof {
        assert(buffers@.take(buffers.len() as int) =~= buffers@);
    }
    Some(count)
}

/// Whether `part` are the bytes from `start` on.
pub open spec fn is_part_at(bytes: Seq<u8>, part: Seq<u8>, start: int) -> bool {
    &&& 0 <= start
    &&& start + part.len() <= bytes.len()
    &&& bytes.subrange(start, start + part.len()) == part
}

pub proof fn nothing_is_joined()
    ensures
        joined(Seq::empty()) == Seq::<u8>::empty(),
{
    assert(Seq::<Bytes>::empty().map_values(|buffer: Bytes| buffer_bytes(buffer)) =~= Seq::empty());
}

pub proof fn joined_with_next(buffers: Seq<Bytes>, next: Bytes)
    ensures
        joined(buffers.push(next)) == joined(buffers) + buffer_bytes(next),
{
    let bytes = |buffers: Seq<Bytes>|
        buffers.map_values(|buffer: Bytes| buffer_bytes(buffer));
    assert(bytes(buffers.push(next)).drop_last() =~= bytes(buffers));
}

/// The first `i + 1` buffers have the bytes of the one at `i` last.
pub proof fn joined_up_to(buffers: Seq<Bytes>, i: int)
    requires
        0 <= i < buffers.len(),
    ensures
        joined(buffers.take(i + 1)) == joined(buffers.take(i)) + buffer_bytes(buffers[i]),
{
    joined_with_next(buffers.take(i), buffers[i]);
    assert(buffers.take(i).push(buffers[i]) =~= buffers.take(i + 1));
}

/// The first `count` buffers have the first bytes.
pub proof fn first_buffers_have_first_bytes(buffers: Seq<Bytes>, count: int)
    requires
        0 <= count <= buffers.len(),
    ensures
        ({
            let first = joined(buffers.take(count));
            &&& first.len() <= joined(buffers).len()
            &&& joined(buffers).take(first.len() as int) == first
        }),
    decreases buffers.len() - count,
{
    let first = joined(buffers.take(count));
    if count < buffers.len() {
        joined_up_to(buffers, count);
        first_buffers_have_first_bytes(buffers, count + 1);
        assert(joined(buffers).take(first.len() as int) =~= joined(buffers.take(count + 1)).take(
            first.len() as int,
        ));
        assert(joined(buffers.take(count + 1)).take(first.len() as int) =~= first);
    } else {
        assert(buffers.take(count) =~= buffers);
        assert(first.take(first.len() as int) =~= first);
    }
}

proof fn a_buffer_is_a_part(buffers: Seq<Bytes>, i: int)
    requires
        0 <= i < buffers.len(),
    ensures
        is_part_at(
            joined(buffers),
            buffer_bytes(buffers[i]),
            joined(buffers.take(i)).len() as int,
        ),
{
    let start = joined(buffers.take(i)).len() as int;
    let part = buffer_bytes(buffers[i]);
    joined_up_to(buffers, i);
    first_buffers_have_first_bytes(buffers, i + 1);
    let first = joined(buffers.take(i + 1));
    assert(first.subrange(start, start + part.len()) =~= part);
    assert(joined(buffers).subrange(start, start + part.len()) =~= joined(buffers).take(
        first.len() as int,
    ).subrange(start, start + part.len()));
}

} // verus!
