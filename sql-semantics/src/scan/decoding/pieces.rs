//! Finds pieces of a page that are in one buffer, for a reader that goes through a page which can
//! be split over several. Only what is at the end of a buffer and at the start of the next one has
//! to be copied.

use crate::pipeline::operator::create_error;
use crate::scan::decoding::split_bytes::SplitBytes;
#[cfg(verus_only)]
use crate::scan::decoding::split_bytes::is_part_at;
#[cfg(verus_only)]
use crate::scan::stored_pages::buffer_bytes;
use bytes::Bytes;
use dispatch::UnaryError;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

/// The bytes that a reader goes through.
#[derive(Clone, Copy)]
pub enum BytesToRead<'a> {
    InOnePiece(&'a [u8]),
    Split(&'a SplitBytes),
}

impl<'a> BytesToRead<'a> {
    pub open spec fn bytes(self) -> Seq<u8> {
        match self {
            BytesToRead::InOnePiece(bytes) => bytes@,
            BytesToRead::Split(bytes) => bytes.bytes(),
        }
    }

    pub fn count_bytes(self) -> (result: Result<usize, UnaryError>)
        ensures
            result matches Ok(count) ==> count == self.bytes().len(),
    {
        match self {
            BytesToRead::InOnePiece(bytes) => Ok(bytes.len()),
            BytesToRead::Split(bytes) => bytes.count_bytes(),
        }
    }
}

/// How many more bytes are copied than a reader asked for. It can then read 8 bytes at once where
/// the last ones start.
const MORE_COPIED: usize = 8;

/// Some of the bytes, in the order that they have in the page.
pub struct Piece<'a> {
    place: PieceBytes<'a>,
    /// Where in the page the first one is.
    start: usize,
}

enum PieceBytes<'a> {
    InPlace(&'a [u8]),
    Copied(Bytes),
}

impl<'a> Piece<'a> {
    spec fn bytes(self) -> Seq<u8> {
        match self.place {
            PieceBytes::InPlace(bytes) => bytes@,
            PieceBytes::Copied(bytes) => buffer_bytes(bytes),
        }
    }

    pub closed spec fn is_of(self, all: Seq<u8>) -> bool {
        is_part_at(all, self.bytes(), self.start as int)
    }

    /// Where in the page its first byte is.
    pub closed spec fn first(self) -> int {
        self.start as int
    }

    pub closed spec fn end(self) -> int {
        self.start + self.bytes().len()
    }

    /// Whether it has the `count` bytes from `start` on.
    pub open spec fn has(self, start: int, count: int) -> bool {
        self.first() <= start && start + count <= self.end()
    }

    /// A piece without any bytes, to start with.
    #[inline(always)]
    pub fn create_empty() -> (piece: Self)
        ensures
            forall|all: Seq<u8>| #[trigger] piece.is_of(all),
    {
        let bytes: &'a [u8] = &[];
        let piece = Piece { place: PieceBytes::InPlace(bytes), start: 0 };
        proof {
            assert forall|all: Seq<u8>| #[trigger] piece.is_of(all) by {
                assert(all.subrange(0, 0) =~= bytes@);
            }
        }
        piece
    }

    #[inline(always)]
    fn count_bytes(&self) -> (count: usize)
        ensures
            count == self.bytes().len(),
    {
        match &self.place {
            PieceBytes::InPlace(bytes) => bytes.len(),
            PieceBytes::Copied(bytes) => bytes.len(),
        }
    }

    /// Goes to a piece with the `count` bytes from `start` on, if this one does not have them.
    /// Fails if there are less.
    #[inline(always)]
    pub fn go_to(&mut self, all: BytesToRead<'a>, start: usize, count: usize) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            old(self).is_of(all.bytes()),
            start <= all.bytes().len(),
        ensures
            result is Ok ==> {
                &&& final(self).is_of(all.bytes())
                &&& final(self).has(start as int, count as int)
            },
    {
        let len = self.count_bytes();
        if self.start <= start && start - self.start <= len && count <= len - (start - self.start) {
            return Ok(());
        }
        self.go_to_another(all, start, count)
    }

    /// The same for the bytes from `start` on, but not more than the next `most` of them. Returns
    /// how many it has at least.
    pub fn go_to_some(&mut self, all: BytesToRead<'a>, start: usize, most: usize) -> (result:
        Result<usize, UnaryError>)
        requires
            old(self).is_of(all.bytes()),
            start <= all.bytes().len(),
        ensures
            result matches Ok(count) ==> {
                &&& final(self).is_of(all.bytes())
                &&& final(self).has(start as int, count as int)
            },
    {
        let left = all.count_bytes()? - start;
        let count = if left < most {
            left
        } else {
            most
        };
        self.go_to(all, start, count)?;
        Ok(count)
    }

    /// Does what `go_to` does without looking at this piece. It does not return the other one, but
    /// writes it where it is needed, which takes less time than to copy it.
    #[inline(never)]
    fn go_to_another(&mut self, all: BytesToRead<'a>, start: usize, count: usize) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            start <= all.bytes().len(),
        ensures
            result is Ok ==> {
                &&& final(self).is_of(all.bytes())
                &&& final(self).has(start as int, count as int)
            },
    {
        let split = match all {
            BytesToRead::InOnePiece(bytes) => {
                if count > bytes.len() - start {
                    return Err(create_error("a page has less bytes than it should"));
                }
                proof {
                    assert(bytes@.subrange(0, bytes.len() as int) =~= bytes@);
                }
                *self = Piece { place: PieceBytes::InPlace(bytes), start: 0 };
                return Ok(());
            },
            BytesToRead::Split(split) => split,
        };
        if let Some((buffer, offset)) = split.find_buffer(start) {
            if count <= buffer.len() - offset {
                let bytes: &'a [u8] = buffer;
                *self = Piece { place: PieceBytes::InPlace(bytes), start: start - offset };
                return Ok(());
            }
        }
        let left = split.count_bytes()? - start;
        let copied = if left < MORE_COPIED || left - MORE_COPIED < count {
            left
        } else {
            count + MORE_COPIED
        };
        if copied < count {
            return Err(create_error("a page has less bytes than it should"));
        }
        *self = Piece { place: PieceBytes::Copied(split.get(start, copied)?), start };
        Ok(())
    }

    /// Its bytes from the one on that is at `start` in the page.
    #[inline(always)]
    pub fn get_from(&self, start: usize, all: Ghost<Seq<u8>>) -> (bytes: &[u8])
        requires
            self.is_of(all@),
            self.has(start as int, 0),
        ensures
            is_part_at(all@, bytes@, start as int),
            bytes.len() == self.end() - start,
    {
        let offset = start - self.start;
        let bytes: &[u8] = match &self.place {
            PieceBytes::InPlace(bytes) => bytes,
            PieceBytes::Copied(bytes) => bytes,
        };
        let rest = slice_subrange(bytes, offset, bytes.len());
        proof {
            assert(all@.subrange(start as int, start + rest.len()) =~= rest@);
        }
        rest
    }

    /// The same, but no bytes if this piece does not have that one.
    #[inline(always)]
    pub fn get_some_from(&self, start: usize, all: Ghost<Seq<u8>>) -> (bytes: &[u8])
        requires
            self.is_of(all@),
            start <= all@.len(),
        ensures
            is_part_at(all@, bytes@, start as int),
    {
        if start < self.start || start - self.start > self.count_bytes() {
            let bytes: &[u8] = &[];
            proof {
                assert(all@.subrange(start as int, start as int) =~= bytes@);
            }
            return bytes;
        }
        self.get_from(start, all)
    }
}

} // verus!
