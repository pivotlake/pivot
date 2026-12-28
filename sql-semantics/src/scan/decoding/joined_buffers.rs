//! Puts a page together that is split over several buffers.

use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::{SlabAllocator, create_slab_column};
#[cfg(verus_only)]
use crate::pipeline::ring_memory::{SlabValues, group_ring_memory};
#[cfg(verus_only)]
use crate::scan::stored_pages::{buffer_bytes, joined};
use bytes::Bytes;
use dispatch::UnaryError;
use dispatch::arrays::SlabColumn;
use vstd::prelude::*;

verus! {

broadcast use group_ring_memory;

/// All bytes of a page, one after the other.
pub enum JoinedBytes<'a> {
    /// They already are.
    InPlace(&'a [u8]),
    Copied(SlabColumn<u8>),
}

impl View for JoinedBytes<'_> {
    type V = Seq<u8>;

    open spec fn view(&self) -> Seq<u8> {
        match self {
            JoinedBytes::InPlace(bytes) => bytes@,
            JoinedBytes::Copied(bytes) => bytes.values(),
        }
    }
}

impl JoinedBytes<'_> {
    pub fn as_slice(&self) -> (bytes: &[u8])
        ensures
            bytes@ == self@,
    {
        match self {
            JoinedBytes::InPlace(bytes) => bytes,
            JoinedBytes::Copied(bytes) => bytes.as_slice(),
        }
    }
}

/// Copies the bytes if there are several `buffers`. Fails if they have more bytes than a buffer
/// of the ring then.
pub fn join_buffers<'a>(allocator: &mut SlabAllocator, buffers: &'a [Bytes]) -> (result: Result<
    JoinedBytes<'a>,
    UnaryError,
>)
    ensures
        result matches Ok(bytes) ==> bytes@ == joined(buffers@),
{
    if buffers.len() == 1 {
        proof {
            joined_with_next(buffers@, 0);
            assert(buffers@.take(1) =~= buffers@);
            assert(joined(buffers@) =~= buffer_bytes(buffers[0]));
        }
        return Ok(JoinedBytes::InPlace(&buffers[0]));
    }
    let mut len: usize = 0;
    for i in 0..buffers.len()
        invariant
            len == joined(buffers@.take(i as int)).len(),
    {
        proof {
            joined_with_next(buffers@, i as int);
        }
        let Some(longer) = len.checked_add(buffers[i].len()) else {
            return Err(create_error("a page has more bytes than there can be"));
        };
        len = longer;
    }
    let mut bytes = create_slab_column(allocator, len)?;
    proof {
        assert(buffers@.take(buffers.len() as int) =~= buffers@);
    }
    for i in 0..buffers.len()
        invariant
            bytes.values() == joined(buffers@.take(i as int)),
            bytes.capacity() == joined(buffers@).len(),
    {
        proof {
            joined_with_next(buffers@, i as int);
            joined_is_longer(buffers@, i + 1);
        }
        bytes.spare_mut(buffers[i].len()).copy_from_slice(&buffers[i]);
    }
    Ok(JoinedBytes::Copied(bytes))
}

proof fn joined_with_next(buffers: Seq<Bytes>, i: int)
    requires
        0 <= i < buffers.len(),
    ensures
        joined(buffers.take(0)) == Seq::<u8>::empty(),
        joined(buffers.take(i + 1)) == joined(buffers.take(i)) + buffer_bytes(buffers[i]),
{
    let bytes = |buffers: Seq<Bytes>|
        buffers.map_values(|buffer: Bytes| buffer_bytes(buffer));
    assert(bytes(buffers.take(i + 1)).drop_last() =~= bytes(buffers.take(i)));
    assert(bytes(buffers.take(0)) =~= Seq::empty());
}

/// The first `count` buffers do not have more bytes than all.
proof fn joined_is_longer(buffers: Seq<Bytes>, count: int)
    requires
        0 <= count <= buffers.len(),
    ensures
        joined(buffers.take(count)).len() <= joined(buffers).len(),
    decreases buffers.len() - count,
{
    if count < buffers.len() {
        joined_with_next(buffers, count);
        joined_is_longer(buffers, count + 1);
    } else {
        assert(buffers.take(count) =~= buffers);
    }
}

} // verus!
