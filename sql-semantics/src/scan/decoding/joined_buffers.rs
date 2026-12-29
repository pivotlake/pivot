//! Puts a page together that is split over several buffers.

use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::{SlabAllocator, create_slab_column};
#[cfg(verus_only)]
use crate::pipeline::ring_memory::{SlabValues, group_ring_memory};
use crate::scan::decoding::split_bytes::SplitBytes;
#[cfg(verus_only)]
use crate::scan::decoding::split_bytes::{
    first_buffers_have_first_bytes, joined_up_to, nothing_is_joined,
};
use crate::scan::stored_pages::create_buffer;
#[cfg(verus_only)]
use crate::scan::stored_pages::{buffer_bytes, joined};
use bytes::Bytes;
use dispatch::UnaryError;
use dispatch::memory::BUFFER_SIZE;
use vstd::prelude::*;

verus! {

broadcast use group_ring_memory;

/// Copies the bytes if there are several `buffers`.
pub fn join_buffers(allocator: &mut SlabAllocator, buffers: &[Bytes]) -> (result: Result<
    Bytes,
    UnaryError,
>)
    ensures
        result matches Ok(bytes) ==> buffer_bytes(bytes) == joined(buffers@),
{
    proof {
        nothing_is_joined();
        assert(buffers@.take(0) =~= Seq::empty());
    }
    if buffers.len() == 1 {
        proof {
            joined_up_to(buffers@, 0);
            assert(buffers@.take(1) =~= buffers@);
            assert(joined(buffers@) =~= buffer_bytes(buffers[0]));
        }
        return Ok(buffers[0].clone());
    }
    let mut len: usize = 0;
    for i in 0..buffers.len()
        invariant
            len == joined(buffers@.take(i as int)).len(),
    {
        proof {
            joined_up_to(buffers@, i as int);
        }
        let Some(longer) = len.checked_add(buffers[i].len()) else {
            return Err(create_error("a page has more bytes than there can be"));
        };
        len = longer;
    }
    proof {
        assert(buffers@.take(buffers.len() as int) =~= buffers@);
    }
    if len > BUFFER_SIZE {
        // A buffer of the ring does not have room for them.
        let bytes = SplitBytes::new(buffers, 0);
        return bytes.get(0, len);
    }
    let mut bytes = create_slab_column(allocator, len)?;
    for i in 0..buffers.len()
        invariant
            bytes.values() == joined(buffers@.take(i as int)),
            bytes.capacity() == joined(buffers@).len(),
    {
        proof {
            joined_up_to(buffers@, i as int);
            first_buffers_have_first_bytes(buffers@, i + 1);
        }
        bytes.spare_mut(buffers[i].len()).copy_from_slice(&buffers[i]);
    }
    Ok(create_buffer(bytes))
}

} // verus!
