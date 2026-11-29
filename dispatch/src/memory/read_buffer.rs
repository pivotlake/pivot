use crate::memory::{BUFFER_SIZE, WriteBuffer};
use crate::memory_ctx;
use std::ops::Deref;
use std::sync::atomic::Ordering;

/// Shared, immutable handle to a 2MB slot in the ring buffer. While held, the slot cannot be used
/// for writing (similar to a Read lock in a Rwlock)
///
/// The buffer can be used as `&[u8]` through `Deref`.
///
/// On drop, atomically decrements the slot's `used` count. When the last reader drops
/// (count reaches 0), the slot becomes available for reuse by the free pool.
pub struct ReadBuffer {
    /// Raw pointer to the start of this slot's 2MB region within the mmap'd ring.
    pub ptr: *const u8,
    /// Index of the slot in the ring.
    pub slot_idx: usize,
}

unsafe impl Send for ReadBuffer {}

unsafe impl Sync for ReadBuffer {}

impl ReadBuffer {
    /// Returns the ring slot index for this buffer.
    pub fn ring_idx(&self) -> usize {
        self.slot_idx
    }

    /// Returns the buffer contents as an immutable byte slice.
    pub fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr, BUFFER_SIZE) }
    }
}

impl AsRef<[u8]> for ReadBuffer {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl Deref for ReadBuffer {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

/// Decrements the slot's reader count. When the last `ReadBuffer` for a slot is dropped,
/// the count reaches 0 and the slot becomes reclaimable.
///
/// The decrement is `SeqCst`, for two reasons. It publishes what this reader wrote: the
/// compressed cache packs many tenants into a shared slot, and the filler writes that slot's
/// tenant list while holding a read pin. The evictor reads the list only after `try_write`
/// succeeds (`used == 0`), which then observes the filler's tenant writes - the publication
/// edge for shared state written by a reader and read by the next writer. See
/// `MemoryContext::evict`. And it is ordered with the count of the slot's entries, as the
/// clock's module doc describes.
///
/// The last reader also has the clock stop counting the slot as pinned. The
/// slot's owner is read before letting go, because once the count is zero
/// eviction may take the slot and release it from its cache at any moment.
///
/// The last reader of a cache's slot that no entry lies in has the cache give
/// the slot back to the free pool: nothing can ask for its bytes again, so
/// it would only lie there until the clock took it.
impl Drop for ReadBuffer {
    fn drop(&mut self) {
        let context = memory_ctx();
        let owner = context.clock().owner(self.slot_idx);
        let readers_before = context.ring().slots[self.slot_idx]
            .used
            .fetch_sub(1, Ordering::SeqCst);
        if readers_before != 1 {
            return;
        }
        context.clock().count_unpinned(self.slot_idx, owner);
        if let Some(cache) = owner
            && context.clock().count_entries(self.slot_idx) == 0
        {
            let cache = context.caches().cache(cache);
            cache.release_slot_if_emptied(self.slot_idx);
        }
    }
}

/// Converts a `WriteBuffer` into a `ReadBuffer`, transitioning the slot from
/// exclusive write mode to shared read mode.
///
/// The `WriteBuffer` is forgotten (its `Drop` is skipped) and the slot's `used`
/// count is set to 1 (one reader). The pointer is reused as-is - no copy occurs.
/// That reader is the slot's first, so the clock counts the slot as pinned.
///
/// The slot is also marked **not zeroed**: a buffer only becomes a `ReadBuffer`
/// once it has been (or is about to be) filled with data, so its `zeroed` flag
/// must no longer claim it holds zeros. Skipping this leaks a stale `zeroed=true`
/// onto a data-bearing slot; when that slot is later evicted and reused as a
/// "pre-zeroed" write buffer (e.g. a group-by hash table that relies on
/// `hash == 0` empty slots), the allocator trusts the flag, skips zeroing, and
/// hands out uninitialized memory - defeating the empty-slot sentinel and
/// sending the linear probe into an infinite loop.
impl From<WriteBuffer> for ReadBuffer {
    fn from(value: WriteBuffer) -> Self {
        let ptr = value.ptr;
        let slot_idx = value.slot_idx;
        std::mem::forget(value);
        // The slot stops being working memory here, without the drop that
        // would have let go of the pin of a budget it was charged to.
        crate::memory::BlockBudget::unpin_working_block(slot_idx);
        let ring = memory_ctx().ring();
        ring.set_slot_zeroed(slot_idx, false);
        ring.set_slot_used(slot_idx, 1, Ordering::Release);
        memory_ctx().clock().count_pinned(slot_idx);
        Self { ptr, slot_idx }
    }
}

#[cfg(test)]
mod tests {
    use super::ReadBuffer;
    use crate::memory::init_test_free_pool;
    use crate::memory_ctx;

    /// A slot that has been filled and handed out for reading must no longer
    /// claim to be zeroed - otherwise the next caller that re-acquires it as a
    /// "pre-zeroed" buffer (e.g. a group-by hash table relying on `hash == 0`
    /// empty slots) gets uninitialized memory.
    #[test]
    fn slot_is_not_marked_zeroed_after_becoming_a_read_buffer() {
        init_test_free_pool(1);
        memory_ctx().get_write_buffer(false).zero_out();
        let write = memory_ctx().get_write_buffer(true);
        let slot = write.slot_idx;
        assert!(write.zeroed, "precondition: started from a zeroed slot");

        drop(ReadBuffer::from(write));

        assert!(!memory_ctx().ring().try_write(slot).unwrap().zeroed);
    }
}
