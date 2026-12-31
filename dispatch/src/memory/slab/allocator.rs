use crate::memory::slab::slab_buffer::SlabBuffer;
use crate::memory::slab::{MultiSlabBuffer, Slab, SlabBacking};
use crate::memory::{BUFFER_SIZE, WriteBuffer, memory_ctx};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

/// How many bytes of its query's scratch block one allocator may take. An
/// allocator that needs more moves to buffers of its own, where it can reuse
/// the bytes of slabs that are gone, so one that keeps allocating (a hash
/// table that grows) does not use up the block for the query's others.
pub(crate) const SCRATCH_BLOCK_BYTES_PER_ALLOCATOR: usize = 768 * 1024;

/// One ring buffer that the allocators of one query share on one worker,
/// for data that is usually far smaller than a buffer: the hash table of a
/// group-by with a few groups, the rows of a small join build side.
///
/// An allocator created with [`SlabAllocator::new_in_scratch_block`] carves
/// its slabs from this buffer for as long as they fit, each one after the
/// last slab any of the query's allocators carved. The first allocation that
/// does not fit, or that takes the allocator past
/// [`SCRATCH_BLOCK_BYTES_PER_ALLOCATOR`], moves that allocator to buffers of
/// its own for good.
///
/// The buffer is taken from the pool when the first allocator is created,
/// and its bytes are handed out once only: several allocators hold it, so
/// none of them can tell when the slabs of the others are gone.
pub struct QueryScratchBlock {
    buffer: OnceLock<Arc<WriteBuffer>>,
    /// Byte offset of the next free region in the buffer.
    offset: AtomicUsize,
}

impl QueryScratchBlock {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self {
            buffer: OnceLock::new(),
            offset: AtomicUsize::new(0),
        }
    }

    pub(crate) fn share_buffer(&self) -> Arc<WriteBuffer> {
        self.buffer
            .get_or_init(|| Arc::new(memory_ctx().get_write_buffer(true)))
            .clone()
    }

    /// Set aside the next `bytes` bytes at an offset aligned to `align`, and
    /// return that offset, or `None` when the buffer has no such room left.
    pub(crate) fn reserve(&self, bytes: usize, align: usize) -> Option<usize> {
        let mut reserved_at = 0;
        self.offset
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |offset| {
                reserved_at = (offset + align - 1) & !(align - 1);
                (reserved_at + bytes <= BUFFER_SIZE).then_some(reserved_at + bytes)
            })
            .ok()
            .map(|_| reserved_at)
    }
}

/// Bump allocator that carves [`Slab`]s out of 2MB [`WriteBuffer`]s.
///
/// Maintains a "working buffer" and an offset into it. Each allocation bumps the offset
/// forward; when the current buffer doesn't have enough room, a fresh buffer is acquired
/// from the free pool.
///
/// Because all slabs carved from the same buffer share an `Arc<WriteBuffer>`, the buffer
/// is pinned until the last slab is dropped. To avoid pinning buffers longer than necessary,
/// use separate allocators for data with different lifetimes (e.g. one for short-lived scratch
/// buffers, another for output that lives until Arrow arrays are consumed).
///
/// Once every slab carved from the working buffer has been dropped, the next allocation starts
/// over at the buffer's beginning (see [`rewind_if_unshared`](Self::rewind_if_unshared)), so an
/// allocator whose slabs die young keeps reusing the same cache-resident bytes.
pub struct SlabAllocator {
    /// The current buffer we're bumping through.
    working_buffer: Arc<WriteBuffer>,
    /// Byte offset of the next free region in `working_buffer`.
    offset: usize,
    /// Whether the bytes from `offset` onwards are still zero. Starts as the buffer's own
    /// `zeroed` flag and is cleared by a rewind, which hands out bytes already written.
    working_buffer_zeroed: bool,
    /// Ring buffers this allocator has taken so far, the working one included.
    buffers_taken: usize,
    /// The NUMA node whose buffers this allocator takes, when that is not
    /// the calling worker's own node (see [`new_on_node`](Self::new_on_node)).
    other_node: Option<usize>,
    /// The query's scratch block, for as long as `working_buffer` is that
    /// block's buffer. Every allocation then reserves its bytes with the
    /// block first, since the query's other allocators carve from the same
    /// buffer, and `offset` is where the reserved bytes start.
    scratch_block: Option<Arc<QueryScratchBlock>>,
    /// Bytes this allocator has reserved in the scratch block so far.
    scratch_block_bytes_taken: usize,
}

impl SlabAllocator {
    /// Creates a new allocator with a fresh buffer from the free pool.
    /// If `zeroed` is true, prefers a pre-zeroed buffer.
    pub fn new(zeroed: bool) -> Self {
        let working_buffer = memory_ctx().get_write_buffer(zeroed);
        Self {
            working_buffer_zeroed: working_buffer.zeroed,
            working_buffer: Arc::new(working_buffer),
            offset: 0,
            buffers_taken: 1,
            other_node: None,
            scratch_block: None,
            scratch_block_bytes_taken: 0,
        }
    }

    /// Creates an allocator that starts in `scratch_block`, the buffer its
    /// query shares on this worker, and takes buffers of its own from the
    /// first allocation that does not fit there.
    pub fn new_in_scratch_block(scratch_block: Arc<QueryScratchBlock>) -> Self {
        let working_buffer = scratch_block.share_buffer();
        Self {
            working_buffer_zeroed: working_buffer.zeroed,
            working_buffer,
            offset: 0,
            buffers_taken: 0,
            other_node: None,
            scratch_block: Some(scratch_block),
            scratch_block_bytes_taken: 0,
        }
    }

    /// Creates an allocator whose slabs lie in the memory of `node`, a NUMA
    /// node other than the calling worker's, for data that the workers of
    /// that node will read.
    ///
    /// Each buffer is taken from that node: from the free pools of its
    /// workers, or from its caches when those pools are empty (see the
    /// memory context's `try_get_write_buffer_of_node`).
    /// A worker cannot make room on another node the way it can on its own,
    /// by asking operators for memory or waiting for spill writes. So when
    /// that node has neither a free buffer nor cached data to give up, the
    /// buffer comes from the calling worker's node, and the slabs carved
    /// from that buffer lie there.
    pub fn new_on_node(node: usize) -> Self {
        let working_buffer = Self::take_buffer(Some(node), false);
        Self {
            working_buffer_zeroed: working_buffer.zeroed,
            working_buffer: Arc::new(working_buffer),
            offset: 0,
            buffers_taken: 1,
            other_node: Some(node),
            scratch_block: None,
            scratch_block_bytes_taken: 0,
        }
    }

    /// Takes a buffer of `other_node` when one is named and that node has
    /// one to give, and of the calling worker's node otherwise.
    fn take_buffer(other_node: Option<usize>, zeroed: bool) -> WriteBuffer {
        other_node
            .and_then(|node| memory_ctx().try_get_write_buffer_of_node(node, zeroed))
            .unwrap_or_else(|| memory_ctx().get_write_buffer(zeroed))
    }

    /// Ring memory handed out through this allocator, counted in whole buffers:
    /// a slab pins its buffer for as long as it lives, so this is what the
    /// slabs still alive can hold at most.
    pub fn bytes_held(&self) -> usize {
        self.buffers_taken * BUFFER_SIZE
    }

    /// Bytes remaining in the current working buffer.
    ///
    /// Rounding the offset up to an alignment can move it past the end of the buffer. In
    /// that case there is no room left, so this returns zero. A plain subtraction would
    /// wrap around to a huge number instead, every "does it fit" check would pass, and the
    /// slab would be handed out from memory that belongs to the next ring slot.
    #[inline(always)]
    fn remaining_in_buffer(&self) -> usize {
        BUFFER_SIZE.saturating_sub(self.offset)
    }

    /// Carves a slab of `size` bytes from the current buffer without checking capacity.
    /// Zeroes the slab if `zeroed` is requested but the buffer wasn't pre-zeroed.
    fn get_slab_from_current_buffer(&mut self, size: usize, zeroed: bool) -> Slab {
        debug_assert!(size <= self.remaining_in_buffer());
        let mut slab = Slab::new(
            unsafe { self.working_buffer.ptr.add(self.offset) },
            size,
            SlabBacking::Working(self.working_buffer.clone()),
        );
        if zeroed && !self.working_buffer_zeroed {
            slab.zero_out();
        }

        self.offset += size;
        slab
    }

    /// Discards the remaining space in the current buffer and acquires a fresh one.
    fn advance_to_new_buffer(&mut self, zeroed: bool) {
        self.scratch_block = None;
        self.offset = 0;
        let working_buffer = Self::take_buffer(self.other_node, zeroed);
        self.working_buffer_zeroed = working_buffer.zeroed;
        self.working_buffer = Arc::new(working_buffer);
        self.buffers_taken += 1;
    }

    /// Restarts the bump pointer at the beginning of the working buffer when no slab carved
    /// from it is still alive.
    ///
    /// Without this, a steady stream of short-lived allocations (a batch built, consumed and
    /// dropped before the next one is built) walks through fresh ring memory: every line it
    /// touches is first read in for ownership and later written back to DRAM on eviction, though
    /// its contents died long before. Rewinding keeps such a stream on the same few
    /// cache-resident lines.
    ///
    /// A zeroed request against a buffer whose untouched tail is still zero keeps consuming that
    /// tail instead: rewinding there would trade zeroing already done for an inline memset.
    #[inline(always)]
    fn rewind_if_unshared(&mut self, zeroed: bool) {
        if self.offset == 0 || (zeroed && self.working_buffer_zeroed) {
            return;
        }
        // `get_mut` succeeds only while this allocator holds the sole reference, and its
        // Acquire orders every access made through a since-dropped slab (possibly on another
        // thread) before the reuse.
        if Arc::get_mut(&mut self.working_buffer).is_some() {
            self.offset = 0;
            self.working_buffer_zeroed = false;
        }
    }

    /// Moves `self.offset` to where the next allocation of `bytes` bytes starts: a multiple
    /// of `align`, with the whole allocation inside one buffer. Three steps, in this order:
    /// rewind to the start of the buffer if nothing else holds it, round the offset up to
    /// the alignment, and take a fresh buffer if the rounded offset leaves fewer than
    /// `bytes` bytes.
    ///
    /// Rounding is needed because a previous odd-sized allocation (e.g. `SlabBuffer<u8>`)
    /// leaves the offset misaligned for types with stricter requirements (e.g.
    /// `SlabBuffer<u128>` needs 16-byte alignment), which would be UB in
    /// `slice::from_raw_parts_mut`.
    ///
    /// Rounding must happen before the "does it fit" check, not after. The rounding uses up
    /// some bytes of the buffer, so a check done before it counts bytes that are no longer
    /// available. The allocation would then run past the end of the buffer: into a second
    /// slab that the caller does not expect, or, when the rounding itself goes past the
    /// end, into the next ring slot.
    fn advance_offset_for_allocation(&mut self, bytes: usize, align: usize, zeroed: bool) {
        debug_assert!(
            align.is_power_of_two(),
            "alignment {align} is not a power of two"
        );
        if let Some(scratch_block) = &self.scratch_block {
            let is_within_own_share =
                self.scratch_block_bytes_taken + bytes <= SCRATCH_BLOCK_BYTES_PER_ALLOCATOR;
            match is_within_own_share
                .then(|| scratch_block.reserve(bytes, align))
                .flatten()
            {
                Some(reserved_at) => {
                    self.offset = reserved_at;
                    self.scratch_block_bytes_taken += bytes;
                }
                None => self.advance_to_new_buffer(zeroed),
            }
            return;
        }
        self.rewind_if_unshared(zeroed);
        self.offset = (self.offset + align - 1) & !(align - 1);
        if self.remaining_in_buffer() < bytes {
            self.advance_to_new_buffer(zeroed);
        }
    }

    /// Allocates `size` bytes across one or more slabs, each at most 2MB.
    ///
    /// Returns the slabs in order — the caller is responsible for treating them as a
    /// contiguous logical buffer (see [`MultiSlabBuffer`]).
    ///
    /// Starts at the current offset as is. The caller positions it first with
    /// [`advance_offset_for_allocation`](Self::advance_offset_for_allocation).
    fn get_slabs_of_size(&mut self, size: usize, zeroed: bool) -> Vec<Slab> {
        let mut slabs = vec![];
        let mut remaining = size;
        while remaining > 0 {
            let slab_size = std::cmp::min(remaining, self.remaining_in_buffer());
            slabs.push(self.get_slab_from_current_buffer(slab_size, zeroed));
            remaining -= slab_size;
            if remaining > 0 && self.remaining_in_buffer() == 0 {
                self.advance_to_new_buffer(zeroed);
            }
        }
        slabs
    }

    /// Pack a byte range across ring buffers. When the length is a multiple
    /// of the alignment, every slab's address and length are aligned.
    pub fn get_aligned_slabs(&mut self, size: usize, align: usize) -> Vec<Slab> {
        // In the query's scratch block the whole size is reserved or none of
        // it: bytes past a reservation may be another allocator's.
        let bytes_needed_in_first_buffer = if self.scratch_block.is_some() {
            size.max(1)
        } else {
            1
        };
        self.advance_offset_for_allocation(bytes_needed_in_first_buffer, align, false);
        self.get_slabs_of_size(size, false)
    }

    /// Allocates a single slab of exactly `size` bytes.
    ///
    /// Panics if `size > BUFFER_SIZE` (2MB) — use
    /// [`create_multi_slab_buffer`](Self::create_multi_slab_buffer) for larger allocations.
    /// Advances to a new buffer if the current one doesn't have enough room.
    pub fn get_slab_of_size(&mut self, size: usize, zeroed: bool) -> Slab {
        self.get_aligned_slab(size, 1, zeroed)
    }

    /// Allocates one slab at an explicitly aligned address.
    ///
    /// `size` must fit in one backing buffer (panics otherwise).
    pub fn get_aligned_slab(&mut self, size: usize, align: usize, zeroed: bool) -> Slab {
        assert!(size <= BUFFER_SIZE, "Size was {:?}", size);
        self.advance_offset_for_allocation(size, align, zeroed);
        self.get_slab_from_current_buffer(size, zeroed)
    }

    /// Allocates a [`MultiSlabBuffer<T>`] that can hold `size` elements of type `T`.
    ///
    /// Always starts from a fresh buffer boundary so that `MultiSlabBuffer`'s bit-shift
    /// indexing works correctly (each slab is aligned to the start of a 2MB buffer).
    /// The resulting buffer is zeroed.
    ///
    /// Note: We did try playing with the idea of having a `start_offset` within the
    /// `MultiSlabBuffer`, but the extra addition was felt (~5% in some queries) since it appears
    /// in every single indexing operation.
    pub fn create_multi_slab_buffer<T>(&mut self, size: usize, zeroed: bool) -> MultiSlabBuffer<T> {
        // `MultiSlabBuffer` packs `elems_per_slab` elements into each slab (it does NOT treat
        // the slabs as one contiguous byte run — see its docs), so a single slab fits tightly
        // but anything larger takes one full 2MB slab per `elems_per_slab` elements. Sizing by
        // bytes alone would under-allocate by a slab once an element straddles the 2MB point.
        let elems_per_slab = BUFFER_SIZE / size_of::<T>();
        let bytes = if size <= elems_per_slab {
            size * size_of::<T>()
        } else {
            size.div_ceil(elems_per_slab) * BUFFER_SIZE
        };
        // For MultiSlabBuffer to work properly (with indexing), if the allocation doesn't fit
        // in the remaining space we must start a new buffer so each slab begins at offset 0.
        self.advance_offset_for_allocation(bytes, align_of::<T>(), zeroed);
        MultiSlabBuffer::new(self.get_slabs_of_size(bytes, zeroed))
    }

    /// Allocates zeroed slabs for `count` runtime-sized entries.
    ///
    /// Entries never cross slab boundaries. Multi-slab allocations begin at a
    /// buffer boundary so every entry can be addressed from its slab base.
    pub fn create_strided_slabs(&mut self, count: usize, stride: usize, align: usize) -> Vec<Slab> {
        let entries_per_slab = BUFFER_SIZE / stride;
        let bytes = if count <= entries_per_slab {
            count * stride
        } else {
            count.div_ceil(entries_per_slab) * BUFFER_SIZE
        };
        self.advance_offset_for_allocation(bytes, align, true);
        self.get_slabs_of_size(bytes, true)
    }

    /// Allocates a [`SlabBuffer<T>`] that can hold `size` elements of type `T`.
    ///
    /// The total byte size (`size * size_of::<T>()`) must be < 2MB since `SlabBuffer` is
    /// backed by a single slab. The slab starts at an address aligned for `T`.
    pub fn create_slab_buffer<T>(&mut self, size: usize, zeroed: bool) -> SlabBuffer<T> {
        let slab = self.get_aligned_slab(size * size_of::<T>(), align_of::<T>(), zeroed);
        SlabBuffer::new(slab)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::context::init_two_node_test_free_pool;
    use crate::memory::{BUFFER_SIZE, init_test_free_pool};

    #[test]
    fn returns_zeroed_slab() {
        init_test_free_pool(4);
        let mut alloc = SlabAllocator::new(true);

        let slab = alloc.get_slab_of_size(1024, true);

        let slice = unsafe { std::slice::from_raw_parts(slab.ptr, 1024) };
        assert!(slice.iter().all(|&b| b == 0));
    }

    #[test]
    fn carves_slabs_from_the_node_it_was_created_for_and_from_its_own_node_once_that_has_none() {
        // Node 0 holds slots 0 to 3 and node 1 slots 4 to 7.
        init_two_node_test_free_pool(4);
        memory_ctx().push_free_idx(1, false);
        memory_ctx().push_free_idx(6, false);
        let start_of_own_slot = memory_ctx().ring().try_write(1).unwrap().ptr;
        let start_of_other_nodes_slot = memory_ctx().ring().try_write(6).unwrap().ptr;

        let mut alloc = SlabAllocator::new_on_node(1);
        let from_other_node = alloc.get_slab_of_size(BUFFER_SIZE, false);
        let from_own_node = alloc.get_slab_of_size(64, false);

        assert_eq!(from_other_node.ptr, start_of_other_nodes_slot);
        assert_eq!(from_own_node.ptr, start_of_own_slot);
    }

    #[test]
    fn packs_small_slabs_in_same_buffer() {
        init_test_free_pool(4);
        let mut alloc = SlabAllocator::new(true);

        let a = alloc.get_slab_of_size(64, false);
        let b = alloc.get_slab_of_size(64, false);

        assert_eq!(unsafe { b.ptr.offset_from(a.ptr) }, 64);
    }

    #[test]
    fn advances_buffer_when_full() {
        init_test_free_pool(4);
        let mut alloc = SlabAllocator::new(true);

        let a = alloc.get_slab_of_size(BUFFER_SIZE - 1, false);
        let b = alloc.get_slab_of_size(64, false);

        let distance = (b.ptr as usize).abs_diff(a.ptr as usize);
        assert!(distance >= BUFFER_SIZE);
    }

    #[test]
    fn get_slabs_spans_multiple_buffers() {
        init_test_free_pool(4);
        let mut alloc = SlabAllocator::new(true);

        let slabs = alloc.get_slabs_of_size(BUFFER_SIZE + 1024, false);

        assert!(slabs.len() >= 2);
        let total: usize = slabs.iter().map(|s| s.size).sum();
        assert_eq!(total, BUFFER_SIZE + 1024);
    }

    #[test]
    fn reuses_space_once_every_slab_is_dropped() {
        init_test_free_pool(4);
        let mut alloc = SlabAllocator::new(false);
        let first = alloc.get_slab_of_size(1024, false);
        let first_ptr = first.ptr;
        drop(first);

        let second = alloc.get_slab_of_size(1024, false);

        assert_eq!(second.ptr, first_ptr);
    }

    #[test]
    fn keeps_space_of_a_live_slab() {
        init_test_free_pool(4);
        let mut alloc = SlabAllocator::new(false);
        let first = alloc.get_slab_of_size(1024, false);

        let second = alloc.get_slab_of_size(1024, false);

        assert_eq!(unsafe { second.ptr.offset_from(first.ptr) }, 1024);
    }

    #[test]
    fn strided_slabs_move_to_a_fresh_buffer_when_alignment_padding_eats_the_slack() {
        init_test_free_pool(4);
        let mut alloc = SlabAllocator::new(true);
        // Seven 24-byte entries need 168 bytes, not a multiple of the 16-byte
        // alignment. The filler leaves 172 bytes, enough before aligning the
        // offset and too little after, so the padding alone decides the fit.
        let _filler = alloc.get_slab_of_size(BUFFER_SIZE - 172, false);

        let slabs = alloc.create_strided_slabs(7, 24, 16);

        assert_eq!(
            slabs.len(),
            1,
            "a single-buffer table must not be split across buffers"
        );
        assert_eq!(slabs[0].size(), 168);
        assert_eq!(slabs[0].ptr as usize % 16, 0);
    }

    #[test]
    fn aligning_an_offset_past_the_buffer_end_moves_strided_slabs_to_a_fresh_buffer() {
        init_test_free_pool(4);
        let mut alloc = SlabAllocator::new(true);
        // Four bytes short of the end: rounding the offset up to 16 lands past it.
        let filler = alloc.get_slab_of_size(BUFFER_SIZE - 4, false);

        let slabs = alloc.create_strided_slabs(8, 32, 16);

        assert_eq!(slabs.len(), 1);
        assert_eq!(slabs[0].size(), 256);
        let filler_buffer = filler.ptr as usize..filler.ptr as usize + BUFFER_SIZE;
        let start = slabs[0].ptr as usize;
        assert!(
            !filler_buffer.contains(&start) && !filler_buffer.contains(&(start + 255)),
            "the slab must lie in another buffer, not past this one's end"
        );
    }

    #[test]
    fn aligning_an_offset_past_the_buffer_end_moves_a_slab_buffer_to_a_fresh_buffer() {
        init_test_free_pool(4);
        let mut alloc = SlabAllocator::new(true);
        let filler = alloc.get_slab_of_size(BUFFER_SIZE - 4, false);

        let buffer: SlabBuffer<u128> = alloc.create_slab_buffer(16, false);

        let filler_buffer = filler.ptr as usize..filler.ptr as usize + BUFFER_SIZE;
        let start = buffer.ptr_at_index(0) as usize;
        assert_eq!(start % 16, 0);
        assert!(
            !filler_buffer.contains(&start) && !filler_buffer.contains(&(start + 16 * 16 - 1)),
            "the slab must lie in another buffer, not past this one's end"
        );
    }

    #[test]
    fn strided_slabs_use_the_remaining_room_when_they_fit_after_alignment() {
        init_test_free_pool(4);
        let mut alloc = SlabAllocator::new(true);
        let filler = alloc.get_slab_of_size(BUFFER_SIZE - 4096 - 8, false);

        let slabs = alloc.create_strided_slabs(128, 32, 16);

        assert_eq!(slabs.len(), 1);
        assert_eq!(slabs[0].size(), 4096);
        assert_eq!(
            slabs[0].ptr as usize,
            filler.ptr as usize + BUFFER_SIZE - 4096,
            "an allocation that fits once aligned stays in the current buffer"
        );
    }

    #[test]
    fn zeroes_reused_space_for_a_zeroed_request() {
        init_test_free_pool(4);
        let mut alloc = SlabAllocator::new(false);
        let mut dirty = alloc.get_slab_of_size(1024, false);
        dirty.as_mut_slice().fill(0xFF);
        drop(dirty);
        alloc.get_slab_of_size(16, false);

        let zeroed = alloc.get_slab_of_size(1024, true);

        assert!(zeroed.as_slice().iter().all(|&b| b == 0));
    }
}
