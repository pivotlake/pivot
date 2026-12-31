use crate::env::MAX_INLINE_STRING_VIEW;
use crate::memory::{
    BUFFER_SIZE, QueryScratchBlock, SCRATCH_BLOCK_BYTES_PER_ALLOCATOR, WriteBuffer, memory_ctx,
};
use crate::operations::unary::group::ArenaKey;
use arrow_buffer::Buffer;
use std::cell::UnsafeCell;
use std::ptr;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

/// Shared arena holding all string buffers across workers.
///
/// Buffer pointers are stored in a plain pointer array for zero-overhead resolution.
/// Safety: `next_idx` (atomic) guarantees each slot is written by exactly one thread.
/// Cross-thread visibility is ensured by the gather barrier between consume and merge phases.
pub struct SharedArena {
    /// We want to have all u128 views point to a centralized place shared by all workers;
    /// this allows us in merge time to simply copy the u128s as is when creating the record batch,
    /// instead of needing to recreate pointers (if we need to shuffle pointers around). We also want
    /// all `resolve` calls (get a pointer from a u128) to be lock-free.
    ///
    /// We therefore need a ptrs array *that is initialized in advance*, i.e., that it is never moved
    ptrs: Box<[UnsafeCell<*mut u8>]>,
    next_idx: AtomicU32,
    /// Owns WriteBuffers so ring memory stays alive until the arena is dropped.
    buffers: Mutex<Vec<WriteBuffer>>,
    /// The scratch blocks of the queries' workers that wrote into them through
    /// this arena, kept for as long as the arena is.
    scratch_block_buffers: Mutex<Vec<Arc<WriteBuffer>>>,
}

unsafe impl Send for SharedArena {}
unsafe impl Sync for SharedArena {}
impl std::panic::RefUnwindSafe for SharedArena {}

impl SharedArena {
    /// Create a new shared arena with space for up to `ring()` amount of write buffers.
    pub fn new(buffers: usize) -> Arc<Self> {
        // The pointer table must never move (`resolve` reads it lock-free), so
        // it is sized up front for the worst case: every ring slot. Allocate
        // it zeroed rather than writing nulls (a null pointer is the all-zero
        // pattern), so the OS backs its pages lazily: a typical query touches
        // only the first handful of entries, and eagerly writing close to a
        // megabyte of nulls per arena per query is a measurable fixed cost
        // on short queries.
        let ptrs: Box<[UnsafeCell<*mut u8>]> = if buffers == 0 {
            Box::new([])
        } else {
            let layout = std::alloc::Layout::array::<UnsafeCell<*mut u8>>(buffers).unwrap();
            unsafe {
                let raw = std::alloc::alloc_zeroed(layout);
                if raw.is_null() {
                    std::alloc::handle_alloc_error(layout);
                }
                Box::from_raw(std::ptr::slice_from_raw_parts_mut(
                    raw as *mut UnsafeCell<*mut u8>,
                    buffers,
                ))
            }
        };
        Arc::new(Self {
            ptrs,
            next_idx: AtomicU32::new(0),
            buffers: Mutex::new(Vec::new()),
            scratch_block_buffers: Mutex::new(Vec::new()),
        })
    }

    /// Allocate a new write buffer, register its pointer, and return it with its index.
    /// The caller owns the buffer for writing; call [`Self::return_buffer`] when done.
    pub fn take_buffer(&self) -> (WriteBuffer, u32) {
        let wb = memory_ctx().get_write_buffer(false);
        let idx = self.next_idx.fetch_add(1, Ordering::Relaxed);
        // Safety: fetch_add guarantees unique idx per caller; no two threads write the same slot.
        unsafe { *self.ptrs[idx as usize].get() = wb.ptr };
        (wb, idx)
    }

    /// Register a query's scratch block as one of this arena's buffers and
    /// return its index. The arena keeps the block for as long as it lives.
    pub fn register_scratch_block_buffer(&self, buffer: Arc<WriteBuffer>) -> u32 {
        let idx = self.next_idx.fetch_add(1, Ordering::Relaxed);
        // Safety: fetch_add guarantees unique idx per caller; no two threads write the same slot.
        unsafe { *self.ptrs[idx as usize].get() = buffer.ptr };
        self.scratch_block_buffers.lock().unwrap().push(buffer);
        idx
    }

    /// Transfer ownership of a completed buffer back to the arena.
    pub fn return_buffer(&self, wb: WriteBuffer) {
        self.buffers.lock().unwrap().push(wb);
    }

    /// Resolve a non-inline key's buffer slice.
    #[inline]
    pub fn resolve(&self, buffer_index: u32, offset: u32, len: u32) -> &[u8] {
        let ptr = unsafe { *self.ptrs[buffer_index as usize].get() };
        unsafe { std::slice::from_raw_parts(ptr.add(offset as usize), len as usize) }
    }

    /// Prefetch into L1 the cache line backing a non-inline key's bytes — a hint
    /// used by the row-key output decode to hide the scattered arena reads while
    /// it walks keys in (hash) slot order. A no-op hint, so the index/offset need
    /// only be valid, not currently mapped.
    #[inline(always)]
    pub fn prefetch(&self, buffer_index: u32, offset: u32) {
        let ptr = unsafe { (*self.ptrs[buffer_index as usize].get()).add(offset as usize) };
        #[cfg(target_arch = "x86_64")]
        unsafe {
            std::arch::x86_64::_mm_prefetch::<{ std::arch::x86_64::_MM_HINT_T0 }>(ptr as *const i8);
        }
        #[cfg(target_arch = "aarch64")]
        #[allow(clippy::pointers_in_nomem_asm_block)]
        unsafe {
            std::arch::asm!("prfm pldl1keep, [{0}]", in(reg) ptr, options(nomem, nostack, preserves_flags));
        }
        #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
        let _ = ptr;
    }

    /// Wrap every registered ring buffer as a shared `Arc<[Buffer]>` for zero-copy
    /// `StringViewArray` output. Each `Buffer` holds a clone of the owning
    /// `Arc<SharedArena>`, so the ring memory stays alive as long as any output
    /// array points into it. Valid once consume has finished and `next_idx` is final.
    pub fn to_arrow_buffers(self: &Arc<Self>) -> Arc<[Buffer]> {
        let count = self.next_idx.load(Ordering::Acquire) as usize;
        (0..count)
            .map(|i| {
                let ptr = unsafe { *self.ptrs[i].get() };
                // Each slot in `0..next_idx` is fully written by the time consume
                // finishes; a null here means this ran before a `take_buffer` that
                // reserved slot `i` stored its pointer (a caller-contract violation),
                // which `new_unchecked` would turn into silent UB.
                debug_assert!(
                    !ptr.is_null(),
                    "arena buffer {i} read before its pointer was stored"
                );
                unsafe {
                    Buffer::from_custom_allocation(
                        NonNull::new_unchecked(ptr),
                        BUFFER_SIZE,
                        self.clone(),
                    )
                }
            })
            .collect()
    }
}

/// How much of the query's scratch block a worker arena reserves at a time.
/// Reserving costs an atomic update, so a string is not reserved for alone.
const SCRATCH_BLOCK_CHUNK_BYTES: usize = 16 * 1024;

/// Alignment of every region a worker arena reserves in the scratch block,
/// so cells of any type can start at the region's first byte.
const SCRATCH_BLOCK_CHUNK_ALIGN: usize = 64;

/// Per-worker write handle into the [`SharedArena`].
///
/// A worker writes without locking. It starts in its query's scratch block,
/// reserving a region there at a time, and takes nothing until something is
/// written. Once it has had its share of the scratch block, or the block is
/// full, it writes into buffers of its own: when one fills, it is returned to
/// the shared arena and a new one is taken.
pub struct WorkerArena {
    shared: Arc<SharedArena>,
    /// The query's scratch block, until this arena moves to its own buffers.
    scratch_block: Option<Arc<QueryScratchBlock>>,
    scratch_block_bytes_taken: usize,
    /// The buffer of this arena's own that it is writing into, once it has
    /// left the scratch block.
    own_buffer: Option<WriteBuffer>,
    /// Start of the buffer being written into: the scratch block's or
    /// `own_buffer`'s. Null until the first write.
    write_buffer_start: *mut u8,
    buffer_index: u32,
    /// Offset in the buffer where the next bytes go.
    cursor: usize,
    /// Offset in the buffer where the bytes this arena may write end. Zero,
    /// below any cursor, until the first write, so that write makes room the
    /// same way a write past a full region does.
    writable_end: usize,
}

// Safety: `write_buffer_start` points into a ring buffer that the shared
// arena or `own_buffer` keeps alive, and only this arena writes through it.
unsafe impl Send for WorkerArena {}

impl WorkerArena {
    /// Create a new worker arena that starts in `scratch_block`. It takes
    /// memory when something is first written to it.
    pub fn new(shared: Arc<SharedArena>, scratch_block: Arc<QueryScratchBlock>) -> Self {
        Self {
            shared,
            scratch_block: Some(scratch_block),
            scratch_block_bytes_taken: 0,
            own_buffer: None,
            write_buffer_start: ptr::null_mut(),
            buffer_index: 0,
            cursor: 1,
            writable_end: 0,
        }
    }

    /// Borrow the underlying shared arena (used for key comparison).
    pub fn shared(&self) -> &SharedArena {
        &self.shared
    }

    /// Point the cursor at `bytes` writable bytes: the next region of the
    /// scratch block while this arena may still take from it, a fresh buffer
    /// of its own otherwise. The cursor is then aligned for any cell type.
    #[cold]
    fn make_room(&mut self, bytes: usize) {
        if let Some(scratch_block) = &self.scratch_block {
            let region_bytes = bytes.max(SCRATCH_BLOCK_CHUNK_BYTES);
            let is_within_own_share =
                self.scratch_block_bytes_taken + region_bytes <= SCRATCH_BLOCK_BYTES_PER_ALLOCATOR;
            let reserved_at = is_within_own_share
                .then(|| scratch_block.reserve(region_bytes, SCRATCH_BLOCK_CHUNK_ALIGN))
                .flatten();
            if let Some(reserved_at) = reserved_at {
                if self.write_buffer_start.is_null() {
                    let buffer = scratch_block.share_buffer();
                    self.write_buffer_start = buffer.ptr;
                    self.buffer_index = self.shared.register_scratch_block_buffer(buffer);
                }
                self.scratch_block_bytes_taken += region_bytes;
                self.cursor = reserved_at;
                self.writable_end = reserved_at + region_bytes;
                return;
            }
            self.scratch_block = None;
        }
        let (new_buffer, idx) = self.shared.take_buffer();
        self.write_buffer_start = new_buffer.ptr;
        if let Some(full_buffer) = self.own_buffer.replace(new_buffer) {
            self.shared.return_buffer(full_buffer);
        }
        self.buffer_index = idx;
        self.cursor = 0;
        self.writable_end = BUFFER_SIZE;
    }

    /// Push a string into the arena and return its ArenaKey (inline or view).
    #[inline]
    pub fn push(&mut self, s: &str) -> ArenaKey {
        self.push_bytes(s.as_bytes())
    }

    /// Push arbitrary bytes into the arena and return their ArenaKey (inline or
    /// view). The bytes need not be valid UTF-8 — an `ArenaKey`/StringView is
    /// just length-prefixed bytes — so the row-encoded composite key uses this
    /// to store a packed key tuple.
    #[inline]
    pub fn push_bytes(&mut self, data: &[u8]) -> ArenaKey {
        if data.len() <= MAX_INLINE_STRING_VIEW {
            return ArenaKey::inline(data);
        }

        if self.cursor + data.len() > self.writable_end {
            self.make_room(data.len());
        }

        let offset = self.cursor;
        unsafe {
            ptr::copy_nonoverlapping(
                data.as_ptr(),
                self.write_buffer_start.add(offset),
                data.len(),
            );
        }
        self.cursor += data.len();

        ArenaKey::view(data, self.buffer_index, offset as u32)
    }

    /// Allocates an uninitialized, naturally aligned cell block.
    ///
    /// The returned address remains stable for the shared arena's lifetime.
    #[inline]
    pub fn alloc_cells<T>(&mut self, count: usize) -> *mut T {
        let size = count * size_of::<T>();
        debug_assert!(size <= BUFFER_SIZE, "cell block exceeds one arena buffer");
        debug_assert!(align_of::<T>() <= SCRATCH_BLOCK_CHUNK_ALIGN);
        let mut offset = self.cursor.next_multiple_of(align_of::<T>());
        if offset + size > self.writable_end {
            self.make_room(size);
            // Room starts at a multiple of the chunk alignment from the
            // buffer's 2MB-aligned base, which is aligned for any cell type.
            offset = self.cursor;
        }
        self.cursor = offset + size;
        unsafe { self.write_buffer_start.add(offset) as *mut T }
    }

    /// Return the buffer of its own this arena is writing into to the shared
    /// arena. Must be called before dropping.
    pub fn flush(self) {
        if let Some(own_buffer) = self.own_buffer {
            self.shared.return_buffer(own_buffer);
        }
    }
}
