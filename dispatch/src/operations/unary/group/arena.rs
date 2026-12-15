use crate::env::MAX_INLINE_STRING_VIEW;
use crate::memory::{BUFFER_SIZE, WriteBuffer, memory_ctx};
use crate::operations::unary::group::ArenaKey;
use arrow_buffer::Buffer;
use std::cell::UnsafeCell;
use std::collections::BTreeMap;
use std::ptr;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

/// Only allocated when a key exceeds a ring slot.
#[derive(Default)]
struct ExtraBuffers {
    /// Owned heap buffers, keyed by Arrow view buffer index.
    oversized: BTreeMap<u32, Buffer>,
    /// Pointers for indices beyond the fixed table, including later ring slots.
    overflow: BTreeMap<u32, *mut u8>,
}

/// Shared arena holding all string buffers across workers.
///
/// Buffer pointers are stored in a plain pointer array for zero-overhead resolution.
/// Safety: `next_idx` (atomic) guarantees each slot is written by exactly one thread.
/// Cross-thread visibility is ensured by the gather barrier between consume and merge phases.
pub struct SharedArena {
    /// Stable Arrow buffer indices let workers share views during merge.
    /// All ring-only workloads fit in this lock-free pointer table.
    ptrs: Box<[UnsafeCell<*mut u8>]>,
    next_idx: AtomicUsize,
    /// Owns WriteBuffers so ring memory stays alive until the arena is dropped.
    buffers: Mutex<Vec<WriteBuffer>>,
    /// Initialized only for queries with oversized keys.
    extra: OnceLock<Box<Mutex<ExtraBuffers>>>,
}

unsafe impl Send for SharedArena {}
unsafe impl Sync for SharedArena {}
impl std::panic::RefUnwindSafe for SharedArena {}

impl SharedArena {
    /// Size the pointer table for all ring slots.
    pub fn new(buffers: usize) -> Arc<Self> {
        // The pointer table must never move (`resolve` reads it lock-free), so
        // it is sized up front for every ring slot. Allocate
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
            next_idx: AtomicUsize::new(0),
            buffers: Mutex::new(Vec::new()),
            extra: OnceLock::new(),
        })
    }

    /// Allocate a new write buffer, register its pointer, and return it with its index.
    /// The caller owns the buffer for writing; call [`Self::return_buffer`] when done.
    pub fn take_buffer(&self) -> (WriteBuffer, u32) {
        let wb = memory_ctx().get_write_buffer(false);
        let index = self.register(wb.ptr);
        (wb, index)
    }

    fn register(&self, ptr: *mut u8) -> u32 {
        let index = self.next_idx.fetch_add(1, Ordering::Relaxed);
        let buffer_index = u32::try_from(index).expect("GROUP BY exhausted Arrow buffer indices");
        if let Some(slot) = self.ptrs.get(index) {
            // Each worker writes only the slot reserved by its fetch_add.
            unsafe { *slot.get() = ptr };
        } else {
            self.extra
                .get_or_init(Default::default)
                .lock()
                .unwrap()
                .overflow
                .insert(buffer_index, ptr);
        }
        buffer_index
    }

    fn store_oversized(&self, buffer: Buffer) -> u32 {
        let index = self.register(buffer.as_ptr().cast_mut());
        self.extra
            .get_or_init(Default::default)
            .lock()
            .unwrap()
            .oversized
            .insert(index, buffer);
        index
    }

    #[inline]
    fn buffer_ptr(&self, index: u32) -> *mut u8 {
        match self.ptrs.get(index as usize) {
            Some(slot) => unsafe { *slot.get() },
            None => self.overflow_ptr(index),
        }
    }

    #[cold]
    fn overflow_ptr(&self, index: u32) -> *mut u8 {
        self.extra.get().unwrap().lock().unwrap().overflow[&index]
    }

    /// Transfer ownership of a completed buffer back to the arena.
    pub fn return_buffer(&self, wb: WriteBuffer) {
        self.buffers.lock().unwrap().push(wb);
    }

    /// Resolve a non-inline key's buffer slice.
    #[inline]
    pub fn resolve(&self, buffer_index: u32, offset: u32, len: u32) -> &[u8] {
        let ptr = self.buffer_ptr(buffer_index);
        unsafe { std::slice::from_raw_parts(ptr.add(offset as usize), len as usize) }
    }

    /// Prefetch into L1 the cache line backing a non-inline key's bytes — a hint
    /// used by the row-key output decode to hide the scattered arena reads while
    /// it walks keys in (hash) slot order. A no-op hint, so the index/offset need
    /// only be valid, not currently mapped.
    #[inline(always)]
    pub fn prefetch(&self, buffer_index: u32, offset: u32) {
        let ptr = unsafe { self.buffer_ptr(buffer_index).add(offset as usize) };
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

    /// Preserve view indices after consumption. Only arenas with oversized
    /// keys need to consult the extra buffers.
    pub fn to_arrow_buffers(self: &Arc<Self>) -> Arc<[Buffer]> {
        let count = self.next_idx.load(Ordering::Acquire);
        if let Some(extra) = self.extra.get() {
            let extra = extra.lock().unwrap();
            return (0..count)
                .map(|index| {
                    if let Some(buffer) = extra.oversized.get(&(index as u32)) {
                        return buffer.clone();
                    }
                    let ptr = match self.ptrs.get(index) {
                        Some(slot) => unsafe { *slot.get() },
                        None => extra.overflow[&(index as u32)],
                    };
                    self.wrap_ring_buffer(ptr)
                })
                .collect();
        }
        self.ptrs[..count]
            .iter()
            .map(|slot| self.wrap_ring_buffer(unsafe { *slot.get() }))
            .collect()
    }

    fn wrap_ring_buffer(self: &Arc<Self>, ptr: *mut u8) -> Buffer {
        // The gather barrier ensures all slots are populated and the arena
        // keeps the ring storage alive for the lifetime of the Arrow buffer.
        unsafe {
            Buffer::from_custom_allocation(NonNull::new(ptr).unwrap(), BUFFER_SIZE, self.clone())
        }
    }
}

/// Per-worker write handle into the [`SharedArena`].
///
/// Each worker writes to its own active buffer without locking. When the buffer
/// fills, it is returned to the shared arena and a new one is taken.
pub struct WorkerArena {
    shared: Arc<SharedArena>,
    active_buffer: WriteBuffer,
    buffer_index: u32,
    cursor: usize,
}

impl WorkerArena {
    /// Create a new worker arena, taking a fresh buffer from the shared arena.
    pub fn new(shared: Arc<SharedArena>) -> Self {
        let (wb, idx) = shared.take_buffer();
        Self {
            shared,
            active_buffer: wb,
            buffer_index: idx,
            cursor: 0,
        }
    }

    /// Borrow the underlying shared arena (used for key comparison).
    pub fn shared(&self) -> &SharedArena {
        &self.shared
    }

    /// Take a fresh buffer from the shared arena when the current one is full.
    #[cold]
    fn add_buffer(&mut self) {
        let (new_wb, idx) = self.shared.take_buffer();
        let old = std::mem::replace(&mut self.active_buffer, new_wb);
        self.shared.return_buffer(old);
        self.buffer_index = idx;
        self.cursor = 0;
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

        if self.cursor + data.len() > BUFFER_SIZE {
            return self.push_slow(data);
        }
        self.copy_key(data)
    }

    /// A normal key needs a fresh ring slot. A larger key gets a dedicated
    /// Arrow buffer and leaves the worker's remaining space available.
    #[cold]
    fn push_slow(&mut self, data: &[u8]) -> ArenaKey {
        if data.len() <= BUFFER_SIZE {
            self.add_buffer();
            return self.copy_key(data);
        }
        assert!(
            u32::try_from(data.len()).is_ok(),
            "GROUP BY key exceeds Arrow view length"
        );
        let index = self.shared.store_oversized(Buffer::from_vec(data.to_vec()));
        ArenaKey::view(data, index, 0)
    }

    #[inline(always)]
    fn copy_key(&mut self, data: &[u8]) -> ArenaKey {
        // Both callers check that the entire key fits before copying.
        debug_assert!(self.cursor + data.len() <= BUFFER_SIZE);
        let offset = self.cursor;
        unsafe {
            ptr::copy_nonoverlapping(
                data.as_ptr(),
                self.active_buffer.as_mut_ptr().add(offset),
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
        let mut offset = self.cursor.next_multiple_of(align_of::<T>());
        if offset + size > BUFFER_SIZE {
            self.add_buffer();
            // A fresh buffer starts at its 2MB-aligned base, so offset 0 is
            // aligned for any cell type.
            offset = 0;
        }
        self.cursor = offset + size;
        unsafe { self.active_buffer.as_mut_ptr().add(offset) as *mut T }
    }

    /// Return the active buffer to the shared arena. Must be called before dropping.
    pub fn flush(self) {
        self.shared.return_buffer(self.active_buffer);
    }
}
