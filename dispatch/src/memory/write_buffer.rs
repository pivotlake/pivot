use crate::memory::BUFFER_SIZE;
use crate::memory::block_budget::BlockBudget;
use crate::memory::context::memory_ctx;
use std::mem;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::Ordering;

/// Exclusive, mutable handle to a 2MB slot in the ring buffer.
///
/// Acquired via `Ring::try_write`, which atomically marks the slot as being written.
/// Only one `WriteBuffer` can exist per slot at a time — the ring's CAS on the `used`
/// field enforces this.
///
/// The buffer can be used as `&[u8]` / `&mut [u8]` through `Deref`/`DerefMut`.
///
/// When done writing, the buffer can either be:
/// - Dropped — returns the slot to the free pool as dirty (not zeroed).
/// - Converted into a [`super::ReadBuffer`] via `From` — transitions the slot from exclusive
///   write mode to shared read mode without releasing it.
/// - Consumed via [`zero_out`](Self::zero_out) — zeroes the memory and returns the slot
///   to the free pool as zeroed.
pub struct WriteBuffer {
    /// Raw pointer to the start of this slot's 2MB region within the mmap'd ring.
    pub ptr: *mut u8,
    /// Index of the slot in the ring.
    pub slot_idx: usize,
    /// Whether the memory was zeroed when this buffer was acquired.
    /// Callers can check this to skip redundant zeroing.
    pub zeroed: bool,
}

impl WriteBuffer {
    /// Returns the buffer contents as an immutable byte slice.
    pub fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr, BUFFER_SIZE) }
    }

    /// Returns the buffer contents as a mutable byte slice.
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.ptr, BUFFER_SIZE) }
    }

    /// Zeroes the entire 2MB buffer and returns the slot to the free pool as zeroed.
    pub fn zero_out(self) {
        unsafe {
            std::ptr::write_bytes(self.ptr, 0, BUFFER_SIZE);
        }
        BlockBudget::unpin_working_block(self.slot_idx);
        memory_ctx()
            .ring()
            .set_slot_used(self.slot_idx, 0, Ordering::Release);
        memory_ctx().ring().set_slot_zeroed(self.slot_idx, true);
        memory_ctx().push_free_idx(self.slot_idx, true);
        mem::forget(self);
    }

    /// Give up exclusive write access *without* returning the slot to the pool:
    /// reset `used` to 0 and skip [`Drop`]'s pool push, leaving the slot resident
    /// (still owned by whatever cache placed it). Used when an evictor `try_write`s
    /// a slot it then decides to leave cached. The `Release` publishes the writes a
    /// later reader's `try_read` Acquire observes.
    pub fn release_in_place(self) {
        let slot_idx = self.slot_idx;
        mem::forget(self);
        memory_ctx()
            .ring()
            .set_slot_used(slot_idx, 0, Ordering::Release);
    }
}

unsafe impl Send for WriteBuffer {}

unsafe impl Sync for WriteBuffer {}

impl Deref for WriteBuffer {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl DerefMut for WriteBuffer {
    fn deref_mut(&mut self) -> &mut [u8] {
        self.as_mut_slice()
    }
}

impl AsRef<[u8]> for WriteBuffer {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl AsMut<[u8]> for WriteBuffer {
    fn as_mut(&mut self) -> &mut [u8] {
        self
    }
}

/// Marks the slot as unused (dirty) and returns it to the free pool.
impl Drop for WriteBuffer {
    fn drop(&mut self) {
        BlockBudget::unpin_working_block(self.slot_idx);
        memory_ctx().ring().set_slot_zeroed(self.slot_idx, false);
        memory_ctx()
            .ring()
            .set_slot_used(self.slot_idx, 0, Ordering::Release);
        memory_ctx().push_free_idx(self.slot_idx, false);
    }
}

/// An evictor's exclusive hold on a slot it is *deciding* about. Unlike a bare
/// [`WriteBuffer`], whose `Drop` pushes the slot into the free pool, dropping
/// this - including an unwind out of the decision (a poisoned map lock, any
/// panic mid-surgery) - releases the hold in place, leaving the slot owned by
/// whatever cache holds it. A slot the cache still references must never reach
/// the pool: it would be handed out as scratch memory under two owners.
///
/// The decision is made explicit: [`take_for_reuse`](Self::take_for_reuse) once
/// the slot is fully detached from its cache, or plain `drop` to leave it
/// cached.
pub(crate) struct ProbedSlot(Option<WriteBuffer>);

impl ProbedSlot {
    pub fn new(buffer: WriteBuffer) -> Self {
        Self(Some(buffer))
    }

    /// The probe decided to evict: hand the buffer out for reuse. Only sound
    /// once no cache metadata references the slot any more.
    pub fn take_for_reuse(mut self) -> WriteBuffer {
        self.0.take().expect("a live probe always holds its buffer")
    }
}

impl Drop for ProbedSlot {
    fn drop(&mut self) {
        if let Some(buffer) = self.0.take() {
            buffer.release_in_place();
        }
    }
}
