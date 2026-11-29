//! [`BlockBudget`]: a limit on the memory something holds, counted in whole
//! blocks of the pool.
//!
//! The pool hands out memory in blocks of [`BUFFER_SIZE`], and a block is
//! held whole for as long as anything in it is: a cache's block cannot be
//! evicted while one page in it is read, and a block of working memory is
//! not free until the last slab cut from it is dropped. So whoever wants to
//! hold no more than some amount of memory has to count the blocks it
//! keeps from being reused, not the bytes it uses in them.
//!
//! ```text
//!   block 17  │ page │ page │ page │ page │     pins: 2   counted: 2 MiB
//!                ▲             ▲
//!              BlockPin      BlockPin
//!   block 18  │ slab │ slab │        free       pins: 1   counted: 2 MiB
//!                                               (an allocator's block)
//!   block 19  │ page │ page │ page │            pins: 0   counted: nothing
//! ```
//!
//! A holder pins the block its bytes lie in ([`BlockBudget::pin_block`],
//! [`BlockBudget::find_block_of`]) and keeps the [`BlockPin`] with the
//! bytes. The first pin of a block counts the block as held, and dropping
//! its last pin gives it back. A slab allocator made with
//! [`SlabAllocator::new_charged_to`](super::SlabAllocator::new_charged_to)
//! pins every block it takes until the block goes back to the pool.
//!
//! Memory that is not a block yet, such as bytes that were asked of a file
//! and have not arrived, is counted by its size
//! ([`BlockBudget::add_bytes`]).
//!
//! A pin can be asked for in two ways: [`pin_block`](BlockBudget::pin_block)
//! counts the block whatever the limit says, and
//! [`try_pin_block`](BlockBudget::try_pin_block) refuses a block that is not
//! pinned yet when the limit has no room for it. Whoever was refused is to
//! try again when memory is given back; the budget wakes one worker then,
//! the one it was made for.
//!
//! Everything is atomics: pins are taken and dropped on any worker.

use crate::memory::context::memory_ctx;
use crate::memory::ring::BUFFER_SIZE;
use crate::memory::write_buffer::WriteBuffer;
use crate::waker::WakerSet;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

pub struct BlockBudget {
    limit_bytes: usize,
    held_bytes: AtomicUsize,
    /// For each block of the pool, how many pins hold it. Made with the
    /// first pin, on a worker, which knows the pool.
    pins_per_block: OnceLock<Box<[AtomicU32]>>,
    waker_set: WakerSet,
    /// The worker that paces itself by the budget, woken whenever memory is
    /// given back.
    paced_worker: usize,
}

impl BlockBudget {
    /// A budget of `limit_bytes` with nothing held. `paced_worker`, a worker
    /// that `waker_set` wakes, is woken whenever memory is given back.
    pub fn new(limit_bytes: usize, waker_set: WakerSet, paced_worker: usize) -> Arc<Self> {
        Arc::new(Self {
            limit_bytes,
            held_bytes: AtomicUsize::new(0),
            pins_per_block: OnceLock::new(),
            waker_set,
            paced_worker,
        })
    }

    /// How many bytes are counted as held: the pinned blocks, whole, and
    /// the bytes counted by their size.
    pub fn count_held_bytes(&self) -> usize {
        self.held_bytes.load(Ordering::Relaxed)
    }

    /// Whether `bytes` more can be held without passing `limit_bytes`, a
    /// limit at or below the budget's own.
    pub fn has_room_within(&self, bytes: usize, limit_bytes: usize) -> bool {
        debug_assert!(limit_bytes <= self.limit_bytes);
        self.count_held_bytes() + bytes <= limit_bytes
    }

    /// Count `bytes` more as held, whatever the limit says.
    pub fn add_bytes(&self, bytes: usize) {
        self.held_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Count `bytes` more as held if that does not pass the limit. Returns
    /// whether they were counted.
    pub fn try_add_bytes(&self, bytes: usize) -> bool {
        let limit_bytes = self.limit_bytes;
        let count_within_limit =
            |held: usize| (held + bytes <= limit_bytes).then_some(held + bytes);
        self.held_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, count_within_limit)
            .is_ok()
    }

    /// Count `bytes` fewer as held, and wake the worker that paces itself
    /// by the budget.
    pub fn subtract_bytes(&self, bytes: usize) {
        let held_bytes = self.held_bytes.fetch_sub(bytes, Ordering::Relaxed);
        debug_assert!(bytes <= held_bytes, "more bytes given back than are held");
        self.waker_set.notify_worker(self.paced_worker);
    }

    /// The block of the pool that `bytes` lie in, or `None` for bytes that
    /// are not the pool's.
    pub fn find_block_of(bytes: &[u8]) -> Option<usize> {
        let slots = &memory_ctx().ring().slots;
        let pool_start = slots[0].buffer as usize;
        let block = (bytes.as_ptr() as usize).checked_sub(pool_start)? / BUFFER_SIZE;
        (block < slots.len()).then_some(block)
    }

    fn pins_of(&self, block: usize) -> &AtomicU32 {
        let pins_per_block = self.pins_per_block.get_or_init(|| {
            let block_count = memory_ctx().ring().slots.len();
            (0..block_count).map(|_| AtomicU32::new(0)).collect()
        });
        &pins_per_block[block]
    }

    /// Pin `block`, whatever the limit says. The block is counted as held
    /// from its first pin until its last pin is dropped.
    pub fn pin_block(self: &Arc<Self>, block: usize) -> BlockPin {
        // The block is counted before the pin shows, and the count is taken
        // back if another pin was there first: counted the other way
        // round, a block whose last pin is being dropped by another worker
        // could end up pinned and not counted.
        self.add_bytes(BUFFER_SIZE);
        if self.pins_of(block).fetch_add(1, Ordering::AcqRel) > 0 {
            self.held_bytes.fetch_sub(BUFFER_SIZE, Ordering::Relaxed);
        }
        BlockPin {
            budget: self.clone(),
            block,
        }
    }

    /// Pin `block` if it is pinned already, or if the limit has room for
    /// one more block. `None` if it has not.
    pub fn try_pin_block(self: &Arc<Self>, block: usize) -> Option<BlockPin> {
        let pins = self.pins_of(block);
        if self.try_add_bytes(BUFFER_SIZE) {
            if pins.fetch_add(1, Ordering::AcqRel) > 0 {
                self.held_bytes.fetch_sub(BUFFER_SIZE, Ordering::Relaxed);
            }
        } else {
            let pin_once_more = |pins: u32| (pins > 0).then_some(pins + 1);
            pins.fetch_update(Ordering::AcqRel, Ordering::Acquire, pin_once_more)
                .ok()?;
        }
        Some(BlockPin {
            budget: self.clone(),
            block,
        })
    }

    /// Pin the block that `buffer` holds until `buffer` goes back to the
    /// pool, whatever the limit says.
    pub fn pin_working_block(self: &Arc<Self>, buffer: &WriteBuffer) {
        let pin = Box::new(self.pin_block(buffer.slot_idx));
        let pin_of_slot = &memory_ctx().ring().slots[buffer.slot_idx].working_pin;
        let previous_pin = pin_of_slot.swap(Box::into_raw(pin), Ordering::AcqRel);
        debug_assert!(previous_pin.is_null(), "a working block is pinned once");
    }

    /// Drop the pin that [`pin_working_block`](Self::pin_working_block) put
    /// on `block`, if it put one. For the pool to call as a block of
    /// working memory stops being one.
    pub(crate) fn unpin_working_block(block: usize) {
        let pin_of_slot = &memory_ctx().ring().slots[block].working_pin;
        if pin_of_slot.load(Ordering::Acquire).is_null() {
            return;
        }
        let pin = pin_of_slot.swap(std::ptr::null_mut(), Ordering::AcqRel);
        if !pin.is_null() {
            // The pointer was made from a box in `pin_working_block`, and
            // the swap took it out for this caller alone.
            drop(unsafe { Box::from_raw(pin) });
        }
    }
}

/// One hold on a block of the pool, counted in a [`BlockBudget`]. Dropping
/// the last pin of a block gives the block back to the budget.
pub struct BlockPin {
    budget: Arc<BlockBudget>,
    block: usize,
}

impl Drop for BlockPin {
    fn drop(&mut self) {
        if self
            .budget
            .pins_of(self.block)
            .fetch_sub(1, Ordering::AcqRel)
            == 1
        {
            self.budget.subtract_bytes(BUFFER_SIZE);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::SlabAllocator;
    use crate::memory::context::init_test_free_pool;
    use crate::waker::waker_set;

    fn budget_of_blocks(block_count: usize) -> Arc<BlockBudget> {
        BlockBudget::new(block_count * BUFFER_SIZE, waker_set().clone(), 0)
    }

    #[test]
    fn a_block_is_counted_whole_from_its_first_pin_to_its_last() {
        init_test_free_pool(4);
        let budget = budget_of_blocks(8);

        let first_pin = budget.pin_block(2);
        let second_pin = budget.pin_block(2);
        let held_with_two_pins = budget.count_held_bytes();
        drop(first_pin);
        let held_with_one_pin = budget.count_held_bytes();
        drop(second_pin);

        assert_eq!(
            [
                held_with_two_pins,
                held_with_one_pin,
                budget.count_held_bytes()
            ],
            [BUFFER_SIZE, BUFFER_SIZE, 0]
        );
    }

    #[test]
    fn a_budget_with_no_room_refuses_a_new_block_and_pins_a_pinned_one_again() {
        init_test_free_pool(4);
        let budget = budget_of_blocks(1);
        let pin = budget.pin_block(0);

        let pin_of_pinned_block = budget.try_pin_block(0);
        let pin_of_new_block = budget.try_pin_block(1);

        assert!(pin_of_pinned_block.is_some());
        assert!(pin_of_new_block.is_none());
        assert_eq!(budget.count_held_bytes(), BUFFER_SIZE);
        drop(pin);
    }

    #[test]
    fn an_allocator_charged_to_a_budget_counts_each_block_it_takes_until_the_block_is_freed() {
        init_test_free_pool(4);
        let budget = budget_of_blocks(8);
        let mut allocator = SlabAllocator::new_charged_to(false, &budget);

        let first_slab = allocator.get_slab_of_size(BUFFER_SIZE, false);
        let second_slab = allocator.get_slab_of_size(BUFFER_SIZE, false);
        let held_with_two_blocks = budget.count_held_bytes();
        drop(first_slab);
        let held_with_one_block = budget.count_held_bytes();
        drop((second_slab, allocator));

        assert_eq!(
            [
                held_with_two_blocks,
                held_with_one_block,
                budget.count_held_bytes()
            ],
            [2 * BUFFER_SIZE, BUFFER_SIZE, 0]
        );
    }

    #[test]
    fn bytes_are_counted_by_their_size_only_while_the_limit_has_room() {
        init_test_free_pool(1);
        let budget = budget_of_blocks(1);

        let has_counted_half = budget.try_add_bytes(BUFFER_SIZE / 2);
        let has_counted_a_block_more = budget.try_add_bytes(BUFFER_SIZE);

        assert_eq!([has_counted_half, has_counted_a_block_more], [true, false]);
        assert_eq!(budget.count_held_bytes(), BUFFER_SIZE / 2);
    }
}
