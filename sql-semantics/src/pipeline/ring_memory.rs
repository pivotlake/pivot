//! Vectors that keep what they hold in pivot's own memory, the ring.
//!
//! That memory has a fixed size, and pivot counts it. When a worker finds nothing left of it,
//! the query fails, and the server goes on. Memory from the heap has no such limit.

#[cfg(verus_only)]
use crate::pipeline::chain::Chain;
use crate::pipeline::operator::create_error;
use arrow_array::builder::make_view;
use arrow_buffer::Buffer;
use dispatch::UnaryError;
use dispatch::arrays::SlabColumn;
pub use dispatch::memory::SlabAllocator;
use dispatch::memory::{BUFFER_SIZE, SlabBuffer};
use std::ptr;
use vstd::prelude::*;

verus! {

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExSlabAllocator(SlabAllocator);

/// Gives out memory of the ring, which it takes 2 MB at a time. Those are free again once
/// nothing is left that uses any of them, so what an operator keeps for long and what it sends
/// each need an allocator.
///
/// Only a worker can create one, any other thread panics. An operator is on its worker while
/// `VerifiedOperatorFactory::create_on_worker` or `Chain::chain_after` creates it, and from
/// then on.
pub assume_specification[ SlabAllocator::new ](zeroed: bool) -> SlabAllocator
;

/// A growing list of values.
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct RingVec<T: Copy> {
    /// Every chunk has room for `CHUNK_LEN` values, but the first can be smaller while it is
    /// the only one.
    chunks: Vec<SlabBuffer<T>>,
    capacity: usize,
    len: usize,
}

impl<T: Copy> View for RingVec<T> {
    type V = Seq<T>;

    uninterp spec fn view(&self) -> Seq<T>;
}

impl<T: Copy> RingVec<T> {
    #[verifier::external_body]
    pub fn new() -> (list: Self)
        ensures
            list@ == Seq::<T>::empty(),
    {
        RingVec { chunks: Vec::new(), capacity: 0, len: 0 }
    }

    /// A list with `value` `len` times.
    #[verifier::external_body]
    pub fn repeat(allocator: &mut SlabAllocator, value: T, len: usize) -> (list: Self)
        ensures
            list@ == Seq::new(len as nat, |i: int| value),
    {
            let mut list = RingVec::new();
            list.reserve_all(allocator, len);
            for (i, chunk) in list.chunks.iter().enumerate() {
                let count = (len - (i << Self::CHUNK_BITS)).min(Self::CHUNK_LEN);
                // SAFETY: the chunk has room for these values.
                unsafe { std::slice::from_raw_parts_mut(chunk.ptr_at_index(0), count) }.fill(value);
            }
            list.len = len;
            list
    }

    #[verifier::external_body]
    pub fn len(&self) -> (len: usize)
        ensures
            len == self@.len(),
    {
        self.len
    }

    pub fn is_empty(&self) -> (is_empty: bool)
        ensures
            is_empty == (self@.len() == 0),
    {
        self.len() == 0
    }

    #[verifier::external_body]
    pub fn push(&mut self, allocator: &mut SlabAllocator, value: T)
        ensures
            final(self)@ == old(self)@.push(value),
    {
            if self.len == self.capacity {
                self.grow(allocator);
            }
            // SAFETY: there is room for one more value.
            unsafe { self.find_place(self.len).write(value) };
            self.len += 1;
    }

    #[verifier::external_body]
    pub fn get(&self, i: usize) -> (value: T)
        requires
            i < self@.len(),
        ensures
            value == self@[i as int],
    {
            debug_assert!(i < self.len);
            // SAFETY: the list has this value, as every caller proves.
            unsafe { *self.find_place(i) }
    }

    /// The values from `start` on that are next to each other in memory, so that code can use many
    /// of them at once. The list keeps its values in chunks of 64 KB, and this ends where a chunk
    /// does.
    #[verifier::external_body]
    #[inline]
    pub fn slice_from(&self, start: usize) -> (values: &[T])
        requires
            start < self@.len(),
        ensures
            0 < values.len() <= self@.len() - start,
            values@ == self@.subrange(start as int, start + values.len()),
    {
            debug_assert!(start < self.len);
            let count = Self::count_up_to_chunk_end(start).min(self.len - start);
            // SAFETY: the chunk has these values, as every caller proves that the list has the
            // first one.
            unsafe { std::slice::from_raw_parts(self.find_place(start), count) }
    }

    /// Adds all `values` to the end.
    #[verifier::external_body]
    pub fn extend_from_slice(&mut self, allocator: &mut SlabAllocator, values: &[T])
        ensures
            final(self)@ == old(self)@ + values@,
    {
            let mut values = values;
            while !values.is_empty() {
                if self.capacity == 0 {
                    self.reserve_all(allocator, values.len().max(Self::FIRST_LEN));
                } else if self.len == self.capacity {
                    self.grow(allocator);
                }
                let room = Self::count_up_to_chunk_end(self.len).min(self.capacity - self.len);
                let (next, later) = values.split_at(room.min(values.len()));
                // SAFETY: the chunk has room for these, and is not where they come from.
                unsafe {
                    let end = self.find_place(self.len);
                    ptr::copy_nonoverlapping(next.as_ptr(), end, next.len());
                }
                self.len += next.len();
                values = later;
            }
    }

    #[verifier::external_body]
    pub fn set(&mut self, i: usize, value: T)
        requires
            i < old(self)@.len(),
        ensures
            final(self)@ == old(self)@.update(i as int, value),
    {
            debug_assert!(i < self.len);
            // SAFETY: the list has this value, as every caller proves.
            unsafe { self.find_place(i).write(value) }
    }

    /// Takes all values out. The list keeps its memory for the next ones.
    #[verifier::external_body]
    pub fn clear(&mut self)
        ensures
            final(self)@ == Seq::<T>::empty(),
    {
        self.len = 0
    }
}

/// A list of values that are all next to each other in memory, so that code can use many of
/// them at once.
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct RingArray<T: Copy> {
    pub(crate) values: SlabColumn<T>,
}

impl<T: Copy> View for RingArray<T> {
    type V = Seq<T>;

    uninterp spec fn view(&self) -> Seq<T>;
}

impl<T: Copy> RingArray<T> {
    /// How many values there is room for.
    pub uninterp spec fn capacity(&self) -> nat;

    /// Fails if a buffer of the ring does not have room for that many values.
    #[verifier::external_body]
    pub fn with_capacity(allocator: &mut SlabAllocator, capacity: usize) -> (result: Result<
        Self,
        UnaryError,
    >)
        ensures
            result matches Ok(array) ==> {
                &&& array@ == Seq::<T>::empty()
                &&& array.capacity() == capacity
            },
    {
            if capacity > BUFFER_SIZE / size_of::<T>() {
                return Err(create_error("a list is longer than a buffer of the ring"));
            }
            Ok(RingArray { values: SlabColumn::with_capacity(allocator, capacity) })
    }

    #[verifier::external_body]
    #[inline(always)]
    pub fn push(&mut self, value: T)
        requires
            old(self)@.len() < old(self).capacity(),
        ensures
            final(self)@ == old(self)@.push(value),
            final(self).capacity() == old(self).capacity(),
    {
        self.values.push(value)
    }

    /// Adds all `values` to the end.
    #[verifier::external_body]
    #[inline]
    pub fn extend_from_slice(&mut self, values: &[T])
        requires
            old(self)@.len() + values.len() <= old(self).capacity(),
        ensures
            final(self)@ == old(self)@ + values@,
            final(self).capacity() == old(self).capacity(),
    {
        self.values.spare_mut(values.len()).copy_from_slice(values)
    }

    /// Adds the first `count` of `values`. It writes all of them, which takes the same time for
    /// every `count`, so there has to be room for all.
    #[verifier::external_body]
    #[inline(always)]
    pub fn extend_from_array<const N: usize>(&mut self, values: [T; N], count: usize)
        requires
            count <= N,
            old(self)@.len() + N <= old(self).capacity(),
        ensures
            final(self)@ == old(self)@ + values@.take(count as int),
            final(self).capacity() == old(self).capacity(),
    {
        let len = self.values.len();
        self.values.spare_mut(N).copy_from_slice(&values);
        self.values.len = len + count;
    }

    #[verifier::external_body]
    #[inline(always)]
    pub fn as_slice(&self) -> (values: &[T])
        ensures
            values@ == self@,
    {
        self.values.as_slice()
    }
}

/// A growing list of texts, or of other bytes.
#[verifier::external_body]
pub struct RingTexts {
    /// Each text the way Arrow refers to it: a short one as its bytes, and a longer one as where
    /// it is in the blocks.
    views: RingVec<u128>,
    blocks: TextBlocks,
}

impl View for RingTexts {
    type V = Seq<Seq<u8>>;

    uninterp spec fn view(&self) -> Seq<Seq<u8>>;
}

impl RingTexts {
    #[verifier::external_body]
    pub fn new() -> (texts: Self)
        ensures
            texts@ == Seq::<Seq<u8>>::empty(),
    {
        RingTexts { views: RingVec::new(), blocks: TextBlocks::default() }
    }

    #[verifier::external_body]
    pub fn len(&self) -> (len: usize)
        ensures
            len == self@.len(),
    {
        self.views.len()
    }

    pub fn is_empty(&self) -> (is_empty: bool)
        ensures
            is_empty == (self@.len() == 0),
    {
        self.len() == 0
    }

    /// Copies `text` to the end of the list. Fails if it is longer than a buffer of the ring.
    #[verifier::external_body]
    pub fn push(&mut self, allocator: &mut SlabAllocator, text: &[u8]) -> (result: Result<
        (),
        UnaryError,
    >)
        ensures
            result is Ok ==> final(self)@ == old(self)@.push(text@),
    {
            let view = self.blocks.store(allocator, text)?;
            self.views.push(allocator, view);
            Ok(())
    }

    #[verifier::external_body]
    pub fn get(&self, i: usize) -> (text: &[u8])
        requires
            i < self@.len(),
        ensures
            text@ == self@[i as int],
    {
            debug_assert!(i < self.views.len);
            // SAFETY: the list has this text, as every caller proves, and nothing changes or
            // moves it while the list is borrowed.
            unsafe { self.blocks.read(&*self.views.find_place(i)) }
    }
}

} // verus!
impl<T: Copy> RingVec<T> {
    /// A chunk has 64 KB, less what is left over by the size of a value. So that many lists can
    /// share a buffer of the ring, and a list does not have to move when it grows.
    const CHUNK_BITS: usize = (64 * 1024 / size_of::<T>()).ilog2() as usize;
    const CHUNK_LEN: usize = 1 << Self::CHUNK_BITS;
    const FIRST_LEN: usize = if Self::CHUNK_LEN < 32 {
        Self::CHUNK_LEN
    } else {
        32
    };

    /// How many places the chunk with the place `i` has from there on.
    #[inline(always)]
    fn count_up_to_chunk_end(i: usize) -> usize {
        Self::CHUNK_LEN - (i & (Self::CHUNK_LEN - 1))
    }

    /// Where value `i` is.
    ///
    /// # Safety
    ///
    /// `i` is less than the capacity.
    #[inline(always)]
    unsafe fn find_place(&self, i: usize) -> *mut T {
        let chunk = unsafe { self.chunks.get_unchecked(i >> Self::CHUNK_BITS) };
        chunk.ptr_at_index(i & (Self::CHUNK_LEN - 1))
    }

    /// Makes room for at least one more value.
    #[cold]
    fn grow(&mut self, allocator: &mut SlabAllocator) {
        if self.capacity == 0 {
            self.reserve_all(allocator, Self::FIRST_LEN);
        } else if self.capacity < Self::CHUNK_LEN {
            let larger = allocator.create_slab_buffer::<T>(self.capacity * 2, false);
            // SAFETY: both have room for all values there are, and are different memory.
            unsafe {
                let values = self.chunks[0].ptr_at_index(0);
                ptr::copy_nonoverlapping(values, larger.ptr_at_index(0), self.len);
            }
            self.chunks[0] = larger;
            self.capacity *= 2;
        } else {
            self.add_chunk(allocator, Self::CHUNK_LEN);
        }
    }

    /// Makes room for `len` values in a list that has none.
    fn reserve_all(&mut self, allocator: &mut SlabAllocator, len: usize) {
        if len <= Self::CHUNK_LEN {
            // Doubling it has to end at a whole chunk.
            self.add_chunk(allocator, len.next_power_of_two());
            return;
        }
        while self.capacity < len {
            self.add_chunk(allocator, Self::CHUNK_LEN);
        }
    }

    fn add_chunk(&mut self, allocator: &mut SlabAllocator, len: usize) {
        self.chunks.push(allocator.create_slab_buffer(len, false));
        self.capacity += len;
    }
}

impl<T: Copy> Default for RingVec<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl Default for RingTexts {
    fn default() -> Self {
        Self::new()
    }
}

/// Memory with the bytes of texts, other than the short ones.
#[derive(Default)]
pub(crate) struct TextBlocks {
    blocks: Vec<SlabColumn<u8>>,
    /// How many bytes the last block still has room for.
    bytes_left: usize,
}

impl TextBlocks {
    /// Texts are copied into blocks of this size, unless a single one needs more.
    const BLOCK_SIZE: usize = 64 * 1024;
    /// What Arrow keeps in the view itself.
    const MAX_INLINE_LEN: usize = 12;

    /// Copies `text` and returns Arrow's view of it.
    pub(crate) fn store(
        &mut self,
        allocator: &mut SlabAllocator,
        text: &[u8],
    ) -> Result<u128, UnaryError> {
        if text.len() <= Self::MAX_INLINE_LEN {
            return Ok(make_view(text, 0, 0));
        }
        if text.len() > self.bytes_left {
            if text.len() > BUFFER_SIZE {
                return Err(create_error("a value is longer than a buffer of the ring"));
            }
            let size = text.len().max(Self::BLOCK_SIZE);
            self.blocks.push(SlabColumn::with_capacity(allocator, size));
            self.bytes_left = size;
        }
        let block_id = self.blocks.len() - 1;
        let block = &mut self.blocks[block_id];
        let offset = block.len();
        block.spare_mut(text.len()).copy_from_slice(text);
        self.bytes_left -= text.len();
        Ok(make_view(text, block_id as u32, offset as u32))
    }

    /// # Safety
    ///
    /// `store` of this returned `view`.
    #[inline(always)]
    unsafe fn read<'a>(&'a self, view: &'a u128) -> &'a [u8] {
        let len = *view as u32 as usize;
        if len <= Self::MAX_INLINE_LEN {
            let bytes = ptr::from_ref(view).cast::<u8>();
            // SAFETY: the text follows its length, which takes up 4 bytes.
            return unsafe { std::slice::from_raw_parts(bytes.add(4), len) };
        }
        let block_id = (*view >> 64) as u32 as usize;
        let offset = (*view >> 96) as u32 as usize;
        // SAFETY: this is where the text was copied to.
        unsafe {
            let block = self.blocks.get_unchecked(block_id).as_slice();
            block.get_unchecked(offset..offset + len)
        }
    }

    pub(crate) fn into_buffers(self) -> Vec<Buffer> {
        self.blocks
            .into_iter()
            .map(SlabColumn::into_buffer)
            .collect()
    }
}
