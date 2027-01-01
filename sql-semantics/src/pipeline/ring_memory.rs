//! What dispatch promises about the ring, pivot's own memory.
//!
//! That memory has a fixed size, and pivot counts it. When a worker finds nothing left of it,
//! the query fails, and the server goes on. Memory from the heap has no such limit.
//!
//! What an operator keeps is in one of these types of dispatch, none of which grows:
//! - `SlabColumn` is a list of up to 2 MB. It starts empty, with room for a number of values.
//! - `SlabBuffer` has up to 2 MB too, but has a value at every index from the start. It can be a
//!   hash table.
//! - `MultiSlabBuffer` is the same without that limit. Finding a value in it takes a few more
//!   instructions.
//!
//! Code that does not know how many values will come starts with room for a few. When that is
//! full, it creates a buffer with twice as many places, and copies the values there.

use crate::pipeline::operator::create_error;
use dispatch::UnaryError;
use dispatch::arrays::SlabColumn;
pub use dispatch::memory::SlabAllocator;
use dispatch::memory::{BUFFER_SIZE, MultiSlabBuffer, SlabBuffer};
#[cfg(verus_only)]
use std::ops::{Index, IndexMut};
#[cfg(verus_only)]
use vstd::float::FloatBitsProperties;
use vstd::prelude::*;
#[cfg(verus_only)]
use vstd::std_specs::core::IndexSpec;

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

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExSlabColumn<T: Copy>(SlabColumn<T>);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExSlabBuffer<T>(SlabBuffer<T>);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExMultiSlabBuffer<T>(MultiSlabBuffer<T>);

/// What proofs know about memory of the ring.
pub trait SlabValues<T> {
    spec fn values(&self) -> Seq<T>;

    /// How many values there is room for.
    spec fn capacity(&self) -> nat;
}

impl<T: Copy> SlabValues<T> for SlabColumn<T> {
    uninterp spec fn values(&self) -> Seq<T>;

    uninterp spec fn capacity(&self) -> nat;
}

impl<T> SlabValues<T> for SlabBuffer<T> {
    uninterp spec fn values(&self) -> Seq<T>;

    open spec fn capacity(&self) -> nat {
        self.values().len()
    }
}

impl<T> SlabValues<T> for MultiSlabBuffer<T> {
    uninterp spec fn values(&self) -> Seq<T>;

    open spec fn capacity(&self) -> nat {
        self.values().len()
    }
}

/// How many bytes a `SlabColumn` or a `SlabBuffer` can have.
pub open spec fn buffer_size() -> usize {
    0x20_0000
}

pub assume_specification[ BUFFER_SIZE ] -> (size: usize)
    ensures
        size == buffer_size(),
;

/// Whether any bytes in memory are a value of the type. They are for numbers, but not for a
/// `bool`, whose byte has to be 0 or 1. New memory can have any bytes, so without this it cannot
/// be read before it was written.
pub uninterp spec fn can_have_any_bits<T>() -> bool;

/// The value whose bits are all 0.
pub uninterp spec fn value_of_zeros<T>() -> T;

pub broadcast axiom fn numbers_can_have_any_bits()
    ensures
        #![trigger can_have_any_bits::<u8>()]
        #![trigger can_have_any_bits::<u16>()]
        #![trigger can_have_any_bits::<u32>()]
        #![trigger can_have_any_bits::<u64>()]
        #![trigger can_have_any_bits::<u128>()]
        #![trigger can_have_any_bits::<usize>()]
        #![trigger can_have_any_bits::<i8>()]
        #![trigger can_have_any_bits::<i16>()]
        #![trigger can_have_any_bits::<i32>()]
        #![trigger can_have_any_bits::<i64>()]
        #![trigger can_have_any_bits::<i128>()]
        #![trigger can_have_any_bits::<f32>()]
        #![trigger can_have_any_bits::<f64>()]
        can_have_any_bits::<u8>(),
        can_have_any_bits::<u16>(),
        can_have_any_bits::<u32>(),
        can_have_any_bits::<u64>(),
        can_have_any_bits::<u128>(),
        can_have_any_bits::<usize>(),
        can_have_any_bits::<i8>(),
        can_have_any_bits::<i16>(),
        can_have_any_bits::<i32>(),
        can_have_any_bits::<i64>(),
        can_have_any_bits::<i128>(),
        can_have_any_bits::<f32>(),
        can_have_any_bits::<f64>(),
;

pub broadcast axiom fn numbers_of_zeros()
    ensures
        #![trigger value_of_zeros::<u8>()]
        #![trigger value_of_zeros::<u16>()]
        #![trigger value_of_zeros::<u32>()]
        #![trigger value_of_zeros::<u64>()]
        #![trigger value_of_zeros::<u128>()]
        #![trigger value_of_zeros::<usize>()]
        #![trigger value_of_zeros::<i8>()]
        #![trigger value_of_zeros::<i16>()]
        #![trigger value_of_zeros::<i32>()]
        #![trigger value_of_zeros::<i64>()]
        #![trigger value_of_zeros::<i128>()]
        value_of_zeros::<u8>() == 0,
        value_of_zeros::<u16>() == 0,
        value_of_zeros::<u32>() == 0,
        value_of_zeros::<u64>() == 0,
        value_of_zeros::<u128>() == 0,
        value_of_zeros::<usize>() == 0,
        value_of_zeros::<i8>() == 0,
        value_of_zeros::<i16>() == 0,
        value_of_zeros::<i32>() == 0,
        value_of_zeros::<i64>() == 0,
        value_of_zeros::<i128>() == 0,
;

pub broadcast axiom fn floats_of_zeros()
    ensures
        #![trigger value_of_zeros::<f32>()]
        #![trigger value_of_zeros::<f64>()]
        value_of_zeros::<f32>().to_bits_spec() == 0,
        value_of_zeros::<f64>().to_bits_spec() == 0,
;

pub broadcast axiom fn pairs_can_have_any_bits<A, B>()
    ensures
        #![trigger can_have_any_bits::<(A, B)>()]
        #![trigger value_of_zeros::<(A, B)>()]
        can_have_any_bits::<A>() && can_have_any_bits::<B>() ==> can_have_any_bits::<(A, B)>(),
        value_of_zeros::<(A, B)>() == (value_of_zeros::<A>(), value_of_zeros::<B>()),
;

pub broadcast axiom fn arrays_can_have_any_bits<T, const N: usize>()
    ensures
        #![trigger can_have_any_bits::<[T; N]>()]
        #![trigger value_of_zeros::<[T; N]>()]
        can_have_any_bits::<T>() ==> can_have_any_bits::<[T; N]>(),
        value_of_zeros::<[T; N]>()@ == Seq::new(N as nat, |i: int| value_of_zeros::<T>()),
;

/// Nothing checks an index while the query runs.
pub broadcast axiom fn buffer_has_index<T>(buffer: &SlabBuffer<T>, i: usize)
    ensures
        #[trigger] buffer.index_req(&i) == (i < buffer.values().len()),
;

pub broadcast axiom fn large_buffer_has_index<T>(buffer: &MultiSlabBuffer<T>, i: usize)
    ensures
        #[trigger] buffer.index_req(&i) == (i < buffer.values().len()),
;

/// What code needs that writes `buffer[i]`, or creates memory that it can read before writing it.
#[cfg_attr(verus_only, verifier::broadcast_use_by_default_when_this_crate_is_imported)]
pub broadcast group group_ring_memory {
    numbers_can_have_any_bits,
    numbers_of_zeros,
    floats_of_zeros,
    pairs_can_have_any_bits,
    arrays_can_have_any_bits,
    buffer_has_index,
    large_buffer_has_index,
}

pub assume_specification<T: Copy>[ SlabColumn::<T>::with_capacity ](
    allocator: &mut SlabAllocator,
    capacity: usize,
) -> (column: SlabColumn<T>)
    requires
        capacity * size_of::<T>() <= buffer_size(),
    ensures
        column.values() == Seq::<T>::empty(),
        column.capacity() == capacity,
;

/// The same for a type whose size is not known. Fails if 2 MB do not have room for that many
/// values.
pub fn create_slab_column<T: Copy>(allocator: &mut SlabAllocator, capacity: usize) -> (result:
    Result<SlabColumn<T>, UnaryError>)
    ensures
        result matches Ok(column) ==> {
            &&& column.values() == Seq::<T>::empty()
            &&& column.capacity() == capacity
        },
{
    match capacity.checked_mul(size_of::<T>()) {
        Some(size) if size <= BUFFER_SIZE => Ok(SlabColumn::with_capacity(allocator, capacity)),
        _ => Err(create_error("a list is longer than a buffer of the ring")),
    }
}

/// Nothing checks while the query runs that there is room.
pub assume_specification<T: Copy>[ SlabColumn::<T>::push ](column: &mut SlabColumn<T>, value: T)
    requires
        old(column).values().len() < old(column).capacity(),
    ensures
        final(column).values() == old(column).values().push(value),
        final(column).capacity() == old(column).capacity(),
;

/// Leaves out all values, so that the column can get others in the same place.
#[verifier::external_body]
pub fn clear_slab_column<T: Copy>(column: &mut SlabColumn<T>)
    ensures
        final(column).values() == Seq::<T>::empty(),
        final(column).capacity() == old(column).capacity(),
{
    trusted_body!(column.len = 0)
}

/// Adds `count` values, which are what the caller leaves in `added`.
pub assume_specification<T: Copy>[ SlabColumn::<T>::spare_mut ](
    column: &mut SlabColumn<T>,
    count: usize,
) -> (added: &mut [T])
    requires
        old(column).values().len() + count <= old(column).capacity(),
        can_have_any_bits::<T>(),
    ensures
        added.len() == count,
        final(added).len() == count,
        final(column).values() == old(column).values() + final(added)@,
        final(column).capacity() == old(column).capacity(),
;

pub assume_specification<T: Copy>[ SlabColumn::<T>::len ](column: &SlabColumn<T>) -> (len: usize)
    ensures
        len == column.values().len(),
;

pub assume_specification<T: Copy>[ SlabColumn::<T>::is_empty ](
    column: &SlabColumn<T>,
) -> (is_empty: bool)
    ensures
        is_empty == (column.values().len() == 0),
;

pub assume_specification<T: Copy>[ SlabColumn::<T>::as_slice ](
    column: &SlabColumn<T>,
) -> (values: &[T])
    ensures
        values@ == column.values(),
;

/// Without `zeroed`, the values can be any.
pub assume_specification<T>[ SlabAllocator::create_slab_buffer::<T> ](
    allocator: &mut SlabAllocator,
    size: usize,
    zeroed: bool,
) -> (buffer: SlabBuffer<T>)
    requires
        size * size_of::<T>() <= buffer_size(),
        can_have_any_bits::<T>(),
    ensures
        buffer.values().len() == size,
        zeroed ==> buffer.values() == Seq::new(size as nat, |i: int| value_of_zeros::<T>()),
;

pub assume_specification<T>[ SlabAllocator::create_multi_slab_buffer::<T> ](
    allocator: &mut SlabAllocator,
    size: usize,
    zeroed: bool,
) -> (buffer: MultiSlabBuffer<T>)
    requires
        size <= u32::MAX,
        can_have_any_bits::<T>(),
    ensures
        buffer.values().len() == size,
        zeroed ==> buffer.values() == Seq::new(size as nat, |i: int| value_of_zeros::<T>()),
;

pub assume_specification<T>[ MultiSlabBuffer::<T>::zero_out ](buffer: &mut MultiSlabBuffer<T>)
    ensures
        final(buffer).values() == Seq::new(
            old(buffer).values().len(),
            |i: int| value_of_zeros::<T>(),
        ),
;

pub assume_specification<T>[ <SlabBuffer<T> as Index<usize>>::index ](
    buffer: &SlabBuffer<T>,
    i: usize,
) -> (value: &<SlabBuffer<T> as Index<usize>>::Output)
    ensures
        *value == buffer.values()[i as int],
;

pub assume_specification<T>[ <SlabBuffer<T> as IndexMut<usize>>::index_mut ](
    buffer: &mut SlabBuffer<T>,
    i: usize,
) -> (value: &mut <SlabBuffer<T> as Index<usize>>::Output)
    ensures
        *value == old(buffer).values()[i as int],
        final(buffer).values() == old(buffer).values().update(i as int, *final(value)),
;

pub assume_specification<T>[ <MultiSlabBuffer<T> as Index<usize>>::index ](
    buffer: &MultiSlabBuffer<T>,
    i: usize,
) -> (value: &<MultiSlabBuffer<T> as Index<usize>>::Output)
    ensures
        *value == buffer.values()[i as int],
;

pub assume_specification<T>[ <MultiSlabBuffer<T> as IndexMut<usize>>::index_mut ](
    buffer: &mut MultiSlabBuffer<T>,
    i: usize,
) -> (value: &mut <MultiSlabBuffer<T> as Index<usize>>::Output)
    ensures
        *value == old(buffer).values()[i as int],
        final(buffer).values() == old(buffer).values().update(i as int, *final(value)),
;

} // verus!
