//! What dispatch promises about its functions on lists of bits, like the marks that say which rows
//! of a column are not NULL. Each byte is for eight rows, and its least significant bit for the
//! first of them. A `BitmapBuilder` is such a list that grows, in the memory of the ring.

#[cfg(verus_only)]
use crate::pipeline::column::is_marked;
use crate::pipeline::ring_memory::SlabValues;
#[cfg(verus_only)]
use crate::pipeline::ring_memory::{SlabAllocator, buffer_size};
use arrow_buffer::Buffer;
use dispatch::arrays::BitmapBuilder;
#[cfg(verus_only)]
use dispatch::arrays::{append_bits, count_set, expand_present, set_bit, set_run};
use vstd::prelude::*;

verus! {

pub open spec fn is_bit_set(bytes: Seq<u8>, bit: int) -> bool {
    is_marked(bytes[bit / 8], bit % 8)
}

/// How many of the `count` bits from `first` on are set.
pub open spec fn count_set_bits(bytes: Seq<u8>, first: int, count: nat) -> nat
    decreases count,
{
    if count == 0 {
        0
    } else {
        let earlier = count_set_bits(bytes, first, (count - 1) as nat);
        if is_bit_set(bytes, first + count - 1) {
            earlier + 1
        } else {
            earlier
        }
    }
}

/// Whether none of the `count` bits from `first` on is set.
pub open spec fn are_zeros(bytes: Seq<u8>, first: int, count: int) -> bool {
    forall|bit: int| first <= bit < first + count ==> !#[trigger] is_bit_set(bytes, bit)
}

/// Copies `count` bits of `src` to a place whose bits are zeros.
pub assume_specification[ append_bits ](
    dst: &mut [u8],
    dst_bit: usize,
    src: &[u8],
    src_bit: usize,
    count: usize,
)
    requires
        dst_bit + count <= 8 * old(dst).len(),
        src_bit + count <= 8 * src.len(),
        are_zeros(old(dst)@, dst_bit as int, count as int),
    ensures
        final(dst).len() == old(dst).len(),
        forall|bit: int|
            0 <= bit < 8 * final(dst).len() ==> #[trigger] is_bit_set(final(dst)@, bit)
                == if dst_bit <= bit < dst_bit + count {
                is_bit_set(src@, src_bit + (bit - dst_bit))
            } else {
                is_bit_set(old(dst)@, bit)
            },
;

/// Sets `count` bits that are zeros.
pub assume_specification[ set_run ](dst: &mut [u8], start: usize, count: usize)
    requires
        start + count <= 8 * old(dst).len(),
        are_zeros(old(dst)@, start as int, count as int),
    ensures
        final(dst).len() == old(dst).len(),
        forall|bit: int|
            0 <= bit < 8 * final(dst).len() ==> #[trigger] is_bit_set(final(dst)@, bit) == (start
                <= bit < start + count || is_bit_set(old(dst)@, bit)),
;

/// Gives a bit that is zero this `value`.
pub assume_specification[ set_bit ](dst: &mut [u8], bit: usize, value: bool)
    requires
        bit < 8 * old(dst).len(),
        !is_bit_set(old(dst)@, bit as int),
    ensures
        final(dst).len() == old(dst).len(),
        forall|other: int|
            0 <= other < 8 * final(dst).len() ==> #[trigger] is_bit_set(final(dst)@, other)
                == if other == bit {
                value
            } else {
                is_bit_set(old(dst)@, other)
            },
;

pub assume_specification[ count_set ](bytes: &[u8], first: usize, count: usize) -> (set: usize)
    requires
        first + count <= 8 * bytes.len(),
    ensures
        set == count_set_bits(bytes@, first as int, count as nat),
;

/// The first `present` of `slots` have the values of the rows whose bit in `presence` is set, where
/// that of the first row is at `first_bit`. This moves each value to its row, and writes `default`
/// to the others.
pub assume_specification<T: Copy>[ expand_present::<T> ](
    slots: &mut [T],
    present: usize,
    presence: &[u8],
    first_bit: usize,
    default: T,
)
    requires
        first_bit + old(slots).len() <= 8 * presence.len(),
        present == count_set_bits(presence@, first_bit as int, old(slots).len() as nat),
    ensures
        final(slots).len() == old(slots).len(),
        forall|row: int|
            0 <= row < final(slots).len() ==> #[trigger] final(slots)[row] == if is_bit_set(
                presence@,
                first_bit + row,
            ) {
                old(slots)[count_set_bits(presence@, first_bit as int, row as nat) as int]
            } else {
                default
            },
;

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExBitmapBuilder(BitmapBuilder);

impl SlabValues<bool> for BitmapBuilder {
    uninterp spec fn values(&self) -> Seq<bool>;

    uninterp spec fn capacity(&self) -> nat;
}

pub assume_specification[ BitmapBuilder::with_capacity ](
    allocator: &mut SlabAllocator,
    capacity: usize,
) -> (builder: BitmapBuilder)
    requires
        capacity <= 8 * buffer_size(),
    ensures
        builder.values() == Seq::<bool>::empty(),
        builder.capacity() == capacity,
;

pub assume_specification[ BitmapBuilder::len ](builder: &BitmapBuilder) -> (len: usize)
    ensures
        len == builder.values().len(),
;

pub assume_specification[ BitmapBuilder::is_empty ](builder: &BitmapBuilder) -> (is_empty: bool)
    ensures
        is_empty == (builder.values().len() == 0),
;

/// Adds `count` bits of `src`, from the one at `src_bit` on.
pub assume_specification[ BitmapBuilder::append_bits ](
    builder: &mut BitmapBuilder,
    src: &[u8],
    src_bit: usize,
    count: usize,
)
    requires
        old(builder).values().len() + count <= old(builder).capacity(),
        src_bit + count <= 8 * src.len(),
    ensures
        final(builder).values() == old(builder).values() + Seq::new(
            count as nat,
            |i: int| is_bit_set(src@, src_bit + i),
        ),
        final(builder).capacity() == old(builder).capacity(),
;

/// Adds `count` bits that are all the same.
pub assume_specification[ BitmapBuilder::append_run ](
    builder: &mut BitmapBuilder,
    value: bool,
    count: usize,
)
    requires
        old(builder).values().len() + count <= old(builder).capacity(),
    ensures
        final(builder).values() == old(builder).values() + Seq::new(count as nat, |i: int| value),
        final(builder).capacity() == old(builder).capacity(),
;

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExBuffer(Buffer);

/// The bytes of a buffer of Arrow.
pub uninterp spec fn bytes_of_arrow_buffer(buffer: Buffer) -> Seq<u8>;

/// The bytes that have the bits, where the first byte has the first eight of them.
pub assume_specification[ BitmapBuilder::into_buffer ](builder: BitmapBuilder) -> (buffer: Buffer)
    ensures
        builder.values().len() <= 8 * bytes_of_arrow_buffer(buffer).len(),
        forall|bit: int|
            0 <= bit < builder.values().len() ==> #[trigger] is_bit_set(
                bytes_of_arrow_buffer(buffer),
                bit,
            ) == builder.values()[bit],
;

pub assume_specification[ Buffer::as_slice ](buffer: &Buffer) -> (bytes: &[u8])
    ensures
        bytes@ == bytes_of_arrow_buffer(*buffer),
;

/// The last `present` bits are those of the rows whose bit in `presence` is set, where that of the
/// first of the `rows` is at `first_bit`. This moves each bit to its row, and the others get zeros.
pub assume_specification[ BitmapBuilder::expand_present ](
    builder: &mut BitmapBuilder,
    rows: usize,
    present: usize,
    presence: &[u8],
    first_bit: usize,
)
    requires
        present <= old(builder).values().len(),
        old(builder).values().len() - present + rows <= old(builder).capacity(),
        first_bit + rows <= 8 * presence.len(),
        present == count_set_bits(presence@, first_bit as int, rows as nat),
    ensures
        final(builder).capacity() == old(builder).capacity(),
        final(builder).values() == ({
            let start = old(builder).values().len() - present;
            old(builder).values().take(start) + Seq::new(
                rows as nat,
                |row: int|
                    is_bit_set(presence@, first_bit + row) && old(builder).values()[start
                        + count_set_bits(presence@, first_bit as int, row as nat)],
            )
        }),
;

} // verus!
