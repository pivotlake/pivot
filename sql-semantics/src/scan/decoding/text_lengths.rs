//! Reads the lengths that a page of texts starts with if it has all of them before the first text.

#[cfg(verus_only)]
use crate::facts::differences::{a_page_has_each_number, bytes_after_both};
#[cfg(verus_only)]
use crate::facts::first_bytes::{delta_header_is_in_first_bytes, signed_varint_is_in_first_bytes};
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::{SlabAllocator, clear_slab_column, create_slab_column};
#[cfg(verus_only)]
use crate::pipeline::ring_memory::{SlabValues, group_ring_memory};
#[cfg(verus_only)]
use crate::scan::decoding::differences::is_converted;
use crate::scan::decoding::differences::{
    DifferenceReader, MOST_IN_HEADER, MOST_IN_NUMBER, read_header,
};
use crate::scan::decoding::pieces::{BytesToRead, Piece};
#[cfg(verus_only)]
use crate::scan::decoding::split_bytes::is_part_at;
use crate::scan::decoding::varints::read_signed_varint;
#[cfg(verus_only)]
use crate::scan::delta_encoding::{
    add_differences, delta_header, differences_in_blocks, differences_in_parts, len_of_texts,
    number_from_differences, numbers_from_differences, signed_varint, smaller_of,
};
#[cfg(verus_only)]
use crate::scan::page_encoding::after;
use dispatch::UnaryError;
use dispatch::arrays::SlabColumn;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

/// Whether these are the lengths of the texts from the one at `first` on, in a page with these
/// `bytes`.
pub open spec fn are_lengths_from(bytes: Seq<u8>, lengths: Seq<u32>, first: int) -> bool {
    numbers_from_differences(bytes) matches Some((all, _)) && {
        &&& 0 <= first
        &&& first + lengths.len() <= all.len()
        &&& forall|i: int|
            0 <= i < lengths.len() ==> #[trigger] lengths[i] == all[first + i] as u32
    }
}

/// Whether the text at `i` starts at `start`, in a page with these `bytes`. If it has `i` texts,
/// this is where the last one ends.
pub open spec fn starts_after_lengths(bytes: Seq<u8>, i: int, start: int) -> bool {
    &&& start <= bytes.len()
    &&& numbers_from_differences(bytes) matches Some((all, end)) && {
        &&& 0 <= i <= all.len()
        &&& start == end + len_of_texts(all, i as nat)
    }
}

/// How many bytes the texts with these lengths have, which are those from the one at `first` on.
#[inline(always)]
pub fn add_lengths(lengths: &[u32], bytes: Ghost<Seq<u8>>, first: Ghost<int>) -> (len: u64)
    requires
        are_lengths_from(bytes@, lengths@, first@),
        lengths.len() <= u32::MAX,
    ensures
        len <= lengths.len() * u32::MAX,
        ({
            let (all, _) = numbers_from_differences(bytes@)->0;
            len == len_of_texts(all, (first@ + lengths.len()) as nat) - len_of_texts(
                all,
                first@ as nat,
            )
        }),
{
    let ghost all = (numbers_from_differences(bytes@)->0).0;
    let mut len: u64 = 0;
    for i in 0..lengths.len()
        invariant
            lengths.len() <= u32::MAX,
            0 <= first@,
            all == (numbers_from_differences(bytes@)->0).0,
            are_lengths_from(bytes@, lengths@, first@),
            len <= i * u32::MAX,
            len == len_of_texts(all, (first@ + i) as nat) - len_of_texts(all, first@ as nat),
    {
        proof {
            assert(i * u32::MAX + u32::MAX <= u64::MAX) by (nonlinear_arith)
                requires
                    i < u32::MAX,
            ;
        }
        len += lengths[i] as u64;
    }
    len
}

/// The most lengths that are read at a time.
pub const LENGTHS_AT_ONCE: usize = 16_384;

/// The lengths of the texts of a page. It has some of them at a time, so there is no limit to how
/// many texts a page can have.
pub struct TextLengths {
    /// It is after the last one of `lengths`.
    reader: DifferenceReader,
    lengths: SlabColumn<u32>,
    /// Which text has the first one of them.
    first: usize,
    /// How many texts the page has.
    count: usize,
}

impl TextLengths {
    /// Whether it is for the page with these `bytes`, and can go on with the text at `next`.
    pub closed spec fn is_in(&self, bytes: Seq<u8>, next: int) -> bool {
        let lengths = self.lengths.values();
        &&& numbers_from_differences(bytes) matches Some((all, _)) && all.len() == self.count
        &&& are_lengths_from(bytes, lengths, self.first as int)
        &&& lengths.len() <= LENGTHS_AT_ONCE
        &&& self.first <= next <= self.first + lengths.len()
        &&& self.reader.is_in(bytes, (self.first + lengths.len()) as nat)
        &&& self.lengths.capacity() == smaller_of(LENGTHS_AT_ONCE as nat, self.count as nat)
    }

    /// Also returns where the first text starts. Fails if the page has more than `most` texts.
    pub fn new(allocator: &mut SlabAllocator, bytes: BytesToRead<'_>, most: usize) -> (result:
        Result<(Self, usize), UnaryError>)
        ensures
            result matches Ok((lengths, start)) ==> {
                &&& lengths.is_in(bytes.bytes(), 0)
                &&& starts_after_lengths(bytes.bytes(), 0, start as int)
            },
    {
        let (count, end) = find_end_of_numbers(bytes)?;
        if count > most {
            return Err(create_error("a page has more texts than rows"));
        }
        let capacity = if count < LENGTHS_AT_ONCE {
            count
        } else {
            LENGTHS_AT_ONCE
        };
        let lengths = create_slab_column(allocator, capacity)?;
        let reader = DifferenceReader::new(bytes)?;
        Ok((TextLengths { reader, lengths, first: 0, count }, end))
    }

    /// Some of the lengths from that of the text at `next` on, which are one or more. Fails if the
    /// page does not have that text.
    #[inline(always)]
    pub fn get_from(&mut self, bytes: BytesToRead<'_>, next: usize) -> (result: Result<
        &[u32],
        UnaryError,
    >)
        requires
            old(self).is_in(bytes.bytes(), next as int),
        ensures
            result matches Ok(lengths) ==> {
                &&& 0 < lengths.len() <= LENGTHS_AT_ONCE
                &&& are_lengths_from(bytes.bytes(), lengths@, next as int)
                &&& forall|i: int|
                    next <= i <= next + lengths.len() ==> #[trigger] final(self).is_in(
                        bytes.bytes(),
                        i,
                    )
            },
    {
        if next - self.first == self.lengths.len() {
            self.read_more(bytes)?;
        }
        let all = self.lengths.as_slice();
        Ok(slice_subrange(all, next - self.first, all.len()))
    }

    /// Goes on with the lengths after those that it has.
    #[inline(never)]
    fn read_more(&mut self, bytes: BytesToRead<'_>) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_in(bytes.bytes(), old(self).first + old(self).lengths.values().len()),
        ensures
            result is Ok ==> {
                &&& final(self).is_in(bytes.bytes(), final(self).first as int)
                &&& final(self).first == old(self).first + old(self).lengths.values().len()
                &&& 0 < final(self).lengths.values().len() <= LENGTHS_AT_ONCE
            },
    {
        broadcast use group_ring_memory;

        let ghost all = bytes.bytes();
        let first = self.first + self.lengths.len();
        let left = self.count - first;
        if left == 0 {
            return Err(create_error("a page has less texts than values"));
        }
        let count = if left < LENGTHS_AT_ONCE {
            left
        } else {
            LENGTHS_AT_ONCE
        };
        clear_slab_column(&mut self.lengths);
        let places = self.lengths.spare_mut(count);
        let keep_len = |number: u64| -> (len: u32)
            ensures
                len == number as u32,
            { number as u32 };
        let _size = self.reader.read(bytes, places, keep_len, Ghost(first as nat))?;
        self.first = first;
        proof {
            let (numbers, _) = numbers_from_differences(all)->0;
            let lengths = self.lengths.values();
            assert(lengths =~= places@);
            assert forall|i: int| 0 <= i < count implies #[trigger] lengths[i] == numbers[first
                + i] as u32 by {
                a_page_has_each_number(all, (first + i) as nat);
                assert(is_converted(all, (first + i) as nat, places[i], _size, keep_len));
            }
        }
        Ok(())
    }
}

/// Finds how many numbers there are, and where the last block of their differences ends. This only
/// reads how many bits each part of a block has, and not the numbers.
pub fn find_end_of_numbers(bytes: BytesToRead<'_>) -> (result: Result<(usize, usize), UnaryError>)
    ensures
        result matches Ok((count, end)) ==> {
            &&& numbers_from_differences(bytes.bytes()) matches Some((numbers, numbers_end))
                && numbers.len() == count && numbers_end == end
            &&& end <= bytes.bytes().len()
        },
{
    let ghost all = bytes.bytes();
    let byte_count = bytes.count_bytes()?;
    let mut piece = Piece::create_empty();
    piece.go_to_some(bytes, 0, MOST_IN_HEADER)?;
    let first_bytes = piece.get_from(0, Ghost(all));
    let (header, header_len) = read_header(first_bytes)?;
    proof {
        assert(all.take(first_bytes.len() as int) =~= first_bytes@);
        delta_header_is_in_first_bytes(all, first_bytes@);
    }
    if header.count > usize::MAX as u64 {
        return Err(create_error("a page has more numbers than rows"));
    }
    let count = header.count as usize;
    if count == 0 {
        return Ok((0, header_len));
    }
    let (part_len, part_count) = (header.part_len, header.part_count);
    let mut left = count - 1;
    let mut end = header_len;
    let ghost blocks = after(all, header_len as nat);
    while left > 0
        invariant
            all == bytes.bytes(),
            byte_count == all.len(),
            piece.is_of(all),
            0 < part_len <= u32::MAX,
            part_len % 32 == 0,
            0 < part_count <= u32::MAX,
            header_len <= end <= byte_count,
            left < count,
            differences_in_blocks(
                after(all, end as nat),
                part_len as nat,
                part_count as nat,
                left as nat,
            ) matches Some((later, len)) ==> {
                &&& differences_in_blocks(
                    after(all, header_len as nat),
                    part_len as nat,
                    part_count as nat,
                    (count - 1) as nat,
                ) matches Some((differences, all_len)) && {
                    &&& differences.len() == count - 1 - left + later.len()
                    &&& header_len + all_len == end + len
                }
            },
        decreases left,
    {
        let (here, block_end) = find_end_of_block(
            bytes,
            &mut piece,
            end,
            byte_count,
            part_len,
            part_count,
            left,
        )?;
        left -= here;
        end = block_end;
    }
    proof {
        let header = delta_header(all)->0;
        let none = differences_in_blocks(
            after(all, end as nat),
            part_len as nat,
            part_count as nat,
            0,
        );
        assert(none == Some((Seq::<int>::empty(), 0nat)));
    }
    Ok((count, end))
}

/// The same for the block at `start`, if there are `left` differences from there on. Returns how
/// many of these it has, and where it ends.
fn find_end_of_block<'a>(
    bytes: BytesToRead<'a>,
    piece: &mut Piece<'a>,
    start: usize,
    byte_count: usize,
    part_len: usize,
    part_count: usize,
    left: usize,
) -> (result: Result<(usize, usize), UnaryError>)
    requires
        old(piece).is_of(bytes.bytes()),
        start <= byte_count == bytes.bytes().len(),
        0 < part_len <= u32::MAX,
        part_len % 32 == 0,
        0 < part_count <= u32::MAX,
        0 < left,
    ensures
        result matches Ok((here, end)) ==> {
            let all = bytes.bytes();
            let (part_len, part_count) = (part_len as nat, part_count as nat);
            &&& final(piece).is_of(all)
            &&& 0 < here <= left
            &&& start <= end <= byte_count
            &&& differences_in_blocks(
                after(all, end as nat),
                part_len,
                part_count,
                (left - here) as nat,
            ) matches Some((later, len)) ==> {
                &&& differences_in_blocks(
                    after(all, start as nat),
                    part_len,
                    part_count,
                    left as nat,
                ) matches Some((differences, all_len)) && {
                    &&& differences.len() == here + later.len()
                    &&& start + all_len == end + len
                }
            }
        },
{
    let ghost all = bytes.bytes();
    piece.go_to_some(bytes, start, MOST_IN_NUMBER + part_count)?;
    let first_bytes = piece.get_from(start, Ghost(all));
    let (_smallest, smallest_len) = read_signed_varint(first_bytes)?;
    let ghost block = after(all, start as nat);
    proof {
        assert(block.take(first_bytes.len() as int) =~= first_bytes@);
        signed_varint_is_in_first_bytes(block, first_bytes@);
    }
    if first_bytes.len() - smallest_len < part_count {
        return Err(create_error("a page ends before a block does"));
    }
    let widths = slice_subrange(first_bytes, smallest_len, smallest_len + part_count);
    let mut end = start + smallest_len + part_count;
    let mut here = 0;
    let ghost most_here = smaller_of(part_len as nat * part_count as nat, left as nat);
    let ghost parts = after(all, end as nat);
    let ghost parts_start = end;
    let mut i = 0;
    proof {
        bytes_after_both(all, start as nat, smallest_len as nat);
        bytes_after_both(all, start as nat, (smallest_len + part_count) as nat);
        bytes_after_both(block, smallest_len as nat, part_count as nat);
        assert(after(block, smallest_len as nat).take(part_count as int) =~= widths@);
        assert(widths@.skip(0) =~= widths@);
        assert(part_len * part_count > 0) by (nonlinear_arith)
            requires
                part_len > 0,
                part_count > 0,
        ;
    }
    while i < part_count && here < left
        invariant
            byte_count == all.len(),
            0 < part_len <= u32::MAX,
            part_len % 32 == 0,
            widths.len() == part_count,
            i <= part_count,
            here <= left,
            here == smaller_of(i as nat * part_len as nat, left as nat),
            most_here == smaller_of(part_len as nat * part_count as nat, left as nat),
            here <= most_here,
            parts_start <= end <= byte_count,
            parts == after(all, parts_start as nat),
            differences_in_parts(
                after(all, end as nat),
                widths@.skip(i as int),
                part_len as nat,
                _smallest as int,
                (most_here - here) as nat,
            ) matches Some((later, len)) ==> {
                &&& differences_in_parts(
                    parts,
                    widths@,
                    part_len as nat,
                    _smallest as int,
                    most_here,
                ) matches Some((differences, all_len)) && {
                    &&& differences.len() == here + later.len()
                    &&& parts_start + all_len == end + len
                }
            },
        decreases part_count - i,
    {
        let width = widths[i] as usize;
        if width > 64 {
            return Err(create_error("a number has more than 64 bits"));
        }
        proof {
            assert(part_len * width <= u32::MAX * 64) by (nonlinear_arith)
                requires
                    part_len <= u32::MAX,
                    width <= 64,
            ;
        }
        let len = part_len * width / 8;
        if len > byte_count - end {
            return Err(create_error("a page ends before a block does"));
        }
        let count = if part_len < left - here {
            part_len
        } else {
            left - here
        };
        proof {
            let left_here = (most_here - here) as nat;
            assert(i * part_len + part_len <= part_len * part_count) by (nonlinear_arith)
                requires
                    i < part_count,
            ;
            assert((i + 1) * part_len == i * part_len + part_len) by (nonlinear_arith);
            assert(count == smaller_of(part_len as nat, left_here));
            a_part_has_its_bytes(part_len as nat, width as nat, count as nat);
            bytes_after_both(all, end as nat, len as nat);
            assert(widths@.skip(i as int).drop_first() =~= widths@.skip(i + 1));
        }
        end += len;
        here += count;
        i += 1;
    }
    proof {
        assert(part_count * part_len == part_len * part_count) by (nonlinear_arith);
        assert(here == most_here);
        let none = differences_in_parts(
            after(all, end as nat),
            widths@.skip(i as int),
            part_len as nat,
            _smallest as int,
            0,
        );
        assert(none == Some((Seq::<int>::empty(), 0nat)));
        bytes_after_both(all, parts_start as nat, (end - parts_start) as nat);
    }
    Ok((here, end))
}

/// If a part has room for `part_len` numbers of `width` bits, it has that for fewer ones.
proof fn a_part_has_its_bytes(part_len: nat, width: nat, count: nat)
    requires
        part_len % 32 == 0,
        count <= part_len,
    ensures
        count * width <= 8 * (part_len * width / 8),
{
    let groups = part_len / 32;
    assert(part_len * width == 8 * (4 * groups * width)) by (nonlinear_arith)
        requires
            part_len == 32 * groups,
    ;
    assert(count * width <= part_len * width) by (nonlinear_arith)
        requires
            count <= part_len,
    ;
}

} // verus!
