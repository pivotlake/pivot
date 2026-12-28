//! Reads the numbers of a page that has the differences between them.

use crate::pipeline::operator::create_error;
#[cfg(verus_only)]
use crate::pipeline::ring_memory::SlabValues;
use crate::pipeline::ring_memory::{SlabAllocator, create_slab_column};
use crate::scan::decoding::packed_numbers::read_long_packed_number;
use crate::scan::decoding::varints::{read_signed_varint, read_varint, skip_bytes};
#[cfg(verus_only)]
use crate::scan::delta_encoding::{
    DeltaHeader, add_differences, bits_of, delta_header, differences_in_blocks,
    differences_in_parts, numbers_from_differences, smaller_of, sum_of_first,
};
#[cfg(verus_only)]
use crate::scan::page_encoding::{after, packed_number, unpack};
use dispatch::UnaryError;
use dispatch::arrays::SlabColumn;
#[cfg(verus_only)]
use vstd::arithmetic::div_mod::lemma_add_mod_noop;
#[cfg(verus_only)]
use vstd::arithmetic::power2::lemma2_to64_rest;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

pub struct NumbersOfPage {
    /// The bits of each number. A column of smaller integers has only the lowest ones.
    pub numbers: SlabColumn<u64>,
    /// Where the bytes of the numbers end.
    pub end: usize,
}

/// Reads the numbers in `bytes`. Fails if there are more than `most`, or than a list has room for.
pub fn read_numbers_from_differences(
    allocator: &mut SlabAllocator,
    bytes: &[u8],
    most: usize,
) -> (result: Result<NumbersOfPage, UnaryError>)
    ensures
        result matches Ok(read) ==> {
            &&& numbers_from_differences(bytes@) == Some((read.numbers.values(), read.end as nat))
            &&& read.numbers.values().len() <= most
        },
{
    let (header, header_len) = read_header(bytes)?;
    if header.count > most as u64 || header.count > u32::MAX as u64 {
        return Err(create_error("a page has more numbers than rows"));
    }
    let mut numbers = create_slab_column(allocator, header.count as usize)?;
    if header.count == 0 {
        proof {
            assert(numbers.values() =~= Seq::empty());
        }
        return Ok(NumbersOfPage { numbers, end: header_len });
    }
    numbers.push(header.first_number as u64);
    let ghost blocks = after(bytes@, header_len as nat);
    let ghost all = differences_in_blocks(
        blocks,
        header.part_len as nat,
        header.part_count as nat,
        (header.count - 1) as nat,
    );
    let mut reader = DifferenceReader {
        bytes: skip_bytes(bytes, header_len),
        part_len: header.part_len,
        part_count: header.part_count,
        last: header.first_number as u64,
        first_number: Ghost(header.first_number as int),
        differences: Ghost(Seq::empty()),
    };
    let mut left = header.count as usize - 1;
    let mut end = header_len;
    proof {
        let first = header.first_number;
        assert(first as u64 == bits_of(first as int)) by {
            bits_of_signed(first);
        }
        assert(numbers.values() =~= add_differences(first as int, Seq::empty()));
        assert(all matches Some((differences, _)) ==> Seq::<int>::empty() + differences
            =~= differences);
    }
    while left > 0
        invariant
            left <= u32::MAX,
            reader.is_valid(numbers.values()),
            reader.part_len == header.part_len,
            reader.part_count == header.part_count,
            reader.first_number@ == header.first_number,
            numbers.values().len() + left == header.count,
            numbers.capacity() == header.count,
            ({
                let rest = differences_in_blocks(
                    reader.bytes@,
                    header.part_len as nat,
                    header.part_count as nat,
                    left as nat,
                );
                rest matches Some((differences, len)) ==> all == Some(
                    (reader.differences@ + differences, (end - header_len + len) as nat),
                )
            }),
            header_len <= end,
        decreases left,
    {
        let ghost before = reader;
        let ghost left_before = left;
        let (count, len) = reader.read_block(&mut numbers, left)?;
        left -= count;
        let Some(next_end) = end.checked_add(len) else {
            return Err(create_error("a page is longer than it can be"));
        };
        end = next_end;
        proof {
            let rest = differences_in_blocks(
                reader.bytes@,
                header.part_len as nat,
                header.part_count as nat,
                left as nat,
            );
            if let Some((differences, _)) = rest {
                let here = reader.differences@.skip(before.differences@.len() as int);
                assert(before.differences@ + (here + differences) =~= reader.differences@
                    + differences);
            }
        }
    }
    proof {
        assert(reader.differences@ + Seq::<int>::empty() =~= reader.differences@);
    }
    Ok(NumbersOfPage { numbers, end })
}

/// What a page starts with, see `DeltaHeader`.
struct Header {
    part_len: usize,
    part_count: usize,
    count: u64,
    first_number: i64,
}

/// Reads the header, and returns in how many bytes it is.
fn read_header(bytes: &[u8]) -> (result: Result<(Header, usize), UnaryError>)
    ensures
        result matches Ok((header, len)) ==> {
            &&& len <= bytes.len()
            &&& 0 < header.part_len <= u32::MAX
            &&& header.part_len % 32 == 0
            &&& 0 < header.part_count <= u32::MAX
            &&& delta_header(bytes@) == Some(
                DeltaHeader {
                    part_len: header.part_len as nat,
                    part_count: header.part_count as nat,
                    count: header.count as nat,
                    first_number: header.first_number as int,
                    len: len as nat,
                },
            )
        },
{
    let (block_len, len) = read_varint(bytes)?;
    let rest = skip_bytes(bytes, len);
    let (part_count, part_count_len) = read_varint(rest)?;
    let rest = skip_bytes(rest, part_count_len);
    let (count, count_len) = read_varint(rest)?;
    let rest = skip_bytes(rest, count_len);
    let (first_number, first_number_len) = read_signed_varint(rest)?;
    proof {
        let second_end = (len + part_count_len) as nat;
        assert(after(bytes@, 0) =~= bytes@);
        assert(after(after(bytes@, len as nat), part_count_len as nat) =~= after(
            bytes@,
            second_end,
        ));
        assert(after(after(bytes@, second_end), count_len as nat) =~= after(
            bytes@,
            second_end + count_len as nat,
        ));
    }
    if part_count == 0 || block_len == 0 || block_len > u32::MAX as u64 || part_count > u32::MAX
        as u64 || block_len % part_count != 0 {
        return Err(create_error("a page has blocks of an unknown size"));
    }
    let part_len = (block_len / part_count) as usize;
    if !part_len.is_multiple_of(32) {
        return Err(create_error("a page has blocks of an unknown size"));
    }
    proof {
        assert(part_len > 0) by (nonlinear_arith)
            requires
                part_len == block_len / part_count,
                block_len % part_count == 0,
                block_len > 0,
                part_count > 0,
        ;
        assert(part_len <= block_len) by (nonlinear_arith)
            requires
                part_len == block_len / part_count,
                part_count > 0,
        ;
    }
    let header = Header { part_len, part_count: part_count as usize, count, first_number };
    Ok((header, len + part_count_len + count_len + first_number_len))
}

/// Goes through the blocks of a page.
struct DifferenceReader<'a> {
    /// The bytes that were not read yet.
    bytes: &'a [u8],
    part_len: usize,
    part_count: usize,
    /// The bits of the last number.
    last: u64,
    first_number: Ghost<int>,
    /// The ones that were read.
    differences: Ghost<Seq<int>>,
}

/// The number after the first `count` differences.
spec fn number_after(first_number: int, differences: Seq<int>, count: nat) -> u64 {
    bits_of(first_number + sum_of_first(differences, count))
}

impl DifferenceReader<'_> {
    /// Whether `numbers` are those that the differences lead to that were read.
    spec fn is_valid(&self, numbers: Seq<u64>) -> bool {
        let differences = self.differences@;
        &&& 0 < self.part_len <= u32::MAX
        &&& self.part_len % 32 == 0
        &&& 0 < self.part_count <= u32::MAX
        &&& numbers == add_differences(self.first_number@, differences)
        &&& self.last == number_after(self.first_number@, differences, differences.len())
    }

    spec fn has_same_page(&self, other: Self) -> bool {
        &&& self.part_len == other.part_len
        &&& self.part_count == other.part_count
        &&& self.first_number == other.first_number
    }

    /// Reads up to `most` differences of the next block, and returns how many these were and in
    /// how many bytes the block is.
    fn read_block(
        &mut self,
        numbers: &mut SlabColumn<u64>,
        most: usize,
    ) -> (result: Result<(usize, usize), UnaryError>)
        requires
            old(self).is_valid(old(numbers).values()),
            0 < most <= u32::MAX,
            old(numbers).values().len() + most <= old(numbers).capacity(),
        ensures
            result matches Ok((count, len)) ==> {
                let part_len = old(self).part_len as nat;
                let part_count = old(self).part_count as nat;
                &&& final(self).is_valid(final(numbers).values())
                &&& final(self).has_same_page(*old(self))
                &&& final(numbers).values().len() == old(numbers).values().len() + count
                &&& final(numbers).capacity() == old(numbers).capacity()
                &&& 0 < count <= most
                &&& ({
                    let rest = differences_in_blocks(
                        final(self).bytes@,
                        part_len,
                        part_count,
                        (most - count) as nat,
                    );
                    let start = old(self).differences@.len() as int;
                    let here = final(self).differences@.skip(start);
                    &&& final(self).differences@ == old(self).differences@ + here
                    &&& rest matches Some((later, later_len)) ==> differences_in_blocks(
                        old(self).bytes@,
                        part_len,
                        part_count,
                        most as nat,
                    ) == Some((here + later, (len + later_len) as nat))
                })
            },
    {
        let ghost first_numbers = numbers.values();
        let ghost first_differences = self.differences@;
        let (smallest, smallest_len) = read_signed_varint(self.bytes)?;
        let after_smallest = skip_bytes(self.bytes, smallest_len);
        if after_smallest.len() < self.part_count {
            return Err(create_error("a page ends before a block does"));
        }
        let widths = slice_subrange(after_smallest, 0, self.part_count);
        let parts = skip_bytes(after_smallest, self.part_count);
        let ghost old_bytes = self.bytes@;
        self.bytes = parts;
        proof {
            assert(widths@ =~= after_smallest@.take(self.part_count as int));
            assert(self.part_len * self.part_count <= u32::MAX * u32::MAX) by (nonlinear_arith)
                requires
                    self.part_len <= u32::MAX,
                    self.part_count <= u32::MAX,
            ;
            assert(self.part_len * self.part_count > 0) by (nonlinear_arith)
                requires
                    self.part_len > 0,
                    self.part_count > 0,
            ;
        }
        let block_len = self.part_len * self.part_count;
        let count = if block_len < most {
            block_len
        } else {
            most
        };
        let mut left = count;
        let mut len: usize = 0;
        let mut part = 0;
        let ghost all = differences_in_parts(
            parts@,
            widths@,
            self.part_len as nat,
            smallest as int,
            count as nat,
        );
        proof {
            assert(widths@.skip(0) =~= widths@);
            assert(first_differences.skip(first_differences.len() as int) =~= Seq::empty());
            if let Some((differences, _)) = all {
                assert(Seq::<int>::empty() + differences =~= differences);
            }
            assert(first_differences + Seq::<int>::empty() =~= first_differences);
        }
        while part < self.part_count && left > 0
            invariant
                self.is_valid(numbers.values()),
                self.has_same_page(*old(self)),
                widths.len() == self.part_count,
                part <= self.part_count,
                left <= count <= most <= u32::MAX,
                count <= self.part_len * self.part_count,
                numbers.values().len() + left == first_numbers.len() + count,
                numbers.capacity() == old(numbers).capacity(),
                first_numbers.len() + most <= numbers.capacity(),
                left == 0 || count - left == part * self.part_len,
                self.differences@ == first_differences + self.differences@.skip(
                    first_differences.len() as int,
                ),
                self.bytes@ == after(parts@, len as nat),
                ({
                    let rest = differences_in_parts(
                        self.bytes@,
                        widths@.skip(part as int),
                        self.part_len as nat,
                        smallest as int,
                        left as nat,
                    );
                    let here = self.differences@.skip(first_differences.len() as int);
                    rest matches Some((later, later_len)) ==> all == Some(
                        (here + later, (len + later_len) as nat),
                    )
                }),
            decreases self.part_count - part,
        {
            let ghost before = self.differences@;
            let ghost left_before = left;
            let ghost len_before = len;
            let ghost bytes_before = self.bytes@;
            let width = widths[part] as u32;
            let (count_here, len_here) = self.read_part(numbers, smallest, width, left)?;
            left -= count_here;
            let Some(longer) = len.checked_add(len_here) else {
                return Err(create_error("a page is longer than it can be"));
            };
            len = longer;
            part += 1;
            proof {
                assert(widths@.skip(part - 1).drop_first() =~= widths@.skip(part as int));
                assert(after(after(parts@, len_before as nat), len_here as nat) =~= after(
                    parts@,
                    len as nat,
                ));
                let start = first_differences.len() as int;
                let new = self.differences@.skip(before.len() as int);
                assert(self.differences@.skip(start) =~= before.skip(start) + new);
                assert(self.differences@ =~= first_differences + self.differences@.skip(start));
                let rest = differences_in_parts(
                    self.bytes@,
                    widths@.skip(part as int),
                    self.part_len as nat,
                    smallest as int,
                    left as nat,
                );
                if let Some((later, _)) = rest {
                    assert(self.differences@.skip(start) + later =~= before.skip(start) + (new
                        + later));
                }
                assert(part * self.part_len == (part - 1) * self.part_len + self.part_len)
                    by (nonlinear_arith);
            }
        }
        proof {
            if left > 0 {
                assert(part == self.part_count);
                assert(self.part_count * self.part_len == self.part_len * self.part_count)
                    by (nonlinear_arith);
                assert(false);
            }
            let here = self.differences@.skip(first_differences.len() as int);
            assert(here + Seq::<int>::empty() =~= here);
            assert(all == Some((here, len as nat)));
            assert(after(after_smallest@, self.part_count as nat) == parts@);
        }
        let Some(len) = len.checked_add(smallest_len + self.part_count) else {
            return Err(create_error("a page is longer than it can be"));
        };
        Ok((count, len))
    }

    /// Reads up to `most` differences of the next part, whose numbers have `width` bits, and
    /// returns how many these were and in how many bytes the part is.
    fn read_part(
        &mut self,
        numbers: &mut SlabColumn<u64>,
        smallest: i64,
        width: u32,
        most: usize,
    ) -> (result: Result<(usize, usize), UnaryError>)
        requires
            old(self).is_valid(old(numbers).values()),
            0 < most <= u32::MAX,
            old(numbers).values().len() + most <= old(numbers).capacity(),
        ensures
            result matches Ok((count, len)) ==> {
                let start = old(self).differences@.len() as int;
                &&& final(self).is_valid(final(numbers).values())
                &&& final(self).has_same_page(*old(self))
                &&& final(numbers).values().len() == old(numbers).values().len() + count
                &&& final(numbers).capacity() == old(numbers).capacity()
                &&& width <= 64
                &&& count == smaller_of(old(self).part_len as nat, most as nat)
                &&& len == old(self).part_len * width / 8
                &&& count * width <= 8 * old(self).bytes@.len()
                &&& final(self).bytes@ == after(old(self).bytes@, len as nat)
                &&& final(self).differences@.skip(start) == unpack(
                    old(self).bytes@,
                    width as nat,
                    count as nat,
                ).map_values(|number: nat| smallest + number)
                &&& final(self).differences@ == old(self).differences@
                    + final(self).differences@.skip(start)
            },
    {
        if width > 64 {
            return Err(create_error("a number has more than 64 bits"));
        }
        let count = if self.part_len < most {
            self.part_len
        } else {
            most
        };
        proof {
            assert(count * width <= u32::MAX * 64) by (nonlinear_arith)
                requires
                    count <= u32::MAX,
                    width <= 64,
            ;
            assert(self.part_len * width <= u32::MAX * 64) by (nonlinear_arith)
                requires
                    self.part_len <= u32::MAX,
                    width <= 64,
            ;
        }
        if (count * width as usize + 7) / 8 > self.bytes.len() {
            return Err(create_error("a page ends before a block does"));
        }
        let bytes = self.bytes;
        let first_number = self.first_number;
        let ghost before = self.differences@;
        let ghost packed = unpack(bytes@, width as nat, count as nat).map_values(
            |number: nat| smallest + number,
        );
        let ghost all = before + packed;
        let mut last = self.last;
        proof {
            assert(before + packed.take(0) =~= before);
            sums_depend_on_first(before, packed, before.len());
        }
        for i in 0..count
            invariant
                width <= 64,
                count <= u32::MAX,
                count * width <= 8 * bytes.len(),
                packed == unpack(bytes@, width as nat, count as nat).map_values(
                    |number: nat| smallest + number,
                ),
                packed.len() == count,
                all == before + packed,
                numbers.values().len() == before.len() + i + 1,
                numbers.capacity() == old(numbers).capacity(),
                before.len() + 1 + count <= numbers.capacity(),
                numbers.values() == add_differences(first_number@, before + packed.take(i as int)),
                last == number_after(first_number@, all, (before.len() + i) as nat),
        {
            proof {
                assert((i + 1) * width <= count * width) by (nonlinear_arith)
                    requires
                        i + 1 <= count,
                ;
            }
            let number = read_long_packed_number(bytes, width, i);
            let ghost earlier = last;
            last = last.wrapping_add(smallest as u64).wrapping_add(number);
            proof {
                let count_before = (before.len() + i) as nat;
                let sum = first_number@ + sum_of_first(all, count_before);
                assert(all[count_before as int] == smallest + number);
                add_to_bits(sum, smallest, number);
                let read = before + packed.take(i as int);
                let next = before + packed.take(i + 1);
                assert(next =~= read.push(smallest + number));
                assert(numbers.values().push(last) =~= add_differences(first_number@, next)) by {
                    assert forall|k: int| 0 <= k <= next.len() implies #[trigger] add_differences(
                        first_number@,
                        next,
                    )[k] == numbers.values().push(last)[k] by {
                        sums_are_equal(next, all, k as nat);
                        if k <= read.len() {
                            sums_are_equal(read, all, k as nat);
                        }
                    }
                }
            }
            numbers.push(last);
        }
        let len = self.part_len * width as usize / 8;
        let bytes_left = self.bytes.len();
        self.last = last;
        self.differences = Ghost(all);
        self.bytes = if len <= bytes_left {
            skip_bytes(bytes, len)
        } else {
            slice_subrange(bytes, 0, 0)
        };
        proof {
            assert(packed.take(count as int) =~= packed);
            assert(all.skip(before.len() as int) =~= packed);
            if len > bytes_left {
                assert(self.bytes@ =~= Seq::empty());
            }
        }
        Ok((count, len))
    }
}

/// The sum of the first numbers only depends on these.
proof fn sums_are_equal(left: Seq<int>, right: Seq<int>, count: nat)
    requires
        count <= left.len(),
        count <= right.len(),
        forall|i: int| 0 <= i < count ==> left[i] == right[i],
    ensures
        sum_of_first(left, count) == sum_of_first(right, count),
    decreases count,
{
    if count > 0 {
        sums_are_equal(left, right, (count - 1) as nat);
    }
}

proof fn sums_depend_on_first(first: Seq<int>, last: Seq<int>, count: nat)
    requires
        count <= first.len(),
    ensures
        sum_of_first(first + last, count) == sum_of_first(first, count),
{
    sums_are_equal(first + last, first, count);
}

proof fn bits_of_signed(number: i64)
    ensures
        number as u64 == bits_of(number as int),
{
    lemma2_to64_rest();
    assert(number >= 0 ==> number as u64 == number) by (bit_vector);
    assert(number < 0 ==> number as u64 == number + 0x1_0000_0000_0000_0000) by (bit_vector);
}

/// Adding the bits of two numbers gives the bits of their sum.
proof fn add_to_bits(sum: int, smallest: i64, number: u64)
    ensures
        bits_of(sum).wrapping_add(smallest as u64).wrapping_add(number) == bits_of(
            sum + (smallest + number),
        ),
{
    let modulus = 0x1_0000_0000_0000_0000int;
    lemma2_to64_rest();
    bits_of_signed(smallest);
    lemma_add_mod_noop(sum, smallest as int, modulus);
    lemma_add_mod_noop(sum + smallest, number as int, modulus);
    let first = bits_of(sum).wrapping_add(smallest as u64);
    assert(first == bits_of(sum + smallest));
}

} // verus!
