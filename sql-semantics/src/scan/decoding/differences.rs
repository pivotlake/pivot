//! Reads the numbers of a page that has the differences between them.

#[cfg(verus_only)]
use crate::facts::differences::{
    a_block_starts_with_a_part, a_page_has_each_number, add_to_bits, bits_of_signed,
    bytes_after_both, differences_from_part, number_after, small_numbers_are_their_bits,
    sums_are_equal,
};
#[cfg(verus_only)]
use crate::facts::packed_bits::number_at_bit;
use crate::pipeline::blocks::write_block;
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::{SlabAllocator, create_slab_column};
#[cfg(verus_only)]
use crate::pipeline::ring_memory::{SlabValues, group_ring_memory};
#[cfg(verus_only)]
use crate::scan::decoding::packed_numbers::numbers_without_bits_are_zeros;
use crate::scan::decoding::packed_numbers::{GROUP_LEN, read_long_group, read_long_packed_number};
use crate::scan::decoding::varints::{read_signed_varint, read_varint, skip_bytes};
use crate::scan::delta_encoding::DeltaHeader;
#[cfg(verus_only)]
use crate::scan::delta_encoding::{
    bits_of, delta_header, differences_in_blocks, number_from_differences,
    numbers_from_differences, smaller_of, sum_of_first,
};
#[cfg(verus_only)]
use crate::scan::page_encoding::{after, packed_number};
use dispatch::UnaryError;
use dispatch::arrays::SlabColumn;
#[cfg(verus_only)]
use vstd::arithmetic::power2::lemma2_to64_rest;
use vstd::prelude::*;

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
    broadcast use group_ring_memory;

    let mut reader = DifferenceReader::new(bytes)?;
    let count = reader.count_left(bytes, Ghost(0));
    if count > most {
        return Err(create_error("a page has more numbers than rows"));
    }
    let mut numbers = create_slab_column(allocator, count)?;
    let places = numbers.spare_mut(count);
    let keep = |number: u64| -> (kept: u64)
        ensures
            kept == number,
        { number };
    reader.read(bytes, places, keep, Ghost(0))?;
    let ghost read = places@;
    let end = reader.find_end(bytes, Ghost(count as nat))?;
    proof {
        let (all, _) = numbers_from_differences(bytes@)->0;
        assert forall|i: int| 0 <= i < count implies #[trigger] read[i] == all[i] by {
            a_page_has_each_number(bytes@, i as nat);
            assert(is_converted(bytes@, i as nat, read[i], keep));
        }
        assert(numbers.values() =~= all);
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

/// Goes through the numbers of a page. It unpacks `GROUP_LEN` differences at a time.
pub struct DifferenceReader {
    /// How many differences a part of a block has, and how many parts a block.
    part_len: usize,
    part_count: usize,
    /// How many numbers of the page were not unpacked yet.
    left: usize,
    /// Where the current part starts, how many bits it has for each difference, and how many of
    /// them were unpacked.
    part_start: usize,
    width: u32,
    unpacked: usize,
    /// Where the block has the widths of the parts after it, and how many these are.
    widths_start: usize,
    parts_left: usize,
    smallest: i64,
    /// The bits of the last number that was unpacked.
    last: u64,
    /// Numbers that were unpacked before there was a place for them. Those from `kept_start` to
    /// `kept_end` were not read yet.
    kept: [u64; GROUP_LEN],
    kept_start: usize,
    kept_end: usize,
    /// All differences that were unpacked.
    differences: Ghost<Seq<int>>,
}

/// Whether `place` has what the number at `i` was converted to.
#[verifier::prophetic]
pub open spec fn is_converted<T, F: Fn(u64) -> T>(
    bytes: Seq<u8>,
    i: nat,
    place: T,
    convert: F,
) -> bool {
    number_from_differences(bytes, i) matches Some(number) && convert.ensures((number,), place)
}

impl DifferenceReader {
    /// Whether it is for the page with these `bytes`, and `done` numbers were read.
    pub closed spec fn is_in(&self, bytes: Seq<u8>, done: nat) -> bool {
        &&& delta_header(bytes) matches Some(header) && {
            &&& self.is_valid(bytes, header, 0)
            &&& done + self.numbers_left() == header.count
        }
        &&& forall|k: int|
            self.kept_start <= k < self.kept_end ==> number_from_differences(
                bytes,
                (done + k - self.kept_start) as nat,
            ) == Some(#[trigger] self.kept[k])
    }

    /// How many numbers were not read.
    pub closed spec fn numbers_left(&self) -> nat {
        (self.left + self.kept_end - self.kept_start) as nat
    }

    spec fn part_end(&self) -> nat {
        self.part_start as nat + self.part_len as nat * self.width as nat / 8
    }

    spec fn widths(&self, bytes: Seq<u8>) -> Seq<u8> {
        after(bytes, self.widths_start as nat).take(self.parts_left as int)
    }

    /// The next `count` differences of the current part.
    spec fn differences_here(&self, bytes: Seq<u8>, count: nat) -> Seq<int> {
        let part = after(bytes, self.part_start as nat);
        Seq::new(
            count,
            |i: int| self.smallest + packed_number(part, self.width as nat, self.unpacked + i),
        )
    }

    /// The next `count` differences, and where in the page they end.
    spec fn later_differences(&self, bytes: Seq<u8>, count: nat) -> Option<(Seq<int>, nat)> {
        let here = smaller_of((self.part_len - self.unpacked) as nat, count);
        let later = differences_from_part(
            after(bytes, self.part_end()),
            self.widths(bytes),
            self.part_len as nat,
            self.part_count as nat,
            self.smallest as int,
            (count - here) as nat,
        );
        match later {
            Some((later, len)) => Some(
                (self.differences_here(bytes, here) + later, self.part_end() + len),
            ),
            None => None,
        }
    }

    /// Whether the next `count` differences are the ones that the page has after those that were
    /// unpacked.
    spec fn can_go_on(&self, bytes: Seq<u8>, header: DeltaHeader, count: nat) -> bool {
        self.later_differences(bytes, count) matches Some((later, end)) ==> {
            &&& differences_in_blocks(
                after(bytes, header.len),
                header.part_len,
                header.part_count,
                self.differences@.len() + count,
            ) matches Some((all, len)) && {
                &&& all == self.differences@ + later
                &&& header.len + len == end
            }
        }
    }

    /// `least` is 1 at the start of a part or a block. The differences before that do not end there
    /// but where the last part ends.
    spec fn is_valid(&self, bytes: Seq<u8>, header: DeltaHeader, least: nat) -> bool {
        &&& self.is_at_part(bytes, header)
        &&& forall|count: nat|
            least <= count <= self.left ==> #[trigger] self.can_go_on(bytes, header, count)
    }

    spec fn is_at_part(&self, bytes: Seq<u8>, header: DeltaHeader) -> bool {
        let bytes_left = bytes.len() - self.part_start;
        &&& self.part_len == header.part_len && self.part_count == header.part_count
        &&& 0 < self.part_len <= u32::MAX && self.part_len % 32 == 0
        &&& 0 < self.part_count <= u32::MAX
        &&& self.unpacked <= self.part_len
        &&& self.left > 0 ==> self.unpacked % GROUP_LEN == 0
        &&& self.width <= 64
        &&& 0 <= bytes_left
        &&& smaller_of(self.part_len as nat, (self.unpacked + self.left) as nat) * self.width <= 8
            * bytes_left
        &&& self.widths_start + self.parts_left <= bytes.len()
        &&& self.last == number_after(
            header.first_number,
            self.differences@,
            self.differences@.len(),
        )
        &&& self.kept_start <= self.kept_end <= GROUP_LEN
        &&& header.count <= usize::MAX
        &&& if header.count == 0 {
            self.left == 0 && self.part_end() == header.len
        } else {
            self.differences@.len() + 1 + self.left == header.count
        }
    }

    pub fn new(bytes: &[u8]) -> (result: Result<Self, UnaryError>)
        ensures
            result matches Ok(reader) ==> reader.is_in(bytes@, 0),
    {
        let (header, header_len) = read_header(bytes)?;
        if header.count > usize::MAX as u64 {
            return Err(create_error("a page has more numbers than rows"));
        }
        let count = header.count as usize;
        let first_number = header.first_number as u64;
        let (left, kept_end) = if count == 0 {
            (0, 0)
        } else {
            (count - 1, 1)
        };
        let reader = DifferenceReader {
            part_len: header.part_len,
            part_count: header.part_count,
            left,
            part_start: header_len,
            width: 0,
            unpacked: header.part_len,
            widths_start: 0,
            parts_left: 0,
            smallest: 0,
            last: first_number,
            kept: [first_number;GROUP_LEN],
            kept_start: 0,
            kept_end,
            differences: Ghost(Seq::empty()),
        };
        proof {
            let header = delta_header(bytes@)->0;
            bits_of_signed(header.first_number as i64);
            assert(reader.widths(bytes@) =~= Seq::empty());
            assert forall|count: nat| count <= reader.left implies #[trigger] reader.can_go_on(
                bytes@,
                header,
                count,
            ) by {
                if let Some((later, _)) = reader.later_differences(bytes@, count) {
                    assert(reader.differences_here(bytes@, 0) =~= Seq::empty());
                    assert(Seq::<int>::empty() + later =~= later);
                    let blocks = differences_in_blocks(
                        after(bytes@, header.len),
                        header.part_len,
                        header.part_count,
                        count,
                    );
                    assert(blocks matches Some((all, _)) && all =~= later);
                }
            }
            if count > 0 {
                let none = Seq::<int>::empty();
                assert(differences_in_blocks(
                    after(bytes@, header.len),
                    header.part_len,
                    header.part_count,
                    0,
                ) == Some((none, 0nat)));
                assert(number_from_differences(bytes@, 0) == Some(first_number));
            }
        }
        Ok(reader)
    }

    pub fn count_left(&self, bytes: &[u8], done: Ghost<nat>) -> (count: usize)
        requires
            self.is_in(bytes@, done@),
        ensures
            count == self.numbers_left(),
    {
        self.left + (self.kept_end - self.kept_start)
    }

    /// Where the bytes of the numbers end, after all of them were read.
    pub fn find_end(&self, bytes: &[u8], done: Ghost<nat>) -> (result: Result<usize, UnaryError>)
        requires
            self.is_in(bytes@, done@),
            self.numbers_left() == 0,
        ensures
            result matches Ok(end) ==> {
                &&& numbers_from_differences(bytes@) matches Some((numbers, numbers_end))
                    && numbers.len() == done@ && numbers_end == end
                &&& end <= bytes.len()
            },
    {
        let end = self.find_part_end(bytes, Ghost(delta_header(bytes@)->0))?;
        proof {
            let header = delta_header(bytes@)->0;
            assert(self.can_go_on(bytes@, header, 0));
            let none = self.differences_here(bytes@, 0) + Seq::<int>::empty();
            assert(self.differences@ + none =~= self.differences@);
        }
        Ok(end)
    }

    /// Reads the next numbers, one for each place, and writes what `convert` makes of them. Fails
    /// if there are less.
    pub fn read<T: Copy, F: Fn(u64) -> T>(
        &mut self,
        bytes: &[u8],
        places: &mut [T],
        convert: F,
        first: Ghost<nat>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_in(bytes@, first@),
            forall|number: u64| #[trigger] convert.requires((number,)),
        ensures
            final(places).len() == old(places).len(),
            result is Ok ==> {
                &&& final(self).is_in(bytes@, (first@ + final(places).len()) as nat)
                &&& final(self).numbers_left() + final(places).len() == old(self).numbers_left()
                &&& forall|i: int|
                    0 <= i < final(places).len() ==> is_converted(
                        bytes@,
                        (first@ + i) as nat,
                        #[trigger] final(places)[i],
                        convert,
                    )
            },
    {
        let len = places.len();
        let mut done = 0;
        while done < len
            invariant
                done <= len == places.len() == old(places).len(),
                self.is_in(bytes@, (first@ + done) as nat),
                self.numbers_left() + done == old(self).numbers_left(),
                forall|number: u64| #[trigger] convert.requires((number,)),
                forall|i: int|
                    0 <= i < done ==> is_converted(
                        bytes@,
                        (first@ + i) as nat,
                        #[trigger] places[i],
                        convert,
                    ),
            decreases len - done, if self.has_kept() { 0int } else { 1 },
        {
            let ghost before = places@;
            let at = Ghost(first@ + done as nat);
            let (_, rest) = places.split_at_mut(done);
            let count = if self.kept_start < self.kept_end {
                self.take_kept(bytes, rest, &convert, at)
            } else {
                self.unpack_next(bytes, rest, &convert, at)?
            };
            proof {
                assert forall|i: int| 0 <= i < done + count implies is_converted(
                    bytes@,
                    (first@ + i) as nat,
                    #[trigger] places[i],
                    convert,
                ) by {
                    if i < done {
                        assert(places[i] == before[i]);
                    } else {
                        assert(places[i] == rest[i - done]);
                    }
                }
            }
            done += count;
        }
        Ok(())
    }

    /// Leaves out the next `count` numbers. They have to be added up all the same.
    pub fn skip(&mut self, bytes: &[u8], count: usize, first: Ghost<nat>) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            old(self).is_in(bytes@, first@),
        ensures
            result is Ok ==> final(self).is_in(bytes@, (first@ + count) as nat),
    {
        let mut unused = [0u64;NUMBERS_LEFT_OUT_AT_ONCE];
        let mut done = 0;
        while done < count
            invariant
                done <= count,
                self.is_in(bytes@, (first@ + done) as nat),
            decreases count - done,
        {
            let most = if self.kept_start < self.kept_end {
                self.kept_end - self.kept_start
            } else {
                NUMBERS_LEFT_OUT_AT_ONCE
            };
            let next = if count - done < most {
                count - done
            } else {
                most
            };
            let (places, _) = unused.split_at_mut(next);
            self.read(bytes, places, |number: u64| number, Ghost(first@ + done as nat))?;
            done += next;
        }
        Ok(())
    }

    spec fn has_kept(&self) -> bool {
        self.kept_start < self.kept_end
    }

    /// Reads numbers that were unpacked before, and returns how many.
    fn take_kept<T: Copy, F: Fn(u64) -> T>(
        &mut self,
        bytes: &[u8],
        places: &mut [T],
        convert: &F,
        first: Ghost<nat>,
    ) -> (count: usize)
        requires
            old(self).is_in(bytes@, first@),
            old(self).has_kept(),
            old(places).len() > 0,
            forall|number: u64| #[trigger] convert.requires((number,)),
        ensures
            0 < count <= final(places).len() == old(places).len(),
            final(self).is_in(bytes@, (first@ + count) as nat),
            final(self).numbers_left() + count == old(self).numbers_left(),
            forall|i: int|
                0 <= i < count ==> is_converted(
                    bytes@,
                    (first@ + i) as nat,
                    #[trigger] final(places)[i],
                    *convert,
                ),
    {
        let kept_count = self.kept_end - self.kept_start;
        let count = if kept_count < places.len() {
            kept_count
        } else {
            places.len()
        };
        for i in 0..count
            invariant
                count <= places.len() == old(places).len(),
                self.kept_start + count <= self.kept_end <= GROUP_LEN,
                forall|number: u64| #[trigger] convert.requires((number,)),
                forall|k: int|
                    self.kept_start <= k < self.kept_end ==> number_from_differences(
                        bytes@,
                        (first@ + k - self.kept_start) as nat,
                    ) == Some(#[trigger] self.kept[k]),
                forall|earlier: int|
                    0 <= earlier < i ==> is_converted(
                        bytes@,
                        (first@ + earlier) as nat,
                        #[trigger] places[earlier],
                        *convert,
                    ),
        {
            places[i] = convert(self.kept[self.kept_start + i]);
        }
        let ghost before = *self;
        self.kept_start += count;
        proof {
            let header = delta_header(bytes@)->0;
            assert forall|later: nat| later <= self.left implies #[trigger] self.can_go_on(
                bytes@,
                header,
                later,
            ) by {
                assert(before.can_go_on(bytes@, header, later));
                self.goes_on_like(before, bytes@, header, later);
            }
        }
        count
    }

    /// Only the numbers that were read or kept make a difference between the two.
    proof fn goes_on_like(self, other: Self, bytes: Seq<u8>, header: DeltaHeader, count: nat)
        requires
            self.part_len == other.part_len,
            self.part_count == other.part_count,
            self.part_start == other.part_start,
            self.width == other.width,
            self.unpacked == other.unpacked,
            self.widths_start == other.widths_start,
            self.parts_left == other.parts_left,
            self.smallest == other.smallest,
            self.differences == other.differences,
        ensures
            self.can_go_on(bytes, header, count) == other.can_go_on(bytes, header, count),
    {
        let here = smaller_of((self.part_len - self.unpacked) as nat, count);
        assert(self.differences_here(bytes, here) =~= other.differences_here(bytes, here));
    }

    fn find_part_end(&self, bytes: &[u8], header: Ghost<DeltaHeader>) -> (result: Result<
        usize,
        UnaryError,
    >)
        requires
            self.is_at_part(bytes@, header@),
        ensures
            result matches Ok(end) ==> end == self.part_end() && end <= bytes.len(),
    {
        proof {
            assert(self.part_len * self.width <= u32::MAX * 64) by (nonlinear_arith)
                requires
                    self.part_len <= u32::MAX,
                    self.width <= 64,
            ;
        }
        let len = self.part_len * self.width as usize / 8;
        if len > bytes.len() - self.part_start {
            return Err(create_error("a page ends before a block does"));
        }
        Ok(self.part_start + len)
    }

    /// Goes to the start of the next block.
    fn start_block(&mut self, bytes: &[u8], header: Ghost<DeltaHeader>) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            old(self).is_valid(bytes@, header@, 1),
            old(self).left > 0,
            old(self).unpacked == old(self).part_len,
            old(self).parts_left == 0,
        ensures
            result is Ok ==> {
                &&& final(self).is_valid(bytes@, header@, 1)
                &&& final(self).unpacked == final(self).part_len
                &&& final(self).parts_left > 0
                &&& final(self).has_same_numbers(*old(self))
            },
    {
        let end = self.find_part_end(bytes, header)?;
        let block = skip_bytes(bytes, end);
        let (smallest, smallest_len) = read_signed_varint(block)?;
        let widths_start = end + smallest_len;
        if self.part_count > bytes.len() - widths_start {
            return Err(create_error("a page ends before a block does"));
        }
        let ghost before = *self;
        self.smallest = smallest;
        self.widths_start = widths_start;
        self.parts_left = self.part_count;
        self.part_start = widths_start + self.part_count;
        self.width = 0;
        proof {
            let bytes = bytes@;
            let header = header@;
            bytes_after_both(bytes, end as nat, smallest_len as nat);
            bytes_after_both(bytes, end as nat, (smallest_len + self.part_count) as nat);
            assert(before.widths(bytes) =~= Seq::empty());
            assert forall|count: nat| 1 <= count <= self.left implies #[trigger] self.can_go_on(
                bytes,
                header,
                count,
            ) by {
                assert(before.can_go_on(bytes, header, count));
                a_block_starts_with_a_part(
                    block@,
                    header.part_len,
                    header.part_count,
                    smallest as int,
                    smallest_len as nat,
                    count,
                );
                assert(self.differences_here(bytes, 0) =~= before.differences_here(bytes, 0));
            }
        }
        Ok(())
    }

    spec fn has_same_numbers(&self, other: Self) -> bool {
        &&& self.left == other.left
        &&& self.last == other.last
        &&& self.kept == other.kept
        &&& self.kept_start == other.kept_start
        &&& self.kept_end == other.kept_end
        &&& self.differences == other.differences
    }

    /// Goes to the start of the next part of the block.
    fn start_part(&mut self, bytes: &[u8], header: Ghost<DeltaHeader>) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            old(self).is_valid(bytes@, header@, 1),
            old(self).left > 0,
            old(self).unpacked == old(self).part_len,
            old(self).parts_left > 0,
        ensures
            result is Ok ==> {
                &&& final(self).is_valid(bytes@, header@, 1)
                &&& final(self).unpacked == 0
                &&& final(self).has_same_numbers(*old(self))
            },
    {
        let end = self.find_part_end(bytes, header)?;
        let width = bytes[self.widths_start] as u32;
        if width > 64 {
            return Err(create_error("a number has more than 64 bits"));
        }
        let count = if self.part_len < self.left {
            self.part_len
        } else {
            self.left
        };
        proof {
            assert(count * width <= u32::MAX * 64) by (nonlinear_arith)
                requires
                    count <= u32::MAX,
                    width <= 64,
            ;
        }
        if (count * width as usize + 7) / 8 > bytes.len() - end {
            return Err(create_error("a page ends before a block does"));
        }
        let ghost before = *self;
        self.part_start = end;
        self.width = width;
        self.unpacked = 0;
        self.widths_start += 1;
        self.parts_left -= 1;
        proof {
            let bytes = bytes@;
            let header = header@;
            let part_len = self.part_len as nat;
            bytes_after_both(bytes, end as nat, part_len * width as nat / 8);
            assert(before.widths(bytes).drop_first() =~= self.widths(bytes));
            assert(before.widths(bytes)[0] == width);
            assert forall|count: nat| 1 <= count <= self.left implies #[trigger] self.can_go_on(
                bytes,
                header,
                count,
            ) by {
                assert(before.can_go_on(bytes, header, count));
                let here = smaller_of(part_len, count);
                assert(here * width <= smaller_of(part_len, self.left as nat) * width)
                    by (nonlinear_arith)
                    requires
                        here <= smaller_of(part_len, self.left as nat),
                ;
                if let Some((later, _)) = self.later_differences(bytes, count) {
                    let (all, _) = before.later_differences(bytes, count)->0;
                    assert(all =~= later);
                }
            }
        }
        Ok(())
    }

    /// What the numbers are that the next `count` differences of the current part lead to.
    proof fn next_numbers(self, bytes: Seq<u8>, header: DeltaHeader, count: nat)
        requires
            delta_header(bytes) == Some(header),
            self.is_valid(bytes, header, 1),
            count <= self.left,
            count <= self.part_len - self.unpacked,
        ensures
            forall|k: nat|
                1 <= k <= count ==> number_from_differences(
                    bytes,
                    #[trigger] (self.differences@.len() + k),
                ) == Some(
                    number_after(
                        header.first_number,
                        self.differences@ + self.differences_here(bytes, count),
                        self.differences@.len() + k,
                    ),
                ),
    {
        let before = self.differences@;
        let all = before + self.differences_here(bytes, count);
        assert forall|k: nat| 1 <= k <= count implies number_from_differences(
            bytes,
            #[trigger] (before.len() + k),
        ) == Some(number_after(header.first_number, all, before.len() + k)) by {
            assert(self.can_go_on(bytes, header, k));
            let first = before + (self.differences_here(bytes, k) + Seq::<int>::empty());
            sums_are_equal(first, all, before.len() + k);
        }
    }

    /// The state after `count` more differences of the part were unpacked.
    proof fn stays_valid(self, before: Self, bytes: Seq<u8>, header: DeltaHeader, count: nat)
        requires
            before.is_valid(bytes, header, 1),
            0 < count <= before.left,
            count <= before.part_len - before.unpacked,
            count % GROUP_LEN as nat == 0 || count == before.left,
            self == (DifferenceReader {
                left: (before.left - count) as usize,
                unpacked: (before.unpacked + count) as usize,
                last: self.last,
                kept: self.kept,
                kept_start: self.kept_start,
                kept_end: self.kept_end,
                differences: self.differences,
                ..before
            }),
            self.kept_start <= self.kept_end <= GROUP_LEN,
            self.differences@ == before.differences@ + before.differences_here(bytes, count),
            self.last == number_after(
                header.first_number,
                self.differences@,
                self.differences@.len(),
            ),
        ensures
            self.is_valid(bytes, header, 0),
    {
        assert forall|later_count: nat| later_count <= self.left implies #[trigger] self.can_go_on(
            bytes,
            header,
            later_count,
        ) by {
            let both = count + later_count;
            assert(before.can_go_on(bytes, header, both));
            let here = smaller_of((self.part_len - self.unpacked) as nat, later_count);
            assert(smaller_of((before.part_len - before.unpacked) as nat, both) == count + here);
            if let Some((later, _)) = self.later_differences(bytes, later_count) {
                let (all, _) = before.later_differences(bytes, both)->0;
                assert(before.differences@ + all =~= self.differences@ + later);
            }
        }
    }

    /// Unpacks numbers of the next part. They are written to `places` as far as these have room
    /// for all numbers of a group, and it returns how many. If there is no such group, it returns
    /// 0, and some numbers are kept.
    fn unpack_next<T: Copy, F: Fn(u64) -> T>(
        &mut self,
        bytes: &[u8],
        places: &mut [T],
        convert: &F,
        first: Ghost<nat>,
    ) -> (result: Result<usize, UnaryError>)
        requires
            old(self).is_in(bytes@, first@),
            !old(self).has_kept(),
            old(places).len() > 0,
            forall|number: u64| #[trigger] convert.requires((number,)),
        ensures
            final(places).len() == old(places).len(),
            result matches Ok(count) ==> {
                &&& count <= final(places).len()
                &&& count == 0 ==> final(self).has_kept()
                &&& final(self).is_in(bytes@, (first@ + count) as nat)
                &&& final(self).numbers_left() + count == old(self).numbers_left()
                &&& forall|i: int|
                    0 <= i < count ==> is_converted(
                        bytes@,
                        (first@ + i) as nat,
                        #[trigger] final(places)[i],
                        *convert,
                    )
            },
    {
        let header = Ghost(delta_header(bytes@)->0);
        if self.left == 0 {
            return Err(create_error("a page has less numbers than rows"));
        }
        if self.unpacked == self.part_len {
            if self.parts_left == 0 {
                self.start_block(bytes, header)?;
            }
            self.start_part(bytes, header)?;
        }
        let part_left = self.part_len - self.unpacked;
        let here = if part_left < self.left {
            part_left
        } else {
            self.left
        };
        let part = skip_bytes(bytes, self.part_start);
        let wanted = if here < places.len() {
            here
        } else {
            places.len()
        };
        let first_group = self.unpacked / GROUP_LEN;
        let group_count = count_groups(part, self.width, first_group, wanted / GROUP_LEN);
        if group_count == 0 {
            self.keep_next(bytes, part, here, header, first);
            return Ok(0);
        }
        let count = GROUP_LEN * group_count;
        let ghost before = *self;
        let ghost next = self.differences_here(bytes@, count as nat);
        let ghost all = self.differences@ + next;
        let ghost start = self.differences@.len();
        proof {
            sums_are_equal(self.differences@, all, start);
            assert forall|i: int| 0 <= i < count implies #[trigger] all[start + i]
                == before.smallest + packed_number(
                part@,
                before.width as nat,
                GROUP_LEN * first_group + i,
            ) by {
                assert(all[start + i] == next[i]);
            }
        }
        self.last = read_groups_of(
            self.width,
            part,
            first_group,
            group_count,
            self.smallest,
            self.last,
            places,
            convert,
            Ghost(header@.first_number),
            Ghost(all),
            Ghost(start),
        );
        self.unpacked += count;
        self.left -= count;
        self.differences = Ghost(all);
        proof {
            before.next_numbers(bytes@, header@, count as nat);
            self.stays_valid(before, bytes@, header@, count as nat);
            assert forall|i: int| 0 <= i < count implies is_converted(
                bytes@,
                (first@ + i) as nat,
                #[trigger] places[i],
                *convert,
            ) by {
                assert(first@ + i == start + (i + 1) as nat);
            }
        }
        Ok(count)
    }

    /// Unpacks up to `GROUP_LEN` of the next `here` numbers, and keeps them.
    fn keep_next(
        &mut self,
        bytes: &[u8],
        part: &[u8],
        here: usize,
        header: Ghost<DeltaHeader>,
        first: Ghost<nat>,
    )
        requires
            delta_header(bytes@) == Some(header@),
            old(self).is_valid(bytes@, header@, 1),
            first@ + old(self).left == header@.count,
            part@ == after(bytes@, old(self).part_start as nat),
            0 < here == smaller_of(
                (old(self).part_len - old(self).unpacked) as nat,
                old(self).left as nat,
            ),
        ensures
            final(self).has_kept(),
            final(self).is_in(bytes@, first@),
            final(self).numbers_left() == old(self).left,
    {
        let count = if here < GROUP_LEN {
            here
        } else {
            GROUP_LEN
        };
        let ghost before = *self;
        let ghost all = self.differences@ + self.differences_here(bytes@, count as nat);
        let ghost start = self.differences@.len();
        proof {
            sums_are_equal(self.differences@, all, start);
            let end = smaller_of(self.part_len as nat, (self.unpacked + self.left) as nat);
            assert((self.unpacked + count) * self.width <= end * self.width) by (nonlinear_arith)
                requires
                    self.unpacked + count <= end,
            ;
            assert forall|i: int| 0 <= i < count implies #[trigger] all[start + i]
                == before.smallest + packed_number(
                part@,
                before.width as nat,
                before.unpacked + i,
            ) by {
                assert(all[start + i] == before.differences_here(bytes@, count as nat)[i]);
            }
        }
        let kept = read_few(
            part,
            self.width,
            self.unpacked,
            count,
            self.smallest,
            self.last,
            Ghost(header@.first_number),
            Ghost(all),
            Ghost(start),
        );
        self.last = kept[count - 1];
        self.unpacked += count;
        self.left -= count;
        self.kept = kept;
        self.kept_start = 0;
        self.kept_end = count;
        self.differences = Ghost(all);
        proof {
            self.has_next_kept(before, bytes@, header@, count as nat);
        }
    }

    /// The state after the next `count` numbers were kept.
    proof fn has_next_kept(self, before: Self, bytes: Seq<u8>, header: DeltaHeader, count: nat)
        requires
            delta_header(bytes) == Some(header),
            before.is_valid(bytes, header, 1),
            0 < count <= before.left,
            count <= before.part_len - before.unpacked,
            count == GROUP_LEN || count < GROUP_LEN && count == before.left,
            self == (DifferenceReader {
                left: (before.left - count) as usize,
                unpacked: (before.unpacked + count) as usize,
                last: self.last,
                kept: self.kept,
                kept_start: 0,
                kept_end: count as usize,
                differences: self.differences,
                ..before
            }),
            self.differences@ == before.differences@ + before.differences_here(bytes, count),
            self.last == self.kept[count - 1],
            forall|i: int|
                0 <= i < count ==> #[trigger] self.kept[i] == number_after(
                    header.first_number,
                    self.differences@,
                    (before.differences@.len() + i + 1) as nat,
                ),
        ensures
            self.is_in(bytes, (header.count - before.left) as nat),
    {
        let start = before.differences@.len();
        before.next_numbers(bytes, header, count);
        self.stays_valid(before, bytes, header, count);
        assert forall|k: int| 0 <= k < count implies number_from_differences(
            bytes,
            (header.count - before.left + k - 0) as nat,
        ) == Some(#[trigger] self.kept[k]) by {
            assert(header.count - before.left + k == start + (k + 1) as nat);
        }
    }
}

/// The most bits that a difference can have.
const MOST_BITS: u32 = 64;

/// How many numbers `skip` reads at once.
const NUMBERS_LEFT_OUT_AT_ONCE: usize = 64;

/// Adds the difference at `i`, which is `smallest + number`.
proof fn add_difference(first_number: int, all: Seq<int>, i: nat, smallest: i64, number: u64)
    requires
        i < all.len(),
        all[i as int] == smallest + number,
    ensures
        number_after(first_number, all, i + 1) == number_after(first_number, all, i).wrapping_add(
            bits_of(smallest as int),
        ).wrapping_add(number),
{
    let before = first_number + sum_of_first(all, i);
    add_to_bits(before, smallest as int);
    small_numbers_are_their_bits(number);
    add_to_bits(before + smallest, number as int);
}

/// How many of the next `most` groups can be read 8 bytes at a time.
#[inline(always)]
fn count_groups(part: &[u8], width: u32, first_group: usize, most: usize) -> (count: usize)
    requires
        width <= 64,
        first_group + most <= u32::MAX,
    ensures
        count <= most,
        count == 0 || width == 0 || (first_group + count) * width + 8 <= part.len(),
{
    proof {
        assert((first_group + most) * width <= u32::MAX * 64) by (nonlinear_arith)
            requires
                first_group + most <= u32::MAX,
                width <= 64,
        ;
    }
    if width == 0 || (first_group + most) * width as usize + 8 <= part.len() {
        return most;
    }
    if part.len() < 8 {
        return 0;
    }
    let groups = (part.len() - 8) / width as usize;
    if groups <= first_group {
        return 0;
    }
    proof {
        assert(groups * width <= part.len() - 8) by (nonlinear_arith)
            requires
                groups == (part.len() - 8) / width as int,
                width > 0,
        ;
        assert(groups < first_group + most) by (nonlinear_arith)
            requires
                groups * width + 8 <= part.len(),
                (first_group + most) * width + 8 > part.len(),
        ;
    }
    groups - first_group
}

/// The next numbers after `last`, for the differences that are `smallest` larger than `numbers`.
#[inline(always)]
fn add_up(
    last: u64,
    smallest: u64,
    numbers: [u64; GROUP_LEN],
    first_number: Ghost<int>,
    all: Ghost<Seq<int>>,
    start: Ghost<nat>,
    smallest_number: Ghost<i64>,
) -> (sums: [u64; GROUP_LEN])
    requires
        last == number_after(first_number@, all@, start@),
        smallest == bits_of(smallest_number@ as int),
        start@ + GROUP_LEN <= all@.len(),
        forall|i: int|
            0 <= i < GROUP_LEN ==> all@[start@ + i] == smallest_number@ + #[trigger] numbers[i],
    ensures
        forall|i: int|
            0 <= i < GROUP_LEN ==> #[trigger] sums[i] == number_after(
                first_number@,
                all@,
                (start@ + i + 1) as nat,
            ),
{
    proof {
        assert forall|i: int| 0 <= i < GROUP_LEN implies number_after(
            first_number@,
            all@,
            (start@ + i + 1) as nat,
        ) == number_after(first_number@, all@, (start@ + i) as nat).wrapping_add(
            smallest,
        ).wrapping_add(#[trigger] numbers[i]) by {
            add_difference(
                first_number@,
                all@,
                (start@ + i) as nat,
                smallest_number@,
                numbers[i],
            );
        }
    }
    let first = last.wrapping_add(smallest).wrapping_add(numbers[0]);
    let second = first.wrapping_add(smallest).wrapping_add(numbers[1]);
    let third = second.wrapping_add(smallest).wrapping_add(numbers[2]);
    let fourth = third.wrapping_add(smallest).wrapping_add(numbers[3]);
    let fifth = fourth.wrapping_add(smallest).wrapping_add(numbers[4]);
    let sixth = fifth.wrapping_add(smallest).wrapping_add(numbers[5]);
    let seventh = sixth.wrapping_add(smallest).wrapping_add(numbers[6]);
    let eighth = seventh.wrapping_add(smallest).wrapping_add(numbers[7]);
    [first, second, third, fourth, fifth, sixth, seventh, eighth]
}

/// Reads `count` differences one after the other, from the one at `first` on, and adds them up.
/// Returns the numbers that these lead to. `all` are the differences of the page, where these start
/// at `start`.
fn read_few(
    part: &[u8],
    width: u32,
    first: usize,
    count: usize,
    smallest: i64,
    last: u64,
    first_number: Ghost<int>,
    all: Ghost<Seq<int>>,
    start: Ghost<nat>,
) -> (numbers: [u64; GROUP_LEN])
    requires
        width <= 64,
        count <= GROUP_LEN,
        first + count <= u32::MAX,
        (first + count) * width <= 8 * part.len(),
        start@ + count <= all@.len(),
        last == number_after(first_number@, all@, start@),
        forall|i: int|
            0 <= i < count ==> #[trigger] all@[start@ + i] == smallest + packed_number(
                part@,
                width as nat,
                first + i,
            ),
    ensures
        forall|i: int|
            0 <= i < count ==> #[trigger] numbers[i] == number_after(
                first_number@,
                all@,
                (start@ + i + 1) as nat,
            ),
{
    let smallest_bits = smallest as u64;
    let mut numbers = [0u64;GROUP_LEN];
    let mut last = last;
    proof {
        bits_of_signed(smallest);
    }
    for i in 0..count
        invariant
            width <= 64,
            count <= GROUP_LEN,
            first + count <= u32::MAX,
            (first + count) * width <= 8 * part.len(),
            start@ + count <= all@.len(),
            smallest_bits == bits_of(smallest as int),
            last == number_after(first_number@, all@, (start@ + i) as nat),
            forall|k: int|
                0 <= k < count ==> #[trigger] all@[start@ + k] == smallest + packed_number(
                    part@,
                    width as nat,
                    first + k,
                ),
            forall|k: int|
                0 <= k < i ==> #[trigger] numbers[k] == number_after(
                    first_number@,
                    all@,
                    (start@ + k + 1) as nat,
                ),
    {
        proof {
            assert((first + i + 1) * width <= (first + count) * width) by (nonlinear_arith)
                requires
                    i + 1 <= count,
            ;
        }
        let number = read_long_packed_number(part, width, first + i);
        last = last.wrapping_add(smallest_bits).wrapping_add(number);
        numbers[i] = last;
        proof {
            assert(all@[start@ + i] == smallest + number);
            add_difference(first_number@, all@, (start@ + i) as nat, smallest, number);
        }
    }
    numbers
}

/// Reads the differences of groups and adds them up. Writes what `convert` makes of the numbers,
/// and returns the last one. `all` are the differences of the page, where these start at `start`.
fn read_groups<const WIDTH: u32, T: Copy, F: Fn(u64) -> T>(
    part: &[u8],
    first_group: usize,
    group_count: usize,
    smallest: i64,
    last: u64,
    places: &mut [T],
    convert: &F,
    first_number: Ghost<int>,
    all: Ghost<Seq<int>>,
    start: Ghost<nat>,
) -> (new_last: u64)
    requires
        WIDTH <= 64,
        first_group + group_count <= u32::MAX,
        WIDTH == 0 || (first_group + group_count) * WIDTH + 8 <= part.len(),
        GROUP_LEN * group_count <= old(places).len(),
        start@ + GROUP_LEN * group_count <= all@.len(),
        last == number_after(first_number@, all@, start@),
        forall|i: int|
            0 <= i < GROUP_LEN * group_count ==> #[trigger] all@[start@ + i] == smallest
                + packed_number(part@, WIDTH as nat, GROUP_LEN * first_group + i),
        forall|number: u64| #[trigger] convert.requires((number,)),
    ensures
        final(places).len() == old(places).len(),
        new_last == number_after(
            first_number@,
            all@,
            (start@ + GROUP_LEN * group_count) as nat,
        ),
        forall|i: int|
            0 <= i < GROUP_LEN * group_count ==> convert.ensures(
                (number_after(first_number@, all@, (start@ + i + 1) as nat),),
                #[trigger] final(places)[i],
            ),
{
    let width = WIDTH as usize;
    let smallest_bits = smallest as u64;
    proof {
        bits_of_signed(smallest);
    }
    let mut last = last;
    for group in 0..group_count
        invariant
            width == WIDTH <= 64,
            first_group + group_count <= u32::MAX,
            WIDTH == 0 || (first_group + group_count) * WIDTH + 8 <= part.len(),
            GROUP_LEN * group_count <= places.len() == old(places).len(),
            start@ + GROUP_LEN * group_count <= all@.len(),
            smallest_bits == bits_of(smallest as int),
            last == number_after(first_number@, all@, (start@ + GROUP_LEN * group) as nat),
            forall|i: int|
                0 <= i < GROUP_LEN * group_count ==> #[trigger] all@[start@ + i] == smallest
                    + packed_number(part@, WIDTH as nat, GROUP_LEN * first_group + i),
            forall|number: u64| #[trigger] convert.requires((number,)),
            forall|i: int|
                0 <= i < GROUP_LEN * group ==> convert.ensures(
                    (number_after(first_number@, all@, (start@ + i + 1) as nat),),
                    #[trigger] places[i],
                ),
    {
        let place = first_group + group;
        proof {
            assert(place * width + width <= (first_group + group_count) * width)
                by (nonlinear_arith)
                requires
                    place + 1 <= first_group + group_count,
            ;
            assert((first_group + group_count) * width <= u32::MAX * 64) by (nonlinear_arith)
                requires
                    first_group + group_count <= u32::MAX,
                    width <= 64,
            ;
        }
        let group_start = place * width;
        let numbers = read_long_group::<WIDTH>(part, group_start);
        let ghost group_first = (start@ + GROUP_LEN * group) as nat;
        proof {
            assert forall|i: int| 0 <= i < GROUP_LEN implies all@[group_first + i] == smallest
                + #[trigger] numbers[i] by {
                let in_part = GROUP_LEN * first_group + (GROUP_LEN * group + i);
                assert(all@[start@ + (GROUP_LEN * group + i)] == smallest + packed_number(
                    part@,
                    WIDTH as nat,
                    in_part,
                ));
                assert(in_part * width == 8 * group_start + i * width) by (nonlinear_arith)
                    requires
                        in_part == 8 * (first_group + group) + i,
                        group_start == (first_group + group) * width,
                ;
                assert(numbers[i] == number_at_bit(
                    part@,
                    (in_part * width) as nat,
                    WIDTH as nat,
                ));
            }
        }
        let sums = add_up(
            last,
            smallest_bits,
            numbers,
            first_number,
            all,
            Ghost(group_first),
            Ghost(smallest),
        );
        let block = [
            convert(sums[0]),
            convert(sums[1]),
            convert(sums[2]),
            convert(sums[3]),
            convert(sums[4]),
            convert(sums[5]),
            convert(sums[6]),
            convert(sums[7]),
        ];
        write_block(places, GROUP_LEN * group, block);
        last = sums[7];
        proof {
            assert forall|i: int| 0 <= i < GROUP_LEN * (group + 1) implies convert.ensures(
                (number_after(first_number@, all@, (start@ + i + 1) as nat),),
                #[trigger] places[i],
            ) by {
                let in_group = i - GROUP_LEN * group;
                if in_group >= 0 {
                    assert(places[i] == block[in_group]);
                    assert(convert.ensures((sums[in_group],), block[in_group]));
                }
            }
        }
    }
    last
}

/// Does what `read_groups` does if all differences of the part are the same. The compiler can then
/// find several numbers at once.
fn read_equal_differences<T: Copy, F: Fn(u64) -> T>(
    smallest: i64,
    last: u64,
    count: usize,
    places: &mut [T],
    convert: &F,
    first_number: Ghost<int>,
    all: Ghost<Seq<int>>,
    start: Ghost<nat>,
) -> (new_last: u64)
    requires
        count <= old(places).len(),
        start@ + count <= all@.len(),
        last == number_after(first_number@, all@, start@),
        forall|i: int| 0 <= i < count ==> #[trigger] all@[start@ + i] == smallest,
        forall|number: u64| #[trigger] convert.requires((number,)),
    ensures
        final(places).len() == old(places).len(),
        new_last == number_after(first_number@, all@, (start@ + count) as nat),
        forall|i: int|
            0 <= i < count ==> convert.ensures(
                (number_after(first_number@, all@, (start@ + i + 1) as nat),),
                #[trigger] final(places)[i],
            ),
{
    let smallest_bits = smallest as u64;
    proof {
        bits_of_signed(smallest);
    }
    let mut last = last;
    let (places, _) = places.split_at_mut(count);
    for i in 0..count
        invariant
            count == places.len(),
            start@ + count <= all@.len(),
            smallest_bits == bits_of(smallest as int),
            last == number_after(first_number@, all@, (start@ + i) as nat),
            forall|i: int| 0 <= i < count ==> #[trigger] all@[start@ + i] == smallest,
            forall|number: u64| #[trigger] convert.requires((number,)),
            forall|earlier: int|
                0 <= earlier < i ==> convert.ensures(
                    (number_after(first_number@, all@, (start@ + earlier + 1) as nat),),
                    #[trigger] places[earlier],
                ),
    {
        proof {
            assert(all@[start@ + i] == smallest);
            add_difference(first_number@, all@, (start@ + i) as nat, smallest, 0);
        }
        last = last.wrapping_add(smallest_bits);
        places[i] = convert(last);
    }
    last
}

} // verus!

macro_rules! read_groups_with_constant_width {
    ($($width:literal)+) => {
        verus! {

        /// `read_groups` for a width that is only known while the query runs.
        fn read_groups_of<T: Copy, F: Fn(u64) -> T>(
            width: u32,
            part: &[u8],
            first_group: usize,
            group_count: usize,
            smallest: i64,
            last: u64,
            places: &mut [T],
            convert: &F,
            first_number: Ghost<int>,
            all: Ghost<Seq<int>>,
            start: Ghost<nat>,
        ) -> (new_last: u64)
            requires
                width <= 64,
                first_group + group_count <= u32::MAX,
                width == 0 || (first_group + group_count) * width + 8 <= part.len(),
                GROUP_LEN * group_count <= old(places).len(),
                start@ + GROUP_LEN * group_count <= all@.len(),
                last == number_after(first_number@, all@, start@),
                forall|i: int|
                    0 <= i < GROUP_LEN * group_count ==> #[trigger] all@[start@ + i] == smallest
                        + packed_number(part@, width as nat, GROUP_LEN * first_group + i),
                forall|number: u64| #[trigger] convert.requires((number,)),
            ensures
                final(places).len() == old(places).len(),
                new_last == number_after(
                    first_number@,
                    all@,
                    (start@ + GROUP_LEN * group_count) as nat,
                ),
                forall|i: int|
                    0 <= i < GROUP_LEN * group_count ==> convert.ensures(
                        (number_after(first_number@, all@, (start@ + i + 1) as nat),),
                        #[trigger] final(places)[i],
                    ),
        {
            if width == 0 {
                proof {
                    numbers_without_bits_are_zeros(part@);
                }
                return read_equal_differences(
                    smallest,
                    last,
                    GROUP_LEN * group_count,
                    places,
                    convert,
                    first_number,
                    all,
                    start,
                );
            }
            match width {
                $($width => read_groups::<$width, T, F>(
                    part,
                    first_group,
                    group_count,
                    smallest,
                    last,
                    places,
                    convert,
                    first_number,
                    all,
                    start,
                ),)+
                _ => read_groups::<MOST_BITS, T, F>(
                    part,
                    first_group,
                    group_count,
                    smallest,
                    last,
                    places,
                    convert,
                    first_number,
                    all,
                    start,
                ),
            }
        }

        } // verus!
    };
}

read_groups_with_constant_width! {
    1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32
    33 34 35 36 37 38 39 40 41 42 43 44 45 46 47 48 49 50 51 52 53 54 55 56 57 58 59 60 61 62 63
}
