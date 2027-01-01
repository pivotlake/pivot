//! Reads the numbers of a page that has the differences between them.

mod groups;
mod picked;

#[cfg(verus_only)]
use crate::facts::differences::{
    a_block_starts_with_a_part, a_page_has_each_number, bits_of_signed, bytes_after_both,
    differences_from_part, number_after, number_stays_close, sums_are_equal,
};
#[cfg(verus_only)]
use crate::facts::first_bytes::{
    delta_header_is_in_first_bytes, packed_number_is_in_first_bytes,
    signed_varint_is_in_first_bytes,
};
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::{SlabAllocator, create_slab_column};
#[cfg(verus_only)]
use crate::pipeline::ring_memory::{SlabValues, group_ring_memory};
use crate::scan::decoding::packed_numbers::GROUP_LEN;
use crate::scan::decoding::pieces::{BytesToRead, Piece};
use crate::scan::decoding::signed_numbers::add_long_to_size;
#[cfg(verus_only)]
use crate::scan::decoding::signed_numbers::is_long_within;
#[cfg(verus_only)]
use crate::scan::decoding::split_bytes::is_part_at;
use crate::scan::decoding::varints::{read_signed_varint, read_varint, skip_bytes};
use crate::scan::delta_encoding::DeltaHeader;
#[cfg(verus_only)]
use crate::scan::delta_encoding::{
    delta_header, differences_in_blocks, number_from_differences, numbers_from_differences,
    smaller_of, sum_of_first,
};
#[cfg(verus_only)]
use crate::scan::page_encoding::{after, packed_number};
use dispatch::UnaryError;
use dispatch::arrays::SlabColumn;
use groups::{add_up_groups_of, count_groups, read_few, read_groups_of};
#[cfg(verus_only)]
use vstd::arithmetic::power2::{
    lemma_pow2_pos, lemma_pow2_strictly_increases, lemma2_to64_rest, pow2,
};
#[cfg(verus_only)]
use vstd::bits::{lemma_u64_pow2_no_overflow, lemma_u64_shl_is_mul};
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
    read_all_numbers(allocator, BytesToRead::InOnePiece(bytes), most)
}

/// The same for bytes that can be split over several buffers.
pub fn read_all_numbers(
    allocator: &mut SlabAllocator,
    bytes: BytesToRead<'_>,
    most: usize,
) -> (result: Result<NumbersOfPage, UnaryError>)
    ensures
        result matches Ok(read) ==> {
            &&& numbers_from_differences(bytes.bytes()) == Some(
                (read.numbers.values(), read.end as nat),
            )
            &&& read.numbers.values().len() <= most
            &&& read.end <= bytes.bytes().len()
        },
{
    broadcast use group_ring_memory;

    let mut reader = DifferenceReader::new(bytes)?;
    let count = reader.count_left(Ghost(bytes.bytes()), Ghost(0));
    if count > most {
        return Err(create_error("a page has more numbers than rows"));
    }
    let mut numbers = create_slab_column(allocator, count)?;
    let places = numbers.spare_mut(count);
    let keep = |number: u64| -> (kept: u64)
        ensures
            kept == number,
        { number };
    let _size = reader.read(bytes, places, keep, Ghost(0))?;
    let ghost read = places@;
    let end = reader.find_end(bytes, Ghost(count as nat))?;
    proof {
        let (all, _) = numbers_from_differences(bytes.bytes())->0;
        assert forall|i: int| 0 <= i < count implies #[trigger] read[i] == all[i] by {
            a_page_has_each_number(bytes.bytes(), i as nat);
            assert(is_converted(bytes.bytes(), i as nat, read[i], _size, keep));
        }
        assert(numbers.values() =~= all);
    }
    Ok(NumbersOfPage { numbers, end })
}

/// What a page starts with, see `DeltaHeader`.
pub struct Header {
    pub part_len: usize,
    pub part_count: usize,
    pub count: u64,
    pub first_number: i64,
}

/// Reads the header, and returns in how many bytes it is.
pub fn read_header(bytes: &[u8]) -> (result: Result<(Header, usize), UnaryError>)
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

/// The most bytes that a header has, which are those of four numbers.
pub const MOST_IN_HEADER: usize = 40;

/// The same for a number.
pub const MOST_IN_NUMBER: usize = 10;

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
    /// They are all within this size, see `is_long_within`.
    kept_size: u64,
    /// All differences that were unpacked.
    differences: Ghost<Seq<int>>,
}

/// Whether `place` has what the number at `i` was converted to, which is within `size`.
#[verifier::prophetic]
pub open spec fn is_converted<T, F: Fn(u64) -> T>(
    bytes: Seq<u8>,
    i: nat,
    place: T,
    size: u64,
    convert: F,
) -> bool {
    number_from_differences(bytes, i) matches Some(number) && {
        &&& convert.ensures((number,), place)
        &&& is_long_within(number as i64, size)
    }
}

impl DifferenceReader {
    /// Whether it is for the page with these `bytes`, and `done` numbers were read.
    pub closed spec fn is_in(&self, bytes: Seq<u8>, done: nat) -> bool {
        &&& delta_header(bytes) matches Some(header) && {
            &&& self.is_valid(bytes, header, 0)
            &&& done + self.numbers_left() == header.count
        }
        &&& forall|k: int|
            self.kept_start <= k < self.kept_end ==> {
                &&& number_from_differences(bytes, (done + k - self.kept_start) as nat) == Some(
                    #[trigger] self.kept[k],
                )
                &&& is_long_within(self.kept[k] as i64, self.kept_size)
            }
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

    pub fn new(bytes: BytesToRead<'_>) -> (result: Result<Self, UnaryError>)
        ensures
            result matches Ok(reader) ==> reader.is_in(bytes.bytes(), 0),
    {
        let ghost all = bytes.bytes();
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
            kept_size: add_long_to_size(header.first_number, 0),
            differences: Ghost(Seq::empty()),
        };
        proof {
            let header = delta_header(all)->0;
            bits_of_signed(header.first_number as i64);
            assert(reader.widths(all) =~= Seq::empty());
            assert forall|count: nat| count <= reader.left implies #[trigger] reader.can_go_on(
                all,
                header,
                count,
            ) by {
                if let Some((later, _)) = reader.later_differences(all, count) {
                    assert(reader.differences_here(all, 0) =~= Seq::empty());
                    assert(Seq::<int>::empty() + later =~= later);
                    let blocks = differences_in_blocks(
                        after(all, header.len),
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
                    after(all, header.len),
                    header.part_len,
                    header.part_count,
                    0,
                ) == Some((none, 0nat)));
                assert(number_from_differences(all, 0) == Some(first_number));
                let first = header.first_number as i64;
                assert((first as u64) as i64 == first) by (bit_vector);
            }
        }
        Ok(reader)
    }

    pub fn count_left(&self, bytes: Ghost<Seq<u8>>, done: Ghost<nat>) -> (count: usize)
        requires
            self.is_in(bytes@, done@),
        ensures
            count == self.numbers_left(),
    {
        self.left + (self.kept_end - self.kept_start)
    }

    /// Where the bytes of the numbers end, after all of them were read.
    pub fn find_end(
        &self,
        bytes: BytesToRead<'_>,
        done: Ghost<nat>,
    ) -> (result: Result<usize, UnaryError>)
        requires
            self.is_in(bytes.bytes(), done@),
            self.numbers_left() == 0,
        ensures
            result matches Ok(end) ==> {
                &&& numbers_from_differences(bytes.bytes()) matches Some((numbers, numbers_end))
                    && numbers.len() == done@ && numbers_end == end
                &&& end <= bytes.bytes().len()
            },
    {
        let ghost all = bytes.bytes();
        let end = self.find_part_end(bytes, Ghost(delta_header(all)->0))?;
        proof {
            let header = delta_header(all)->0;
            assert(self.can_go_on(all, header, 0));
            let none = self.differences_here(all, 0) + Seq::<int>::empty();
            assert(self.differences@ + none =~= self.differences@);
        }
        Ok(end)
    }

    /// Reads the next numbers, one for each place, and writes what `convert` makes of them. Returns
    /// a size that all of them are within. Fails if there are less.
    pub fn read<T: Copy, F: Fn(u64) -> T>(
        &mut self,
        bytes: BytesToRead<'_>,
        places: &mut [T],
        convert: F,
        first: Ghost<nat>,
    ) -> (result: Result<u64, UnaryError>)
        requires
            old(self).is_in(bytes.bytes(), first@),
            forall|number: u64| #[trigger] convert.requires((number,)),
        ensures
            final(places).len() == old(places).len(),
            result matches Ok(size) ==> {
                &&& final(self).is_in(bytes.bytes(), (first@ + final(places).len()) as nat)
                &&& final(self).numbers_left() + final(places).len() == old(self).numbers_left()
                &&& forall|i: int|
                    0 <= i < final(places).len() ==> is_converted(
                        bytes.bytes(),
                        (first@ + i) as nat,
                        #[trigger] final(places)[i],
                        size,
                        convert,
                    )
            },
    {
        let ghost all = bytes.bytes();
        let len = places.len();
        let mut piece = Piece::create_empty();
        let mut size = 0;
        let mut done = 0;
        while done < len
            invariant
                all == bytes.bytes(),
                piece.is_of(all),
                done <= len == places.len() == old(places).len(),
                self.is_in(all, (first@ + done) as nat),
                self.numbers_left() + done == old(self).numbers_left(),
                forall|number: u64| #[trigger] convert.requires((number,)),
                forall|i: int|
                    0 <= i < done ==> is_converted(
                        all,
                        (first@ + i) as nat,
                        #[trigger] places[i],
                        size,
                        convert,
                    ),
            decreases len - done, if self.has_kept() { 0int } else { 1 },
        {
            let ghost before = places@;
            let ghost size_before = size;
            let at = Ghost(first@ + done as nat);
            let (_, rest) = places.split_at_mut(done);
            let (count, size_here) = if self.kept_start < self.kept_end {
                (self.take_kept(Ghost(all), rest, &convert, at), self.kept_size)
            } else {
                self.unpack_next(bytes, &mut piece, rest, &convert, at)?
            };
            size = if size_here > size {
                size_here
            } else {
                size
            };
            proof {
                assert forall|i: int| 0 <= i < done + count implies is_converted(
                    all,
                    (first@ + i) as nat,
                    #[trigger] places[i],
                    size,
                    convert,
                ) by {
                    if i < done {
                        assert(places[i] == before[i]);
                        assert(is_converted(
                            all,
                            (first@ + i) as nat,
                            before[i],
                            size_before,
                            convert,
                        ));
                    } else {
                        assert(places[i] == rest[i - done]);
                    }
                }
            }
            done += count;
        }
        Ok(size)
    }

    /// Leaves out the next `count` numbers. The differences that lead to them only have to be added
    /// up, which takes less time than to find each number. Fails if there are less.
    pub fn skip(&mut self, bytes: BytesToRead<'_>, count: usize, first: Ghost<nat>) -> (result:
        Result<(), UnaryError>)
        requires
            old(self).is_in(bytes.bytes(), first@),
        ensures
            result is Ok ==> final(self).is_in(bytes.bytes(), (first@ + count) as nat),
    {
        let ghost all = bytes.bytes();
        let mut piece = Piece::create_empty();
        let mut done = 0;
        while done < count
            invariant
                all == bytes.bytes(),
                piece.is_of(all),
                done <= count,
                self.is_in(all, (first@ + done) as nat),
            decreases count - done, if self.has_kept() { 0int } else { 1 },
        {
            let at = Ghost(first@ + done as nat);
            let most = count - done;
            let kept_count = self.kept_end - self.kept_start;
            let skipped = if kept_count == 0 {
                self.skip_next(bytes, &mut piece, most, at)?
            } else if kept_count < most {
                self.leave_out_kept(Ghost(all), kept_count, at);
                kept_count
            } else {
                self.leave_out_kept(Ghost(all), most, at);
                most
            };
            done += skipped;
        }
        Ok(())
    }

    spec fn has_kept(&self) -> bool {
        self.kept_start < self.kept_end
    }

    /// Reads numbers that were unpacked before, and returns how many.
    fn take_kept<T: Copy, F: Fn(u64) -> T>(
        &mut self,
        bytes: Ghost<Seq<u8>>,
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
                    final(self).kept_size,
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
                    self.kept_start <= k < self.kept_end ==> {
                        &&& number_from_differences(
                            bytes@,
                            (first@ + k - self.kept_start) as nat,
                        ) == Some(#[trigger] self.kept[k])
                        &&& is_long_within(self.kept[k] as i64, self.kept_size)
                    },
                forall|earlier: int|
                    0 <= earlier < i ==> is_converted(
                        bytes@,
                        (first@ + earlier) as nat,
                        #[trigger] places[earlier],
                        self.kept_size,
                        *convert,
                    ),
        {
            places[i] = convert(self.kept[self.kept_start + i]);
        }
        self.leave_out_kept(bytes, count, first);
        count
    }

    /// Leaves out `count` numbers that were unpacked before.
    #[inline(always)]
    fn leave_out_kept(&mut self, bytes: Ghost<Seq<u8>>, count: usize, first: Ghost<nat>)
        requires
            old(self).is_in(bytes@, first@),
            old(self).kept_start + count <= old(self).kept_end,
        ensures
            final(self).is_in(bytes@, (first@ + count) as nat),
            final(self).numbers_left() + count == old(self).numbers_left(),
            final(self).kept_size == old(self).kept_size,
    {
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

    #[inline(always)]
    fn find_part_end(&self, bytes: BytesToRead<'_>, header: Ghost<DeltaHeader>) -> (result: Result<
        usize,
        UnaryError,
    >)
        requires
            self.is_at_part(bytes.bytes(), header@),
        ensures
            result matches Ok(end) ==> end == self.part_end() && end <= bytes.bytes().len(),
    {
        proof {
            assert(self.part_len * self.width <= u32::MAX * 64) by (nonlinear_arith)
                requires
                    self.part_len <= u32::MAX,
                    self.width <= 64,
            ;
        }
        let len = self.part_len * self.width as usize / 8;
        if len > bytes.count_bytes()? - self.part_start {
            return Err(create_error("a page ends before a block does"));
        }
        Ok(self.part_start + len)
    }

    /// Goes to the start of the next block.
    fn start_block<'a>(
        &mut self,
        bytes: BytesToRead<'a>,
        piece: &mut Piece<'a>,
        header: Ghost<DeltaHeader>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(piece).is_of(bytes.bytes()),
            old(self).is_valid(bytes.bytes(), header@, 1),
            old(self).left > 0,
            old(self).unpacked == old(self).part_len,
            old(self).parts_left == 0,
        ensures
            result is Ok ==> {
                &&& final(piece).is_of(bytes.bytes())
                &&& final(self).is_valid(bytes.bytes(), header@, 1)
                &&& final(self).unpacked == final(self).part_len
                &&& final(self).parts_left > 0
                &&& final(self).has_same_numbers(*old(self))
            },
    {
        let ghost all = bytes.bytes();
        let len = bytes.count_bytes()?;
        let end = self.find_part_end(bytes, header)?;
        piece.go_to_some(bytes, end, MOST_IN_NUMBER)?;
        let first_bytes = piece.get_from(end, Ghost(all));
        let (smallest, smallest_len) = read_signed_varint(first_bytes)?;
        let ghost block = after(all, end as nat);
        proof {
            assert(block.take(first_bytes.len() as int) =~= first_bytes@);
            signed_varint_is_in_first_bytes(block, first_bytes@);
        }
        let widths_start = end + smallest_len;
        if self.part_count > len - widths_start {
            return Err(create_error("a page ends before a block does"));
        }
        let ghost before = *self;
        self.smallest = smallest;
        self.widths_start = widths_start;
        self.parts_left = self.part_count;
        self.part_start = widths_start + self.part_count;
        self.width = 0;
        proof {
            let bytes = all;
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
                    block,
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
        &&& self.kept_size == other.kept_size
        &&& self.differences == other.differences
    }

    /// Goes to the start of the next part of the block.
    #[inline(always)]
    fn start_part<'a>(
        &mut self,
        bytes: BytesToRead<'a>,
        piece: &mut Piece<'a>,
        header: Ghost<DeltaHeader>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(piece).is_of(bytes.bytes()),
            old(self).is_valid(bytes.bytes(), header@, 1),
            old(self).left > 0,
            old(self).unpacked == old(self).part_len,
            old(self).parts_left > 0,
        ensures
            result is Ok ==> {
                &&& final(piece).is_of(bytes.bytes())
                &&& final(self).is_valid(bytes.bytes(), header@, 1)
                &&& final(self).unpacked == 0
                &&& final(self).has_same_numbers(*old(self))
            },
    {
        let ghost all = bytes.bytes();
        let end = self.find_part_end(bytes, header)?;
        piece.go_to(bytes, self.widths_start, 1)?;
        let widths = piece.get_from(self.widths_start, Ghost(all));
        proof {
            assert(widths[0] == all.subrange(
                self.widths_start as int,
                self.widths_start + widths.len(),
            )[0]);
        }
        let width = widths[0] as u32;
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
        if (count * width as usize + 7) / 8 > bytes.count_bytes()? - end {
            return Err(create_error("a page ends before a block does"));
        }
        let ghost before = *self;
        self.part_start = end;
        self.width = width;
        self.unpacked = 0;
        self.widths_start += 1;
        self.parts_left -= 1;
        proof {
            let bytes = all;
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

    /// The number after `k` of the next `count` differences is within a `size` of all of them.
    proof fn next_number_is_within(
        self,
        bytes: Seq<u8>,
        header: DeltaHeader,
        count: nat,
        k: nat,
        size: u64,
    )
        requires
            self.is_at_part(bytes, header),
            k <= count,
            is_size_of_next(self.last, self.smallest, self.width, count, size),
        ensures
            is_long_within(
                number_after(
                    header.first_number,
                    self.differences@ + self.differences_here(bytes, count),
                    self.differences@.len() + k,
                ) as i64,
                size,
            ),
    {
        let earlier = self.differences@;
        let here = self.differences_here(bytes, count);
        let all = earlier + here;
        if size < u64::MAX {
            let near = size_of(self.last as i64);
            let most = size_of(self.smallest) + pow2(self.width as nat);
            lemma_pow2_pos(self.width as nat);
            sums_are_equal(earlier, all, earlier.len());
            assert forall|i: int| 0 <= i < k implies -most <= #[trigger] all[earlier.len() + i]
                <= most by {
                assert(all[earlier.len() + i] == here[i]);
            }
            assert(k * most <= count * most) by (nonlinear_arith)
                requires
                    k <= count,
                    0 <= most,
            ;
            number_stays_close(header.first_number, all, earlier.len(), k, near, most);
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
                kept_size: self.kept_size,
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
        assert(self.is_at_part(bytes, header));
        assert forall|later_count: nat| later_count <= self.left implies #[trigger] self.can_go_on(
            bytes,
            header,
            later_count,
        ) by {
            assert(before.can_go_on(bytes, header, count + later_count));
            self.can_still_go_on(before, bytes, header, count, later_count);
        }
    }

    /// The differences that come after `count` of a part are still there when these were unpacked.
    proof fn can_still_go_on(
        self,
        before: Self,
        bytes: Seq<u8>,
        header: DeltaHeader,
        count: nat,
        later_count: nat,
    )
        requires
            before.can_go_on(bytes, header, count + later_count),
            count <= before.part_len - before.unpacked,
            self == (DifferenceReader {
                left: self.left,
                unpacked: (before.unpacked + count) as usize,
                last: self.last,
                kept: self.kept,
                kept_start: self.kept_start,
                kept_end: self.kept_end,
                kept_size: self.kept_size,
                differences: self.differences,
                ..before
            }),
            self.differences@ == before.differences@ + before.differences_here(bytes, count),
        ensures
            self.can_go_on(bytes, header, later_count),
    {
        let both = count + later_count;
        let here = smaller_of((self.part_len - self.unpacked) as nat, later_count);
        assert(smaller_of((before.part_len - before.unpacked) as nat, both) == count + here);
        if let Some((later, _)) = self.later_differences(bytes, later_count) {
            let (all, _) = before.later_differences(bytes, both)->0;
            assert(before.differences@ + all =~= self.differences@ + later);
        }
    }

    /// Goes to the next part if all differences of the current one were unpacked, and to a piece
    /// that has all of it that are needed. Returns how many differences these are.
    #[inline(always)]
    fn go_to_next_part<'a>(
        &mut self,
        bytes: BytesToRead<'a>,
        piece: &mut Piece<'a>,
        header: Ghost<DeltaHeader>,
    ) -> (result: Result<usize, UnaryError>)
        requires
            old(piece).is_of(bytes.bytes()),
            old(self).is_valid(bytes.bytes(), header@, 0),
        ensures
            result matches Ok(here) ==> {
                &&& final(piece).is_of(bytes.bytes())
                &&& final(self).is_valid(bytes.bytes(), header@, 1)
                &&& final(self).has_same_numbers(*old(self))
                &&& 0 < here == smaller_of(
                    (final(self).part_len - final(self).unpacked) as nat,
                    final(self).left as nat,
                )
                &&& piece_has_numbers(
                    *final(piece),
                    final(self).part_start,
                    final(self).width,
                    final(self).unpacked + here,
                )
            },
    {
        if self.left == 0 {
            return Err(create_error("a page has less numbers than rows"));
        }
        if self.unpacked == self.part_len {
            if self.parts_left == 0 {
                self.start_block(bytes, piece, header)?;
            }
            self.start_part(bytes, piece, header)?;
        }
        let part_left = self.part_len - self.unpacked;
        let here = if part_left < self.left {
            part_left
        } else {
            self.left
        };
        let end = self.unpacked + here;
        proof {
            assert(end == smaller_of(self.part_len as nat, (self.unpacked + self.left) as nat));
            assert(end * self.width <= u32::MAX * 64) by (nonlinear_arith)
                requires
                    end <= u32::MAX,
                    self.width <= 64,
            ;
        }
        let len = (end * self.width as usize + 7) / 8;
        piece.go_to(bytes, self.part_start, len)?;
        Ok(here)
    }

    /// Unpacks numbers of the next part. They are written to `places` as far as these have room
    /// for all numbers of a group, and it returns how many, and a size that they are within. If
    /// there is no such group, it returns 0, and some numbers are kept.
    fn unpack_next<'a, T: Copy, F: Fn(u64) -> T>(
        &mut self,
        bytes: BytesToRead<'a>,
        piece: &mut Piece<'a>,
        places: &mut [T],
        convert: &F,
        first: Ghost<nat>,
    ) -> (result: Result<(usize, u64), UnaryError>)
        requires
            old(piece).is_of(bytes.bytes()),
            old(self).is_in(bytes.bytes(), first@),
            !old(self).has_kept(),
            old(places).len() > 0,
            forall|number: u64| #[trigger] convert.requires((number,)),
        ensures
            final(places).len() == old(places).len(),
            result matches Ok((count, size)) ==> {
                &&& final(piece).is_of(bytes.bytes())
                &&& count <= final(places).len()
                &&& count == 0 ==> final(self).has_kept()
                &&& final(self).is_in(bytes.bytes(), (first@ + count) as nat)
                &&& final(self).numbers_left() + count == old(self).numbers_left()
                &&& forall|i: int|
                    0 <= i < count ==> is_converted(
                        bytes.bytes(),
                        (first@ + i) as nat,
                        #[trigger] final(places)[i],
                        size,
                        *convert,
                    )
            },
    {
        let ghost bytes_of_page = bytes.bytes();
        let header = Ghost(delta_header(bytes_of_page)->0);
        let here = self.go_to_next_part(bytes, piece, header)?;
        let part = piece.get_from(self.part_start, Ghost(bytes_of_page));
        let wanted = if here < places.len() {
            here
        } else {
            places.len()
        };
        let first_group = self.unpacked / GROUP_LEN;
        let group_count = count_groups(part, self.width, first_group, wanted / GROUP_LEN);
        if group_count == 0 {
            self.keep_next(Ghost(bytes_of_page), part, here, header, first);
            return Ok((0, 0));
        }
        let count = GROUP_LEN * group_count;
        let ghost before = *self;
        let ghost all = self.differences@ + self.differences_here(bytes_of_page, count as nat);
        let ghost start = self.differences@.len();
        proof {
            let width = self.width;
            assert((self.unpacked + count) * width == 8 * ((first_group + group_count) * width))
                by (nonlinear_arith)
                requires
                    self.unpacked + count == 8 * (first_group + group_count),
            ;
            self.has_differences_of_part(bytes_of_page, part@, count as nat);
        }
        let size = find_size_of_next(self.last, self.smallest, self.width, count);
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
            self.stays_valid(before, bytes_of_page, header@, count as nat);
            let read = places@.take(count as int);
            before.are_converted(bytes_of_page, header@, first@, read, size, *convert);
            assert forall|i: int| 0 <= i < count implies is_converted(
                bytes_of_page,
                (first@ + i) as nat,
                #[trigger] places[i],
                size,
                *convert,
            ) by {
                assert(read[i] == places[i]);
            }
        }
        Ok((count, size))
    }

    /// The `places` have what the next numbers were converted to, and the first of these is the one
    /// at `first`.
    proof fn are_converted<T, F: Fn(u64) -> T>(
        self,
        bytes: Seq<u8>,
        header: DeltaHeader,
        first: nat,
        places: Seq<T>,
        size: u64,
        convert: F,
    )
        requires
            delta_header(bytes) == Some(header),
            self.is_valid(bytes, header, 1),
            places.len() <= self.left,
            places.len() <= self.part_len - self.unpacked,
            header.count > 0,
            first == self.differences@.len() + 1,
            is_size_of_next(self.last, self.smallest, self.width, places.len(), size),
            forall|i: int|
                0 <= i < places.len() ==> convert.ensures(
                    (number_after(
                        header.first_number,
                        self.differences@ + self.differences_here(bytes, places.len()),
                        (self.differences@.len() + i + 1) as nat,
                    ),),
                    #[trigger] places[i],
                ),
        ensures
            forall|i: int|
                0 <= i < places.len() ==> is_converted(
                    bytes,
                    (first + i) as nat,
                    #[trigger] places[i],
                    size,
                    convert,
                ),
    {
        assert forall|i: int| 0 <= i < places.len() implies is_converted(
            bytes,
            (first + i) as nat,
            #[trigger] places[i],
            size,
            convert,
        ) by {
            self.is_next_converted(
                bytes,
                header,
                places.len(),
                i as nat,
                places[i],
                size,
                convert,
            );
        }
    }

    /// What was made of the number after `place` of the next ones is that of a number of the page.
    proof fn is_next_converted<T, F: Fn(u64) -> T>(
        self,
        bytes: Seq<u8>,
        header: DeltaHeader,
        count: nat,
        place: nat,
        value: T,
        size: u64,
        convert: F,
    )
        requires
            delta_header(bytes) == Some(header),
            self.is_valid(bytes, header, 1),
            place < count <= self.left,
            count <= self.part_len - self.unpacked,
            is_size_of_next(self.last, self.smallest, self.width, count, size),
            convert.ensures(
                (number_after(
                    header.first_number,
                    self.differences@ + self.differences_here(bytes, count),
                    self.differences@.len() + place + 1,
                ),),
                value,
            ),
        ensures
            is_converted(bytes, self.differences@.len() + 1 + place, value, size, convert),
    {
        self.next_numbers(bytes, header, count);
        assert(self.differences@.len() + 1 + place == self.differences@.len() + (place + 1) as nat);
        self.next_number_is_within(bytes, header, count, place + 1, size);
    }

    /// Leaves out some of the next `most` numbers, and returns how many. It returns 0 if there is
    /// no whole group of them, and some numbers are kept.
    fn skip_next<'a>(
        &mut self,
        bytes: BytesToRead<'a>,
        piece: &mut Piece<'a>,
        most: usize,
        first: Ghost<nat>,
    ) -> (result: Result<usize, UnaryError>)
        requires
            old(piece).is_of(bytes.bytes()),
            old(self).is_in(bytes.bytes(), first@),
            !old(self).has_kept(),
        ensures
            result matches Ok(count) ==> {
                &&& final(piece).is_of(bytes.bytes())
                &&& count <= most
                &&& count == 0 ==> final(self).has_kept()
                &&& final(self).is_in(bytes.bytes(), (first@ + count) as nat)
            },
    {
        let ghost bytes_of_page = bytes.bytes();
        let header = Ghost(delta_header(bytes_of_page)->0);
        let here = self.go_to_next_part(bytes, piece, header)?;
        let part = piece.get_from(self.part_start, Ghost(bytes_of_page));
        Ok(self.skip_in_part(Ghost(bytes_of_page), part, here, most, header, first))
    }

    /// Leaves out some of the next `most` numbers, as far as they are in the next `here` ones,
    /// which are in `part`. Returns how many. It returns 0 if there is no whole group of them, and
    /// some numbers are kept.
    fn skip_in_part(
        &mut self,
        bytes: Ghost<Seq<u8>>,
        part: &[u8],
        here: usize,
        most: usize,
        header: Ghost<DeltaHeader>,
        first: Ghost<nat>,
    ) -> (count: usize)
        requires
            old(self).is_next_part(bytes@, part@, here, header@, first@),
        ensures
            count <= most,
            count == 0 ==> final(self).has_kept(),
            final(self).is_in(bytes@, (first@ + count) as nat),
    {
        let wanted = if here < most {
            here
        } else {
            most
        };
        let first_group = self.unpacked / GROUP_LEN;
        let group_count = count_groups(part, self.width, first_group, wanted / GROUP_LEN);
        if group_count == 0 {
            self.keep_next(bytes, part, here, header, first);
            return 0;
        }
        let count = GROUP_LEN * group_count;
        let ghost all = self.differences@ + self.differences_here(bytes@, count as nat);
        let ghost start = self.differences@.len();
        proof {
            let width = self.width;
            assert((self.unpacked + count) * width == 8 * ((first_group + group_count) * width))
                by (nonlinear_arith)
                requires
                    self.unpacked + count == 8 * (first_group + group_count),
            ;
            self.has_differences_of_part(bytes@, part@, count as nat);
        }
        let last = add_up_groups_of(
            self.width,
            part,
            first_group,
            group_count,
            self.smallest,
            self.last,
            Ghost(header@.first_number),
            Ghost(all),
            Ghost(start),
        );
        self.go_on_by(bytes, last, count, header, first);
        count
    }

    /// Goes on by `count` numbers of the current part, where `last` is the last of these.
    fn go_on_by(
        &mut self,
        bytes: Ghost<Seq<u8>>,
        last: u64,
        count: usize,
        header: Ghost<DeltaHeader>,
        first: Ghost<nat>,
    )
        requires
            delta_header(bytes@) == Some(header@),
            old(self).is_valid(bytes@, header@, 1),
            !old(self).has_kept(),
            first@ + old(self).left == header@.count,
            0 < count <= old(self).left,
            count <= old(self).part_len - old(self).unpacked,
            count % GROUP_LEN == 0,
            last == number_after(
                header@.first_number,
                old(self).differences@ + old(self).differences_here(bytes@, count as nat),
                old(self).differences@.len() + count as nat,
            ),
        ensures
            final(self).is_in(bytes@, (first@ + count) as nat),
    {
        let ghost before = *self;
        self.last = last;
        self.unpacked += count;
        self.left -= count;
        self.differences =
        Ghost(before.differences@ + before.differences_here(bytes@, count as nat));
        proof {
            self.stays_valid(before, bytes@, header@, count as nat);
        }
    }

    /// Whether the next `here` numbers are all that are left in the current part, which starts with
    /// the bytes in `part`, and the first of them is the one at `first`.
    spec fn is_next_part(
        &self,
        bytes: Seq<u8>,
        part: Seq<u8>,
        here: usize,
        header: DeltaHeader,
        first: nat,
    ) -> bool {
        &&& delta_header(bytes) == Some(header)
        &&& self.is_valid(bytes, header, 1)
        &&& !self.has_kept()
        &&& first + self.left == header.count
        &&& is_part_at(bytes, part, self.part_start as int)
        &&& (self.unpacked + here) * self.width <= 8 * part.len()
        &&& 0 < here == smaller_of((self.part_len - self.unpacked) as nat, self.left as nat)
    }

    /// The next `count` differences are those that the numbers in `part` lead to, which are the
    /// bytes from the start of the part on.
    proof fn has_differences_of_part(self, bytes: Seq<u8>, part: Seq<u8>, count: nat)
        requires
            is_part_at(bytes, part, self.part_start as int),
            (self.unpacked + count) * self.width <= 8 * part.len(),
        ensures
            ({
                let earlier = self.differences@;
                let all = earlier + self.differences_here(bytes, count);
                &&& sum_of_first(all, earlier.len()) == sum_of_first(earlier, earlier.len())
                &&& forall|i: int|
                    0 <= i < count ==> #[trigger] all[earlier.len() + i] == self.smallest
                        + packed_number(part, self.width as nat, self.unpacked + i)
            }),
    {
        let earlier = self.differences@;
        let here = self.differences_here(bytes, count);
        let all = earlier + here;
        let in_page = after(bytes, self.part_start as nat);
        sums_are_equal(earlier, all, earlier.len());
        assert(in_page.take(part.len() as int) =~= part);
        assert forall|i: int| 0 <= i < count implies #[trigger] all[earlier.len() + i]
            == self.smallest + packed_number(part, self.width as nat, self.unpacked + i) by {
            assert(all[earlier.len() + i] == here[i]);
            assert((self.unpacked + i + 1) * self.width <= (self.unpacked + count) * self.width)
                by (nonlinear_arith)
                requires
                    i + 1 <= count,
            ;
            packed_number_is_in_first_bytes(
                in_page,
                part,
                self.width as nat,
                (self.unpacked + i) as nat,
            );
        }
    }

    /// Unpacks up to `GROUP_LEN` of the next `here` numbers, and keeps them.
    fn keep_next(
        &mut self,
        bytes: Ghost<Seq<u8>>,
        part: &[u8],
        here: usize,
        header: Ghost<DeltaHeader>,
        first: Ghost<nat>,
    )
        requires
            delta_header(bytes@) == Some(header@),
            old(self).is_valid(bytes@, header@, 1),
            first@ + old(self).left == header@.count,
            is_part_at(bytes@, part@, old(self).part_start as int),
            (old(self).unpacked + here) * old(self).width <= 8 * part.len(),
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
            assert((self.unpacked + count) * self.width <= (self.unpacked + here) * self.width)
                by (nonlinear_arith)
                requires
                    count <= here,
            ;
            self.has_differences_of_part(bytes@, part@, count as nat);
        }
        let size = find_size_of_next(self.last, self.smallest, self.width, count);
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
        self.kept_size = size;
        self.differences = Ghost(all);
        proof {
            self.has_last_kept(before, bytes@, header@, count as nat);
        }
    }

    /// The state after the next `count` numbers were unpacked, and the last of them kept.
    proof fn has_last_kept(self, before: Self, bytes: Seq<u8>, header: DeltaHeader, count: nat)
        requires
            delta_header(bytes) == Some(header),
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
                kept_size: self.kept_size,
                differences: self.differences,
                ..before
            }),
            self.kept_start <= self.kept_end <= GROUP_LEN,
            0 < self.kept_end <= count,
            self.differences@ == before.differences@ + before.differences_here(bytes, count),
            self.last == self.kept[self.kept_end - 1],
            is_size_of_next(before.last, before.smallest, before.width, count, self.kept_size),
            forall|i: int|
                0 <= i < self.kept_end ==> #[trigger] self.kept[i] == number_after(
                    header.first_number,
                    self.differences@,
                    (before.differences@.len() + (count - self.kept_end) + i + 1) as nat,
                ),
        ensures
            self.is_in(
                bytes,
                (header.count - before.left + (count - self.kept_end) + self.kept_start) as nat,
            ),
    {
        let start = before.differences@.len();
        let done = (header.count - before.left + (count - self.kept_end) + self.kept_start) as nat;
        before.next_numbers(bytes, header, count);
        self.stays_valid(before, bytes, header, count);
        assert forall|k: int| self.kept_start <= k < self.kept_end implies {
            &&& number_from_differences(bytes, (done + k - self.kept_start) as nat) == Some(
                #[trigger] self.kept[k],
            )
            &&& is_long_within(self.kept[k] as i64, self.kept_size)
        } by {
            let next = (count - self.kept_end + k + 1) as nat;
            assert(done + k - self.kept_start == start + next);
            before.next_number_is_within(bytes, header, count, next, self.kept_size);
        }
    }
}

/// How far `number` is away from 0 or, if it is negative, from -1.
spec fn size_of(number: i64) -> int {
    if number < 0 {
        -1 - number
    } else {
        number as int
    }
}

/// Whether the next `count` numbers of a part are within `size`. `last` is the number before them,
/// and each difference is `smallest` and a number of `width` bits.
spec fn is_size_of_next(last: u64, smallest: i64, width: u32, count: nat, size: u64) -> bool {
    size == u64::MAX || {
        let most = size_of(smallest) + pow2(width as nat);
        size_of(last as i64) + count * most <= size <= i64::MAX
    }
}

/// Finds a size that the next `count` numbers of a part are within. This does not look at them, so
/// most of them are much smaller. It is the largest size of all if they could be too large for it.
#[inline(always)]
fn find_size_of_next(last: u64, smallest: i64, width: u32, count: usize) -> (size: u64)
    ensures
        is_size_of_next(last, smallest, width, count as nat, size),
{
    let last = last as i64;
    let last_size = (last ^ (last >> 63)) as u64;
    let smallest_size = (smallest ^ (smallest >> 63)) as u64;
    proof {
        size_is_found(last);
        size_is_found(smallest);
    }
    if width >= 48 || count > 4096 || smallest_size >= 0x1_0000_0000_0000 || last_size
        >= 0x4000_0000_0000_0000 {
        return u64::MAX;
    }
    proof {
        lemma_u64_pow2_no_overflow(width as nat);
        lemma_u64_shl_is_mul(1, width as u64);
        lemma_pow2_strictly_increases(width as nat, 48);
        lemma2_to64_rest();
        let most = smallest_size + pow2(width as nat);
        assert(count * most <= 4096 * 0x2_0000_0000_0000) by (nonlinear_arith)
            requires
                count <= 4096,
                0 <= most <= 0x2_0000_0000_0000,
        ;
    }
    last_size + count as u64 * (smallest_size + (1u64 << width))
}

proof fn size_is_found(number: i64)
    ensures
        (number ^ (number >> 63)) as u64 == size_of(number),
{
    let size = (number ^ (number >> 63)) as u64;
    assert(number >= 0 ==> size == number) by (bit_vector)
        requires
            size == (number ^ (number >> 63)) as u64,
    ;
    assert(number < 0 ==> size == -1 - number) by (bit_vector)
        requires
            size == (number ^ (number >> 63)) as u64,
    ;
}

/// Whether the piece has the first `count` numbers of the part that starts at `part_start`.
spec fn piece_has_numbers(piece: Piece<'_>, part_start: usize, width: u32, count: int) -> bool {
    piece.has(part_start as int, 0) && count * width <= 8 * (piece.end() - part_start)
}

} // verus!
