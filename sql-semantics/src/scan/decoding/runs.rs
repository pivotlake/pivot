//! Goes through the runs that a page stores levels and positions in a dictionary in.
//!
//! An operator can look at a run as a whole. All numbers of a run are the same if it is
//! `Run::Repeated`, so it only has to look at one of them.

#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::{RingVec, SlabAllocator};
#[cfg(verus_only)]
use crate::scan::decoding::packed_numbers::MAX_WIDTH;
use crate::scan::decoding::packed_numbers::read_packed_number;
#[cfg(verus_only)]
use crate::scan::page_encoding::{
    after, numbers_in_runs, packed_number, repeat, repeated_number_len, unpack, varint,
};
use dispatch::UnaryError;
use vstd::prelude::*;

verus! {

/// Some numbers that follow each other.
#[derive(Clone, Copy)]
pub enum Run<'a> {
    /// `number`, `count` times.
    Repeated { number: u32, count: usize },
    /// `count` numbers for `read_packed_number`.
    Packed { bytes: &'a [u8], count: usize },
}

impl Run<'_> {
    /// The numbers of the run, which have `width` bits if they are packed.
    pub open spec fn numbers(self, width: u32) -> Seq<nat> {
        match self {
            Run::Repeated { number, count } => repeat(number as nat, count as nat),
            Run::Packed { bytes, count } => unpack(bytes@, width as nat, count as nat),
        }
    }

    /// Whether `read_packed_number` can read all of them.
    pub open spec fn is_complete(self, width: u32) -> bool {
        self matches Run::Packed { bytes, count } ==> {
            &&& count <= u32::MAX
            &&& count * width <= 8 * bytes.len()
        }
    }
}

/// The runs that were not read yet.
pub struct RunReader<'a> {
    bytes: &'a [u8],
    width: u32,
}

impl<'a> RunReader<'a> {
    /// The numbers of all these runs.
    pub closed spec fn numbers(&self) -> Seq<nat> {
        numbers_in_runs(self.bytes@, self.width as nat)
    }

    pub closed spec fn width(&self) -> u32 {
        self.width
    }

    pub closed spec fn bytes_left(&self) -> nat {
        self.bytes@.len()
    }

    /// Reads the runs in `bytes`, whose numbers have `width` bits.
    pub fn new(bytes: &'a [u8], width: u32) -> (reader: Self)
        ensures
            reader.numbers() == numbers_in_runs(bytes@, width as nat),
            reader.width() == width,
    {
        RunReader { bytes, width }
    }

    /// Reads the next run, if there is one. Fails if the bytes end before the run does.
    #[inline]
    pub fn read_run(&mut self) -> (result: Result<Option<Run<'a>>, UnaryError>)
        requires
            old(self).width() <= MAX_WIDTH,
        ensures
            final(self).width() == old(self).width(),
            result matches Ok(run) ==> match run {
                Some(run) => {
                    &&& final(self).bytes_left() < old(self).bytes_left()
                    &&& old(self).numbers() == run.numbers(old(self).width())
                        + final(self).numbers()
                    &&& run.is_complete(old(self).width())
                },
                None => old(self).numbers().len() == 0 && final(self).numbers().len() == 0,
            },
    {
        if self.bytes.len() == 0 {
            return Ok(None);
        }
        let width = self.width;
        let (header, header_len) = read_varint(self.bytes)?;
        let bytes = skip_bytes(self.bytes, header_len);
        let count = (header >> 1) as usize;
        proof {
            assert(header >> 1 == header / 2) by (bit_vector);
            assert(header & 1 == header % 2) by (bit_vector);
        }
        if header & 1 == 0 {
            let number_len = (width as usize + 7) / 8;
            if bytes.len() < number_len {
                return Err(create_error("a run ends before its number does"));
            }
            let number = read_short_number(bytes, number_len);
            self.bytes = skip_bytes(bytes, number_len);
            return Ok(Some(Run::Repeated { number, count }));
        }
        proof {
            assert(count * width <= u32::MAX * MAX_WIDTH) by (nonlinear_arith)
                requires
                    count <= u32::MAX,
                    width <= MAX_WIDTH,
            ;
            assert(count * 8 * width == 8 * (count * width)) by (nonlinear_arith);
        }
        let len = count * width as usize;
        if bytes.len() < len || count > (u32::MAX / 8) as usize {
            return Err(create_error("a run ends before its numbers do"));
        }
        self.bytes = skip_bytes(bytes, len);
        Ok(Some(Run::Packed { bytes, count: count * 8 }))
    }
}

/// Whether `numbers` are the first `most` of `all`, or all of them if there are less.
pub open spec fn are_first_numbers(numbers: Seq<u32>, all: Seq<nat>, most: nat) -> bool {
    &&& numbers.len() == if most <= all.len() {
        most
    } else {
        all.len()
    }
    &&& forall|i: int| 0 <= i < numbers.len() ==> #[trigger] numbers[i] == all[i]
}

/// Reads the first `most` of all numbers of `width` bits in `bytes`, or all of them if there are
/// less.
pub fn read_numbers(
    allocator: &mut SlabAllocator,
    bytes: &[u8],
    width: u32,
    most: usize,
) -> (result: Result<RingVec<u32>, UnaryError>)
    requires
        width <= MAX_WIDTH,
    ensures
        result matches Ok(numbers) ==> are_first_numbers(
            numbers@,
            numbers_in_runs(bytes@, width as nat),
            most as nat,
        ),
{
    let mut numbers = RingVec::new();
    let mut reader = RunReader::new(bytes, width);
    let ghost all = reader.numbers();
    while numbers.len() < most
        invariant
            width <= MAX_WIDTH,
            reader.width() == width,
            numbers@.len() <= most,
            all.len() == numbers@.len() + reader.numbers().len() || numbers@.len() == most
                && most <= all.len(),
            numbers@.len() < most ==> all.skip(numbers@.len() as int) == reader.numbers(),
            forall|i: int| 0 <= i < numbers@.len() ==> #[trigger] numbers@[i] == all[i],
        ensures
            numbers@.len() == most || reader.numbers().len() == 0,
        decreases most - numbers@.len(), reader.bytes_left(),
    {
        let ghost before = numbers@;
        let ghost rest = reader.numbers();
        let Some(run) = reader.read_run()? else {
            break ;
        };
        let left = most - numbers.len();
        let count = match run {
            Run::Repeated { count, .. } => count,
            Run::Packed { count, .. } => count,
        };
        let count = if count < left {
            count
        } else {
            left
        };
        proof {
            assert(rest =~= run.numbers(width) + reader.numbers());
            assert forall|i: int| 0 <= i < rest.len() implies all[before.len() + i]
                == rest[i] by {
                assert(all.skip(before.len() as int)[i] == rest[i]);
            }
        }
        for i in 0..count
            invariant
                width <= MAX_WIDTH,
                run.is_complete(width),
                count <= run.numbers(width).len(),
                run.numbers(width).len() <= rest.len(),
                rest == run.numbers(width) + reader.numbers(),
                forall|i: int| 0 <= i < rest.len() ==> all[before.len() + i] == #[trigger] rest[i],
                numbers@.len() == before.len() + i,
                forall|i: int| 0 <= i < before.len() ==> #[trigger] before[i] == all[i],
                forall|i: int| 0 <= i < numbers@.len() ==> #[trigger] numbers@[i] == all[i],
        {
            let number = match run {
                Run::Repeated { number, .. } => number,
                Run::Packed { bytes, count: all_count } => {
                    proof {
                        assert((i + 1) * width <= all_count * width) by (nonlinear_arith)
                            requires
                                i + 1 <= all_count,
                        ;
                    }
                    read_packed_number(bytes, width, i)
                },
            };
            proof {
                assert(rest[i as int] == run.numbers(width)[i as int]);
            }
            numbers.push(allocator, number);
        }
        proof {
            if numbers@.len() < most {
                let len = run.numbers(width).len();
                assert forall|i: int| 0 <= i < reader.numbers().len() implies all[numbers@.len()
                    + i] == reader.numbers()[i] by {
                    assert(rest[len + i] == reader.numbers()[i]);
                }
                assert(all.skip(numbers@.len() as int) =~= reader.numbers());
            }
        }
    }
    Ok(numbers)
}

/// `bytes` without the first `count`.
#[inline(always)]
fn skip_bytes<'a>(bytes: &'a [u8], count: usize) -> (rest: &'a [u8])
    requires
        count <= bytes.len(),
    ensures
        rest@ == after(bytes@, count as nat),
{
    vstd::slice::slice_subrange(bytes, count, bytes.len())
}

/// Reads the number at the start of `bytes`, and returns in how many bytes it is.
#[inline(always)]
fn read_varint(bytes: &[u8]) -> (result: Result<(u32, usize), UnaryError>)
    ensures
        result matches Ok((number, len)) ==> {
            &&& varint(bytes@) == Some((number as nat, len as nat))
            &&& 0 < len <= bytes.len()
        },
{
    if bytes.len() > 0 && bytes[0] < 128 {
        return Ok((bytes[0] as u32, 1));
    }
    read_long_varint(bytes)
}

/// The same for a number of any length.
fn read_long_varint(bytes: &[u8]) -> (result: Result<(u32, usize), UnaryError>)
    ensures
        result matches Ok((number, len)) ==> {
            &&& varint(bytes@) == Some((number as nat, len as nat))
            &&& 0 < len <= bytes.len()
        },
{
    let mut len = 0;
    // Counts the bytes up to the one that ends the number.
    loop
        invariant
            len <= bytes.len(),
            len <= 4,
            forall|i: int| 0 <= i < len ==> bytes[i] >= 128,
        ensures
            len < bytes.len(),
            len <= 4,
            bytes[len as int] < 128,
            forall|i: int| 0 <= i < len ==> bytes[i] >= 128,
        decreases bytes.len() - len,
    {
        if len == bytes.len() {
            return Err(create_error("a run ends before its length does"));
        }
        if bytes[len] < 128 {
            break ;
        }
        if len == 4 {
            return Err(create_error("a run is longer than a page can be"));
        }
        len += 1;
    }
    // Goes back to the start, where the least significant bits are.
    let mut number = bytes[len] as u64;
    let mut next = len;
    proof {
        assert(varint(bytes@.skip(len as int)) == Some((bytes[len as int] as nat, 1nat)));
    }
    while next > 0
        invariant
            next <= len < bytes.len(),
            len <= 4,
            forall|i: int| 0 <= i < len ==> bytes[i] >= 128,
            varint(bytes@.skip(next as int)) == Some((number as nat, (len - next + 1) as nat)),
            next == 4 ==> number < 0x80,
            next == 3 ==> number < 0x4000,
            next == 2 ==> number < 0x20_0000,
            next == 1 ==> number < 0x1000_0000,
            next == 0 ==> number < 0x8_0000_0000,
        decreases next,
    {
        let ghost later = bytes@.skip(next as int);
        next -= 1;
        proof {
            assert(bytes@.skip(next as int).drop_first() =~= later);
        }
        number = number * 128 + (bytes[next] - 128) as u64;
    }
    if number > u32::MAX as u64 {
        return Err(create_error("a run is longer than a page can be"));
    }
    proof {
        assert(bytes@.skip(0) =~= bytes@);
    }
    Ok((number as u32, len + 1))
}

/// The number that the first `len` bytes are.
#[inline(always)]
fn read_short_number(bytes: &[u8], len: usize) -> (number: u32)
    requires
        len <= bytes.len(),
        len <= 4,
    ensures
        number == number_of(bytes@.take(len as int)),
{
    let mut number = 0u32;
    let mut next = len;
    proof {
        assert(bytes@.subrange(len as int, len as int).len() == 0);
    }
    while next > 0
        invariant
            next <= len <= bytes.len(),
            len <= 4,
            number == number_of(bytes@.subrange(next as int, len as int)),
            next == 3 && len == 4 ==> number < 0x100,
            next == 2 ==> number < 0x1_0000,
            next == 1 ==> number < 0x100_0000,
        decreases next,
    {
        let ghost later = bytes@.subrange(next as int, len as int);
        next -= 1;
        proof {
            assert(bytes@.subrange(next as int, len as int).drop_first() =~= later);
        }
        number = number * 256 + bytes[next] as u32;
    }
    number
}

} // verus!
