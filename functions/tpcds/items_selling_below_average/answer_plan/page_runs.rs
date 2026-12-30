//! Reads the runs that a page stores levels and positions in a dictionary in, one after the
//! other, and can go on later from where it stopped: it says how many bytes it has left.

use sql_semantics::pipeline::bytes::number_of;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::scan::decoding::packed_numbers::MAX_WIDTH;
use sql_semantics::scan::decoding::runs::Run;
use sql_semantics::scan::decoding::varints::{read_varint, skip_bytes};
use sql_semantics::scan::page_encoding::{numbers_in_runs, repeated_number_len};
use dispatch::UnaryError;
use vstd::prelude::*;

verus! {

/// Whether `part` is the last bytes of `all`.
pub open spec fn is_end_of(part: Seq<u8>, all: Seq<u8>) -> bool {
    &&& part.len() <= all.len()
    &&& part == all.skip(all.len() - part.len())
}

/// The end of an end is an end.
pub proof fn end_of_end_is_end(part: Seq<u8>, middle: Seq<u8>, all: Seq<u8>)
    requires
        is_end_of(part, middle),
        is_end_of(middle, all),
    ensures
        is_end_of(part, all),
{
    assert(part =~= all.skip(all.len() - part.len()));
}

/// The last `len` bytes.
#[inline(always)]
pub fn find_end(bytes: &[u8], len: usize) -> (end: &[u8])
    requires
        len <= bytes.len(),
    ensures
        is_end_of(end@, bytes@),
        end@.len() == len,
{
    let end = vstd::slice::slice_subrange(bytes, bytes.len() - len, bytes.len());
    proof {
        assert(end@ =~= bytes@.skip(bytes.len() - len));
    }
    end
}

/// The runs that were not read yet.
pub struct RunsLeft<'a> {
    pub bytes: &'a [u8],
    pub width: u32,
}

impl<'a> RunsLeft<'a> {
    /// The numbers of all these runs.
    pub open spec fn numbers(&self) -> Seq<nat> {
        numbers_in_runs(self.bytes@, self.width as nat)
    }

    /// Reads the next run, if there is one. Fails if the bytes end before the run does.
    #[inline(always)]
    pub fn read_run(&mut self) -> (result: Result<Option<Run<'a>>, UnaryError>)
        requires
            old(self).width <= MAX_WIDTH,
        ensures
            final(self).width == old(self).width,
            is_end_of(final(self).bytes@, old(self).bytes@),
            result matches Ok(run) ==> match run {
                Some(run) => {
                    &&& final(self).bytes@.len() < old(self).bytes@.len()
                    &&& old(self).numbers() == run.numbers(old(self).width) + final(self).numbers()
                    &&& run.is_complete(old(self).width)
                    &&& run matches Run::Packed { bytes, first, .. } ==> first == 0 && is_end_of(
                        bytes@,
                        old(self).bytes@,
                    )
                },
                None => old(self).numbers().len() == 0 && final(self).bytes@ == old(self).bytes@,
            },
    {
        let ghost all = self.bytes@;
        proof {
            assert(all =~= all.skip(0));
        }
        if self.bytes.is_empty() {
            return Ok(None);
        }
        let width = self.width;
        let (header, header_len) = read_varint(self.bytes)?;
        if header > u32::MAX as u64 {
            return Err(create_error("a run is longer than a page can be"));
        }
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
            proof {
                assert(self.bytes@ =~= all.skip(all.len() - self.bytes@.len()));
            }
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
        proof {
            assert(self.bytes@ =~= all.skip(all.len() - self.bytes@.len()));
        }
        Ok(Some(Run::Packed { bytes, first: 0, count: count * 8 }))
    }
}

/// A run of some bytes, with how many bytes there are from the start of its numbers on rather
/// than with the bytes.
#[derive(Clone, Copy)]
pub enum RunPlace {
    Repeated { number: u32, count: usize },
    Packed { bytes_left: usize, count: usize },
}

impl RunPlace {
    /// Whether this is `run`, whose bytes are some of `all`.
    pub open spec fn is_place_of(self, run: Run<'_>, all: Seq<u8>) -> bool {
        match run {
            Run::Repeated { number, count } => self == (RunPlace::Repeated { number, count }),
            Run::Packed { bytes, first, count } => {
                &&& first == 0
                &&& self matches RunPlace::Packed { bytes_left, count: place_count }
                &&& bytes_left == bytes@.len()
                &&& place_count == count
                &&& is_end_of(bytes@, all)
            },
        }
    }

    /// Two runs of the same bytes that are at the same place are the same.
    pub proof fn is_place_of_one_run(self, first: Run<'_>, second: Run<'_>, all: Seq<u8>)
        requires
            self.is_place_of(first, all),
            self.is_place_of(second, all),
        ensures
            first == second,
    {
        match (first, second) {
            (Run::Packed { bytes: first_bytes, .. }, Run::Packed { bytes: second_bytes, .. }) => {
                assert(first_bytes@ =~= second_bytes@);
                assert(first_bytes =~= second_bytes);
            },
            _ => {},
        }
    }
}

/// Where `run` is in the bytes that it is from.
#[inline(always)]
pub fn find_run_place(run: Run<'_>, all: Ghost<Seq<u8>>) -> (place: RunPlace)
    requires
        run matches Run::Packed { bytes, first, .. } ==> first == 0 && is_end_of(bytes@, all@),
    ensures
        place.is_place_of(run, all@),
{
    match run {
        Run::Repeated { number, count } => RunPlace::Repeated { number, count },
        Run::Packed { bytes, count, .. } => RunPlace::Packed { bytes_left: bytes.len(), count },
    }
}

/// The run at `place` of `all`.
#[inline(always)]
pub fn find_run_at<'a>(all: &'a [u8], place: RunPlace) -> (run: Run<'a>)
    requires
        place matches RunPlace::Packed { bytes_left, .. } ==> bytes_left <= all.len(),
    ensures
        place.is_place_of(run, all@),
{
    match place {
        RunPlace::Repeated { number, count } => Run::Repeated { number, count },
        RunPlace::Packed { bytes_left, count } => Run::Packed {
            bytes: find_end(all, bytes_left),
            first: 0,
            count,
        },
    }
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
