//! Goes through the runs that a page stores levels and positions in a dictionary in.
//!
//! An operator can look at a run as a whole. All numbers of a run are the same if it is
//! `Run::Repeated`, so it only has to look at one of them.

#[cfg(verus_only)]
use crate::facts::differences::bytes_after_both;
#[cfg(verus_only)]
use crate::facts::first_bytes::{
    packed_number_is_in_first_bytes, rest_starts_with_rest, starts_with, varint_is_in_first_bytes,
};
#[cfg(verus_only)]
use crate::facts::packed_bits::{number_is_bounded, number_of_two_parts};
use crate::pipeline::blocks::write_block;
#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
use crate::pipeline::operator::create_error;
#[cfg(verus_only)]
use crate::scan::decoding::packed_numbers::MAX_WIDTH;
use crate::scan::decoding::packed_numbers::{read_packed_number, unpack_numbers};
use crate::scan::decoding::varints::{read_varint, skip_bytes};
#[cfg(verus_only)]
use crate::scan::page_encoding::{
    after, numbers_in_runs, packed_number, repeat, repeated_number_len, unpack, varint,
};
use dispatch::UnaryError;
#[cfg(verus_only)]
use vstd::arithmetic::div_mod::lemma_fundamental_div_mod_converse;
#[cfg(verus_only)]
use vstd::arithmetic::power2::{lemma2_to64, pow2};
use vstd::prelude::*;

verus! {

/// Some numbers that follow each other.
#[derive(Clone, Copy)]
pub enum Run<'a> {
    /// `number`, `count` times.
    Repeated { number: u32, count: usize },
    /// `count` numbers for `unpack_numbers`, from the one at `first` on.
    Packed { bytes: &'a [u8], first: usize, count: usize },
}

impl Run<'_> {
    /// The numbers of the run, which have `width` bits if they are packed.
    pub open spec fn numbers(self, width: u32) -> Seq<nat> {
        match self {
            Run::Repeated { number, count } => repeat(number as nat, count as nat),
            Run::Packed { bytes, first, count } => packed_from(
                bytes@,
                width,
                first as nat,
                count as nat,
            ),
        }
    }

    /// Whether `unpack_numbers` can read all of them.
    pub open spec fn is_complete(self, width: u32) -> bool {
        self matches Run::Packed { bytes, first, count } ==> {
            &&& first + count <= u32::MAX
            &&& (first + count) * width <= 8 * bytes.len()
        }
    }

    #[inline(always)]
    pub fn count(&self) -> (count: usize)
        ensures
            forall|width: u32| count == (#[trigger] self.numbers(width)).len(),
    {
        match self {
            Run::Repeated { count, .. } => *count,
            Run::Packed { count, .. } => *count,
        }
    }
}

/// `count` of the numbers in `bytes`, from the one at `first` on.
pub open spec fn packed_from(bytes: Seq<u8>, width: u32, first: nat, count: nat) -> Seq<nat> {
    Seq::new(count, |i: int| packed_number(bytes, width as nat, first + i))
}

/// A run, or what is left of one, without the bytes that it is in.
#[derive(Clone, Copy)]
pub enum RunPlace {
    Repeated { number: u32, count: usize },
    /// The bytes of the run start at `start`.
    Packed { start: usize, first: usize, count: usize },
}

impl RunPlace {
    pub open spec fn numbers(self, bytes: Seq<u8>, width: u32) -> Seq<nat> {
        match self {
            RunPlace::Repeated { number, count } => repeat(number as nat, count as nat),
            RunPlace::Packed { start, first, count } => packed_from(
                after(bytes, start as nat),
                width,
                first as nat,
                count as nat,
            ),
        }
    }

    pub open spec fn is_in(self, bytes: Seq<u8>, width: u32) -> bool {
        self matches RunPlace::Packed { start, first, count } ==> {
            &&& start <= bytes.len()
            &&& first + count <= u32::MAX
            &&& (first + count) * width <= 8 * (bytes.len() - start)
        }
    }

    #[inline(always)]
    pub fn count(&self) -> (count: usize)
        ensures
            forall|bytes: Seq<u8>, width: u32|
                count == (#[trigger] self.numbers(bytes, width)).len(),
    {
        match self {
            RunPlace::Repeated { count, .. } => *count,
            RunPlace::Packed { count, .. } => *count,
        }
    }

    /// The run with the `bytes` that it is in.
    #[inline(always)]
    pub fn find_in<'a>(self, bytes: &'a [u8], width: Ghost<u32>) -> (run: Run<'a>)
        requires
            self.is_in(bytes@, width@),
        ensures
            run.numbers(width@) == self.numbers(bytes@, width@),
            run.is_complete(width@),
            run is Packed == self is Packed,
    {
        match self {
            RunPlace::Repeated { number, count } => Run::Repeated { number, count },
            RunPlace::Packed { start, first, count } => Run::Packed {
                bytes: skip_bytes(bytes, start),
                first,
                count,
            },
        }
    }
}

/// Where the last run of `bytes` ends that is completely there.
pub open spec fn end_of_runs(bytes: Seq<u8>, width: nat) -> nat
    decreases bytes.len(),
{
    match varint(bytes) {
        Some((header, header_len)) => {
            let run = after(bytes, header_len);
            let len = if header % 2 == 0 {
                repeated_number_len(width)
            } else {
                header / 2 * width
            };
            if header_len == 0 || len > run.len() {
                0
            } else {
                header_len + len + end_of_runs(after(run, len), width)
            }
        },
        None => 0,
    }
}

/// The runs in the `first` ones of these bytes are the first runs of all of them.
pub proof fn runs_are_in_first_bytes(bytes: Seq<u8>, first: Seq<u8>, width: nat)
    requires
        starts_with(bytes, first),
    ensures
        end_of_runs(first, width) <= first.len(),
        numbers_in_runs(bytes, width) == numbers_in_runs(first, width) + numbers_in_runs(
            after(bytes, end_of_runs(first, width)),
            width,
        ),
    decreases first.len(),
{
    let numbers = numbers_in_runs(bytes, width);
    assert(after(bytes, 0) =~= bytes);
    assert(Seq::<nat>::empty() + numbers =~= numbers);
    if let Some((header, header_len)) = varint(first) {
        let run = after(first, header_len);
        let len = if header % 2 == 0 {
            repeated_number_len(width)
        } else {
            header / 2 * width
        };
        varint_is_in_first_bytes(bytes, first);
        if header_len != 0 && len <= run.len() {
            let run_in_bytes = after(bytes, header_len);
            rest_starts_with_rest(bytes, first, header_len);
            rest_starts_with_rest(run_in_bytes, run, len);
            let rest = after(run, len);
            let rest_in_bytes = after(run_in_bytes, len);
            runs_are_in_first_bytes(rest_in_bytes, rest, width);
            let end = end_of_runs(rest, width);
            bytes_after_both(bytes, header_len, len);
            bytes_after_both(bytes, header_len + len, end);
            let of_run = if header % 2 == 0 {
                assert(run.take(len as int) =~= run_in_bytes.take(len as int));
                repeat(number_of(run.take(len as int)), header / 2)
            } else {
                let count = header / 2 * 8;
                assert(count * width == 8 * len) by (nonlinear_arith)
                    requires
                        count == header / 2 * 8,
                        len == header / 2 * width,
                ;
                assert forall|i: int| 0 <= i < count implies packed_number(run, width, i)
                    == packed_number(run_in_bytes, width, i) by {
                    assert((i + 1) * width <= count * width) by (nonlinear_arith)
                        requires
                            i + 1 <= count,
                    ;
                    packed_number_is_in_first_bytes(run_in_bytes, run, width, i as nat);
                }
                assert(unpack(run, width, count) =~= unpack(run_in_bytes, width, count));
                unpack(run, width, count)
            };
            let later = numbers_in_runs(rest, width);
            let after_end = numbers_in_runs(after(rest_in_bytes, end), width);
            assert(numbers == of_run + (later + after_end));
            assert(of_run + (later + after_end) =~= (of_run + later) + after_end);
        }
    }
}

/// So many runs are looked at to find out whether those of a page are short.
const RUNS_LOOKED_AT: usize = 16;

/// Runs with less numbers are short.
pub const SHORT_RUN_LEN: usize = 32;

/// A page has short runs if these have less numbers on average.
const SHORT_ON_AVERAGE: usize = 64;

/// Which of the numbers in the runs of a page is the next one. It does not have the bytes, so an
/// operator can keep it until it gets to the later rows of the page.
pub struct RunReader {
    width: u32,
    run: RunPlace,
    /// Where the run after that starts.
    next: usize,
}

impl RunReader {
    /// Whether it is for runs in `bytes`.
    pub closed spec fn is_in(&self, bytes: Seq<u8>) -> bool {
        &&& self.width <= MAX_WIDTH
        &&& self.next <= bytes.len()
        &&& self.run.is_in(bytes, self.width)
    }

    /// The numbers that were not read yet.
    pub closed spec fn numbers_left(&self, bytes: Seq<u8>) -> Seq<nat> {
        self.run.numbers(bytes, self.width) + numbers_in_runs(
            after(bytes, self.next as nat),
            self.width as nat,
        )
    }

    /// How many bits a number has.
    pub closed spec fn width(&self) -> u32 {
        self.width
    }

    /// Where the last run ends that is completely in `bytes`.
    pub closed spec fn end(&self, bytes: Seq<u8>) -> nat {
        self.next as nat + end_of_runs(after(bytes, self.next as nat), self.width as nat)
    }

    /// Whether there are numbers left of the last run that it went to.
    pub closed spec fn has_run(&self) -> bool {
        self.run.numbers(Seq::empty(), self.width).len() > 0
    }

    /// Starts with the first number in `bytes`, whose numbers have `width` bits.
    pub fn new(bytes: &[u8], width: u32) -> (reader: Self)
        requires
            width <= MAX_WIDTH,
        ensures
            reader.is_in(bytes@),
            reader.numbers_left(bytes@) == numbers_in_runs(bytes@, width as nat),
            reader.end(bytes@) == end_of_runs(bytes@, width as nat),
            reader.width() == width,
    {
        let reader = RunReader { width, run: RunPlace::Repeated { number: 0, count: 0 }, next: 0 };
        proof {
            assert(after(bytes@, 0) =~= bytes@);
            assert(reader.numbers_left(bytes@) =~= numbers_in_runs(bytes@, width as nat));
        }
        reader
    }

    #[inline(always)]
    pub fn get_width(&self) -> (width: u32)
        ensures
            width == self.width(),
            forall|bytes: Seq<u8>| #[trigger] self.is_in(bytes) ==> width <= MAX_WIDTH,
    {
        self.width
    }

    /// Whether the next runs have less than `SHORT_ON_AVERAGE` numbers on average. This only looks
    /// at the first few of them, and returns false if `bytes` do not have that many complete runs.
    pub fn has_short_runs(&self, bytes: &[u8]) -> bool
        requires
            self.is_in(bytes@),
    {
        let mut reader = RunReader { width: self.width, run: self.run, next: self.next };
        let mut count: usize = 0;
        for _ in 0..RUNS_LOOKED_AT
            invariant
                reader.is_in(bytes@),
        {
            if !reader.go_to_next_run(bytes) {
                return false;
            }
            let run = reader.take_run(usize::MAX, usize::MAX, Ghost(bytes@));
            count = count.saturating_add(run.count());
        }
        count < RUNS_LOOKED_AT * SHORT_ON_AVERAGE
    }

    /// Whether nearly all of the next runs repeat a number, and do so at most `most` times. This
    /// only looks at the first few of them.
    pub fn has_few_of_each(&self, bytes: &[u8], most: usize) -> bool
        requires
            self.is_in(bytes@),
    {
        let mut next = self.next;
        let mut found: usize = 0;
        for i in 0..RUNS_LOOKED_AT
            invariant
                self.width <= MAX_WIDTH,
                next <= bytes.len(),
                found <= i,
        {
            let Some((run, end)) = find_short_run(bytes, self.width, next) else {
                return false;
            };
            if let Run::Repeated { count, .. } = run {
                if count <= most {
                    found += 1;
                }
            }
            next = end;
        }
        found >= RUNS_LOOKED_AT - 1
    }

    /// Reads the next numbers that are in one run, `most` at the most. There are none if `None` is
    /// returned. Fails if the bytes end before the run does.
    #[inline(always)]
    pub fn read_run<'a>(&mut self, bytes: &'a [u8], most: usize) -> (result: Result<
        Option<Run<'a>>,
        UnaryError,
    >)
        requires
            old(self).is_in(bytes@),
            most > 0,
        ensures
            final(self).width() == old(self).width(),
            result matches Ok(run) ==> {
                &&& final(self).is_in(bytes@)
                &&& final(self).end(bytes@) == old(self).end(bytes@)
                &&& match run {
                    Some(run) => {
                        &&& 0 < run.numbers(old(self).width()).len() <= most
                        &&& run.is_complete(old(self).width())
                        &&& old(self).numbers_left(bytes@) == run.numbers(old(self).width())
                            + final(self).numbers_left(bytes@)
                    },
                    None => old(self).numbers_left(bytes@).len() == 0,
                }
            },
    {
        while self.run.count() == 0
            invariant
                self.is_in(bytes@),
                self.width == old(self).width,
                self.numbers_left(bytes@) == old(self).numbers_left(bytes@),
                self.end(bytes@) == old(self).end(bytes@),
            ensures
                self.run.numbers(bytes@, self.width).len() > 0,
            decreases bytes.len() - self.next,
        {
            if self.next == bytes.len() {
                proof {
                    assert(after(bytes@, self.next as nat).len() == 0);
                    assert(self.numbers_left(bytes@) =~= Seq::empty());
                }
                return Ok(None);
            }
            self.open_run(bytes)?;
        }
        proof {
            assert(self.run.numbers(bytes@, self.width).len() == self.run.numbers(
                Seq::empty(),
                self.width,
            ).len());
        }
        let run = self.take_run(most, most, Ghost(bytes@));
        Ok(Some(run.find_in(bytes, Ghost(self.width))))
    }

    /// Goes to the next run that has numbers, if nothing is left of the last one. Returns whether
    /// there is one. It also returns false if `bytes` end before the run does.
    #[inline(always)]
    pub fn go_to_next_run(&mut self, bytes: &[u8]) -> (is_there: bool)
        requires
            old(self).is_in(bytes@),
        ensures
            final(self).width() == old(self).width(),
            final(self).is_in(bytes@),
            final(self).end(bytes@) == old(self).end(bytes@),
            final(self).numbers_left(bytes@) == old(self).numbers_left(bytes@),
            is_there == final(self).has_run(),
    {
        while self.run.count() == 0
            invariant
                self.is_in(bytes@),
                self.width == old(self).width,
                self.numbers_left(bytes@) == old(self).numbers_left(bytes@),
                self.end(bytes@) == old(self).end(bytes@),
            ensures
                self.run.numbers(bytes@, self.width).len() > 0,
            decreases bytes.len() - self.next,
        {
            if self.next == bytes.len() || self.open_run(bytes).is_err() {
                return false;
            }
        }
        true
    }

    /// Takes numbers of the run that it went to, `most` at the most, and not more than
    /// `most_packed` if they are packed.
    #[inline(always)]
    pub fn take_run(
        &mut self,
        most: usize,
        most_packed: usize,
        bytes: Ghost<Seq<u8>>,
    ) -> (run: RunPlace)
        requires
            old(self).is_in(bytes@),
            old(self).has_run(),
            0 < most_packed <= most,
        ensures
            run matches RunPlace::Packed { count, .. } ==> count <= most_packed,
            final(self).width() == old(self).width(),
            final(self).is_in(bytes@),
            final(self).end(bytes@) == old(self).end(bytes@),
            run.is_in(bytes@, old(self).width()),
            0 < run.numbers(bytes@, old(self).width()).len() <= most,
            old(self).numbers_left(bytes@) == run.numbers(bytes@, old(self).width())
                + final(self).numbers_left(bytes@),
    {
        let ghost width = self.width;
        let ghost all = self.run.numbers(bytes@, width);
        let ghost later = numbers_in_runs(after(bytes@, self.next as nat), width as nat);
        let run = match self.run {
            RunPlace::Repeated { number, count } => {
                let taken = if count < most {
                    count
                } else {
                    most
                };
                self.run = RunPlace::Repeated { number, count: count - taken };
                RunPlace::Repeated { number, count: taken }
            },
            RunPlace::Packed { start, first, count } => {
                let taken = if count < most_packed {
                    count
                } else {
                    most_packed
                };
                self.run = RunPlace::Packed { start, first: first + taken, count: count - taken };
                proof {
                    assert((first + taken) * width <= (first + count) * width) by (nonlinear_arith)
                        requires
                            taken <= count,
                    ;
                }
                RunPlace::Packed { start, first, count: taken }
            },
        };
        proof {
            let taken = run.numbers(bytes@, width);
            let left = self.run.numbers(bytes@, width);
            assert(all =~= taken + left);
            assert(all + later =~= taken + (left + later));
        }
        run
    }

    /// Goes to the next run, when nothing is left of the last one.
    #[inline(always)]
    fn open_run(&mut self, bytes: &[u8]) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_in(bytes@),
            old(self).next < bytes.len(),
            old(self).run.numbers(bytes@, old(self).width).len() == 0,
        ensures
            final(self).width == old(self).width,
            result is Err ==> *final(self) == *old(self),
            result is Ok ==> {
                &&& final(self).is_in(bytes@)
                &&& old(self).next < final(self).next
                &&& final(self).numbers_left(bytes@) == old(self).numbers_left(bytes@)
                &&& final(self).end(bytes@) == old(self).end(bytes@)
            },
    {
        let width = self.width;
        let start = self.next;
        let ghost rest = after(bytes@, start as nat);
        let (header, header_len) = read_varint(skip_bytes(bytes, start))?;
        if header > u32::MAX as u64 {
            return Err(create_error("a run is longer than a page can be"));
        }
        let start = start + header_len;
        let run = skip_bytes(bytes, start);
        let count = (header >> 1) as usize;
        proof {
            assert(header >> 1 == header / 2) by (bit_vector);
            assert(header & 1 == header % 2) by (bit_vector);
            assert(run@ =~= after(rest, header_len as nat));
        }
        if header & 1 == 0 {
            let number_len = (width as usize + 7) / 8;
            if run.len() < number_len {
                return Err(create_error("a run ends before its number does"));
            }
            let number = read_short_number(run, number_len);
            self.run = RunPlace::Repeated { number, count };
            self.next = start + number_len;
            proof {
                assert(after(run@, number_len as nat) =~= after(bytes@, self.next as nat));
                assert(self.run.numbers(bytes@, width) =~= repeat(number as nat, count as nat));
                assert(old(self).numbers_left(bytes@) =~= numbers_in_runs(rest, width as nat));
            }
            return Ok(());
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
        if run.len() < len || count > (u32::MAX / 8) as usize {
            return Err(create_error("a run ends before its numbers do"));
        }
        self.run = RunPlace::Packed { start, first: 0, count: count * 8 };
        self.next = start + len;
        proof {
            assert(after(run@, len as nat) =~= after(bytes@, self.next as nat));
            assert(self.run.numbers(bytes@, width) =~= unpack(
                run@,
                width as nat,
                (count * 8) as nat,
            ));
            assert(old(self).numbers_left(bytes@) =~= numbers_in_runs(rest, width as nat));
        }
        Ok(())
    }

    /// Where the next run starts. `None` if there are numbers left of the last one.
    #[inline(always)]
    pub fn find_next_run(&self) -> (start: Option<usize>)
        ensures
            start matches Some(start) ==> forall|bytes: Seq<u8>| #[trigger]
                self.is_in(bytes) ==> {
                    &&& start <= bytes.len()
                    &&& self.numbers_left(bytes) == numbers_in_runs(
                        after(bytes, start as nat),
                        self.width() as nat,
                    )
                    &&& self.end(bytes) == start + end_of_runs(
                        after(bytes, start as nat),
                        self.width() as nat,
                    )
                },
            start is None ==> self.has_run(),
    {
        if self.run.count() > 0 {
            return None;
        }
        proof {
            assert forall|bytes: Seq<u8>| #[trigger] self.is_in(bytes) implies self.numbers_left(
                bytes,
            ) == numbers_in_runs(after(bytes, self.next as nat), self.width as nat) by {
                assert(self.run.numbers(bytes, self.width).len() == 0);
                assert(self.numbers_left(bytes) =~= numbers_in_runs(
                    after(bytes, self.next as nat),
                    self.width as nat,
                ));
            }
        }
        Some(self.next)
    }

    /// Goes to the run that starts at `start`, wherever the reader is.
    #[inline(always)]
    pub fn go_to_run(&mut self, bytes: &[u8], start: usize)
        requires
            old(self).is_in(bytes@),
            start <= bytes.len(),
        ensures
            final(self).is_in(bytes@),
            final(self).width() == old(self).width(),
            final(self).numbers_left(bytes@) == numbers_in_runs(
                after(bytes@, start as nat),
                old(self).width() as nat,
            ),
            final(self).end(bytes@) == start + end_of_runs(
                after(bytes@, start as nat),
                old(self).width() as nat,
            ),
    {
        self.run = RunPlace::Repeated { number: 0, count: 0 };
        self.next = start;
        proof {
            assert(self.numbers_left(bytes@) =~= numbers_in_runs(
                after(bytes@, start as nat),
                self.width as nat,
            ));
        }
    }

    /// Leaves out the next runs, as many as have `most` numbers together at the most. Returns how
    /// many numbers they have. This only leaves out whole runs that are completely in `bytes`, and
    /// none if there are numbers left of the last one.
    #[inline(never)]
    pub fn pass_runs(&mut self, bytes: &[u8], most: usize) -> (count: usize)
        requires
            old(self).is_in(bytes@),
        ensures
            count <= most,
            final(self).is_in(bytes@),
            final(self).width() == old(self).width(),
            final(self).end(bytes@) == old(self).end(bytes@),
            are_next_numbers(
                old(self).numbers_left(bytes@),
                final(self).numbers_left(bytes@),
                count,
            ),
    {
        let ghost all = self.numbers_left(bytes@);
        let width = self.width;
        proof {
            assert(all.skip(0) =~= all);
        }
        let Some(start) = self.find_next_run() else {
            return 0;
        };
        let mut next = start;
        let mut passed = 0;
        while next < bytes.len()
            invariant
                width <= MAX_WIDTH,
                passed <= most,
                next <= bytes.len(),
                next + end_of_runs(after(bytes@, next as nat), width as nat) == self.end(bytes@),
                are_next_numbers(
                    all,
                    numbers_in_runs(after(bytes@, next as nat), width as nat),
                    passed,
                ),
            decreases bytes.len() - next,
        {
            let Some((count, end)) = find_end_of_run(bytes, width, next) else {
                break ;
            };
            if count > most - passed {
                break ;
            }
            proof {
                numbers_after_more(
                    all,
                    numbers_in_runs(after(bytes@, next as nat), width as nat),
                    numbers_in_runs(after(bytes@, end as nat), width as nat),
                    passed,
                    count,
                );
            }
            next = end;
            passed += count;
        }
        self.go_to_run(bytes, next);
        passed
    }

    /// Leaves out the next `count` numbers. Fails if there are less.
    pub fn skip_numbers(&mut self, bytes: &[u8], count: usize) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_in(bytes@),
        ensures
            final(self).width() == old(self).width(),
            result is Ok ==> {
                &&& final(self).is_in(bytes@)
                &&& count <= old(self).numbers_left(bytes@).len()
                &&& final(self).numbers_left(bytes@) == old(self).numbers_left(bytes@).skip(
                    count as int,
                )
            },
    {
        let ghost all = self.numbers_left(bytes@);
        let mut left = count;
        proof {
            assert(all.skip(0) =~= all);
        }
        while left > 0
            invariant
                left <= count,
                self.is_in(bytes@),
                self.width == old(self).width,
                all == old(self).numbers_left(bytes@),
                count - left <= all.len(),
                self.numbers_left(bytes@) == all.skip(count - left),
            decreases left,
        {
            let ghost before = self.numbers_left(bytes@);
            let Some(run) = self.read_run(bytes, left)? else {
                return Err(create_error("a page has less numbers than rows"));
            };
            left -= run.count();
            proof {
                let len = run.numbers(self.width).len() as int;
                assert(before.len() == len + self.numbers_left(bytes@).len());
                assert(self.numbers_left(bytes@) =~= before.skip(len));
                assert(before.skip(len) =~= all.skip(count - left));
            }
        }
        Ok(())
    }

    /// Reads the next numbers, one for each place of `numbers`. Fails if there are less.
    pub fn read_numbers(&mut self, bytes: &[u8], numbers: &mut [u32]) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            old(self).is_in(bytes@),
        ensures
            final(self).width() == old(self).width(),
            final(numbers).len() == old(numbers).len(),
            result is Ok ==> {
                &&& final(self).is_in(bytes@)
                &&& are_next_numbers(
                    old(self).numbers_left(bytes@),
                    final(self).numbers_left(bytes@),
                    final(numbers).len(),
                )
                &&& forall|i: int|
                    0 <= i < final(numbers).len() ==> #[trigger] final(numbers)[i] == old(
                        self,
                    ).numbers_left(bytes@)[i]
            },
    {
        let ghost all = self.numbers_left(bytes@);
        let len = numbers.len();
        let mut done = 0;
        proof {
            assert(all.skip(0) =~= all);
        }
        while done < len
            invariant
                done <= len == numbers.len() == old(numbers).len(),
                self.is_in(bytes@),
                self.width == old(self).width,
                all == old(self).numbers_left(bytes@),
                are_next_numbers(all, self.numbers_left(bytes@), done),
                forall|i: int| 0 <= i < done ==> #[trigger] numbers[i] == all[i],
            decreases len - done,
        {
            let ghost before = self.numbers_left(bytes@);
            let Some(run) = self.read_run(bytes, len - done)? else {
                return Err(create_error("a page has less numbers than rows"));
            };
            let count = run.count();
            let ghost earlier = numbers@;
            let (_, rest) = numbers.split_at_mut(done);
            let (places, _) = rest.split_at_mut(count);
            match run {
                Run::Repeated { number, .. } => fill_places(places, number),
                Run::Packed { bytes, first, .. } => unpack_numbers(
                    bytes,
                    self.get_width(),
                    first,
                    places,
                ),
            }
            proof {
                let of_run = run.numbers(self.width);
                next_numbers_of_run(all, before, of_run, self.numbers_left(bytes@), done);
                assert forall|i: int| 0 <= i < done + count implies
                    #[trigger] numbers[i] == all[i] by {
                    if i < done {
                        assert(numbers[i] == earlier[i]);
                    } else {
                        assert(of_run[i - done] == all[i]);
                    }
                }
            }
            done += count;
        }
        Ok(())
    }
}

/// How many numbers the run has that starts at `start`, and where the next one does. `None` if not
/// all of it is there. The two kinds of runs often take turns, so this is without a branch for them.
#[inline(always)]
fn find_end_of_run(bytes: &[u8], width: u32, start: usize) -> (found: Option<(usize, usize)>)
    requires
        width <= MAX_WIDTH,
        start <= bytes.len(),
    ensures
        found matches Some((count, end)) ==> {
            &&& start < end <= bytes.len()
            &&& are_next_numbers(
                numbers_in_runs(after(bytes@, start as nat), width as nat),
                numbers_in_runs(after(bytes@, end as nat), width as nat),
                count,
            )
            &&& start + end_of_runs(after(bytes@, start as nat), width as nat) == end
                + end_of_runs(after(bytes@, end as nat), width as nat)
        },
{
    let ghost rest = after(bytes@, start as nat);
    let Ok((header, header_len)) = read_varint(skip_bytes(bytes, start)) else {
        return None;
    };
    if header > u32::MAX as u64 {
        return None;
    }
    let half = (header >> 1) as usize;
    let is_repeated = header & 1 == 0;
    proof {
        assert(header >> 1 == header / 2) by (bit_vector);
        assert(header & 1 == header % 2) by (bit_vector);
        assert(half * width <= u32::MAX * MAX_WIDTH) by (nonlinear_arith)
            requires
                half <= u32::MAX,
                width <= MAX_WIDTH,
        ;
    }
    let count = if is_repeated {
        half
    } else {
        half * 8
    };
    let len = if is_repeated {
        (width as usize + 7) / 8
    } else {
        half * width as usize
    };
    if len > bytes.len() - start - header_len {
        return None;
    }
    let end = start + header_len + len;
    proof {
        let run = after(rest, header_len as nat);
        let later = numbers_in_runs(after(bytes@, end as nat), width as nat);
        assert(after(run, len as nat) =~= after(bytes@, end as nat));
        let numbers = if is_repeated {
            repeat(number_of(run.take(len as int)), half as nat)
        } else {
            unpack(run, width as nat, count as nat)
        };
        assert(numbers_in_runs(rest, width as nat) == numbers + later);
        assert((numbers + later).skip(count as int) =~= later);
    }
    Some((count, end))
}

/// The most numbers that a run has whose header is a single byte.
pub const MOST_IN_SHORT_RUN: usize = 504;

/// The run that starts at `start`, and where the next one does. Most runs of a page are short, and
/// this only finds one if its header is a single byte, it has numbers and all of it is there. It
/// also does not find the runs in the last bytes, as it reads several bytes at once.
#[inline(always)]
pub fn find_short_run<'a>(bytes: &'a [u8], width: u32, start: usize) -> (found: Option<
    (Run<'a>, usize),
>)
    requires
        width <= MAX_WIDTH,
        start <= bytes.len(),
    ensures
        found matches Some((run, end)) ==> {
            &&& start < end <= bytes.len()
            &&& run.is_complete(width)
            &&& 0 < run.numbers(width).len() <= MOST_IN_SHORT_RUN
            &&& numbers_in_runs(after(bytes@, start as nat), width as nat) == run.numbers(width)
                + numbers_in_runs(after(bytes@, end as nat), width as nat)
            &&& start + end_of_runs(after(bytes@, start as nat), width as nat) == end
                + end_of_runs(after(bytes@, end as nat), width as nat)
        },
{
    if bytes.len() - start <= size_of::<u64>() {
        return None;
    }
    let header = bytes[start];
    if header < 2 {
        return None;
    }
    if header >= 128 {
        return None;
    }
    let count = (header >> 1) as usize;
    let numbers = skip_bytes(bytes, start + 1);
    let ghost rest = after(bytes@, start as nat);
    proof {
        assert(header >> 1 == header / 2) by (bit_vector);
        assert(header & 1 == header % 2) by (bit_vector);
        assert(varint(rest) == Some((header as nat, 1nat)));
        assert(numbers@ =~= after(rest, 1));
    }
    if header & 1 == 0 {
        let len = (width as usize + 7) / 8;
        let number = read_short_number(numbers, len);
        let end = start + 1 + len;
        proof {
            assert(after(numbers@, len as nat) =~= after(bytes@, end as nat));
        }
        return Some((Run::Repeated { number, count }, end));
    }
    proof {
        assert(count * width <= 127 * MAX_WIDTH) by (nonlinear_arith)
            requires
                count <= 127,
                width <= MAX_WIDTH,
        ;
    }
    let len = count * width as usize;
    if numbers.len() < len {
        return None;
    }
    let end = start + 1 + len;
    proof {
        assert(count * 8 * width == 8 * (count * width)) by (nonlinear_arith);
        assert(after(numbers@, len as nat) =~= after(bytes@, end as nat));
        assert(packed_from(numbers@, width, 0, (count * 8) as nat) =~= unpack(
            numbers@,
            width as nat,
            (count * 8) as nat,
        ));
    }
    Some((Run::Packed { bytes: numbers, first: 0, count: count * 8 }, end))
}

/// Whether `left` is what is left of the numbers `all` after the first `count`.
pub open spec fn are_next_numbers(all: Seq<nat>, left: Seq<nat>, count: usize) -> bool {
    &&& count <= all.len()
    &&& left == all.skip(count as int)
}

/// After the first `done` numbers, a run has the next ones.
pub proof fn next_numbers_of_run(
    all: Seq<nat>,
    before: Seq<nat>,
    run: Seq<nat>,
    left: Seq<nat>,
    done: usize,
)
    requires
        are_next_numbers(all, before, done),
        before == run + left,
        done + run.len() <= usize::MAX,
    ensures
        are_next_numbers(all, left, (done + run.len()) as usize),
        forall|i: int| 0 <= i < run.len() ==> #[trigger] run[i] == all[done + i],
{
    assert(before.len() == run.len() + left.len());
    assert(all.skip(done as int).len() == all.len() - done);
    assert forall|i: int| 0 <= i < run.len() implies #[trigger] run[i] == all[done + i] by {
        assert((run + left)[i] == run[i]);
        assert(all.skip(done as int)[i] == all[done + i]);
    }
    assert((run + left).skip(run.len() as int) =~= left);
    assert(all.skip(done as int).skip(run.len() as int) =~= all.skip(done + run.len()));
}

/// After the first `done` numbers and `count` more, these are left.
pub proof fn numbers_after_more(
    all: Seq<nat>,
    before: Seq<nat>,
    left: Seq<nat>,
    done: usize,
    count: usize,
)
    requires
        are_next_numbers(all, before, done),
        are_next_numbers(before, left, count),
        done + count <= usize::MAX,
    ensures
        are_next_numbers(all, left, (done + count) as usize),
        forall|i: int| 0 <= i < count ==> #[trigger] before[i] == all[done + i],
{
    assert(left =~= all.skip(done + count));
}

/// How many places are filled at once.
const FILLED_AT_ONCE: usize = 8;

/// The same if there are more than twice as many. For values with more than 8 bytes it is half of
/// this, as an ARM instruction can only reach so far from the address that a block starts at.
const MANY_FILLED_AT_ONCE: usize = 64;

/// Writes `value` to each place.
#[inline(always)]
pub fn fill_places<T: Copy>(places: &mut [T], value: T)
    ensures
        final(places).len() == old(places).len(),
        forall|i: int| 0 <= i < final(places).len() ==> #[trigger] final(places)[i] == value,
{
    let len = places.len();
    if len < FILLED_AT_ONCE {
        for i in 0..len
            invariant
                len == places.len() == old(places).len(),
                forall|earlier: int| 0 <= earlier < i ==> #[trigger] places[earlier] == value,
        {
            places[i] = value;
        }
    } else if len <= 2 * MANY_FILLED_AT_ONCE {
        fill_blocks::<T, FILLED_AT_ONCE>(places, value);
    } else if size_of::<T>() <= 8 {
        fill_blocks::<T, MANY_FILLED_AT_ONCE>(places, value);
    } else {
        fill_blocks::<T, { MANY_FILLED_AT_ONCE / 2 }>(places, value);
    }
}

/// Does what `fill_places` does, for `LEN` places at once. The last block can write to some places
/// again, as that is faster than to write one by one to those that are left.
#[inline(always)]
fn fill_blocks<T: Copy, const LEN: usize>(places: &mut [T], value: T)
    requires
        0 < LEN <= old(places).len(),
    ensures
        final(places).len() == old(places).len(),
        forall|i: int| 0 <= i < final(places).len() ==> #[trigger] final(places)[i] == value,
{
    let len = places.len();
    let block = [value;LEN];
    let last = len - LEN;
    write_block(places, 0, block);
    write_block(places, last, block);
    let mut done = LEN;
    while done < last
        invariant
            0 < LEN,
            last + LEN == len == places.len() == old(places).len(),
            done <= len,
            forall|i: int| 0 <= i < LEN ==> #[trigger] block[i] == value,
            forall|i: int| 0 <= i < done || last <= i < len ==> #[trigger] places[i] == value,
        decreases len - done,
    {
        write_block(places, done, block);
        done += LEN;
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
    proof {
        let first = number_of(bytes@.take(len as int)) as int;
        let later = number_of(bytes@.skip(len as int)) as int;
        let unit = pow2(8 * len as nat) as int;
        number_of_two_parts(bytes@, len as nat);
        number_is_bounded(bytes@.take(len as int));
        lemma2_to64();
        assert(unit * later == later * unit) by (nonlinear_arith);
        lemma_fundamental_div_mod_converse(number_of(bytes@) as int, unit, later, first);
        assert((0 * (8 * len)) as nat == 0);
        assert(number_of(bytes@) / pow2(0) == number_of(bytes@));
    }
    read_packed_number(bytes, 8 * len as u32, 0)
}

} // verus!
