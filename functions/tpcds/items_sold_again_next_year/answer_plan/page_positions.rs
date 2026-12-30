//! Goes through the values of a page that are positions in the dictionary of its column, run by
//! run and without an array of them. A run of one position that is there many times is taken as
//! a whole.

use sql_semantics::pipeline::operator::create_error;
use sql_semantics::scan::decoding::packed_numbers::{MAX_WIDTH, read_packed_number};
use super::page_level_counts::{
    has_bit, is_bit_set, low_bits, ones_below, ones_with_one_more_bit,
};
use super::page_runs::{
    RunPlace, RunsLeft, end_of_end_is_end, find_end, find_run_at, find_run_place, is_end_of,
};
use sql_semantics::scan::decoding::runs::Run;
use sql_semantics::scan::page_encoding::{numbers_in_runs, page_positions, repeat, unpack, varint};
use dispatch::UnaryError;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

/// The positions of a page that were not passed yet.
pub struct PositionCursor<'a> {
    /// The runs after this one.
    reader: RunsLeft<'a>,
    /// The run that the next position is in, unless all of it was passed.
    run: Run<'a>,
    /// Which of the positions of the page the run has.
    run_start: usize,
    run_end: usize,
    /// How many positions were passed.
    next: usize,
    width: u32,
    value_bytes: Ghost<Seq<u8>>,
}

/// Whether `positions` have `position` at the place `at`.
pub open spec fn has_position_at(positions: Seq<nat>, at: nat, position: u32) -> bool {
    at < positions.len() && positions[at as int] == position
}

/// Where a `PositionCursor` stands in the positions of a page.
#[derive(Clone, Copy)]
pub struct PositionPlace {
    reader_left: usize,
    run: RunPlace,
    run_start: usize,
    run_end: usize,
    next: usize,
    width: u32,
}

impl PositionPlace {
    /// Whether a cursor over `value_bytes` stood here when it had passed `next` positions.
    pub closed spec fn is_of(self, value_bytes: Seq<u8>, next: nat) -> bool {
        &&& self.next == next
        &&& exists|stood: PositionCursor<'_>| #[trigger]
            stood.is_at(self) && stood.is_right() && stood.value_bytes@ == value_bytes
    }
}

impl<'a> PositionCursor<'a> {
    spec fn is_at(&self, place: PositionPlace) -> bool {
        &&& self.reader.bytes@.len() == place.reader_left
        &&& place.run.is_place_of(self.run, self.value_bytes@)
        &&& self.run_start == place.run_start
        &&& self.run_end == place.run_end
        &&& self.next == place.next
        &&& self.width == place.width
    }

    /// Where the cursor stands, for `restore`.
    pub fn place(&self) -> (place: PositionPlace)
        requires
            self.is_right(),
        ensures
            place.is_of(self.value_bytes(), self.next()),
    {
        let place = PositionPlace {
            reader_left: self.reader.bytes.len(),
            run: find_run_place(self.run, Ghost(self.value_bytes@)),
            run_start: self.run_start,
            run_end: self.run_end,
            next: self.next,
            width: self.width,
        };
        assert(self.is_at(place));
        place
    }

    /// A cursor over the same bytes that stands at `place`.
    pub fn restore(value_bytes: &'a [u8], place: PositionPlace, next: Ghost<nat>) -> (cursor: Self)
        requires
            place.is_of(value_bytes@, next@),
        ensures
            cursor.is_right(),
            cursor.value_bytes() == value_bytes@,
            cursor.next() == next@,
    {
        let ghost stood = choose|stood: PositionCursor<'a>| #[trigger]
            stood.is_at(place) && stood.is_right() && stood.value_bytes@ == value_bytes@;
        let cursor = PositionCursor {
            reader: RunsLeft { bytes: find_end(value_bytes, place.reader_left), width: place.width },
            run: find_run_at(value_bytes, place.run),
            run_start: place.run_start,
            run_end: place.run_end,
            next: place.next,
            width: place.width,
            value_bytes: Ghost(value_bytes@),
        };
        proof {
            assert(cursor.reader.bytes@ =~= stood.reader.bytes@);
            assert(cursor.reader.bytes =~= stood.reader.bytes);
            place.run.is_place_of_one_run(cursor.run, stood.run, value_bytes@);
            assert(cursor =~= stood);
        }
        cursor
    }

    /// The second part of the page, which has the positions.
    pub closed spec fn value_bytes(&self) -> Seq<u8> {
        self.value_bytes@
    }

    /// How many positions were passed.
    pub closed spec fn next(&self) -> nat {
        self.next as nat
    }

    pub open spec fn positions(&self) -> Seq<nat> {
        page_positions(self.value_bytes())
    }

    pub closed spec fn is_right(&self) -> bool {
        &&& self.width <= MAX_WIDTH
        &&& self.reader.width == self.width
        &&& is_end_of(self.reader.bytes@, self.value_bytes@)
        &&& (self.run matches Run::Packed { bytes, first, .. } ==> first == 0 && is_end_of(
            bytes@,
            self.value_bytes@,
        ))
        &&& self.run.is_complete(self.width)
        &&& self.run_start <= self.next <= self.run_end
        &&& self.run_end - self.run_start == self.run.numbers(self.width).len()
        &&& self.run_start <= self.positions().len()
        &&& self.positions().skip(self.run_start as int) == self.run.numbers(self.width)
            + self.reader.numbers()
    }

    /// How many of the next positions are known to be the same without a look at each: those of
    /// a run that has one position many times, or one position of a run that has many.
    pub closed spec fn same_ahead(&self) -> nat {
        if self.next == self.run_end {
            0
        } else {
            match self.run {
                Run::Repeated { .. } => (self.run_end - self.next) as nat,
                Run::Packed { .. } => 1,
            }
        }
    }

    /// Reads the positions in `value_bytes`, from the first one on. Fails if they have more bits
    /// than a position can have.
    pub fn new(value_bytes: &'a [u8]) -> (result: Result<Self, UnaryError>)
        ensures
            result matches Ok(cursor) ==> {
                &&& cursor.is_right()
                &&& cursor.next() == 0
                &&& cursor.value_bytes() == value_bytes@
            },
    {
        let (runs, width) = if value_bytes.len() == 0 {
            (value_bytes, 0)
        } else {
            (slice_subrange(value_bytes, 1, value_bytes.len()), value_bytes[0] as u32)
        };
        if width > MAX_WIDTH {
            return Err(create_error("the positions in a dictionary have too many bits"));
        }
        let cursor = PositionCursor {
            reader: RunsLeft { bytes: runs, width },
            run: Run::Repeated { number: 0, count: 0 },
            run_start: 0,
            run_end: 0,
            next: 0,
            width,
            value_bytes: Ghost(value_bytes@),
        };
        proof {
            if value_bytes.len() == 0 {
                assert(varint(runs@) is None);
                assert(numbers_in_runs(runs@, 0) =~= Seq::empty());
                assert(runs@ =~= value_bytes@.skip(0));
            } else {
                assert(runs@ =~= value_bytes@.skip(1));
            }
            assert(cursor.positions().skip(0) =~= cursor.run.numbers(width)
                + cursor.reader.numbers());
        }
        Ok(cursor)
    }

    /// How many positions were passed.
    #[inline(always)]
    pub fn count_passed(&self) -> (next: usize)
        ensures
            next == self.next(),
    {
        self.next
    }

    /// Goes to the next run that has positions, and says whether there is one.
    fn start_next_run(&mut self) -> (result: Result<bool, UnaryError>)
        requires
            old(self).is_right(),
            old(self).next == old(self).run_end,
        ensures
            result matches Ok(has_more) ==> {
                &&& final(self).is_right()
                &&& final(self).next == old(self).next
                &&& final(self).value_bytes == old(self).value_bytes
                &&& has_more ==> final(self).next < final(self).run_end
                &&& !has_more ==> final(self).next == final(self).run_end && final(self).next
                    == final(self).positions().len()
            },
    {
        loop
            invariant
                self.is_right(),
                self.next == self.run_end,
                self.next == old(self).next,
                self.value_bytes == old(self).value_bytes,
            decreases self.reader.bytes@.len(),
        {
            let ghost positions = self.positions();
            let ghost bytes_left = self.reader.bytes@;
            let ghost passed = self.run.numbers(self.width);
            let ghost rest = self.reader.numbers();
            proof {
                assert(positions.skip(self.run_start as int).skip(passed.len() as int) =~= rest);
                assert(positions.skip(self.run_end as int) =~= rest);
            }
            let Some(run) = self.reader.read_run()? else {
                proof {
                    assert(self.reader.numbers() =~= rest);
                }
                return Ok(false);
            };
            let count = match run {
                Run::Repeated { count, .. } => count,
                Run::Packed { count, .. } => count,
            };
            let Some(end) = self.run_end.checked_add(count) else {
                return Err(create_error("a page has more values than can be counted"));
            };
            proof {
                end_of_end_is_end(self.reader.bytes@, bytes_left, self.value_bytes@);
                if let Run::Packed { bytes, .. } = run {
                    end_of_end_is_end(bytes@, bytes_left, self.value_bytes@);
                }
            }
            proof {
                assert(run.numbers(self.width).len() == count);
            }
            self.run = run;
            self.run_start = self.run_end;
            self.run_end = end;
            if count > 0 {
                return Ok(true);
            }
        }
    }

    /// The position at `place` is the one that the run has for it.
    proof fn position_is_in_run(&self, place: int)
        requires
            self.is_right(),
            self.run_start <= place < self.run_end,
        ensures
            place < self.positions().len(),
            self.positions()[place] == self.run.numbers(self.width)[place - self.run_start],
    {
        let rest = self.positions().skip(self.run_start as int);
        assert(rest.len() == self.run.numbers(self.width).len() + self.reader.numbers().len());
        assert(rest.len() == self.positions().len() - self.run_start);
        assert(rest[place - self.run_start] == self.positions()[place]);
    }

    /// The next position of the run, which has one.
    #[inline(always)]
    fn read_in_run(&self) -> (position: u32)
        requires
            self.is_right(),
            self.next < self.run_end,
        ensures
            self.next() < self.positions().len(),
            position == self.positions()[self.next() as int],
    {
        proof {
            self.position_is_in_run(self.next as int);
        }
        match self.run {
            Run::Repeated { number, .. } => number,
            Run::Packed { bytes, count, .. } => {
                let place = self.next - self.run_start;
                proof {
                    assert((place + 1) * self.width <= count * self.width) by (nonlinear_arith)
                        requires
                            place + 1 <= count,
                    ;
                }
                read_packed_number(bytes, self.width, place)
            },
        }
    }

    /// Passes a position and returns it. Fails if the page has no more.
    #[inline(always)]
    pub fn read_next(&mut self) -> (result: Result<u32, UnaryError>)
        requires
            old(self).is_right(),
        ensures
            result matches Ok(position) ==> {
                &&& final(self).is_right()
                &&& final(self).value_bytes() == old(self).value_bytes()
                &&& final(self).next() == old(self).next() + 1
                &&& old(self).next() < old(self).positions().len()
                &&& position == old(self).positions()[old(self).next() as int]
            },
    {
        if self.next == self.run_end {
            if !self.start_next_run()? {
                return Err(create_error("a page has fewer values than its rows need"));
            }
        }
        let position = self.read_in_run();
        self.next += 1;
        Ok(position)
    }

    /// Reads a position for each of the lowest `count` bits of `bits` that is set, into `places`
    /// at the place of the bit. Fails if the page does not have as many more positions.
    pub fn read_at_bits(&mut self, bits: u32, count: usize, places: &mut Vec<u32>) -> (result:
        Result<(), UnaryError>)
        requires
            old(self).is_right(),
            count <= 32,
            old(places).len() >= 32,
        ensures
            result is Ok ==> {
                &&& final(self).is_right()
                &&& final(self).value_bytes() == old(self).value_bytes()
                &&& final(self).next() == old(self).next() + ones_below(bits, count as nat)
                &&& final(places).len() == old(places).len()
                &&& forall|j: nat|
                    j < count && is_bit_set(bits, j) ==> has_position_at(
                        old(self).positions(),
                        old(self).next() + ones_below(bits, j),
                        #[trigger] final(places)[j as int],
                    )
            },
    {
        let ghost positions = self.positions();
        let mut j: usize = 0;
        proof {
            assert(low_bits(bits as nat, 0) =~= Seq::empty());
        }
        while j < count
            invariant
                self.is_right(),
                self.value_bytes == old(self).value_bytes,
                positions == self.positions(),
                j <= count <= 32,
                places.len() == old(places).len(),
                places.len() >= 32,
                self.next == old(self).next + ones_below(bits, j as nat),
                forall|i: nat|
                    i < j && is_bit_set(bits, i) ==> has_position_at(
                        positions,
                        old(self).next() + ones_below(bits, i),
                        #[trigger] places[i as int],
                    ),
            decreases count - j,
        {
            if !has_bit(bits, j) {
                proof {
                    ones_with_one_more_bit(bits, j as nat);
                }
                j += 1;
            } else {
                if self.next == self.run_end {
                    if !self.start_next_run()? {
                        return Err(create_error("a page has fewer values than its rows need"));
                    }
                }
                // The positions of one run, with what the loop changes in variables of its own.
                let run = self.run;
                let width = self.width;
                let run_start = self.run_start;
                let run_end = self.run_end;
                let mut next = self.next;
                let ghost first_bit = j;
                while j < count && next < run_end
                    invariant
                        first_bit <= j,
                        first_bit < count,
                        j == first_bit ==> next < run_end,
                        self.is_right(),
                        positions == self.positions(),
                        run == self.run,
                        width == self.width,
                        run_start == self.run_start,
                        run_end == self.run_end,
                        run_start <= next <= run_end,
                        j <= count <= 32,
                        places.len() == old(places).len(),
                        places.len() >= 32,
                        next == old(self).next + ones_below(bits, j as nat),
                        forall|i: nat|
                            i < j && is_bit_set(bits, i) ==> has_position_at(
                                positions,
                                old(self).next() + ones_below(bits, i),
                                #[trigger] places[i as int],
                            ),
                    decreases count - j,
                {
                    proof {
                        ones_with_one_more_bit(bits, j as nat);
                    }
                    if has_bit(bits, j) {
                        let ghost places_before = places@;
                        let position = match run {
                            Run::Repeated { number, .. } => number,
                            Run::Packed { bytes, count: in_run, .. } => {
                                let place = next - run_start;
                                proof {
                                    assert((place + 1) * width <= in_run * width)
                                        by (nonlinear_arith)
                                        requires
                                            place + 1 <= in_run,
                                    ;
                                }
                                read_packed_number(bytes, width, place)
                            },
                        };
                        places.set(j, position);
                        proof {
                            self.position_is_in_run(next as int);
                            assert forall|i: nat|
                                i < j + 1 && is_bit_set(bits, i) implies has_position_at(
                                positions,
                                old(self).next() + ones_below(bits, i),
                                #[trigger] places[i as int],
                            ) by {
                                if i < j {
                                    assert(places[i as int] == places_before[i as int]);
                                }
                            }
                        }
                        next += 1;
                    }
                    j += 1;
                }
                self.next = next;
            }
        }
        Ok(())
    }

    /// How many of the next positions are known to be the same. None if the page has no more.
    #[inline(always)]
    pub fn count_same_ahead(&mut self) -> (result: Result<usize, UnaryError>)
        requires
            old(self).is_right(),
        ensures
            result matches Ok(count) ==> {
                &&& final(self).is_right()
                &&& final(self).value_bytes() == old(self).value_bytes()
                &&& final(self).next() == old(self).next()
                &&& count == final(self).same_ahead()
            },
    {
        if self.next == self.run_end {
            if !self.start_next_run()? {
                return Ok(0);
            }
        }
        match self.run {
            Run::Repeated { .. } => Ok(self.run_end - self.next),
            Run::Packed { .. } => Ok(1),
        }
    }

    /// Passes `count` positions that are known to be the same, and returns the one they are.
    #[inline(always)]
    pub fn take_same(&mut self, count: usize) -> (position: u32)
        requires
            old(self).is_right(),
            0 < count <= old(self).same_ahead(),
        ensures
            final(self).is_right(),
            final(self).value_bytes() == old(self).value_bytes(),
            final(self).next() == old(self).next() + count,
            old(self).next() + count <= old(self).positions().len(),
            forall|j: nat|
                j < count ==> position == #[trigger] old(self).positions()[(old(self).next()
                    + j) as int],
    {
        let position = self.read_in_run();
        proof {
            assert forall|j: nat| j < count implies position == #[trigger] self.positions()[(
            self.next() + j) as int] by {
                let place = self.next + j;
                let numbers = self.run.numbers(self.width);
                self.position_is_in_run(place);
                self.position_is_in_run(self.next as int);
                assert(numbers[place - self.run_start] == numbers[self.next - self.run_start]);
            }
            self.position_is_in_run(self.next + count - 1);
        }
        self.next += count;
        position
    }

    /// Passes `count` positions. Fails if the page does not have as many more.
    pub fn skip(&mut self, count: usize) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_right(),
        ensures
            result is Ok ==> {
                &&& final(self).is_right()
                &&& final(self).value_bytes() == old(self).value_bytes()
                &&& final(self).next() == old(self).next() + count
            },
    {
        let mut left = count;
        while left > 0
            invariant
                self.is_right(),
                self.value_bytes == old(self).value_bytes,
                left <= count,
                self.next == old(self).next + (count - left),
            decreases left,
        {
            if self.next == self.run_end {
                if !self.start_next_run()? {
                    return Err(create_error("a page has fewer values than its rows need"));
                }
            }
            let in_run = self.run_end - self.next;
            let part = if left < in_run {
                left
            } else {
                in_run
            };
            self.next += part;
            left -= part;
        }
        Ok(())
    }
}

} // verus!
