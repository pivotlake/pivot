//! Goes through the levels of a page run by run, without an array of them: which rows have a
//! value, and how many of the rows before a row do.
//!
//! The column's values are not nested, so its highest level is zero, where every row has a
//! value and the page has no levels, or one.

use super::page_level_counts::{
    bits_of_a_repeated_level, count_ones, count_ones_below, count_packed_ones, is_bit_set,
    low_bits, ones_below, ones_of_a_repeated_level, packed_levels, read_packed_levels,
    values_are_counted_in_parts,
};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::scan::decoding::packed_numbers::read_packed_number;
use super::page_runs::{
    RunPlace, RunsLeft, end_of_end_is_end, find_end, find_run_at, find_run_place, is_end_of,
};
use sql_semantics::scan::decoding::runs::Run;
use sql_semantics::scan::page_encoding::{
    bits_for, count_values, numbers_in_runs, page_levels, repeat, unpack,
};
use dispatch::UnaryError;
use vstd::arithmetic::power2::pow2;
use vstd::prelude::*;

verus! {

/// Whether the row of a page has a value, or `None` if the page has no level for the row.
pub open spec fn level_says(level_bytes: Seq<u8>, max_level: nat, row: nat) -> Option<bool> {
    let levels = page_levels(level_bytes, max_level);
    if max_level == 0 {
        Some(true)
    } else if row < levels.len() {
        Some(levels[row as int] == max_level)
    } else {
        None
    }
}

/// How many of the rows before `row` have a value.
pub open spec fn values_before(level_bytes: Seq<u8>, max_level: nat, row: nat) -> nat {
    count_values(page_levels(level_bytes, max_level), max_level, row)
}

/// Rows that all have a value come one value after the other.
pub proof fn values_of_rows_with_one(level_bytes: Seq<u8>, max_level: nat, row: nat, count: nat)
    requires
        forall|j: nat| j < count ==> #[trigger] level_says(level_bytes, max_level, row + j) == Some(true),
    ensures
        values_before(level_bytes, max_level, row + count) == values_before(
            level_bytes,
            max_level,
            row,
        ) + count,
    decreases count,
{
    if count > 0 {
        let earlier = (count - 1) as nat;
        values_of_rows_with_one(level_bytes, max_level, row, earlier);
        assert(level_says(level_bytes, max_level, row + earlier) == Some(true));
    }
}

/// The levels of the rows of a page that were not passed yet.
pub struct LevelCursor<'a> {
    /// The runs after this one.
    reader: RunsLeft<'a>,
    /// The run that the next row is in, unless all of its rows were passed.
    run: Run<'a>,
    /// Which rows of the page the run is for.
    run_start: usize,
    run_end: usize,
    /// How many rows were passed, and how many of them have a value.
    row: usize,
    values: usize,
    max_level: u16,
    level_bytes: Ghost<Seq<u8>>,
}

/// Where a `LevelCursor` stands in the levels of a page.
#[derive(Clone, Copy)]
pub struct LevelPlace {
    reader_left: usize,
    run: RunPlace,
    run_start: usize,
    run_end: usize,
    row: usize,
    values: usize,
    max_level: u16,
}

impl LevelPlace {
    /// Whether a cursor over `level_bytes` stood here when it had passed `row` rows, of which
    /// `values` have a value.
    pub closed spec fn is_of(self, level_bytes: Seq<u8>, max_level: nat, row: nat, values: nat) -> bool {
        &&& self.max_level == max_level
        &&& self.row == row
        &&& self.values == values
        &&& exists|stood: LevelCursor<'_>| #[trigger]
            stood.is_at(self) && stood.is_right() && stood.level_bytes@ == level_bytes
    }
}

impl<'a> LevelCursor<'a> {
    pub closed spec fn level_bytes(&self) -> Seq<u8> {
        self.level_bytes@
    }

    pub closed spec fn max_level(&self) -> nat {
        self.max_level as nat
    }

    /// How many rows were passed.
    pub closed spec fn row(&self) -> nat {
        self.row as nat
    }

    /// How many of the rows that were passed have a value.
    pub closed spec fn values(&self) -> nat {
        self.values as nat
    }

    spec fn levels(&self) -> Seq<nat> {
        page_levels(self.level_bytes@, self.max_level as nat)
    }

    pub closed spec fn is_right(&self) -> bool {
        &&& self.run_start <= self.row <= self.run_end
        &&& self.values <= self.row
        &&& self.reader.width == 1
        &&& is_end_of(self.reader.bytes@, self.level_bytes@)
        &&& (self.run matches Run::Packed { bytes, first, .. } ==> first == 0 && is_end_of(
            bytes@,
            self.level_bytes@,
        ))
        &&& if self.max_level == 0 {
            &&& self.values == self.row
            &&& self.run matches Run::Repeated { number, .. } && number == 1
        } else {
            &&& self.max_level == 1
            &&& self.run.is_complete(1)
            &&& self.run_end - self.run_start == self.run.numbers(1).len()
            &&& self.run_start <= self.levels().len()
            &&& self.levels().skip(self.run_start as int) == self.run.numbers(1)
                + self.reader.numbers()
            &&& self.values == count_values(self.levels(), 1, self.row as nat)
        }
    }

    /// The values that were passed are those of the rows that were.
    pub proof fn values_are_counted(&self)
        requires
            self.is_right(),
        ensures
            self.values() == values_before(self.level_bytes(), self.max_level(), self.row()),
            self.values() <= self.row(),
    {
    }

    /// Reads the levels in `level_bytes`, from the first row on. Fails if the values of the
    /// column are nested.
    pub fn new(level_bytes: &'a [u8], max_level: u16) -> (result: Result<Self, UnaryError>)
        ensures
            result matches Ok(cursor) ==> {
                &&& cursor.is_right()
                &&& cursor.row() == 0
                &&& cursor.values() == 0
                &&& cursor.level_bytes() == level_bytes@
                &&& cursor.max_level() == max_level
            },
    {
        if max_level > 1 {
            return Err(create_error("a column of nested values is read as one without"));
        }
        let run_end = if max_level == 0 {
            usize::MAX
        } else {
            0
        };
        let cursor = LevelCursor {
            reader: RunsLeft { bytes: level_bytes, width: 1 },
            run: Run::Repeated { number: 1, count: 0 },
            run_start: 0,
            run_end,
            row: 0,
            values: 0,
            max_level,
            level_bytes: Ghost(level_bytes@),
        };
        proof {
            reveal_with_fuel(bits_for, 2);
            assert(bits_for(1) == 1);
            assert(level_bytes@ =~= level_bytes@.skip(0));
            if max_level == 1 {
                assert(cursor.levels().skip(0) =~= cursor.run.numbers(1) + cursor.reader.numbers());
            }
        }
        Ok(cursor)
    }

    /// How many rows were passed.
    #[inline(always)]
    pub fn count_rows(&self) -> (row: usize)
        ensures
            row == self.row(),
    {
        self.row
    }

    /// How many of the rows that were passed have a value.
    #[inline(always)]
    pub fn count_values(&self) -> (values: usize)
        ensures
            values == self.values(),
    {
        self.values
    }

    /// Goes to the next run that has rows. Fails if the page has no more rows.
    #[inline(always)]
    fn start_next_run(&mut self) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_right(),
            old(self).row == old(self).run_end,
        ensures
            result is Ok ==> {
                &&& final(self).is_right()
                &&& final(self).row == old(self).row
                &&& final(self).values == old(self).values
                &&& final(self).row < final(self).run_end
                &&& final(self).max_level == old(self).max_level
                &&& final(self).level_bytes == old(self).level_bytes
            },
    {
        if self.max_level == 0 {
            return Err(create_error("a page has more rows than can be counted"));
        }
        loop
            invariant
                self.is_right(),
                self.row == self.run_end,
                self.row == old(self).row,
                self.values == old(self).values,
                self.max_level == 1,
                self.max_level == old(self).max_level,
                self.level_bytes == old(self).level_bytes,
            decreases self.reader.bytes@.len(),
        {
            let ghost levels = self.levels();
            let ghost bytes_left = self.reader.bytes@;
            let ghost passed = self.run.numbers(1);
            let ghost rest = self.reader.numbers();
            let Some(run) = self.reader.read_run()? else {
                return Err(create_error("a page has fewer levels than rows"));
            };
            let count = match run {
                Run::Repeated { count, .. } => count,
                Run::Packed { count, .. } => count,
            };
            let Some(end) = self.run_end.checked_add(count) else {
                return Err(create_error("a page has more rows than can be counted"));
            };
            proof {
                assert(levels.skip(self.run_start as int).skip(passed.len() as int) =~= rest);
                assert(levels.skip(self.run_end as int) =~= rest);
                assert(run.numbers(1).len() == count);
                end_of_end_is_end(self.reader.bytes@, bytes_left, self.level_bytes@);
                if let Run::Packed { bytes, .. } = run {
                    end_of_end_is_end(bytes@, bytes_left, self.level_bytes@);
                }
            }
            self.run = run;
            self.run_start = self.run_end;
            self.run_end = end;
            if count > 0 {
                return Ok(());
            }
        }
    }

    spec fn is_at(&self, place: LevelPlace) -> bool {
        &&& self.reader.bytes@.len() == place.reader_left
        &&& place.run.is_place_of(self.run, self.level_bytes@)
        &&& self.run_start == place.run_start
        &&& self.run_end == place.run_end
        &&& self.row == place.row
        &&& self.values == place.values
        &&& self.max_level == place.max_level
    }

    /// Where the cursor stands, for `restore`.
    pub fn place(&self) -> (place: LevelPlace)
        requires
            self.is_right(),
        ensures
            place.is_of(self.level_bytes(), self.max_level(), self.row(), self.values()),
    {
        let place = LevelPlace {
            reader_left: self.reader.bytes.len(),
            run: find_run_place(self.run, Ghost(self.level_bytes@)),
            run_start: self.run_start,
            run_end: self.run_end,
            row: self.row,
            values: self.values,
            max_level: self.max_level,
        };
        assert(self.is_at(place));
        place
    }

    /// A cursor over the same bytes that stands at `place`.
    pub fn restore(
        level_bytes: &'a [u8],
        place: LevelPlace,
        max_level: Ghost<nat>,
        row: Ghost<nat>,
        values: Ghost<nat>,
    ) -> (cursor: Self)
        requires
            place.is_of(level_bytes@, max_level@, row@, values@),
        ensures
            cursor.is_right(),
            cursor.level_bytes() == level_bytes@,
            cursor.max_level() == max_level@,
            cursor.row() == row@,
            cursor.values() == values@,
    {
        let ghost stood = choose|stood: LevelCursor<'a>| #[trigger]
            stood.is_at(place) && stood.is_right() && stood.level_bytes@ == level_bytes@;
        let cursor = LevelCursor {
            reader: RunsLeft { bytes: find_end(level_bytes, place.reader_left), width: 1 },
            run: find_run_at(level_bytes, place.run),
            run_start: place.run_start,
            run_end: place.run_end,
            row: place.row,
            values: place.values,
            max_level: place.max_level,
            level_bytes: Ghost(level_bytes@),
        };
        proof {
            assert(cursor.reader.bytes@ =~= stood.reader.bytes@);
            assert(cursor.reader.bytes =~= stood.reader.bytes);
            place.run.is_place_of_one_run(cursor.run, stood.run, level_bytes@);
            assert(cursor =~= stood);
        }
        cursor
    }

    /// The level at `row` is the one that the run has for it.
    proof fn level_is_in_run(&self, row: int)
        requires
            self.is_right(),
            self.max_level == 1,
            self.run_start <= row < self.run_end,
        ensures
            row < self.levels().len(),
            self.levels()[row] == self.run.numbers(1)[row - self.run_start],
    {
        let rest = self.levels().skip(self.run_start as int);
        assert(rest.len() == self.run.numbers(1).len() + self.reader.numbers().len());
        assert(rest.len() == self.levels().len() - self.run_start);
        assert(rest[row - self.run_start] == self.levels()[row]);
    }

    /// Passes a row, and says whether it has a value. Fails if the page has no more rows.
    #[inline(always)]
    pub fn next(&mut self) -> (result: Result<bool, UnaryError>)
        requires
            old(self).is_right(),
        ensures
            result matches Ok(is_present) ==> {
                &&& final(self).is_right()
                &&& final(self).level_bytes() == old(self).level_bytes()
                &&& final(self).max_level() == old(self).max_level()
                &&& final(self).row() == old(self).row() + 1
                &&& final(self).values() == old(self).values() + if is_present {
                    1nat
                } else {
                    0
                }
                &&& level_says(old(self).level_bytes(), old(self).max_level(), old(self).row())
                    == Some(is_present)
            },
    {
        if self.row == self.run_end {
            self.start_next_run()?;
        }
        let is_present = match self.run {
            Run::Repeated { number, .. } => number == 1,
            Run::Packed { bytes, count, .. } => {
                let place = self.row - self.run_start;
                read_packed_number(bytes, 1, place) == 1
            },
        };
        proof {
            if self.max_level == 1 {
                self.level_is_in_run(self.row as int);
            }
        }
        self.row += 1;
        if is_present {
            self.values += 1;
        }
        Ok(is_present)
    }

    /// Whether many of the next rows are alike, so that it pays to pass them together.
    #[inline(always)]
    pub fn is_in_long_run(&self) -> (is_long: bool)
        requires
            self.is_right(),
    {
        match self.run {
            Run::Repeated { .. } => self.run_end - self.row >= 64,
            Run::Packed { .. } => false,
        }
    }

    /// Passes at most `most` rows that are alike: all of them have a value, or none of them
    /// has. Returns how many they are. Fails if the page has no more rows.
    #[inline(always)]
    pub fn take_same(&mut self, most: usize) -> (result: Result<(usize, bool), UnaryError>)
        requires
            old(self).is_right(),
            most > 0,
        ensures
            result matches Ok((count, is_present)) ==> {
                &&& final(self).is_right()
                &&& final(self).level_bytes() == old(self).level_bytes()
                &&& final(self).max_level() == old(self).max_level()
                &&& 0 < count <= most
                &&& final(self).row() == old(self).row() + count
                &&& final(self).values() == old(self).values() + if is_present {
                    count as nat
                } else {
                    0
                }
                &&& forall|j: nat|
                    j < count ==> #[trigger] level_says(
                        old(self).level_bytes(),
                        old(self).max_level(),
                        old(self).row() + j,
                    ) == Some(is_present)
                &&& forall|j: nat|
                    j < count ==> #[trigger] values_before(
                        old(self).level_bytes(),
                        old(self).max_level(),
                        old(self).row() + j,
                    ) == old(self).values() + if is_present {
                        j
                    } else {
                        0
                    }
            },
    {
        if self.row == self.run_end {
            self.start_next_run()?;
        }
        match self.run {
            Run::Repeated { number, .. } => {
                let left = self.run_end - self.row;
                let count = if left < most {
                    left
                } else {
                    most
                };
                let is_present = number == 1;
                proof {
                    if self.max_level == 1 {
                        let levels = self.levels();
                        let from = self.row as int;
                        assert forall|at: int| from <= at < from + count implies #[trigger] levels[at]
                            == number by {
                            self.level_is_in_run(at);
                        }
                        self.level_is_in_run(from + count - 1);
                        assert(levels.subrange(from, from + count) =~= repeat(
                            number as nat,
                            count as nat,
                        ));
                        values_are_counted_in_parts(levels, from, from + count);
                        ones_of_a_repeated_level(number as nat, count as nat);
                        assert forall|j: nat| j < count implies #[trigger] values_before(
                            self.level_bytes(),
                            self.max_level(),
                            (from + j) as nat,
                        ) == self.values + if is_present {
                            j
                        } else {
                            0
                        } by {
                            assert(levels.subrange(from, from + j) =~= repeat(number as nat, j));
                            values_are_counted_in_parts(levels, from, from + j);
                            ones_of_a_repeated_level(number as nat, j);
                        }
                    }
                }
                proof {
                    assert forall|j: nat| j < count implies #[trigger] values_before(
                        old(self).level_bytes(),
                        old(self).max_level(),
                        old(self).row() + j,
                    ) == old(self).values() + if is_present {
                        j
                    } else {
                        0
                    } by {
                        assert(old(self).row() == self.row && old(self).values() == self.values);
                        assert(values_before(
                            self.level_bytes(),
                            self.max_level(),
                            (self.row + j) as nat,
                        ) == self.values + if is_present {
                            j
                        } else {
                            0
                        });
                    }
                }
                self.row += count;
                if is_present {
                    self.values += count;
                }
                Ok((count, is_present))
            },
            Run::Packed { .. } => {
                proof {
                    self.values_are_counted();
                }
                let is_present = self.next()?;
                proof {
                    assert forall|j: nat| j < 1 implies #[trigger] values_before(
                        old(self).level_bytes(),
                        old(self).max_level(),
                        old(self).row() + j,
                    ) == old(self).values() + if is_present {
                        j
                    } else {
                        0
                    } by {
                        assert(j == 0);
                    }
                }
                Ok((1, is_present))
            },
        }
    }

    /// Passes at most `most` rows, and not more than 32. Returns how many, and a bit for each
    /// that says whether the row has a value: the row that is passed first has the least
    /// significant bit. Fails if the page has no more rows.
    #[inline(always)]
    pub fn take_word(&mut self, most: usize) -> (result: Result<(usize, u32), UnaryError>)
        requires
            old(self).is_right(),
            most > 0,
        ensures
            result matches Ok((count, bits)) ==> {
                &&& final(self).is_right()
                &&& final(self).level_bytes() == old(self).level_bytes()
                &&& final(self).max_level() == old(self).max_level()
                &&& 0 < count <= most
                &&& count <= 32
                &&& final(self).row() == old(self).row() + count
                &&& final(self).values() == old(self).values() + ones_below(bits, count as nat)
                &&& forall|j: nat|
                    j < count ==> {
                        &&& #[trigger] level_says(
                            old(self).level_bytes(),
                            old(self).max_level(),
                            old(self).row() + j,
                        ) == Some(is_bit_set(bits, j))
                        &&& values_before(
                            old(self).level_bytes(),
                            old(self).max_level(),
                            old(self).row() + j,
                        ) == old(self).values() + ones_below(bits, j)
                    }
            },
    {
        if self.row == self.run_end {
            self.start_next_run()?;
        }
        let in_run = self.run_end - self.row;
        let limit = if most < in_run {
            most
        } else {
            in_run
        };
        let (count, bits) = match self.run {
            Run::Repeated { number, .. } => {
                if number > 1 {
                    return Err(create_error("a level is higher than its column can have"));
                }
                let count = if limit < 32 {
                    limit
                } else {
                    32
                };
                let bits = if number == 1 {
                    u32::MAX
                } else {
                    0
                };
                proof {
                    self.repeated_levels_are_bits(bits, count as nat);
                }
                (count, bits)
            },
            Run::Packed { bytes, count: all, .. } => {
                let place = self.row - self.run_start;
                let (end, bits) = read_packed_levels(bytes, place, place + limit);
                proof {
                    self.packed_levels_are_bits(bits, (end - place) as nat);
                }
                (end - place, bits)
            },
        };
        let ones = count_ones_below(bits, count);
        proof {
            self.bits_say_the_levels(bits, count as nat);
        }
        self.row += count;
        self.values += ones;
        Ok((count, bits))
    }

    /// Whether the lowest `count` of `bits` are the levels of the next rows.
    #[verifier::opaque]
    spec fn has_next_levels(&self, bits: u32, count: nat) -> bool {
        &&& self.row + count <= self.run_end
        &&& count <= 32
        &&& forall|some: nat|
            some <= count ==> #[trigger] low_bits(bits as nat, some) == if self.max_level == 1 {
                self.levels().subrange(self.row as int, self.row + some)
            } else {
                repeat(1, some)
            }
    }

    proof fn repeated_levels_are_bits(&self, bits: u32, count: nat)
        requires
            self.is_right(),
            self.max_level == 1 ==> self.row < self.run_end,
            self.row + count <= self.run_end,
            count <= 32,
            self.run matches Run::Repeated { number, .. } && number <= 1 && bits == if number == 1 {
                u32::MAX
            } else {
                0
            },
        ensures
            self.has_next_levels(bits, count),
    {
        reveal(LevelCursor::has_next_levels);
        let levels = self.levels();
        let row = self.row as int;
        let number = self.run->Repeated_number;
        if self.max_level == 1 {
            self.level_is_in_run(row);
        }
        assert forall|some: nat| some <= count implies #[trigger] low_bits(bits as nat, some)
            == if self.max_level == 1 {
            levels.subrange(row, row + some)
        } else {
            repeat(1, some)
        } by {
            bits_of_a_repeated_level(number == 1, some);
            if self.max_level == 1 {
                assert forall|at: int| row <= at < row + some implies #[trigger] levels[at]
                    == number by {
                    self.level_is_in_run(at);
                }
                if some > 0 {
                    self.level_is_in_run(row + some - 1);
                }
                assert(levels.subrange(row, row + some) =~= repeat(number as nat, some));
            }
        }
    }

    proof fn packed_levels_are_bits(&self, bits: u32, count: nat)
        requires
            self.is_right(),
            self.max_level == 1 ==> self.row < self.run_end,
            self.row + count <= self.run_end,
            count <= 32,
            self.run matches Run::Packed { bytes, .. } && forall|some: nat|
                some <= count ==> #[trigger] low_bits(bits as nat, some) == packed_levels(
                    bytes@,
                    self.row - self.run_start,
                    self.row - self.run_start + some,
                ),
        ensures
            self.has_next_levels(bits, count),
    {
        reveal(LevelCursor::has_next_levels);
        let levels = self.levels();
        let row = self.row as int;
        let place = self.row - self.run_start;
        let bytes = self.run->Packed_bytes;
        assert(self.max_level == 1);
        self.level_is_in_run(row);
        assert forall|some: nat| some <= count implies #[trigger] low_bits(bits as nat, some)
            == levels.subrange(row, row + some) by {
            let packed = packed_levels(bytes@, place, place + some);
            assert forall|j: int| 0 <= j < some implies levels[row + j] == #[trigger] packed[j] by {
                self.level_is_in_run(row + j);
            }
            if some > 0 {
                self.level_is_in_run(row + some - 1);
            }
            assert(levels.subrange(row, row + some) =~= packed);
        }
    }

    /// What the bits of the next rows say of them.
    proof fn bits_say_the_levels(&self, bits: u32, count: nat)
        requires
            self.is_right(),
            self.has_next_levels(bits, count),
            count > 0,
            self.row + count <= self.run_end,
        ensures
            self.max_level == 1 ==> self.values + ones_below(bits, count) == count_values(
                self.levels(),
                1,
                (self.row + count) as nat,
            ),
            self.max_level == 0 ==> ones_below(bits, count) == count,
            forall|j: nat|
                j < count ==> {
                    &&& #[trigger] level_says(self.level_bytes(), self.max_level(), self.row() + j)
                        == Some(is_bit_set(bits, j))
                    &&& values_before(self.level_bytes(), self.max_level(), self.row() + j)
                        == self.values + ones_below(bits, j)
                },
    {
        reveal(LevelCursor::has_next_levels);
        let levels = self.levels();
        let row = self.row as int;
        if self.max_level == 1 {
            self.level_is_in_run(row + count - 1);
            assert forall|j: nat| j <= count implies count_values(levels, 1, (row + j) as nat)
                == self.values + #[trigger] ones_below(bits, j) by {
                assert(low_bits(bits as nat, j) == levels.subrange(row, row + j));
                values_are_counted_in_parts(levels, row, row + j);
            }
            assert forall|j: nat| j < count implies #[trigger] level_says(
                self.level_bytes(),
                self.max_level(),
                self.row() + j,
            ) == Some(is_bit_set(bits, j)) by {
                let part = low_bits(bits as nat, j + 1);
                assert(part == levels.subrange(row, row + j + 1));
                assert(levels[row + j] == levels.subrange(row, row + j + 1)[j as int]);
                assert(part[j as int] == bits as nat / pow2(j) % 2);
            }
            assert(ones_below(bits, count) == ones_below(bits, count));
        } else {
            assert forall|j: nat| j <= count implies #[trigger] ones_below(bits, j) == j by {
                assert(low_bits(bits as nat, j) == repeat(1, j));
                ones_of_a_repeated_level(1, j);
            }
            assert forall|j: nat| j < count implies is_bit_set(bits, j) by {
                let part = low_bits(bits as nat, j + 1);
                assert(part == repeat(1, j + 1));
                assert(part[j as int] == bits as nat / pow2(j) % 2);
            }
            assert(ones_below(bits, count) == count);
        }
    }

    /// Passes the next rows of one run that have no value, at most `most`. Returns how many
    /// they are: none if the next row has a value. Fails if the page has no more rows.
    #[inline(always)]
    pub fn take_missing(&mut self, most: usize) -> (result: Result<usize, UnaryError>)
        requires
            old(self).is_right(),
            most > 0,
        ensures
            result matches Ok(count) ==> {
                &&& final(self).is_right()
                &&& final(self).level_bytes() == old(self).level_bytes()
                &&& final(self).max_level() == old(self).max_level()
                &&& count <= most
                &&& final(self).row() == old(self).row() + count
                &&& final(self).values() == old(self).values()
                &&& forall|j: nat|
                    j < count ==> #[trigger] level_says(
                        old(self).level_bytes(),
                        old(self).max_level(),
                        old(self).row() + j,
                    ) == Some(false)
                &&& count == 0 ==> level_says(
                    old(self).level_bytes(),
                    old(self).max_level(),
                    old(self).row(),
                ) == Some(true)
            },
    {
        if self.row == self.run_end {
            self.start_next_run()?;
        }
        let is_present = match self.run {
            Run::Repeated { number, .. } => number == 1,
            Run::Packed { bytes, count, .. } => {
                let place = self.row - self.run_start;
                read_packed_number(bytes, 1, place) == 1
            },
        };
        proof {
            if self.max_level == 1 {
                self.level_is_in_run(self.row as int);
            }
        }
        if is_present {
            return Ok(0);
        }
        let ghost row = self.row();
        let (count, is_present) = self.take_same(most)?;
        proof {
            assert(level_says(self.level_bytes(), self.max_level(), row + 0) == Some(is_present));
        }
        Ok(count)
    }

    /// Passes `count` rows. Fails if the page does not have as many more.
    #[inline(always)]
    pub fn skip_rows(&mut self, count: usize) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_right(),
        ensures
            result is Ok ==> {
                &&& final(self).is_right()
                &&& final(self).level_bytes() == old(self).level_bytes()
                &&& final(self).max_level() == old(self).max_level()
                &&& final(self).row() == old(self).row() + count
            },
    {
        let mut left = count;
        while left > 0
            invariant
                self.is_right(),
                self.level_bytes == old(self).level_bytes,
                self.max_level == old(self).max_level,
                left <= count,
                self.row == old(self).row + (count - left),
            decreases left,
        {
            if self.row == self.run_end {
                self.start_next_run()?;
            }
            let in_run = self.run_end - self.row;
            let part = if left < in_run {
                left
            } else {
                in_run
            };
            let ghost levels = self.levels();
            let ghost from = self.row as int;
            let ones = match self.run {
                Run::Repeated { number, .. } => {
                    proof {
                        if self.max_level == 1 {
                            assert forall|at: int| from <= at < from + part implies #[trigger] levels[at]
                                == number by {
                                self.level_is_in_run(at);
                            }
                            self.level_is_in_run(from + part - 1);
                            assert(levels.subrange(from, from + part) =~= repeat(
                                number as nat,
                                part as nat,
                            ));
                            ones_of_a_repeated_level(number as nat, part as nat);
                        }
                    }
                    if number == 1 {
                        part
                    } else {
                        0
                    }
                },
                Run::Packed { bytes, count: run_len, .. } => {
                    let place = self.row - self.run_start;
                    let ones = count_packed_ones(bytes, place, place + part);
                    proof {
                        let packed = packed_levels(bytes@, place as int, place + part);
                        assert forall|j: int| 0 <= j < part implies levels[from + j]
                            == #[trigger] packed[j] by {
                            self.level_is_in_run(from + j);
                        }
                        self.level_is_in_run(from + part - 1);
                        assert(levels.subrange(from, from + part) =~= packed);
                    }
                    ones
                },
            };
            proof {
                if self.max_level == 1 {
                    values_are_counted_in_parts(levels, from, from + part);
                }
            }
            self.row += part;
            self.values += ones;
            left -= part;
        }
        Ok(())
    }
}

} // verus!
