//! Finds the values for the selected rows of runs that are short. This is for selections that have
//! nearly all rows: it expects that a run has no other rows than these, and corrects itself if that
//! is wrong.

#[cfg(verus_only)]
use super::MAX_WIDTH;
use super::{POSITIONS_AT_ONCE, REPEATED_AT_ONCE, ValueTable, are_less};
#[cfg(verus_only)]
use crate::facts::row_bags::{is_ascending, positions_are_apart};
use crate::pipeline::operator::create_error;
#[cfg(verus_only)]
use crate::pipeline::ring_memory::{SlabValues, group_ring_memory};
use crate::scan::decoding::number_groups::GroupReader;
use crate::scan::decoding::packed_numbers::unpack_numbers;
use crate::scan::decoding::runs::{Run, find_short_run};
#[cfg(verus_only)]
use crate::scan::decoding::runs::{are_next_numbers, end_of_runs, next_numbers_of_run};
use crate::scan::decoding::split_runs::SplitRunReader;
#[cfg(verus_only)]
use crate::scan::page_encoding::{after, numbers_in_runs};
#[cfg(verus_only)]
use crate::scan::stored_pages::buffer_bytes;
use dispatch::UnaryError;
#[cfg(verus_only)]
use vstd::arithmetic::power2::{lemma_pow2_pos, pow2};
use vstd::prelude::*;

verus! {

broadcast use group_ring_memory;

/// The most numbers that a run has for `read_picked_short_runs` to read it.
const MOST_IN_PICKED_RUN: usize = REPEATED_AT_ONCE;

/// Whether `passed` is not after the row of the one at `end` of `picked`, or exactly after the last
/// one if all of them are done.
pub open spec fn is_row_after(picked: Seq<u32>, end: int, passed: int) -> bool {
    if end < picked.len() {
        passed <= picked[end] - picked[0]
    } else {
        passed == picked[picked.len() - 1] - picked[0] + 1
    }
}

/// A table, and what the runs of a page have in common.
#[verifier::reject_recursive_types(T)]
pub struct TableForRuns<'a, T: Copy> {
    values: &'a ValueTable<T>,
    width: u32,
    has_all_positions: bool,
    groups: Option<GroupReader>,
    unpacked: [u32; POSITIONS_AT_ONCE],
}

impl<'a, T: Copy> TableForRuns<'a, T> {
    pub closed spec fn is_valid(&self) -> bool {
        &&& self.values.is_valid()
        &&& self.width <= MAX_WIDTH
        &&& self.has_all_positions ==> pow2(self.width as nat) <= self.values.values().len()
        &&& self.groups matches Some(groups) ==> self.values.has_group_reader(&groups, self.width)
    }

    pub closed spec fn table(&self) -> ValueTable<T> {
        *self.values
    }

    /// How many bits a position has.
    pub closed spec fn width(&self) -> u32 {
        self.width
    }

    pub fn new(values: &'a ValueTable<T>, width: u32) -> (table: Self)
        requires
            values.is_valid(),
            width <= MAX_WIDTH,
        ensures
            table.is_valid(),
            table.table() == *values,
            table.width() == width,
    {
        TableForRuns {
            values,
            width,
            has_all_positions: values.has_all_positions(width),
            groups: values.create_group_reader(width),
            unpacked: [0u32;POSITIONS_AT_ONCE],
        }
    }

    /// Writes the values for the rows at `picked` from the one at `start` of them on, as far as
    /// these are in the next short runs. The next number of `reader` is that of the row which is
    /// `passed` after the first one. Returns how many of the rows are done then, and what `passed`
    /// is. Fails if the table does not have one of the values.
    #[inline(never)]
    pub fn read_picked_short_runs(
        &mut self,
        reader: &mut SplitRunReader,
        bytes: Ghost<Seq<u8>>,
        picked: &[u32],
        places: &mut [T],
        start: usize,
        passed: usize,
    ) -> (result: Result<(usize, usize), UnaryError>)
        requires
            old(self).is_valid(),
            old(reader).is_in(bytes@),
            old(reader).width() == old(self).width(),
            is_ascending(picked@),
            start < picked.len() == old(places).len(),
            passed <= picked[start as int] - picked[0],
        ensures
            final(self).is_valid(),
            final(self).table() == old(self).table(),
            final(self).width() == old(self).width(),
            final(places).len() == old(places).len(),
            forall|i: int| 0 <= i < start ==> #[trigger] final(places)[i] == old(places)[i],
            result matches Ok((end, passed_after)) ==> {
                let before = old(reader).numbers_left(bytes@);
                &&& final(reader).is_in(bytes@)
                &&& final(reader).width() == old(reader).width()
                &&& start <= end <= picked.len()
                &&& passed <= passed_after
                &&& is_row_after(picked@, end as int, passed_after as int)
                &&& end > start ==> picked[end - 1] - picked[0] < passed_after
                &&& are_next_numbers(
                    before,
                    final(reader).numbers_left(bytes@),
                    (passed_after - passed) as usize,
                )
                &&& forall|i: int|
                    start <= i < end ==> old(self).table().has_value(
                        before[picked[i] - picked[0] - passed],
                        #[trigger] final(places)[i],
                    )
            },
    {
        let ghost before = reader.numbers_left(bytes@);
        let ghost piece = buffer_bytes(reader.piece);
        let ghost all = reader.reader.numbers_left(piece);
        let Some(first_run) = reader.reader.find_next_run() else {
            proof {
                assert(before.skip(0) =~= before);
                positions_are_apart(picked@, start as int, picked.len() - 1);
            }
            return Ok((start, passed));
        };
        let width = self.width;
        let ghost table = self.table();
        let mut next = first_run;
        let mut end = start;
        let ghost passed_before = passed;
        let mut passed = passed;
        proof {
            assert(all.skip(0) =~= all);
            positions_are_apart(picked@, start as int, picked.len() - 1);
        }
        while end < picked.len()
            invariant
                self.is_valid(),
                self.table() == table,
                table == old(self).table(),
                self.width() == width == old(self).width(),
                reader.width() == width,
                piece == buffer_bytes(reader.piece),
                is_ascending(picked@),
                picked.len() == places.len() == old(places).len(),
                start <= end <= picked.len(),
                passed_before <= passed,
                is_row_after(picked@, end as int, passed as int),
                end > start ==> picked[end - 1] - picked[0] < passed,
                next <= piece.len(),
                next + end_of_runs(after(piece, next as nat), width as nat) == reader.reader.end(
                    piece,
                ),
                are_next_numbers(
                    all,
                    numbers_in_runs(after(piece, next as nat), width as nat),
                    (passed - passed_before) as usize,
                ),
                forall|i: int| 0 <= i < start ==> #[trigger] places[i] == old(places)[i],
                forall|i: int|
                    start <= i < end ==> table.has_value(
                        all[picked[i] - picked[0] - passed_before],
                        #[trigger] places[i],
                    ),
            decreases piece.len() - next,
        {
            let Some((run, run_after)) = find_short_run(&reader.piece, width, next) else {
                break ;
            };
            let count = run.count();
            if count > MOST_IN_PICKED_RUN || count > picked.len() - end {
                break ;
            }
            let ghost earlier = places@;
            let ghost of_run = run.numbers(width);
            let ghost first_of_run = end as int;
            end = self.read_picked_of_run(
                run,
                reader.has_few_of_each,
                picked,
                places,
                end,
                passed,
            )?;
            proof {
                next_numbers_of_run(
                    all,
                    numbers_in_runs(after(piece, next as nat), width as nat),
                    of_run,
                    numbers_in_runs(after(piece, run_after as nat), width as nat),
                    (passed - passed_before) as usize,
                );
                assert forall|i: int| start <= i < end implies table.has_value(
                    all[picked[i] - picked[0] - passed_before],
                    #[trigger] places[i],
                ) by {
                    if i < first_of_run {
                        assert(places[i] == earlier[i]);
                    } else {
                        let in_run = picked[i] - picked[0] - passed;
                        positions_are_apart(picked@, first_of_run, i);
                        positions_are_apart(picked@, i, end - 1);
                        assert(of_run[in_run] == all[passed - passed_before + in_run]);
                    }
                }
            }
            next = run_after;
            passed += count;
        }
        reader.reader.go_to_run(&reader.piece, next);
        proof {
            let left = reader.numbers_left(bytes@);
            let count = (passed - passed_before) as usize;
            assert(left =~= before.skip(count as int));
            assert forall|i: int| start <= i < end implies table.has_value(
                before[picked[i] - picked[0] - passed_before],
                #[trigger] places[i],
            ) by {
                positions_are_apart(picked@, start as int, i);
                positions_are_apart(picked@, i, end - 1);
                let row = picked[i] - picked[0] - passed_before;
                assert(before[row] == all[row]);
            }
        }
        Ok((end, passed))
    }

    /// Writes the values for those rows at `picked` that `run` has, from the one at `start` of them
    /// on. Returns where the first one is that it does not have.
    #[inline(always)]
    fn read_picked_of_run(
        &mut self,
        run: Run<'_>,
        has_few_of_each: bool,
        picked: &[u32],
        places: &mut [T],
        start: usize,
        passed: usize,
    ) -> (result: Result<usize, UnaryError>)
        requires
            old(self).is_valid(),
            run.is_complete(old(self).width),
            0 < run.numbers(old(self).width).len() <= MOST_IN_PICKED_RUN,
            is_ascending(picked@),
            start + run.numbers(old(self).width).len() <= picked.len() == old(places).len(),
            passed <= picked[start as int] - picked[0],
        ensures
            final(self).is_valid(),
            final(self).table() == old(self).table(),
            final(self).width() == old(self).width(),
            final(places).len() == old(places).len(),
            forall|i: int| 0 <= i < start ==> #[trigger] final(places)[i] == old(places)[i],
            result matches Ok(end) ==> {
                let numbers = run.numbers(old(self).width);
                &&& start <= end <= picked.len()
                &&& end > start ==> picked[end - 1] - picked[0] < passed + numbers.len()
                &&& is_row_after(picked@, end as int, passed + numbers.len())
                &&& forall|i: int|
                    start <= i < end ==> old(self).values.has_value(
                        numbers[picked[i] - picked[0] - passed],
                        #[trigger] final(places)[i],
                    )
            },
    {
        let ghost of_run = run.numbers(self.width);
        let first = picked[0];
        let count = run.count();
        let run_end = passed + count;
        proof {
            positions_are_apart(picked@, 0, start as int);
            positions_are_apart(picked@, start as int, start + count - 1);
        }
        // So many rows of the run are left out at the most.
        let left_out = (picked[start + (count - 1)] - first) as usize - (run_end - 1);
        match run {
            Run::Repeated { number, .. } => {
                let mut end = start + count.saturating_sub(left_out);
                proof {
                    if end > start {
                        positions_are_apart(picked@, end - 1, start + count - 1);
                    }
                }
                while end < picked.len() && ((picked[end] - first) as usize) < run_end
                    invariant
                        is_ascending(picked@),
                        first == picked[0],
                        start <= end <= picked.len(),
                        end > start ==> picked[end - 1] - first < run_end,
                    ensures
                        end < picked.len() ==> picked[end as int] - first >= run_end,
                    decreases picked.len() - end,
                {
                    end += 1;
                }
                let count_here = end - start;
                proof {
                    if end > start {
                        positions_are_apart(picked@, start as int, end - 1);
                    }
                }
                if REPEATED_AT_ONCE <= places.len() - start {
                    self.values.repeat_value(
                        number,
                        count_here,
                        has_few_of_each,
                        places,
                        start,
                    )?;
                } else if number as usize >= self.values.count_values() {
                    return Err(create_error("a dictionary does not have a value"));
                } else {
                    let value = self.values.read_value(number as usize);
                    for i in start..end
                        invariant
                            start <= end <= places.len() == old(places).len(),
                            forall|i: int|
                                0 <= i < start ==> #[trigger] places[i] == old(places)[i],
                            forall|earlier: int|
                                start <= earlier < i ==> #[trigger] places[earlier] == value,
                    {
                        places[i] = value;
                    }
                }
                proof {
                    assert forall|i: int| start <= i < end implies self.values.has_value(
                        of_run[picked[i] - picked[0] - passed],
                        #[trigger] places[i],
                    ) by {
                        positions_are_apart(picked@, start as int, i);
                        positions_are_apart(picked@, i, end - 1);
                        assert(of_run[picked[i] - picked[0] - passed] == number);
                    }
                }
                Ok(end)
            },
            Run::Packed { bytes, first: first_number, .. } => {
                if left_out == 0 {
                    self.values.read_values_of_short_run(
                        run,
                        self.width,
                        self.has_all_positions,
                        &self.groups,
                        has_few_of_each,
                        &mut self.unpacked,
                        places,
                        start,
                    )?;
                    proof {
                        assert forall|i: int| start <= i < start + count implies
                            self.values.has_value(
                            of_run[picked[i] - picked[0] - passed],
                            #[trigger] places[i],
                        ) by {
                            positions_are_apart(picked@, start as int, i);
                            positions_are_apart(picked@, i, start + count - 1);
                            assert(places[i] == places[start + (i - start)]);
                        }
                    }
                    return Ok(start + count);
                }
                let unpacked: &mut [u32] = &mut self.unpacked;
                let (positions, _) = unpacked.split_at_mut(count);
                unpack_numbers(bytes, self.width, first_number, positions);
                if !self.has_all_positions && !are_less(positions, self.values.count_values()) {
                    return Err(create_error("a dictionary does not have a value"));
                }
                proof {
                    lemma_pow2_pos(self.width as nat);
                }
                let mut end = start;
                while end < picked.len() && ((picked[end] - first) as usize) < run_end
                    invariant
                        is_ascending(picked@),
                        first == picked[0],
                        run_end == passed + positions.len(),
                        passed <= picked[start as int] - first,
                        start <= end <= picked.len() == places.len() == old(places).len(),
                        end > start ==> picked[end - 1] - first < run_end,
                        forall|i: int|
                            0 <= i < positions.len() ==> #[trigger] positions[i]
                                < self.values.values().len(),
                        forall|i: int| 0 <= i < start ==> #[trigger] places[i] == old(places)[i],
                        forall|i: int|
                            start <= i < end ==> #[trigger] places[i]
                                == self.values.values()[positions[picked[i] - first
                                - passed] as int],
                    ensures
                        end < picked.len() ==> picked[end as int] - first >= run_end,
                    decreases picked.len() - end,
                {
                    proof {
                        positions_are_apart(picked@, start as int, end as int);
                    }
                    let row = (picked[end] - first) as usize - passed;
                    places[end] = self.values.read_value(positions[row] as usize);
                    end += 1;
                }
                proof {
                    assert forall|i: int| start <= i < end implies self.values.has_value(
                        of_run[picked[i] - picked[0] - passed],
                        #[trigger] places[i],
                    ) by {
                        positions_are_apart(picked@, start as int, i);
                        positions_are_apart(picked@, i, end - 1);
                        let row = picked[i] - picked[0] - passed;
                        assert(of_run[row] == positions[row]);
                    }
                }
                Ok(end)
            },
        }
    }
}

} // verus!
