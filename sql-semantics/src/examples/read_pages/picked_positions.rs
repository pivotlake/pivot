//! Finds the values for the selected rows of a page that has positions in a dictionary. This goes
//! from one run of positions to the next: all selected rows of a run that repeats one position have
//! the same value, and in any other run a position is found without reading those before it.

use super::picked_rows::pick_values;
#[cfg(verus_only)]
use super::picked_rows::row_in_block;
use super::selected_rows::count_in_block;
#[cfg(verus_only)]
use super::selected_rows::{positions_are_apart, rows_are_neighbors};
#[cfg(verus_only)]
use crate::facts::row_bags::is_ascending;
use crate::pipeline::operator::create_error;
#[cfg(verus_only)]
use crate::pipeline::ring_memory::{SlabValues, group_ring_memory};
#[cfg(verus_only)]
use crate::scan::decoding::packed_numbers::MAX_WIDTH;
use crate::scan::decoding::packed_numbers::{GROUP_LEN, read_packed_number, unpack_numbers};
use crate::scan::decoding::runs::{Run, SHORT_RUN_LEN, fill_places};
#[cfg(verus_only)]
use crate::scan::decoding::runs::{are_next_numbers, next_numbers_of_run, numbers_after_more};
use crate::scan::decoding::split_bytes::SplitBytes;
use crate::scan::decoding::split_runs::SplitRunReader;
use crate::scan::decoding::value_tables::{ValueTable, are_less};
#[cfg(verus_only)]
use crate::scan::page_encoding::packed_number;
use dispatch::UnaryError;
#[cfg(verus_only)]
use vstd::arithmetic::power2::{lemma_pow2_pos, pow2};
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

broadcast use group_ring_memory;

/// How many positions of a run are unpacked at once.
const UNPACKED_AT_ONCE: usize = 1024;

/// Positions are unpacked together with those between them if `CLOSE_ROWS` rows have so many of
/// them. Finding each of them takes longer then.
const FEWEST_UNPACKED: usize = 16;

const CLOSE_ROWS: u32 = 64;

/// Writes the values for the rows at `picked`, where the first of them has the next position, and
/// leaves out those between them. Fails if there are less positions, or if the table does not have
/// one of those that are picked.
pub fn read_picked_positions<T: Copy>(
    table: &ValueTable<T>,
    reader: &mut SplitRunReader,
    bytes: &SplitBytes,
    picked: &[u32],
    places: &mut [T],
) -> (result: Result<(), UnaryError>)
    requires
        table.is_valid(),
        old(reader).is_in(bytes.bytes()),
        0 < picked.len() == old(places).len(),
        is_ascending(picked@),
        picked[picked.len() - 1] - picked[0] < usize::MAX,
    ensures
        final(places).len() == old(places).len(),
        result is Ok ==> {
            let all = old(reader).numbers_left(bytes.bytes());
            &&& final(reader).is_in(bytes.bytes())
            &&& are_next_numbers(
                all,
                final(reader).numbers_left(bytes.bytes()),
                (picked[picked.len() - 1] - picked[0] + 1) as usize,
            )
            &&& forall|i: int|
                0 <= i < final(places).len() ==> table.has_value(
                    all[picked[i] - picked[0]],
                    #[trigger] final(places)[i],
                )
        },
{
    let ghost all = reader.numbers_left(bytes.bytes());
    let width = reader.get_width();
    let has_all_positions = table.has_all_positions(width);
    let mut unpacked = [0u32;UNPACKED_AT_ONCE];
    let len = picked.len();
    let first = picked[0];
    proof {
        positions_are_apart(picked@, 0, len - 1);
        assert(all.skip(0) =~= all);
    }
    let row_count = (picked[len - 1] - first) as usize + 1;
    let mut done = 0;
    let mut passed = 0;
    while done < len
        invariant
            table.is_valid(),
            reader.is_in(bytes.bytes()),
            reader.width() == width <= MAX_WIDTH,
            has_all_positions ==> pow2(width as nat) <= table.values().len(),
            done <= len == picked.len() == places.len() == old(places).len(),
            is_ascending(picked@),
            first == picked[0],
            row_count == picked[len - 1] - first + 1,
            passed <= row_count,
            done < len ==> passed <= picked[done as int] - first,
            done == len ==> passed == row_count,
            all == old(reader).numbers_left(bytes.bytes()),
            are_next_numbers(all, reader.numbers_left(bytes.bytes()), passed),
            forall|i: int|
                0 <= i < done ==> table.has_value(
                    all[picked[i] - first],
                    #[trigger] places[i],
                ),
        decreases row_count - passed,
    {
        proof {
            positions_are_apart(picked@, done as int, len - 1);
        }
        let ghost before = reader.numbers_left(bytes.bytes());
        reader.go_to_next_run(bytes)?;
        let most = row_count - passed;
        let run = reader.take_run(most, most, Ghost(bytes.bytes()));
        let run = run.find_in(&reader.piece, Ghost(width));
        let ghost of_run = run.numbers(width);
        let run_end = passed + run.count();
        proof {
            next_numbers_of_run(all, before, of_run, reader.numbers_left(bytes.bytes()), passed);
        }
        let count = count_rows_before(picked, done, run_end);
        if count > 0 {
            let ghost earlier = places@;
            let picked_here = slice_subrange(picked, done, done + count);
            let (_, rest) = places.split_at_mut(done);
            let (places_here, _) = rest.split_at_mut(count);
            proof {
                positions_are_apart(picked@, 0, done as int);
                positions_are_apart(picked@, done as int, done + count - 1);
            }
            match run {
                Run::Repeated { number, .. } => {
                    if number as usize >= table.count_values() {
                        return Err(create_error("a dictionary does not have a value"));
                    }
                    fill_places(places_here, table.read_value(number as usize));
                },
                Run::Packed { bytes: packed, first: first_number, .. } => {
                    let run_start = first + passed as u32;
                    proof {
                        let last = first_number + (picked[done + count - 1] - run_start);
                        assert((last + 1) * width <= (first_number + of_run.len()) * width)
                            by (nonlinear_arith)
                            requires
                                last + 1 <= first_number + of_run.len(),
                        ;
                        assert(picked_here[count - 1] == picked[done + count - 1]);
                    }
                    let positions = PackedPositions {
                        bytes: packed,
                        width,
                        first: first_number,
                        first_row: run_start,
                    };
                    read_packed_positions(
                        table,
                        positions,
                        has_all_positions,
                        &mut unpacked,
                        picked_here,
                        places_here,
                    )?;
                },
            }
            proof {
                assert forall|i: int| 0 <= i < done + count implies table.has_value(
                    all[picked[i] - first],
                    #[trigger] places[i],
                ) by {
                    if i < done {
                        assert(places[i] == earlier[i]);
                    } else {
                        let k = i - done;
                        positions_are_apart(picked@, done as int, i);
                        assert(picked_here[k] == picked[i]);
                        assert(places[i] == places_here[k]);
                        let in_run = picked[i] - first - passed;
                        assert(of_run[in_run] == all[passed + in_run]);
                    }
                }
            }
        }
        done += count;
        passed = run_end;
        if count == 0 && run.count() < SHORT_RUN_LEN {
            let ghost before = reader.numbers_left(bytes.bytes());
            let rows_between = (picked[done] - first) as usize - passed;
            let count = reader.pass_runs(rows_between, Ghost(bytes.bytes()));
            proof {
                numbers_after_more(
                    all,
                    before,
                    reader.numbers_left(bytes.bytes()),
                    passed,
                    count,
                );
            }
            passed += count;
        }
    }
    Ok(())
}

/// How many of the rows from the one at `start` on are less than `limit` after the first of all.
#[inline(always)]
pub fn count_rows_before(picked: &[u32], start: usize, limit: usize) -> (count: usize)
    requires
        is_ascending(picked@),
        start < picked.len(),
    ensures
        start + count <= picked.len(),
        count > 0 ==> picked[start + count - 1] - picked[0] < limit,
        start + count < picked.len() ==> picked[start + count] - picked[0] >= limit,
{
    proof {
        positions_are_apart(picked@, 0, start as int);
    }
    let next = (picked[start] - picked[0]) as usize;
    if next < limit {
        count_in_block(picked, start, limit - next)
    } else {
        0
    }
}

/// Positions that have `width` bits each. That of the row at `first_row` is the number at `first`.
#[derive(Clone, Copy)]
struct PackedPositions<'a> {
    bytes: &'a [u8],
    width: u32,
    first: usize,
    first_row: u32,
}

impl PackedPositions<'_> {
    spec fn at(self, row: u32) -> nat {
        packed_number(self.bytes@, self.width as nat, self.first + (row - self.first_row))
    }

    spec fn has_rows(self, picked: Seq<u32>) -> bool {
        let end = self.first + (picked.last() - self.first_row) + 1;
        &&& self.width <= MAX_WIDTH
        &&& self.first_row <= picked[0]
        &&& end <= u32::MAX
        &&& end * self.width <= 8 * self.bytes.len()
    }
}

/// Does what `read_picked_positions` does for the rows of one run.
#[inline(never)]
fn read_packed_positions<T: Copy>(
    table: &ValueTable<T>,
    positions: PackedPositions<'_>,
    has_all_positions: bool,
    unpacked: &mut [u32; UNPACKED_AT_ONCE],
    picked: &[u32],
    places: &mut [T],
) -> (result: Result<(), UnaryError>)
    requires
        table.is_valid(),
        has_all_positions ==> pow2(positions.width as nat) <= table.values().len(),
        0 < picked.len() == old(places).len(),
        is_ascending(picked@),
        positions.has_rows(picked@),
    ensures
        final(places).len() == old(places).len(),
        result is Ok ==> forall|i: int|
            0 <= i < final(places).len() ==> table.has_value(
                positions.at(picked[i]),
                #[trigger] final(places)[i],
            ),
{
    let PackedPositions { bytes, width, first, first_row } = positions;
    let len = picked.len();
    let value_count = table.count_values();
    let mut done = 0;
    while done < len
        invariant
            table.is_valid(),
            value_count == table.values().len(),
            has_all_positions ==> pow2(width as nat) <= value_count,
            done <= len == picked.len() == places.len() == old(places).len(),
            is_ascending(picked@),
            positions.has_rows(picked@),
            positions == (PackedPositions { bytes, width, first, first_row }),
            forall|i: int|
                0 <= i < done ==> table.has_value(
                    positions.at(picked[i]),
                    #[trigger] places[i],
                ),
        decreases len - done,
    {
        proof {
            positions_are_apart(picked@, 0, done as int);
            positions_are_apart(picked@, done as int, len - 1);
            lemma_pow2_pos(width as nat);
        }
        let start = first + (picked[done] - first_row) as usize;
        if FEWEST_UNPACKED <= len - done {
            proof {
                positions_are_apart(picked@, done as int, done + FEWEST_UNPACKED - 1);
            }
            if picked[done + (FEWEST_UNPACKED - 1)] - picked[done] < CLOSE_ROWS {
                let count = count_in_block(picked, done, UNPACKED_AT_ONCE - 2 * GROUP_LEN);
                let ghost earlier = places@;
                let picked_here = slice_subrange(picked, done, done + count);
                let (_, rest) = places.split_at_mut(done);
                let (places_here, _) = rest.split_at_mut(count);
                proof {
                    positions_are_apart(picked@, done as int, done + count - 1);
                    positions_are_apart(picked@, done + count - 1, len - 1);
                    assert(picked_here[count - 1] == picked[done + count - 1]);
                }
                let row_count = (picked_here[count - 1] - picked_here[0]) as usize + 1;
                proof {
                    let end = first + (picked@.last() - first_row) + 1;
                    assert((start + row_count) * width <= end * width) by (nonlinear_arith)
                        requires
                            start + row_count <= end,
                    ;
                }
                let numbers = unpack_whole_groups(bytes, width, start, row_count, unpacked);
                if !has_all_positions && !are_less(numbers, value_count) {
                    return Err(create_error("a dictionary does not have a value"));
                }
                if row_count == count {
                    table.find_values(numbers, places_here);
                    proof {
                        rows_are_neighbors(picked_here@, 0, count - 1);
                    }
                } else {
                    find_picked_values(table, numbers, picked_here, places_here);
                }
                proof {
                    assert forall|i: int| 0 <= i < done + count implies table.has_value(
                        positions.at(picked[i]),
                        #[trigger] places[i],
                    ) by {
                        if i < done {
                            assert(places[i] == earlier[i]);
                        } else {
                            let k = i - done;
                            positions_are_apart(picked@, done as int, i);
                            positions_are_apart(picked@, i, done + count - 1);
                            assert(picked_here[k] == picked[i]);
                            assert(places[i] == places_here[k]);
                            assert(numbers[picked[i] - picked[done as int]] == positions.at(
                                picked[i],
                            ));
                        }
                    }
                }
                done += count;
                continue ;
            }
        }
        proof {
            let end = first + (picked@.last() - first_row) + 1;
            assert((start + 1) * width <= end * width) by (nonlinear_arith)
                requires
                    start + 1 <= end,
            ;
            packed_number_is_below(bytes@, width as nat, start as int);
        }
        let position = read_packed_number(bytes, width, start) as usize;
        if !has_all_positions && position >= value_count {
            return Err(create_error("a dictionary does not have a value"));
        }
        places[done] = table.read_value(position);
        done += 1;
    }
    Ok(())
}

proof fn packed_number_is_below(bytes: Seq<u8>, width: nat, i: int)
    ensures
        packed_number(bytes, width, i) < pow2(width),
{
    lemma_pow2_pos(width);
}

/// Unpacks `count` of the numbers in `bytes`, from the one at `first` on. It is faster to start
/// with the first number of a group, and to unpack all of the last group.
#[inline(always)]
fn unpack_whole_groups<'a>(
    bytes: &[u8],
    width: u32,
    first: usize,
    count: usize,
    unpacked: &'a mut [u32; UNPACKED_AT_ONCE],
) -> (numbers: &'a [u32])
    requires
        width <= MAX_WIDTH,
        0 < count <= UNPACKED_AT_ONCE - 2 * GROUP_LEN,
        first + count <= u32::MAX,
        (first + count) * width <= 8 * bytes.len(),
    ensures
        numbers.len() == count,
        forall|i: int|
            0 <= i < count ==> #[trigger] numbers[i] == packed_number(
                bytes@,
                width as nat,
                first + i,
            ),
{
    let left_out = first % GROUP_LEN;
    let start = first - left_out;
    let wanted = left_out + count;
    let whole = wanted + (GROUP_LEN - wanted % GROUP_LEN) % GROUP_LEN;
    proof {
        assert((start + whole) * width <= 0x1_0000_0008 * MAX_WIDTH) by (nonlinear_arith)
            requires
                start + whole <= 0x1_0000_0008,
                width <= MAX_WIDTH,
        ;
    }
    let number_count = if start + whole <= u32::MAX as usize && (start + whole) * width as usize / 8
        < bytes.len() {
        whole
    } else {
        wanted
    };
    let unpacked: &'a mut [u32] = unpacked;
    let (numbers, _) = unpacked.split_at_mut(number_count);
    unpack_numbers(bytes, width, start, numbers);
    let ghost all = numbers@;
    let numbers = slice_subrange(numbers, left_out, wanted);
    proof {
        assert forall|i: int| 0 <= i < count implies #[trigger] numbers[i] == packed_number(
            bytes@,
            width as nat,
            first + i,
        ) by {
            assert(numbers[i] == all[left_out + i]);
            assert(start + (left_out + i) == first + i);
        }
    }
    numbers
}

/// Writes the value at that of `positions` which each of the rows at `picked` has. The first one is
/// that of the first row.
#[inline(always)]
fn find_picked_values<T: Copy>(
    table: &ValueTable<T>,
    positions: &[u32],
    picked: &[u32],
    places: &mut [T],
)
    requires
        0 < picked.len() == old(places).len(),
        is_ascending(picked@),
        picked[picked.len() - 1] - picked[0] < positions.len(),
        forall|i: int|
            0 <= i < positions.len() ==> #[trigger] positions[i] < table.values().len(),
    ensures
        final(places).len() == old(places).len(),
        forall|i: int|
            0 <= i < final(places).len() ==> table.has_value(
                positions[picked[i] - picked[0]] as nat,
                #[trigger] final(places)[i],
            ),
{
    match table {
        ValueTable::InOneBuffer(values) => {
            let values = values.as_slice();
            let find = |row: usize| -> (value: T)
                requires
                    row < positions.len(),
                ensures
                    value == values[positions[row as int] as int],
                { unsafe { *values.get_unchecked(*positions.get_unchecked(row) as usize) } };
            pick_values(find, picked, places);
            proof {
                assert forall|i: int| 0 <= i < places.len() implies table.has_value(
                    positions[picked[i] - picked[0]] as nat,
                    #[trigger] places[i],
                ) by {
                    positions_are_apart(picked@, 0, i);
                    positions_are_apart(picked@, i, picked.len() - 1);
                    assert(find.ensures((row_in_block(picked@, i),), places[i]));
                }
            }
        },
        ValueTable::InSeveral(values, _) => {
            let find = |row: usize| -> (value: T)
                requires
                    row < positions.len(),
                ensures
                    value == table.values()[positions[row as int] as int],
                { values[positions[row] as usize] };
            pick_values(find, picked, places);
            proof {
                assert forall|i: int| 0 <= i < places.len() implies table.has_value(
                    positions[picked[i] - picked[0]] as nat,
                    #[trigger] places[i],
                ) by {
                    positions_are_apart(picked@, 0, i);
                    positions_are_apart(picked@, i, picked.len() - 1);
                    assert(find.ensures((row_in_block(picked@, i),), places[i]));
                }
            }
        },
    }
}

} // verus!
