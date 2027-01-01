//! Finds the values of a dictionary, for many positions in it at once.

use crate::pipeline::blocks::write_block;
use crate::pipeline::operator::create_error;
#[cfg(verus_only)]
use crate::pipeline::ring_memory::{SlabValues, group_ring_memory};
use crate::scan::decoding::number_groups::{GroupReader, LOADED_BYTES, MOST_BITS};
#[cfg(verus_only)]
use crate::scan::decoding::packed_numbers::MAX_WIDTH;
use crate::scan::decoding::packed_numbers::{GROUP_LEN, unpack_numbers};
#[cfg(verus_only)]
use crate::scan::decoding::runs::{
    MOST_IN_SHORT_RUN, are_next_numbers, end_of_runs, next_numbers_of_run, numbers_after_more,
};
use crate::scan::decoding::runs::{Run, RunReader, fill_places, find_short_run};
use crate::scan::decoding::split_bytes::SplitBytes;
use crate::scan::decoding::split_runs::{FEW_OF_EACH, SplitRunReader};
use crate::scan::numbers_in_place::NumbersInPlace;
#[cfg(verus_only)]
use crate::scan::page_encoding::{after, numbers_in_runs, packed_number};
#[cfg(verus_only)]
use crate::scan::stored_pages::buffer_bytes;
use dispatch::UnaryError;
use dispatch::arrays::SlabColumn;
use dispatch::memory::MultiSlabBuffer;
#[cfg(verus_only)]
use vstd::arithmetic::power2::{lemma_pow2_pos, pow2};
#[cfg(verus_only)]
use vstd::bits::{lemma_u64_pow2_no_overflow, lemma_u64_shl_is_mul};
use vstd::prelude::*;

pub mod picked;

verus! {

broadcast use group_ring_memory;

/// The values of a dictionary.
#[verifier::reject_recursive_types(T)]
pub enum ValueTable<T: Copy> {
    InOneBuffer(SlabColumn<T>),
    /// For more values than a buffer of the ring has room for. The number says how many there are.
    InSeveral(MultiSlabBuffer<T>, usize),
    /// For values that are still in the page that they are from.
    InPlace(NumbersInPlace<T>),
}

pub open spec fn has_value_at<T>(values: Seq<T>, position: nat, value: T) -> bool {
    &&& position < values.len()
    &&& value == values[position as int]
}

/// How many positions are unpacked before their values are found.
const POSITIONS_AT_ONCE: usize = 512;

/// How many places are written for a short run that repeats a value.
const REPEATED_AT_ONCE: usize = 64;

/// How many are written for one that has up to two groups of positions.
const PACKED_AT_ONCE: usize = 2 * GROUP_LEN;

impl<T: Copy> ValueTable<T> {
    pub open spec fn values(&self) -> Seq<T> {
        match self {
            ValueTable::InOneBuffer(values) => values.values(),
            ValueTable::InSeveral(values, _) => values.values(),
            ValueTable::InPlace(values) => values.values(),
        }
    }

    pub open spec fn is_valid(&self) -> bool {
        self matches ValueTable::InSeveral(values, len) ==> len == values.values().len()
    }

    pub open spec fn has_value(&self, position: nat, value: T) -> bool {
        has_value_at(self.values(), position, value)
    }

    pub fn count_values(&self) -> (count: usize)
        requires
            self.is_valid(),
        ensures
            count == self.values().len(),
    {
        match self {
            ValueTable::InOneBuffer(values) => values.len(),
            ValueTable::InSeveral(_, count) => *count,
            ValueTable::InPlace(values) => values.as_slice().len(),
        }
    }

    /// The values, if they are one after the other.
    #[inline(always)]
    pub fn as_slice(&self) -> (values: Option<&[T]>)
        ensures
            match values {
                Some(values) => values@ == self.values() && !(self is InSeveral),
                None => self is InSeveral,
            },
    {
        match self {
            ValueTable::InOneBuffer(values) => Some(values.as_slice()),
            ValueTable::InSeveral(..) => None,
            ValueTable::InPlace(values) => Some(values.as_slice()),
        }
    }

    /// Whether there is a value for each position that `width` bits can be. Those that are read do
    /// not have to be checked then.
    pub fn has_all_positions(&self, width: u32) -> (has_all: bool)
        requires
            self.is_valid(),
            width <= MAX_WIDTH,
        ensures
            has_all ==> pow2(width as nat) <= self.values().len(),
    {
        proof {
            lemma_u64_pow2_no_overflow(width as nat);
            lemma_u64_shl_is_mul(1, width as u64);
        }
        (1u64 << width) <= self.count_values() as u64
    }

    /// Writes the value at each of `positions`. The compiler can use all registers for this loop as
    /// long as it is not a part of a larger function.
    #[inline(never)]
    pub fn find_values(&self, positions: &[u32], places: &mut [T])
        requires
            positions.len() == old(places).len(),
            forall|i: int|
                0 <= i < positions.len() ==> #[trigger] positions[i] < self.values().len(),
        ensures
            final(places).len() == old(places).len(),
            forall|i: int|
                0 <= i < final(places).len() ==> #[trigger] final(places)[i]
                    == self.values()[positions[i] as int],
    {
        let len = places.len();
        let positions = vstd::slice::slice_subrange(positions, 0, len);
        if let Some(values) = self.as_slice() {
            for i in 0..len
                invariant
                    len == places.len() == old(places).len() == positions.len(),
                    values@ == self.values(),
                    forall|i: int|
                        0 <= i < positions.len() ==> #[trigger] positions[i] < values.len(),
                    forall|earlier: int|
                        0 <= earlier < i ==> #[trigger] places[earlier]
                            == values[positions[earlier] as int],
            {
                places[i] = unsafe { *values.get_unchecked(positions[i] as usize) };
            }
        } else if let ValueTable::InSeveral(values, _) = self {
            for i in 0..len
                invariant
                    len == places.len() == old(places).len() == positions.len(),
                    values.values() == self.values(),
                    forall|i: int|
                        0 <= i < positions.len() ==> #[trigger] positions[i]
                            < values.values().len(),
                    forall|earlier: int|
                        0 <= earlier < i ==> #[trigger] places[earlier]
                            == values.values()[positions[earlier] as int],
            {
                places[i] = values[positions[i] as usize];
            }
        }
    }

    /// Writes the values at the positions of a `run`, one to each place. Fails if the table does
    /// not have one of them.
    #[inline(always)]
    fn read_values_of_run(
        &self,
        run: Run<'_>,
        width: u32,
        has_all_positions: bool,
        unpacked: &mut [u32; POSITIONS_AT_ONCE],
        places: &mut [T],
    ) -> (result: Result<(), UnaryError>)
        requires
            self.is_valid(),
            width <= MAX_WIDTH,
            has_all_positions ==> pow2(width as nat) <= self.values().len(),
            run.is_complete(width),
            0 < run.numbers(width).len() == old(places).len(),
            run is Packed ==> old(places).len() <= POSITIONS_AT_ONCE,
        ensures
            final(places).len() == old(places).len(),
            result is Ok ==> forall|i: int|
                0 <= i < final(places).len() ==> self.has_value(
                    run.numbers(width)[i],
                    #[trigger] final(places)[i],
                ),
    {
        let ghost of_run = run.numbers(width);
        match run {
            Run::Repeated { number, .. } => {
                if number as usize >= self.count_values() {
                    return Err(create_error("a dictionary does not have a value"));
                }
                proof {
                    assert(of_run[0] == number);
                }
                fill_places(places, self.read_value(number as usize));
                proof {
                    assert forall|i: int| 0 <= i < places.len() implies self.has_value(
                        of_run[i],
                        #[trigger] places[i],
                    ) by {
                        assert(of_run[i] == number);
                    }
                }
            },
            Run::Packed { bytes, first, .. } => {
                let unpacked: &mut [u32] = unpacked;
                let (positions, _) = unpacked.split_at_mut(places.len());
                unpack_numbers(bytes, width, first, positions);
                if has_all_positions {
                    proof {
                        lemma_pow2_pos(width as nat);
                    }
                } else if !are_less(positions, self.count_values()) {
                    return Err(create_error("a dictionary does not have a value"));
                }
                self.find_values(positions, places);
                proof {
                    assert forall|i: int| 0 <= i < places.len() implies self.has_value(
                        of_run[i],
                        #[trigger] places[i],
                    ) by {
                        assert(of_run[i] == positions[i]);
                    }
                }
            },
        }
        Ok(())
    }

    /// Reads groups of `width` bits for each position. There is none if the positions have more
    /// bits than that is possible for, or if the values are in several buffers.
    fn create_group_reader(&self, width: u32) -> (groups: Option<GroupReader>)
        ensures
            groups matches Some(groups) ==> self.has_group_reader(&groups, width),
    {
        match self.as_slice() {
            Some(values) => {
                let count = values.len();
                if width <= MOST_BITS && 0 < count && count <= u32::MAX as usize {
                    Some(GroupReader::new(width, (count - 1) as u32))
                } else {
                    None
                }
            },
            None => None,
        }
    }

    spec fn has_group_reader(&self, groups: &GroupReader, width: u32) -> bool {
        &&& !(self is InSeveral)
        &&& groups.is_valid()
        &&& groups.width() == width
        &&& groups.most() < self.values().len()
    }

    /// Does what `read_values_of_run` does, for the places from `first` on. It can also write to
    /// places after those of the run, which get their own values later: the processor cannot know
    /// in advance how long each run is, but it does not have to if the same number of places is
    /// written for all of them.
    #[inline(always)]
    fn read_values_of_short_run(
        &self,
        run: Run<'_>,
        width: u32,
        has_all_positions: bool,
        groups: &Option<GroupReader>,
        has_few_of_each: bool,
        unpacked: &mut [u32; POSITIONS_AT_ONCE],
        places: &mut [T],
        first: usize,
    ) -> (result: Result<(), UnaryError>)
        requires
            self.is_valid(),
            width <= MAX_WIDTH,
            has_all_positions ==> pow2(width as nat) <= self.values().len(),
            groups matches Some(groups) ==> self.has_group_reader(&groups, width),
            run.is_complete(width),
            0 < run.numbers(width).len() <= MOST_IN_SHORT_RUN,
            first + run.numbers(width).len() <= old(places).len(),
        ensures
            final(places).len() == old(places).len(),
            forall|i: int| 0 <= i < first ==> #[trigger] final(places)[i] == old(places)[i],
            result is Ok ==> forall|i: int|
                0 <= i < run.numbers(width).len() ==> self.has_value(
                    run.numbers(width)[i],
                    #[trigger] final(places)[first + i],
                ),
    {
        let room = places.len() - first;
        match run {
            Run::Repeated { number, count } => {
                if count <= REPEATED_AT_ONCE && REPEATED_AT_ONCE <= room {
                    return self.repeat_value(number, count, has_few_of_each, places, first);
                }
            },
            Run::Packed { bytes, first: 0, count } => {
                let has_bytes = bytes.len() >= 2 * width as usize + LOADED_BYTES;
                if let (Some(values), Some(groups)) = (self.as_slice(), groups) {
                    if count <= PACKED_AT_ONCE && PACKED_AT_ONCE <= room && has_bytes {
                        let (_, rest) = places.split_at_mut(first);
                        let (places, _) = rest.split_at_mut(PACKED_AT_ONCE);
                        return find_two_groups(
                            values,
                            bytes,
                            groups,
                            width,
                            count,
                            unpacked,
                            places,
                        );
                    }
                }
            },
            _ => {},
        }
        let (_, rest) = places.split_at_mut(first);
        let (places, _) = rest.split_at_mut(run.count());
        self.read_values_of_run(run, width, has_all_positions, unpacked, places)
    }

    /// Writes the value at `position` to `count` places, and to some after them.
    #[inline(always)]
    fn repeat_value(
        &self,
        position: u32,
        count: usize,
        has_few_of_each: bool,
        places: &mut [T],
        first: usize,
    ) -> (result: Result<(), UnaryError>)
        requires
            self.is_valid(),
            count <= REPEATED_AT_ONCE,
            first + REPEATED_AT_ONCE <= old(places).len(),
        ensures
            final(places).len() == old(places).len(),
            forall|i: int| 0 <= i < first ==> #[trigger] final(places)[i] == old(places)[i],
            result is Ok ==> forall|i: int|
                first <= i < first + count ==> self.has_value(
                    position as nat,
                    #[trigger] final(places)[i],
                ),
    {
        if position as usize >= self.count_values() {
            return Err(create_error("a dictionary does not have a value"));
        }
        let value = self.read_value(position as usize);
        if has_few_of_each && count <= FEW_OF_EACH {
            write_block(places, first, [value;FEW_OF_EACH]);
        } else if size_of::<T>() > 8 && count <= REPEATED_AT_ONCE / 2 {
            write_block(places, first, [value;REPEATED_AT_ONCE / 2]);
        } else {
            write_block(places, first, [value;REPEATED_AT_ONCE]);
        }
        Ok(())
    }

    /// Does what `read_values` does for the next runs that are short, from the place at `first` on.
    /// Returns up to which place it did. Nothing is left of such a run, so the reader only has to
    /// know where the last one ends.
    #[inline(never)]
    fn read_short_runs(
        &self,
        reader: &mut RunReader,
        bytes: &[u8],
        groups: &Option<GroupReader>,
        has_few_of_each: bool,
        unpacked: &mut [u32; POSITIONS_AT_ONCE],
        places: &mut [T],
        first: usize,
    ) -> (result: Result<usize, UnaryError>)
        requires
            self.is_valid(),
            old(reader).is_in(bytes@),
            groups matches Some(groups) ==> self.has_group_reader(&groups, old(reader).width()),
            first <= old(places).len(),
        ensures
            final(places).len() == old(places).len(),
            final(reader).width() == old(reader).width(),
            result matches Ok(end) ==> {
                let before = old(reader).numbers_left(bytes@);
                &&& first <= end <= final(places).len()
                &&& final(reader).is_in(bytes@)
                &&& final(reader).end(bytes@) == old(reader).end(bytes@)
                &&& are_next_numbers(
                    before,
                    final(reader).numbers_left(bytes@),
                    (end - first) as usize,
                )
                &&& forall|i: int|
                    0 <= i < first ==> #[trigger] final(places)[i] == old(places)[i]
                &&& forall|i: int|
                    first <= i < end ==> self.has_value(
                        before[i - first],
                        #[trigger] final(places)[i],
                    )
            },
    {
        let ghost all = reader.numbers_left(bytes@);
        let width = reader.get_width();
        let has_all_positions = self.has_all_positions(width);
        let len = places.len();
        proof {
            assert(all.skip(0) =~= all);
        }
        let Some(start) = reader.find_next_run() else {
            return Ok(first);
        };
        let mut next = start;
        let mut done = first;
        while done < len
            invariant
                self.is_valid(),
                first <= done <= len == places.len() == old(places).len(),
                width <= MAX_WIDTH,
                groups matches Some(groups) ==> self.has_group_reader(&groups, width),
                has_all_positions ==> pow2(width as nat) <= self.values().len(),
                next <= bytes.len(),
                next + end_of_runs(after(bytes@, next as nat), width as nat) == reader.end(bytes@),
                are_next_numbers(
                    all,
                    numbers_in_runs(after(bytes@, next as nat), width as nat),
                    (done - first) as usize,
                ),
                forall|i: int| 0 <= i < first ==> #[trigger] places[i] == old(places)[i],
                forall|i: int|
                    first <= i < done ==> self.has_value(all[i - first], #[trigger] places[i]),
            decreases bytes.len() - next,
        {
            let Some((run, end)) = find_short_run(bytes, width, next) else {
                break ;
            };
            let count = run.count();
            if count > len - done {
                break ;
            }
            let ghost earlier = places@;
            let ghost of_run = run.numbers(width);
            self.read_values_of_short_run(
                run,
                width,
                has_all_positions,
                groups,
                has_few_of_each,
                unpacked,
                places,
                done,
            )?;
            proof {
                next_numbers_of_run(
                    all,
                    numbers_in_runs(after(bytes@, next as nat), width as nat),
                    of_run,
                    numbers_in_runs(after(bytes@, end as nat), width as nat),
                    (done - first) as usize,
                );
                assert forall|i: int| first <= i < done + count implies self.has_value(
                    all[i - first],
                    #[trigger] places[i],
                ) by {
                    if i < done {
                        assert(places[i] == earlier[i]);
                    } else {
                        assert(of_run[i - done] == all[done - first + (i - done)]);
                        assert(places[i] == places[done + (i - done)]);
                    }
                }
            }
            next = end;
            done += count;
        }
        reader.go_to_run(bytes, next);
        Ok(done)
    }

    /// Writes the values at the next positions of `reader`, one to each place. Fails if there are
    /// less, or if the table does not have one of them.
    pub fn read_values(
        &self,
        reader: &mut SplitRunReader,
        bytes: &SplitBytes,
        places: &mut [T],
    ) -> (result: Result<(), UnaryError>)
        requires
            self.is_valid(),
            old(reader).is_in(bytes.bytes()),
        ensures
            final(places).len() == old(places).len(),
            result is Ok ==> {
                &&& final(reader).is_in(bytes.bytes())
                &&& are_next_numbers(
                    old(reader).numbers_left(bytes.bytes()),
                    final(reader).numbers_left(bytes.bytes()),
                    final(places).len(),
                )
                &&& forall|i: int|
                    0 <= i < final(places).len() ==> self.has_value(
                        old(reader).numbers_left(bytes.bytes())[i],
                        #[trigger] final(places)[i],
                    )
            },
    {
        let ghost all = reader.numbers_left(bytes.bytes());
        let len = places.len();
        let width = reader.get_width();
        let has_all_positions = self.has_all_positions(width);
        let groups = self.create_group_reader(width);
        let mut unpacked = [0u32; POSITIONS_AT_ONCE];
        let mut done = 0;
        proof {
            assert(all.skip(0) =~= all);
        }
        while done < len
            invariant
                self.is_valid(),
                done <= len == places.len() == old(places).len(),
                reader.is_in(bytes.bytes()),
                reader.width() == width <= MAX_WIDTH,
                groups matches Some(groups) ==> self.has_group_reader(&groups, width),
                has_all_positions ==> pow2(width as nat) <= self.values().len(),
                all == old(reader).numbers_left(bytes.bytes()),
                are_next_numbers(all, reader.numbers_left(bytes.bytes()), done),
                forall|i: int|
                    0 <= i < done ==> self.has_value(all[i], #[trigger] places[i]),
            ensures
                done == len,
            decreases len - done,
        {
            let ghost before = reader.numbers_left(bytes.bytes());
            let ghost in_piece = reader.reader.numbers_left(buffer_bytes(reader.piece));
            let ghost earlier = places@;
            let end = self.read_short_runs(
                &mut reader.reader,
                &reader.piece,
                &groups,
                reader.has_few_of_each,
                &mut unpacked,
                places,
                done,
            )?;
            proof {
                let left = reader.numbers_left(bytes.bytes());
                let count = (end - done) as usize;
                assert(left =~= before.skip(count as int));
                assert forall|i: int| 0 <= i < count implies
                    before[i] == #[trigger] in_piece[i] by {}
                numbers_after_more(all, before, left, done, count);
                assert forall|i: int| 0 <= i < end implies self.has_value(
                    all[i],
                    #[trigger] places[i],
                ) by {
                    if i < done {
                        assert(places[i] == earlier[i]);
                    } else {
                        assert(before[i - done] == all[i]);
                    }
                }
            }
            done = end;
            if done == len {
                break ;
            }
            let ghost before = reader.numbers_left(bytes.bytes());
            reader.go_to_next_run(bytes)?;
            let most_packed = if len - done < POSITIONS_AT_ONCE {
                len - done
            } else {
                POSITIONS_AT_ONCE
            };
            let run = reader.take_run(len - done, most_packed, Ghost(bytes.bytes()));
            let run = run.find_in(&reader.piece, Ghost(width));
            let count = run.count();
            let ghost earlier = places@;
            let ghost of_run = run.numbers(width);
            let (_, rest) = places.split_at_mut(done);
            let (places_of_run, _) = rest.split_at_mut(count);
            self.read_values_of_run(
                run,
                width,
                has_all_positions,
                &mut unpacked,
                places_of_run,
            )?;
            proof {
                next_numbers_of_run(all, before, of_run, reader.numbers_left(bytes.bytes()), done);
                assert forall|i: int| 0 <= i < done + count implies self.has_value(
                    all[i],
                    #[trigger] places[i],
                ) by {
                    if i < done {
                        assert(places[i] == earlier[i]);
                    } else {
                        assert(of_run[i - done] == all[i]);
                    }
                }
            }
            done += count;
        }
        Ok(())
    }

    #[inline(always)]
    pub fn read_value(&self, i: usize) -> (value: T)
        requires
            i < self.values().len(),
        ensures
            value == self.values()[i as int],
    {
        match self {
            ValueTable::InOneBuffer(values) => values.as_slice()[i],
            ValueTable::InSeveral(values, _) => values[i],
            ValueTable::InPlace(values) => values.as_slice()[i],
        }
    }
}

/// Writes the value at each position of two groups, of which only the first `count` have to be
/// there. Each of `places` gets a value.
#[inline(always)]
fn find_two_groups<T: Copy>(
    values: &[T],
    bytes: &[u8],
    groups: &GroupReader,
    width: u32,
    count: usize,
    unpacked: &mut [u32; POSITIONS_AT_ONCE],
    places: &mut [T],
) -> (result: Result<(), UnaryError>)
    requires
        groups.is_valid(),
        groups.width() == width,
        groups.most() < values.len(),
        2 * width + LOADED_BYTES <= bytes.len(),
        count <= PACKED_AT_ONCE,
        old(places).len() == PACKED_AT_ONCE,
    ensures
        final(places).len() == old(places).len(),
        result is Ok ==> forall|i: int|
            0 <= i < count ==> has_value_at(
                values@,
                packed_number(bytes@, width as nat, i),
                #[trigger] final(places)[i],
            ),
{
    let unpacked: &mut [u32] = unpacked;
    let (positions, _) = unpacked.split_at_mut(PACKED_AT_ONCE);
    let has_first = groups.read(bytes, 0, positions, 0);
    let ghost first_positions = positions@;
    let has_second = groups.read(bytes, width as usize, positions, GROUP_LEN);
    if !(has_first & (has_second | (count <= GROUP_LEN))) {
        return Err(create_error("a dictionary does not have a value"));
    }
    proof {
        assert forall|i: int| 0 <= i < PACKED_AT_ONCE implies {
            &&& #[trigger] positions[i] < values.len()
            &&& has_first && (i < GROUP_LEN || has_second) ==> positions[i] == packed_number(
                bytes@,
                width as nat,
                i,
            )
        } by {
            if i < GROUP_LEN {
                assert(positions[i] == first_positions[0 + i]);
            } else {
                let in_group = i - GROUP_LEN;
                assert(positions[GROUP_LEN + in_group] == positions[i]);
                assert(8 * width + in_group * width == i * width) by (nonlinear_arith)
                    requires
                        in_group == i - 8,
                ;
            }
        }
    }
    for i in 0..PACKED_AT_ONCE
        invariant
            places.len() == positions.len() == PACKED_AT_ONCE,
            forall|i: int|
                0 <= i < PACKED_AT_ONCE ==> #[trigger] positions[i] < values.len(),
            forall|earlier: int|
                0 <= earlier < i ==> #[trigger] places[earlier]
                    == values[positions[earlier] as int],
    {
        places[i] = unsafe { *values.get_unchecked(positions[i] as usize) };
    }
    proof {
        assert forall|i: int| 0 <= i < count implies has_value_at(
            values@,
            packed_number(bytes@, width as nat, i),
            #[trigger] places[i],
        ) by {
            assert(positions[i] == packed_number(bytes@, width as nat, i));
        }
    }
    Ok(())
}

/// Whether all of `numbers` are less than `limit`.
#[inline(always)]
pub fn are_less(numbers: &[u32], limit: usize) -> (are_less: bool)
    ensures
        are_less ==> forall|i: int| 0 <= i < numbers.len() ==> #[trigger] numbers[i] < limit,
{
    if numbers.is_empty() {
        return true;
    }
    let mut largest = 0;
    for i in 0..numbers.len()
        invariant
            forall|earlier: int| 0 <= earlier < i ==> #[trigger] numbers[earlier] <= largest,
    {
        // The compiler does this for several numbers at once, as there is no branch.
        largest = if numbers[i] > largest {
            numbers[i]
        } else {
            largest
        };
    }
    (largest as usize) < limit
}

} // verus!
