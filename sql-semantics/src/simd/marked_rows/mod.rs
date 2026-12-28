//! Turns the result of comparing eight values into the numbers of the rows that passed. The
//! instructions for it are not the same for each processor, so `collect_marks` of `neon` and of
//! `avx2` make eight bits of the result, the least significant one for the first row, and
//! `MarkedRows` goes on from there.

#[cfg(target_arch = "x86_64")]
pub mod avx2;
#[cfg(target_arch = "aarch64")]
pub mod neon;

#[cfg(verus_only)]
use crate::pipeline::column::is_marked;
#[cfg(verus_only)]
use crate::pipeline::ring_memory::SlabValues;
use crate::pipeline::ring_memory::{SlabAllocator, create_slab_column};
use dispatch::UnaryError;
use dispatch::arrays::SlabColumn;
use vstd::prelude::*;

verus! {

/// The numbers from `start` up to `end` that pass, in ascending order.
pub open spec fn list_passing(passes: spec_fn(int) -> bool, start: int, end: int) -> Seq<u32>
    decreases end - start,
{
    if start >= end {
        seq![]
    } else {
        let earlier = list_passing(passes, start, end - 1);
        if passes(end - 1) {
            earlier.push((end - 1) as u32)
        } else {
            earlier
        }
    }
}

pub proof fn passing_of_two_parts(passes: spec_fn(int) -> bool, start: int, middle: int, end: int)
    requires
        start <= middle <= end,
    ensures
        list_passing(passes, start, end) == list_passing(passes, start, middle) + list_passing(
            passes,
            middle,
            end,
        ),
    decreases end - middle,
{
    let earlier = list_passing(passes, start, middle);
    if middle == end {
        assert(earlier + Seq::<u32>::empty() =~= earlier);
    } else {
        passing_of_two_parts(passes, start, middle, end - 1);
        let later = list_passing(passes, middle, end - 1);
        assert((earlier + later).push((end - 1) as u32) =~= earlier + later.push((end - 1) as u32));
    }
}

/// Whether `numbers` are, for `marks`, those of the first `end` bits that are set.
spec fn has_marked_numbers(numbers: Seq<u32>, count: int, marks: u8, end: int) -> bool {
    &&& 0 <= count <= end
    &&& numbers.take(count) == list_passing(|i: int| is_marked(marks, i), 0, end)
}

/// The numbers are in `numbers[..count]`. The others are smaller than 8 too.
#[derive(Clone, Copy)]
struct MarkedNumbers {
    numbers: [u32; 8],
    count: usize,
}

impl MarkedNumbers {
    spec fn is_right(&self, marks: u8) -> bool {
        &&& has_marked_numbers(self.numbers@, self.count as int, marks, 8)
        &&& forall|i: int| 0 <= i < 8 ==> #[trigger] self.numbers[i] < 8
    }

    fn find(marks: u8) -> (found: Self)
        ensures
            found.is_right(marks),
    {
        let mut numbers = [0u32;8];
        let mut count: usize = 0;
        let ghost passes = |i: int| is_marked(marks, i);
        assert(numbers@.take(0) =~= seq![]);
        for number in 0..8u32
            invariant
                passes == (|i: int| is_marked(marks, i)),
                has_marked_numbers(numbers@, count as int, marks, number as int),
                forall|i: int| 0 <= i < 8 ==> #[trigger] numbers[i] < 8,
        {
            let ghost earlier = numbers@;
            if (marks >> (number as u8)) & 1 == 1 {
                numbers[count] = number;
                count += 1;
                proof {
                    assert(passes(number as int));
                    assert(numbers@.take(count as int) =~= earlier.take(count - 1).push(number));
                }
            } else {
                assert(!passes(number as int));
            }
        }
        MarkedNumbers { numbers, count }
    }
}

/// Knows for each of the 256 ways to mark eight rows which ones are marked, so that adding their
/// numbers to a list does not depend on how many there are.
pub struct MarkedRows {
    found: SlabColumn<MarkedNumbers>,
}

impl MarkedRows {
    pub closed spec fn is_complete(&self) -> bool {
        &&& self.found.values().len() == 256
        &&& forall|marks: int|
            0 <= marks < 256 ==> (#[trigger] self.found.values()[marks]).is_right(marks as u8)
    }

    /// Does not fail: this fits into a buffer of the ring.
    pub fn new(allocator: &mut SlabAllocator) -> (result: Result<Self, UnaryError>)
        ensures
            result matches Ok(rows) ==> rows.is_complete(),
    {
        let mut found = create_slab_column(allocator, 256)?;
        for marks in 0..256usize
            invariant
                found.values().len() == marks,
                found.capacity() == 256,
                forall|earlier: int|
                    0 <= earlier < marks ==> (#[trigger] found.values()[earlier]).is_right(
                        earlier as u8,
                    ),
        {
            found.push(MarkedNumbers::find(marks as u8));
        }
        Ok(MarkedRows { found })
    }

    /// Writes the numbers of the marked rows after the first `count` of `rows`, if the first of
    /// the eight is `first_row`. Returns how many there are then. Always writes eight numbers,
    /// which takes the same time for all marks, so what comes after those that count can be any.
    #[inline(always)]
    pub fn append(
        &self,
        rows: &mut [u32],
        count: usize,
        first_row: u32,
        marks: u8,
        passes: Ghost<spec_fn(int) -> bool>,
    ) -> (new_count: usize)
        requires
            self.is_complete(),
            first_row + 7 <= u32::MAX,
            count + 8 <= old(rows).len(),
            forall|i: int| 0 <= i < 8 ==> #[trigger] is_marked(marks, i) == passes@(first_row + i),
        ensures
            final(rows).len() == old(rows).len(),
            count <= new_count <= count + 8,
            final(rows)@.take(new_count as int) == old(rows)@.take(count as int) + list_passing(
                passes@,
                first_row as int,
                first_row + 8,
            ),
    {
        let found = self.found.as_slice()[marks as usize];
        let ghost numbers = found.numbers@;
        assert(self.found.values()[marks as int].is_right(marks));
        let mut numbered = found.numbers;
        for i in 0..8usize
            invariant
                first_row + 7 <= u32::MAX,
                numbers == found.numbers@,
                forall|j: int| 0 <= j < 8 ==> #[trigger] numbers[j] < 8,
                forall|j: int|
                    0 <= j < 8 ==> #[trigger] numbered[j] == (if j < i {
                        first_row + numbers[j]
                    } else {
                        numbers[j] as int
                    }),
        {
            numbered[i] += first_row;
        }
        proof {
            passing_from_first_row(marks, passes@, first_row as int, 8);
            let count = found.count as int;
            let listed = list_passing(|i: int| is_marked(marks, i), 0, 8);
            assert(numbered@.take(count) =~= listed.map_values(
                |number: u32| (first_row + number) as u32,
            )) by {
                assert(listed == numbers.take(count));
            }
        }
        rows[count..count + 8].copy_from_slice(&numbered);
        proof {
            let new_count = count + found.count;
            assert(rows@.take(new_count) =~= old(rows)@.take(count as int) + numbered@.take(
                found.count as int,
            ));
        }
        count + found.count
    }
}

/// The bits that both have are for the rows that both mark.
pub proof fn both_mark(marks: u8, other: u8)
    ensures
        forall|i: int|
            0 <= i < 8 ==> #[trigger] is_marked(marks & other, i) == (is_marked(marks, i)
                && is_marked(other, i)),
{
    assert forall|i: int| 0 <= i < 8 implies #[trigger] is_marked(marks & other, i) == (is_marked(
        marks,
        i,
    ) && is_marked(other, i)) by {
        let shift = i as u8;
        assert(((marks & other) >> shift) & 1 == 1 <==> (marks >> shift) & 1 == 1 && (other >> shift)
            & 1 == 1) by (bit_vector);
    }
}

proof fn passing_from_first_row(marks: u8, passes: spec_fn(int) -> bool, first_row: int, end: int)
    requires
        0 <= end <= 8,
        0 <= first_row,
        first_row + 7 <= u32::MAX,
        forall|i: int| 0 <= i < 8 ==> #[trigger] is_marked(marks, i) == passes(first_row + i),
    ensures
        list_passing(passes, first_row, first_row + end) == list_passing(
            |i: int| is_marked(marks, i),
            0,
            end,
        ).map_values(|number: u32| (first_row + number) as u32),
    decreases end,
{
    let listed = list_passing(|i: int| is_marked(marks, i), 0, end);
    let add = |number: u32| (first_row + number) as u32;
    if end == 0 {
        assert(listed.map_values(add) =~= seq![]);
    } else {
        passing_from_first_row(marks, passes, first_row, end - 1);
        let earlier = list_passing(|i: int| is_marked(marks, i), 0, end - 1);
        assert(is_marked(marks, end - 1) == passes(first_row + (end - 1)));
        assert(earlier.push((end - 1) as u32).map_values(add) =~= earlier.map_values(add).push(
            (first_row + end - 1) as u32,
        ));
    }
}

} // verus!
