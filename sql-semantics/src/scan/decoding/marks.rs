//! Reads the levels of a page as marks: a bit for each row, which is set if the row has a value.
//! Booleans can be stored the same way.

#[cfg(verus_only)]
use crate::facts::packed_bits::number_is_a_bit;
#[cfg(verus_only)]
use crate::pipeline::bitmaps::{are_zeros, count_set_bits, is_bit_set};
use crate::pipeline::operator::create_error;
#[cfg(verus_only)]
use crate::pipeline::ring_memory::SlabValues;
#[cfg(verus_only)]
use crate::scan::decoding::packed_numbers::MAX_WIDTH;
use crate::scan::decoding::packed_numbers::unpack_numbers;
use crate::scan::decoding::runs::{Run, RunReader};
#[cfg(verus_only)]
use crate::scan::decoding::runs::{are_next_numbers, next_numbers_of_run};
#[cfg(verus_only)]
use crate::scan::page_encoding::count_values;
use dispatch::UnaryError;
use dispatch::arrays::{BitmapBuilder, append_bits, set_bit, set_run};
use vstd::prelude::*;

verus! {

/// How many levels are read at once if one has several bits.
const LEVELS_AT_ONCE: usize = 1024;

/// Which levels get a mark.
#[derive(Clone, Copy)]
pub enum MarkedLevels {
    Only(u32),
    AtLeast(u32),
}

impl MarkedLevels {
    pub open spec fn contains(self, level: nat) -> bool {
        match self {
            MarkedLevels::Only(marked) => level == marked,
            MarkedLevels::AtLeast(smallest) => level >= smallest,
        }
    }

    #[inline(always)]
    fn has(self, level: u32) -> (is_marked: bool)
        ensures
            is_marked == self.contains(level as nat),
    {
        match self {
            MarkedLevels::Only(marked) => level == marked,
            MarkedLevels::AtLeast(smallest) => level >= smallest,
        }
    }
}

/// Whether the bits from `start` on say which of the first `count` levels are `marked`, and the
/// others are those of `before`.
pub open spec fn are_marks_of(
    marks: Seq<u8>,
    before: Seq<u8>,
    start: int,
    levels: Seq<nat>,
    marked: MarkedLevels,
    count: int,
) -> bool {
    &&& marks.len() == before.len()
    &&& forall|bit: int|
        0 <= bit < 8 * marks.len() ==> #[trigger] is_bit_set(marks, bit) == if start <= bit < start
            + count {
            marked.contains(levels[bit - start])
        } else {
            is_bit_set(before, bit)
        }
}

/// Reads the next `count` levels, and marks those that are `marked`. The mark of the first one is
/// the bit at `start`. Fails if there are less levels.
pub fn read_marks(
    reader: &mut RunReader,
    bytes: &[u8],
    marked: MarkedLevels,
    marks: &mut [u8],
    start: usize,
    count: usize,
) -> (result: Result<(), UnaryError>)
    requires
        old(reader).is_in(bytes@),
        start + count <= 8 * old(marks).len(),
        start + count <= usize::MAX,
        are_zeros(old(marks)@, start as int, count as int),
    ensures
        final(marks).len() == old(marks).len(),
        result is Ok ==> {
            let levels = old(reader).numbers_left(bytes@);
            &&& final(reader).is_in(bytes@)
            &&& are_next_numbers(levels, final(reader).numbers_left(bytes@), count)
            &&& are_marks_of(
                final(marks)@,
                old(marks)@,
                start as int,
                levels,
                marked,
                count as int,
            )
        },
{
    let ghost levels = reader.numbers_left(bytes@);
    let width = reader.get_width();
    let mut done = 0;
    proof {
        assert(levels.skip(0) =~= levels);
    }
    while done < count
        invariant
            done <= count,
            reader.is_in(bytes@),
            reader.width() == width <= MAX_WIDTH,
            levels == old(reader).numbers_left(bytes@),
            are_next_numbers(levels, reader.numbers_left(bytes@), done),
            start + count <= 8 * marks.len(),
            start + count <= usize::MAX,
            are_zeros(old(marks)@, start as int, count as int),
            are_marks_of(
                marks@,
                old(marks)@,
                start as int,
                levels,
                marked,
                done as int,
            ),
        decreases count - done,
    {
        let ghost before = reader.numbers_left(bytes@);
        let ghost marks_before = marks@;
        let left = count - done;
        let most = if width == 1 || left < LEVELS_AT_ONCE {
            left
        } else {
            LEVELS_AT_ONCE
        };
        let Some(run) = reader.read_run(bytes, most)? else {
            return Err(create_error("a page has less levels than rows"));
        };
        let ghost of_run = run.numbers(width);
        let at = start + done;
        match run {
            Run::Repeated { number, count } => {
                if marked.has(number) {
                    set_run(marks, at, count);
                }
            },
            Run::Packed { bytes, first, count } => {
                if width == 1 && matches!(marked, MarkedLevels::Only(1)) {
                    append_bits(marks, at, bytes, first, count);
                    proof {
                        assert forall|i: int| 0 <= i < count implies (#[trigger] of_run[i] == 1)
                            == is_bit_set(bytes@, first + i) by {
                            number_is_a_bit(bytes@, (first + i) as nat);
                        }
                    }
                } else {
                    mark_packed_levels(bytes, width, first, marked, marks, at, count);
                }
            },
        }
        proof {
            next_numbers_of_run(levels, before, of_run, reader.numbers_left(bytes@), done);
            let now = done + of_run.len();
            assert forall|bit: int| 0 <= bit < 8 * marks.len() implies #[trigger] is_bit_set(
                marks@,
                bit,
            ) == if start <= bit < start + now {
                marked.contains(levels[bit - start])
            } else {
                is_bit_set(old(marks)@, bit)
            } by {
                assert(is_bit_set(marks_before, bit) == is_bit_set(marks_before, bit));
                if at <= bit < start + now {
                    let i = bit - at;
                    assert(of_run[i] == levels[done + i]);
                    assert(done + i == bit - start);
                }
            }
        }
        done += run.count();
    }
    Ok(())
}

/// The same for some levels of a run that have several bits each, or whose zeros are marked.
fn mark_packed_levels(
    bytes: &[u8],
    width: u32,
    first: usize,
    marked: MarkedLevels,
    marks: &mut [u8],
    start: usize,
    count: usize,
)
    requires
        count <= LEVELS_AT_ONCE || width == 1,
        (Run::Packed { bytes, first, count }).is_complete(width),
        width <= MAX_WIDTH,
        start + count <= 8 * old(marks).len(),
        start + count <= usize::MAX,
        are_zeros(old(marks)@, start as int, count as int),
    ensures
        are_marks_of(
            final(marks)@,
            old(marks)@,
            start as int,
            (Run::Packed { bytes, first, count }).numbers(width),
            marked,
            count as int,
        ),
{
    let ghost levels = (Run::Packed { bytes, first, count }).numbers(width);
    let mut unpacked = [0u32; LEVELS_AT_ONCE];
    let mut done = 0;
    while done < count
        invariant
            done <= count,
            (Run::Packed { bytes, first, count }).is_complete(width),
            width <= MAX_WIDTH,
            levels == (Run::Packed { bytes, first, count }).numbers(width),
            start + count <= 8 * marks.len(),
            start + count <= usize::MAX,
            are_zeros(old(marks)@, start as int, count as int),
            are_marks_of(
                marks@,
                old(marks)@,
                start as int,
                levels,
                marked,
                done as int,
            ),
        decreases count - done,
    {
        let left = count - done;
        let len = if left < LEVELS_AT_ONCE {
            left
        } else {
            LEVELS_AT_ONCE
        };
        let unpacked: &mut [u32] = &mut unpacked;
        let (unpacked, _) = unpacked.split_at_mut(len);
        proof {
            assert((first + done + len) * width <= (first + count) * width) by (nonlinear_arith)
                requires
                    done + len <= count,
            ;
        }
        unpack_numbers(bytes, width, first + done, unpacked);
        for i in 0..len
            invariant
                len == unpacked.len(),
                done + len <= count,
                levels.len() == count,
                forall|i: int| 0 <= i < len ==> #[trigger] unpacked[i] == levels[done + i],
                start + count <= 8 * marks.len(),
                start + count <= usize::MAX,
                are_zeros(old(marks)@, start as int, count as int),
                are_marks_of(
                    marks@,
                    old(marks)@,
                    start as int,
                    levels,
                    marked,
                    done + i,
                ),
        {
            proof {
                assert(!is_bit_set(old(marks)@, start + done + i));
            }
            set_bit(marks, start + done + i, marked.has(unpacked[i]));
            proof {
                assert(unpacked[i as int] == levels[done + i]);
            }
        }
        done += len;
    }
}

/// Adds the next `count` numbers of runs whose numbers have one bit, where a one is true. Fails if
/// there are less.
pub fn append_booleans(
    reader: &mut RunReader,
    bytes: &[u8],
    booleans: &mut BitmapBuilder,
    count: usize,
) -> (result: Result<(), UnaryError>)
    requires
        old(reader).is_in(bytes@),
        old(reader).width() == 1,
        old(booleans).values().len() + count <= old(booleans).capacity(),
    ensures
        final(booleans).capacity() == old(booleans).capacity(),
        final(reader).width() == 1,
        result is Ok ==> {
            let numbers = old(reader).numbers_left(bytes@);
            &&& final(reader).is_in(bytes@)
            &&& are_next_numbers(numbers, final(reader).numbers_left(bytes@), count)
            &&& final(booleans).values() == old(booleans).values() + Seq::new(
                count as nat,
                |i: int| numbers[i] == 1,
            )
        },
{
    let ghost numbers = reader.numbers_left(bytes@);
    let ghost before = booleans.values();
    let mut done = 0;
    proof {
        assert(numbers.skip(0) =~= numbers);
        assert(before =~= before + Seq::new(0, |i: int| numbers[i] == 1));
    }
    while done < count
        invariant
            done <= count,
            reader.is_in(bytes@),
            reader.width() == 1,
            are_next_numbers(numbers, reader.numbers_left(bytes@), done),
            before.len() + count <= booleans.capacity(),
            booleans.capacity() == old(booleans).capacity(),
            booleans.values() == before + Seq::new(done as nat, |i: int| numbers[i] == 1),
        decreases count - done,
    {
        let ghost left = reader.numbers_left(bytes@);
        let Some(run) = reader.read_run(bytes, count - done)? else {
            return Err(create_error("a page has less booleans than values"));
        };
        let ghost of_run = run.numbers(1);
        let ghost written = booleans.values();
        let len = run.count();
        match run {
            Run::Repeated { number, count } => {
                booleans.append_run(number == 1, count);
            },
            Run::Packed { bytes, first, count } => {
                proof {
                    assert forall|i: int| 0 <= i < count implies (#[trigger] of_run[i] == 1)
                        == is_bit_set(bytes@, first + i) by {
                        number_is_a_bit(bytes@, (first + i) as nat);
                    }
                }
                booleans.append_bits(bytes, first, count);
            },
        }
        proof {
            next_numbers_of_run(numbers, left, of_run, reader.numbers_left(bytes@), done);
            assert(booleans.values() =~= before + Seq::new(
                (done + len) as nat,
                |i: int| numbers[i] == 1,
            )) by {
                assert forall|i: int| 0 <= i < len implies #[trigger] booleans.values()[before.len()
                    + done + i] == (numbers[done + i] == 1) by {
                    assert(of_run[i] == numbers[done + i]);
                }
                assert forall|k: int| before.len() + done <= k < before.len() + done
                    + len implies #[trigger] booleans.values()[k] == (numbers[k - before.len()]
                    == 1) by {
                    let i = k - before.len() - done;
                    assert(booleans.values()[before.len() + done + i] == (numbers[done + i] == 1));
                }
            }
        }
        done += len;
    }
    Ok(())
}

pub proof fn zero_has_no_marks(i: int)
    requires
        0 <= i < 8,
    ensures
        !crate::pipeline::column::is_marked(0, i),
{
    let i = i as u8;
    assert((0u8 >> i) & 1 == 0) by (bit_vector);
}

/// The marks of levels say how many rows have a value.
pub proof fn marks_count_values(
    marks: Seq<u8>,
    start: int,
    levels: Seq<nat>,
    max_level: nat,
    count: nat,
)
    requires
        max_level > 0,
        forall|i: int|
            0 <= i < count ==> #[trigger] is_bit_set(marks, start + i) == (levels[i] == max_level),
    ensures
        count_set_bits(marks, start, count) == count_values(levels, max_level, count),
        count_set_bits(marks, start, count) <= count,
    decreases count,
{
    if count > 0 {
        marks_count_values(marks, start, levels, max_level, (count - 1) as nat);
        assert(is_bit_set(marks, start + (count - 1)) == (levels[count - 1] == max_level));
    }
}

/// The values of the first `count + later` rows are those of the first `count`, and of the others.
pub proof fn values_of_two_parts(levels: Seq<nat>, max_level: nat, count: nat, later: nat)
    requires
        max_level > 0,
        count + later <= levels.len(),
    ensures
        count_values(levels, max_level, count + later) == count_values(levels, max_level, count)
            + count_values(levels.skip(count as int), max_level, later),
    decreases later,
{
    if later > 0 {
        values_of_two_parts(levels, max_level, count, (later - 1) as nat);
        assert(levels.skip(count as int)[later - 1] == levels[count + later - 1]);
    }
}

} // verus!
