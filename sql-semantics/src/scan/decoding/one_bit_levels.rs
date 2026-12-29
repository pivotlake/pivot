//! Reads the levels of a page as marks, if they only say whether a row has a value. Then the levels
//! are the marks, and are only stored in another way.

#[cfg(verus_only)]
use crate::facts::packed_bits::number_is_a_bit;
#[cfg(verus_only)]
use crate::facts::word_bits::{
    bits_of_bytes_are_those_of_number, bits_of_filled_word, bits_of_mask,
    bits_of_number_are_those_of_bytes, bits_of_shifted_word, has_bit, zero_has_no_bits,
};
#[cfg(verus_only)]
use crate::pipeline::bitmaps::is_bit_set;
use crate::pipeline::bytes::write_u64;
use crate::pipeline::operator::create_error;
use crate::scan::decoding::packed_numbers::{create_mask, read_number_at_bit};
use crate::scan::decoding::runs::{Run, RunReader};
#[cfg(verus_only)]
use crate::scan::decoding::runs::{are_next_numbers, next_numbers_of_run};
use dispatch::UnaryError;
use vstd::prelude::*;

verus! {

/// How many levels are added to a word at once.
const LEVELS_AT_ONCE: usize = 56;

/// Collects marks in a word, and writes it when it is full.
struct MarkWriter {
    word: u64,
    /// How many marks are in the word.
    filled: u32,
    /// How many bytes were written.
    written: usize,
}

/// Whether the bits of `word` are the marks of the `count` levels from the one at `first` on, and
/// the others are zeros.
spec fn has_marks_of(word: u64, levels: Seq<nat>, first: int, count: int) -> bool {
    forall|i: int|
        0 <= i < 64 ==> #[trigger] has_bit(word, i) == (i < count && levels[first + i] == 1)
}

/// Whether the first `count` bits are the marks of the levels.
pub open spec fn are_marks_of_one_bit(marks: Seq<u8>, levels: Seq<nat>, count: int) -> bool {
    forall|bit: int| 0 <= bit < count ==> #[trigger] is_bit_set(marks, bit) == (levels[bit] == 1)
}

impl MarkWriter {
    /// Whether it has the marks of the first `count` levels.
    spec fn has_marks(self, marks: Seq<u8>, levels: Seq<nat>, count: int) -> bool {
        &&& count == 8 * self.written + self.filled
        &&& self.filled < 64
        &&& are_marks_of_one_bit(marks, levels, 8 * self.written)
        &&& has_marks_of(self.word, levels, 8 * self.written, self.filled as int)
    }

    /// Adds the lowest `more` bits of `word`.
    #[inline(always)]
    fn add_marks(
        &mut self,
        marks: &mut [u8],
        word: u64,
        more: usize,
        levels: Ghost<Seq<nat>>,
        count: Ghost<int>,
    )
        requires
            old(self).has_marks(old(marks)@, levels@, count@),
            has_marks_of(word, levels@, count@, more as int),
            0 < more <= LEVELS_AT_ONCE,
            count@ + 64 <= 8 * old(marks).len(),
        ensures
            final(marks).len() == old(marks).len(),
            final(self).has_marks(final(marks)@, levels@, count@ + more),
    {
        let filled = self.filled;
        let both = self.word | (word << filled);
        proof {
            assert forall|i: int| 0 <= i < 64 implies #[trigger] has_bit(both, i) == (i < filled
                + more && levels@[8 * self.written + i] == 1) by {
                bits_of_filled_word(self.word, word, filled, i);
                assert(has_bit(self.word, i) == (i < filled && levels@[8 * self.written + i] == 1));
                if i >= filled {
                    assert(has_bit(word, i - filled) == (i - filled < more && levels@[count@ + (i
                        - filled)] == 1));
                }
            }
        }
        if filled + (more as u32) < 64 {
            self.word = both;
            self.filled = filled + more as u32;
            return;
        }
        let ghost before = marks@;
        write_u64(marks, self.written, both);
        proof {
            let start = self.written as int;
            let own = marks@.subrange(start, start + 8);
            assert forall|bit: int| 0 <= bit < 8 * (start + 8) implies #[trigger] is_bit_set(
                marks@,
                bit,
            ) == (levels@[bit] == 1) by {
                if bit < 8 * start {
                    assert(is_bit_set(before, bit) == (levels@[bit] == 1));
                    assert(marks@[bit / 8] == before[bit / 8]);
                } else {
                    let i = bit - 8 * start;
                    bits_of_bytes_are_those_of_number(both, own, i as nat);
                    assert(own[i / 8] == marks@[bit / 8]);
                    assert(has_bit(both, i) == (levels@[8 * start + i] == 1));
                }
            }
        }
        let room = 64 - filled;
        self.word = word >> room;
        self.filled = more as u32 - room;
        self.written += 8;
        proof {
            assert forall|i: int| 0 <= i < 64 implies #[trigger] has_bit(self.word, i) == (i
                < self.filled && levels@[8 * self.written + i] == 1) by {
                bits_of_shifted_word(word, room, i);
                if i + room < 64 {
                    assert(has_bit(word, i + room) == (i + room < more && levels@[count@ + (i
                        + room)] == 1));
                }
            }
        }
    }

    /// Writes the last word.
    fn finish(self, marks: &mut [u8], levels: Ghost<Seq<nat>>, count: Ghost<int>)
        requires
            self.has_marks(old(marks)@, levels@, count@),
            count@ + 64 <= 8 * old(marks).len(),
        ensures
            final(marks).len() == old(marks).len(),
            are_marks_of_one_bit(final(marks)@, levels@, count@),
    {
        let ghost before = marks@;
        write_u64(marks, self.written, self.word);
        proof {
            let start = self.written as int;
            let own = marks@.subrange(start, start + 8);
            assert forall|bit: int| 0 <= bit < count@ implies #[trigger] is_bit_set(
                marks@,
                bit,
            ) == (levels@[bit] == 1) by {
                if bit < 8 * start {
                    assert(is_bit_set(before, bit) == (levels@[bit] == 1));
                    assert(marks@[bit / 8] == before[bit / 8]);
                } else {
                    let i = bit - 8 * start;
                    bits_of_bytes_are_those_of_number(self.word, own, i as nat);
                    assert(own[i / 8] == marks@[bit / 8]);
                    assert(has_bit(self.word, i) == (i < self.filled && levels@[8 * start + i]
                        == 1));
                }
            }
        }
    }
}

/// Reads the next `count` levels, which have one bit each, and marks those that are 1. The mark of
/// the first one is the first bit. Fails if there are less levels. This writes whole words, so
/// there has to be room for one more than the marks need.
pub fn read_one_bit_marks(
    reader: &mut RunReader,
    bytes: &[u8],
    marks: &mut [u8],
    count: usize,
) -> (result: Result<(), UnaryError>)
    requires
        old(reader).is_in(bytes@),
        old(reader).width() == 1,
        count + 64 <= 8 * old(marks).len(),
    ensures
        final(marks).len() == old(marks).len(),
        result is Ok ==> {
            let levels = old(reader).numbers_left(bytes@);
            &&& final(reader).is_in(bytes@)
            &&& are_next_numbers(levels, final(reader).numbers_left(bytes@), count)
            &&& are_marks_of_one_bit(final(marks)@, levels, count as int)
        },
{
    let ghost levels = reader.numbers_left(bytes@);
    let mut writer = MarkWriter { word: 0, filled: 0, written: 0 };
    let mut done = 0;
    proof {
        assert(levels.skip(0) =~= levels);
        assert forall|i: int| 0 <= i < 64 implies !#[trigger] has_bit(0, i) by {
            zero_has_no_bits(i);
        }
    }
    while done < count
        invariant
            done <= count,
            reader.is_in(bytes@),
            reader.width() == 1,
            levels == old(reader).numbers_left(bytes@),
            are_next_numbers(levels, reader.numbers_left(bytes@), done),
            count + 64 <= 8 * marks.len(),
            marks.len() == old(marks).len(),
            writer.has_marks(marks@, levels, done as int),
        decreases count - done,
    {
        let ghost before = reader.numbers_left(bytes@);
        let Some(run) = reader.read_run(bytes, count - done)? else {
            return Err(create_error("a page has less levels than rows"));
        };
        let ghost of_run = run.numbers(1);
        let len = run.count();
        proof {
            next_numbers_of_run(levels, before, of_run, reader.numbers_left(bytes@), done);
        }
        let mut read = 0;
        while read < len
            invariant
                read <= len == of_run.len(),
                of_run == run.numbers(1),
                run.is_complete(1),
                done + len <= count,
                forall|i: int| 0 <= i < of_run.len() ==> #[trigger] of_run[i] == levels[done + i],
                count + 64 <= 8 * marks.len(),
                marks.len() == old(marks).len(),
                writer.has_marks(marks@, levels, done + read),
            decreases len - read,
        {
            let more = if len - read < LEVELS_AT_ONCE {
                len - read
            } else {
                LEVELS_AT_ONCE
            };
            let word = read_marks_of_run(run, read, more);
            proof {
                assert forall|i: int| 0 <= i < 64 implies #[trigger] has_bit(word, i) == (i < more
                    && levels[done + read + i] == 1) by {
                    assert(has_bit(word, i) == (i < more && of_run[read + i] == 1));
                    if i < more {
                        assert(of_run[read + i] == levels[done + (read + i)]);
                    }
                }
            }
            writer.add_marks(marks, word, more, Ghost(levels), Ghost(done + read));
            read += more;
        }
        done += len;
    }
    writer.finish(marks, Ghost(levels), Ghost(done as int));
    Ok(())
}

/// The marks of `count` levels of the run from the one at `first` on, as the lowest bits.
#[inline(always)]
fn read_marks_of_run(run: Run<'_>, first: usize, count: usize) -> (word: u64)
    requires
        run.is_complete(1),
        first + count <= run.numbers(1).len(),
        count <= LEVELS_AT_ONCE,
    ensures
        has_marks_of(word, run.numbers(1), first as int, count as int),
{
    let ghost levels = run.numbers(1);
    match run {
        Run::Repeated { number, .. } => {
            let mask = create_mask(count as u32);
            let word = if number == 1 {
                mask
            } else {
                0
            };
            proof {
                assert forall|i: int| 0 <= i < 64 implies #[trigger] has_bit(word, i) == (i < count
                    && levels[first + i] == 1) by {
                    bits_of_mask(mask, count as u32, i);
                    zero_has_no_bits(i);
                }
            }
            word
        },
        Run::Packed { bytes, first: start, .. } => {
            let word = read_number_at_bit(bytes, count as u32, start + first);
            proof {
                assert forall|i: int| 0 <= i < 64 implies #[trigger] has_bit(word, i) == (i < count
                    && levels[first + i] == 1) by {
                    let from = (start + first) as nat;
                    bits_of_number_are_those_of_bytes(word, bytes@, from, count as nat, i as nat);
                    if i < count {
                        number_is_a_bit(bytes@, from + i as nat);
                        assert(start as nat + (first + i) == from + i);
                    }
                }
            }
            word
        },
    }
}

} // verus!
