//! Goes through the runs of a page that can be split over several buffers. The runs are read where
//! they are, and only one that goes on in the next buffer is copied.

#[cfg(verus_only)]
use crate::facts::differences::bytes_after_both;
use crate::pipeline::operator::create_error;
#[cfg(verus_only)]
use crate::scan::decoding::packed_numbers::MAX_WIDTH;
use crate::scan::decoding::runs::{RunPlace, RunReader};
#[cfg(verus_only)]
use crate::scan::decoding::runs::{
    are_next_numbers, end_of_runs, next_numbers_of_run, runs_are_in_first_bytes,
};
use crate::scan::decoding::split_bytes::SplitBytes;
#[cfg(verus_only)]
use crate::scan::decoding::split_bytes::is_part_at;
use crate::scan::decoding::varints::read_varint;
#[cfg(verus_only)]
use crate::scan::page_encoding::{after, numbers_in_runs};
#[cfg(verus_only)]
use crate::scan::stored_pages::buffer_bytes;
use bytes::Bytes;
use dispatch::UnaryError;
use vstd::prelude::*;

verus! {

/// Has read some numbers of the runs in a page.
pub struct SplitRunReader {
    /// Reads the runs that are completely in `piece`.
    pub reader: RunReader,
    pub piece: Bytes,
    /// Where in the page the piece starts.
    pub start: usize,
    /// Whether most runs repeat a number, and do so at most `FEW_OF_EACH` times. Only the time that
    /// it takes to read them depends on this.
    pub has_few_of_each: bool,
}

/// The most bytes that the header of a run can have.
const MOST_IN_HEADER: usize = 10;

/// A page has few of each number if most runs repeat one at most so many times.
pub const FEW_OF_EACH: usize = 16;

/// How many more bytes than those of the run are copied, so that its last numbers can be read
/// several bytes at once.
const MORE_COPIED: usize = 8;

impl SplitRunReader {
    /// Whether it is for runs in a page with these bytes.
    pub open spec fn is_in(&self, all: Seq<u8>) -> bool {
        &&& is_part_at(all, buffer_bytes(self.piece), self.start as int)
        &&& self.reader.is_in(buffer_bytes(self.piece))
    }

    /// The numbers that were not read yet.
    pub open spec fn numbers_left(&self, all: Seq<u8>) -> Seq<nat> {
        self.reader.numbers_left(buffer_bytes(self.piece)) + self.numbers_after_piece(all)
    }

    /// Those that are in runs after the last one that is completely in the piece.
    pub open spec fn numbers_after_piece(&self, all: Seq<u8>) -> Seq<nat> {
        let end = self.start + self.reader.end(buffer_bytes(self.piece));
        numbers_in_runs(after(all, end as nat), self.width() as nat)
    }

    /// How many bits a number has.
    pub open spec fn width(&self) -> u32 {
        self.reader.width()
    }

    /// Whether there are numbers left of the last run that it went to.
    pub open spec fn has_run(&self) -> bool {
        self.reader.has_run()
    }

    /// Starts with the run at `start`. Its numbers have `width` bits.
    pub fn new(all: &SplitBytes, start: usize, width: u32) -> (result: Result<Self, UnaryError>)
        requires
            start <= all.bytes().len(),
            width <= MAX_WIDTH,
        ensures
            result matches Ok(reader) ==> {
                &&& reader.is_in(all.bytes())
                &&& reader.width() == width
                &&& reader.numbers_left(all.bytes()) == numbers_in_runs(
                    after(all.bytes(), start as nat),
                    width as nat,
                )
            },
    {
        let piece = all.get(start, 0)?;
        Ok(SplitRunReader::start_with(piece, start, width, Ghost(all.bytes())))
    }

    /// Starts with the first run of a `piece`, which starts at `start`.
    fn start_with(piece: Bytes, start: usize, width: u32, all: Ghost<Seq<u8>>) -> (reader: Self)
        requires
            is_part_at(all@, buffer_bytes(piece), start as int),
            width <= MAX_WIDTH,
        ensures
            reader.is_in(all@),
            reader.piece == piece,
            reader.start == start,
            reader.width() == width,
            reader.numbers_left(all@) == numbers_in_runs(after(all@, start as nat), width as nat),
    {
        let reader = RunReader::new(&piece, width);
        proof {
            let bytes = buffer_bytes(piece);
            assert(after(bytes, 0) =~= bytes);
            numbers_from_run_on(all@, bytes, start as nat, 0, width as nat);
        }
        let has_few_of_each = reader.has_few_of_each(&piece, FEW_OF_EACH);
        SplitRunReader { reader, piece, start, has_few_of_each }
    }

    #[inline(always)]
    pub fn get_width(&self) -> (width: u32)
        ensures
            width == self.width(),
            forall|all: Seq<u8>| #[trigger] self.is_in(all) ==> width <= MAX_WIDTH,
    {
        self.reader.get_width()
    }

    /// Goes to the next run that has numbers, if nothing is left of the last one. Fails if there is
    /// none.
    #[inline(always)]
    pub fn go_to_next_run(&mut self, all: &SplitBytes) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_in(all.bytes()),
        ensures
            final(self).width() == old(self).width(),
            result is Ok ==> {
                &&& final(self).is_in(all.bytes())
                &&& final(self).numbers_left(all.bytes()) == old(self).numbers_left(all.bytes())
                &&& final(self).has_run()
            },
    {
        if self.reader.go_to_next_run(&self.piece) {
            return Ok(());
        }
        self.go_to_next_piece(all)
    }

    /// Does what `go_to_next_run` does if the piece has no run that is complete and has numbers.
    #[inline(never)]
    fn go_to_next_piece(&mut self, all: &SplitBytes) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_in(all.bytes()),
        ensures
            final(self).width() == old(self).width(),
            result is Ok ==> {
                &&& final(self).is_in(all.bytes())
                &&& final(self).numbers_left(all.bytes()) == old(self).numbers_left(all.bytes())
                &&& final(self).has_run()
            },
    {
        let width = self.get_width();
        let len = all.count_bytes()?;
        let Some(mut next) = self.reader.find_next_run() else {
            return Ok(());
        };
        proof {
            let piece = buffer_bytes(self.piece);
            numbers_from_run_on(all.bytes(), piece, self.start as nat, next as nat, width as nat);
        }
        loop
            invariant
                len == all.bytes().len(),
                width == self.width() == old(self).width(),
                width <= MAX_WIDTH,
                self.is_in(all.bytes()),
                self.numbers_left(all.bytes()) == old(self).numbers_left(all.bytes()),
                next <= buffer_bytes(self.piece).len(),
                self.numbers_left(all.bytes()) == numbers_in_runs(
                    after(all.bytes(), (self.start + next) as nat),
                    width as nat,
                ),
            decreases all.bytes().len() - self.start - next,
        {
            let start = self.start + next;
            let piece = find_piece_with_run(all, start, width)?;
            *self = SplitRunReader::start_with(piece, start, width, Ghost(all.bytes()));
            if self.reader.go_to_next_run(&self.piece) {
                return Ok(());
            }
            next = match self.reader.find_next_run() {
                Some(next) if next > 0 => next,
                _ => {
                    return Err(create_error("a run ends before its numbers do"));
                },
            };
            proof {
                numbers_from_run_on(
                    all.bytes(),
                    buffer_bytes(self.piece),
                    start as nat,
                    next as nat,
                    width as nat,
                );
            }
        }
    }

    /// Takes numbers of the run that it went to, `most` at the most, and not more than
    /// `most_packed` if they are packed. These are in `piece`.
    #[inline(always)]
    pub fn take_run(
        &mut self,
        most: usize,
        most_packed: usize,
        all: Ghost<Seq<u8>>,
    ) -> (run: RunPlace)
        requires
            old(self).is_in(all@),
            old(self).has_run(),
            0 < most_packed <= most,
        ensures
            run matches RunPlace::Packed { count, .. } ==> count <= most_packed,
            final(self).is_in(all@),
            final(self).width() == old(self).width(),
            final(self).piece == old(self).piece,
            ({
                let numbers = run.numbers(buffer_bytes(old(self).piece), old(self).width());
                &&& run.is_in(buffer_bytes(old(self).piece), old(self).width())
                &&& 0 < numbers.len() <= most
                &&& old(self).numbers_left(all@) == numbers + final(self).numbers_left(all@)
            }),
    {
        let run = self.reader.take_run(most, most_packed, Ghost(buffer_bytes(self.piece)));
        proof {
            let piece = buffer_bytes(self.piece);
            assert(old(self).numbers_left(all@) =~= run.numbers(piece, self.width())
                + self.numbers_left(all@));
        }
        run
    }

    /// Leaves out the next runs, as many as have `most` numbers together at the most. Returns how
    /// many numbers they have. This stops where a run is not completely in the piece.
    #[inline(always)]
    pub fn pass_runs(&mut self, most: usize, all: Ghost<Seq<u8>>) -> (count: usize)
        requires
            old(self).is_in(all@),
        ensures
            count <= most,
            final(self).is_in(all@),
            final(self).width() == old(self).width(),
            are_next_numbers(old(self).numbers_left(all@), final(self).numbers_left(all@), count),
    {
        let count = self.reader.pass_runs(&self.piece, most);
        proof {
            assert(old(self).numbers_left(all@).skip(count as int) =~= self.numbers_left(all@));
        }
        count
    }

    /// Leaves out the next `count` numbers. Fails if there are less.
    pub fn skip_numbers(&mut self, all: &SplitBytes, count: usize) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            old(self).is_in(all.bytes()),
        ensures
            final(self).width() == old(self).width(),
            result is Ok ==> {
                &&& final(self).is_in(all.bytes())
                &&& are_next_numbers(
                    old(self).numbers_left(all.bytes()),
                    final(self).numbers_left(all.bytes()),
                    count,
                )
            },
    {
        let ghost numbers = self.numbers_left(all.bytes());
        let mut done = 0;
        proof {
            assert(numbers.skip(0) =~= numbers);
        }
        while done < count
            invariant
                done <= count,
                self.is_in(all.bytes()),
                self.width() == old(self).width(),
                numbers == old(self).numbers_left(all.bytes()),
                are_next_numbers(numbers, self.numbers_left(all.bytes()), done),
            decreases count - done,
        {
            let ghost before = self.numbers_left(all.bytes());
            self.go_to_next_run(all)?;
            let ghost piece = buffer_bytes(self.piece);
            let most = count - done;
            let run = self.take_run(most, most, Ghost(all.bytes()));
            proof {
                let of_run = run.numbers(piece, self.width());
                next_numbers_of_run(
                    numbers,
                    before,
                    of_run,
                    self.numbers_left(all.bytes()),
                    done,
                );
            }
            done += run.count();
        }
        Ok(())
    }
}

/// The numbers from the run on that starts at `next` in a piece, which starts at `start`.
proof fn numbers_from_run_on(all: Seq<u8>, piece: Seq<u8>, start: nat, next: nat, width: nat)
    requires
        is_part_at(all, piece, start as int),
        next <= piece.len(),
    ensures
        numbers_in_runs(after(all, start + next), width) == numbers_in_runs(
            after(piece, next),
            width,
        ) + numbers_in_runs(
            after(all, start + next + end_of_runs(after(piece, next), width)),
            width,
        ),
{
    let rest = after(all, start + next);
    let rest_of_piece = after(piece, next);
    assert(rest.take(rest_of_piece.len() as int) =~= rest_of_piece);
    runs_are_in_first_bytes(rest, rest_of_piece, width);
    bytes_after_both(all, start + next, end_of_runs(rest_of_piece, width));
}

/// The bytes from `start` on that are in the same buffer, if the run that starts there does not go
/// on in the next one. Otherwise this is a copy of that run.
fn find_piece_with_run(all: &SplitBytes, start: usize, width: u32) -> (result: Result<
    Bytes,
    UnaryError,
>)
    requires
        start <= all.bytes().len(),
        width <= MAX_WIDTH,
    ensures
        result matches Ok(piece) ==> is_part_at(all.bytes(), buffer_bytes(piece), start as int),
{
    let Some((buffer, offset)) = all.find_buffer(start) else {
        return Err(create_error("a page has less positions than values"));
    };
    let in_buffer = buffer.len() - offset;
    let left = all.count_bytes()? - start;
    let start_of_run = all.get(
        start,
        if left < MOST_IN_HEADER {
            left
        } else {
            MOST_IN_HEADER
        },
    )?;
    let (header, header_len) = read_varint(&start_of_run)?;
    if header > u32::MAX as u64 {
        return Err(create_error("a run is longer than a page can be"));
    }
    let len_of_numbers = if header % 2 == 0 {
        (width as u64 + 7) / 8
    } else {
        let count = header / 2;
        proof {
            assert(count * width <= u32::MAX * MAX_WIDTH) by (nonlinear_arith)
                requires
                    count <= u32::MAX,
                    width <= MAX_WIDTH,
            ;
        }
        count * width as u64
    };
    let len_of_run = header_len + len_of_numbers as usize;
    let count = if len_of_run <= in_buffer {
        in_buffer
    } else if len_of_run + MORE_COPIED <= left {
        len_of_run + MORE_COPIED
    } else {
        left
    };
    all.get(start, count)
}

} // verus!
