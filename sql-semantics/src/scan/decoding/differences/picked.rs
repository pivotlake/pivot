//! Reads the numbers of selected rows. The differences that lead to those between them only have to
//! be added up, which takes less time than to find each number.

use super::groups::{MOST_BITS, add_up, add_up_groups, count_groups};
use super::{DifferenceReader, find_size_of_next};
#[cfg(verus_only)]
use super::{is_converted, is_size_of_next};
#[cfg(verus_only)]
use crate::facts::differences::{bits_of_signed, number_after, sums_are_equal};
#[cfg(verus_only)]
use crate::facts::packed_bits::number_at_bit;
#[cfg(verus_only)]
use crate::facts::row_bags::is_ascending;
use crate::scan::decoding::packed_numbers::{GROUP_LEN, read_long_group};
use crate::scan::decoding::pieces::{BytesToRead, Piece};
use crate::scan::delta_encoding::DeltaHeader;
#[cfg(verus_only)]
use crate::scan::delta_encoding::{delta_header, number_from_differences};
#[cfg(verus_only)]
use crate::scan::page_encoding::packed_number;
use dispatch::UnaryError;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

/// How many numbers are from that of the first row at `picked` to that of the one at `i`.
spec fn distance(picked: Seq<u32>, i: int) -> int {
    picked[i] - picked[0]
}

/// Whether the first `count` of `places` have what the numbers of their rows were converted to. The
/// first of these rows has the number at `first`.
#[verifier::prophetic]
spec fn are_converted_up_to<T, F: Fn(u64) -> T>(
    bytes: Seq<u8>,
    first: nat,
    picked: Seq<u32>,
    places: Seq<T>,
    count: int,
    size: u64,
    convert: F,
) -> bool {
    forall|i: int|
        0 <= i < count ==> is_converted(
            bytes,
            (first + distance(picked, i)) as nat,
            #[trigger] places[i],
            size,
            convert,
        )
}

/// After `read` of the rows, the next `more` have their numbers too, and the size got larger.
proof fn more_are_converted<T, F: Fn(u64) -> T>(
    bytes: Seq<u8>,
    first: nat,
    picked: Seq<u32>,
    before: Seq<T>,
    places: Seq<T>,
    read: int,
    more: int,
    size_before: u64,
    size: u64,
    convert: F,
)
    requires
        size_before <= size,
        are_converted_up_to(bytes, first, picked, before, read, size_before, convert),
        forall|i: int| 0 <= i < read ==> #[trigger] places[i] == before[i],
        forall|i: int|
            read <= i < read + more ==> is_converted(
                bytes,
                (first + distance(picked, i)) as nat,
                #[trigger] places[i],
                size,
                convert,
            ),
    ensures
        are_converted_up_to(bytes, first, picked, places, read + more, size, convert),
{
    assert forall|i: int| 0 <= i < read + more implies is_converted(
        bytes,
        (first + distance(picked, i)) as nat,
        #[trigger] places[i],
        size,
        convert,
    ) by {
        if i < read {
            assert(places[i] == before[i]);
        }
    }
}

impl DifferenceReader {
    /// Reads the numbers for the rows at `picked`, where the first of them has the next number, and
    /// writes what `convert` makes of them. Returns a size that all of them are within. Fails if
    /// the page has less.
    pub fn read_picked<T: Copy, F: Fn(u64) -> T>(
        &mut self,
        bytes: BytesToRead<'_>,
        picked: &[u32],
        places: &mut [T],
        convert: F,
        first: Ghost<nat>,
    ) -> (result: Result<u64, UnaryError>)
        requires
            old(self).is_in(bytes.bytes(), first@),
            0 < picked.len() == old(places).len(),
            is_ascending(picked@),
            forall|number: u64| #[trigger] convert.requires((number,)),
        ensures
            final(places).len() == old(places).len(),
            result matches Ok(size) ==> {
                &&& final(self).is_in(
                    bytes.bytes(),
                    (first@ + (picked[picked.len() - 1] - picked[0]) + 1) as nat,
                )
                &&& forall|i: int|
                    0 <= i < final(places).len() ==> is_converted(
                        bytes.bytes(),
                        (first@ + (picked[i] - picked[0])) as nat,
                        #[trigger] final(places)[i],
                        size,
                        convert,
                    )
            },
    {
        let ghost all = bytes.bytes();
        let count = picked.len();
        let first_row = picked[0];
        let mut piece = Piece::create_empty();
        let mut size = 0;
        let mut read = 0;
        // How many numbers were read or left out.
        let mut done: usize = 0;
        while read < count
            invariant
                all == bytes.bytes(),
                piece.is_of(all),
                is_ascending(picked@),
                first_row == picked[0],
                read <= count == picked.len() == places.len() == old(places).len(),
                self.is_in(all, (first@ + done) as nat),
                forall|number: u64| #[trigger] convert.requires((number,)),
                read < count ==> done <= distance(picked@, read as int),
                read == count ==> done == distance(picked@, count - 1) + 1,
                are_converted_up_to(all, first@, picked@, places@, read as int, size, convert),
            decreases
                    count - read,
                    picked[read as int] - first_row - done,
                    if self.has_kept() {
                        0int
                    } else {
                        1
                    },
        {
            let ahead = (picked[read] - first_row) as usize - done;
            let at = Ghost((first@ + done) as nat);
            let ghost before = places@;
            let ghost size_before = size;
            let (_, rest) = places.split_at_mut(read);
            let next = slice_subrange(picked, read, count);
            let (more, size_here, passed) = self.pick_next(
                bytes,
                &mut piece,
                ahead,
                next,
                rest,
                &convert,
                at,
            )?;
            done += passed;
            size = if size_here > size {
                size_here
            } else {
                size
            };
            proof {
                assert forall|i: int| read <= i < read + more implies is_converted(
                    all,
                    (first@ + distance(picked@, i)) as nat,
                    #[trigger] places[i],
                    size,
                    convert,
                ) by {
                    assert(places[i] == rest[i - read]);
                    assert(next[i - read] == picked[i]);
                }
                more_are_converted(
                    all,
                    first@,
                    picked@,
                    before,
                    places@,
                    read as int,
                    more as int,
                    size_before,
                    size,
                    convert,
                );
            }
            read += more;
        }
        Ok(size)
    }

    /// Reads some of the numbers for the rows at `picked`. The first of them comes after `ahead`
    /// others. Returns how many it read, a size that these are within, and how many numbers it went
    /// on by. If it did not go on, some numbers are kept that were not before.
    #[inline(always)]
    fn pick_next<'a, T: Copy, F: Fn(u64) -> T>(
        &mut self,
        bytes: BytesToRead<'a>,
        piece: &mut Piece<'a>,
        ahead: usize,
        picked: &[u32],
        places: &mut [T],
        convert: &F,
        first: Ghost<nat>,
    ) -> (result: Result<(usize, u64, usize), UnaryError>)
        requires
            old(piece).is_of(bytes.bytes()),
            old(self).is_in(bytes.bytes(), first@),
            ahead <= u32::MAX,
            0 < picked.len() == old(places).len(),
            is_ascending(picked@),
            forall|number: u64| #[trigger] convert.requires((number,)),
        ensures
            final(places).len() == old(places).len(),
            result matches Ok((count, size, passed)) ==> {
                &&& final(piece).is_of(bytes.bytes())
                &&& final(self).is_in(bytes.bytes(), (first@ + passed) as nat)
                &&& passed == 0 ==> final(self).has_kept() && !old(self).has_kept()
                &&& have_passed(picked@, ahead, count, passed)
                &&& forall|i: int|
                    0 <= i < count ==> is_converted(
                        bytes.bytes(),
                        (first@ + place_of(picked@, ahead, i)) as nat,
                        #[trigger] final(places)[i],
                        size,
                        *convert,
                    )
            },
    {
        let kept_count = self.kept_end - self.kept_start;
        if kept_count == 0 {
            return self.pick_from_part(bytes, piece, ahead, picked, places, convert, first);
        }
        if kept_count <= ahead {
            self.leave_out_kept(Ghost(bytes.bytes()), kept_count, first);
            return Ok((0, 0, kept_count));
        }
        let number = self.kept[self.kept_start + ahead];
        places[0] = convert(number);
        self.leave_out_kept(Ghost(bytes.bytes()), ahead + 1, first);
        Ok((1, self.kept_size, ahead + 1))
    }

    /// Reads the numbers for the rows at `picked` that are in whole groups of the next part, and
    /// leaves out the others in these. The first of them comes after `ahead` others. Returns how
    /// many it read, a size that these are within, and how many numbers it went on by. If it did
    /// not go on, some numbers are kept.
    fn pick_from_part<'a, T: Copy, F: Fn(u64) -> T>(
        &mut self,
        bytes: BytesToRead<'a>,
        piece: &mut Piece<'a>,
        ahead: usize,
        picked: &[u32],
        places: &mut [T],
        convert: &F,
        first: Ghost<nat>,
    ) -> (result: Result<(usize, u64, usize), UnaryError>)
        requires
            old(piece).is_of(bytes.bytes()),
            old(self).is_in(bytes.bytes(), first@),
            !old(self).has_kept(),
            ahead <= u32::MAX,
            0 < picked.len() == old(places).len(),
            is_ascending(picked@),
            forall|number: u64| #[trigger] convert.requires((number,)),
        ensures
            final(places).len() == old(places).len(),
            result matches Ok((count, size, passed)) ==> {
                &&& final(piece).is_of(bytes.bytes())
                &&& final(self).is_in(bytes.bytes(), (first@ + passed) as nat)
                &&& passed == 0 ==> final(self).has_kept()
                &&& have_passed(picked@, ahead, count, passed)
                &&& forall|i: int|
                    0 <= i < count ==> is_converted(
                        bytes.bytes(),
                        (first@ + place_of(picked@, ahead, i)) as nat,
                        #[trigger] final(places)[i],
                        size,
                        *convert,
                    )
            },
    {
        let ghost all = bytes.bytes();
        let header = Ghost(delta_header(all)->0);
        let here = self.go_to_next_part(bytes, piece, header)?;
        let part = piece.get_from(self.part_start, Ghost(all));
        let first_group = self.unpacked / GROUP_LEN;
        let most = count_groups(part, self.width, first_group, here / GROUP_LEN);
        if ahead >= GROUP_LEN * most {
            return Ok((0, 0, self.skip_in_part(Ghost(all), part, here, ahead, header, first)));
        }
        let ghost before = *self;
        let ghost most_numbers = (GROUP_LEN * most) as nat;
        let ghost differences = self.differences@ + self.differences_here(all, most_numbers);
        proof {
            let width = self.width;
            assert(most > 0);
            assert((first_group + most) * width <= part.len()) by {
                if width == 0 {
                    assert((first_group + most) * width == 0) by (nonlinear_arith)
                        requires
                            width == 0,
                    ;
                }
            }
            assert((self.unpacked + most_numbers) * width == 8 * ((first_group + most) * width))
                by (nonlinear_arith)
                requires
                    self.unpacked + most_numbers == 8 * (first_group + most),
            ;
            self.has_differences_of_part(all, part@, most_numbers);
        }
        let found = pick_from_groups_of(
            self.width,
            part,
            first_group,
            most,
            self.smallest,
            self.last,
            ahead,
            picked,
            places,
            convert,
            Ghost(header@.first_number),
            Ghost(differences),
            Ghost(self.differences@.len()),
        );
        let count = GROUP_LEN * found.group_count;
        let size = find_size_of_next(self.last, self.smallest, self.width, count);
        proof {
            before.has_same_first_numbers(all, header@, count as nat, most_numbers);
            before.has_picked(all, header@, found, picked@, ahead, most, places@, size, *convert);
        }
        let passed = if found.count < picked.len() {
            self.go_on_by(Ghost(all), found.last, count, header, first);
            count
        } else {
            let last_place = ahead + (picked[found.count - 1] - picked[0]) as usize;
            self.keep_last_group(Ghost(all), header, &found, last_place, size, first);
            last_place + 1
        };
        Ok((found.count, size, passed))
    }

    /// Goes on to the number after the one at `last_place` of the next ones, which is in the last
    /// group that `found` was read from. All numbers of these groups are within `size`.
    fn keep_last_group(
        &mut self,
        bytes: Ghost<Seq<u8>>,
        header: Ghost<DeltaHeader>,
        found: &PickedNumbers,
        last_place: usize,
        size: u64,
        first: Ghost<nat>,
    )
        requires
            delta_header(bytes@) == Some(header@),
            old(self).is_valid(bytes@, header@, 1),
            first@ + old(self).left == header@.count,
            0 < found.group_count,
            last_place as int / GROUP_LEN as int == found.group_count - 1,
            GROUP_LEN * found.group_count <= old(self).left,
            GROUP_LEN * found.group_count <= old(self).part_len - old(self).unpacked,
            are_numbers_of_group(
                found.numbers,
                header@.first_number,
                old(self).differences@ + old(self).differences_here(
                    bytes@,
                    (GROUP_LEN * found.group_count) as nat,
                ),
                (old(self).differences@.len() + GROUP_LEN * (found.group_count - 1)) as nat,
            ),
            is_size_of_next(
                old(self).last,
                old(self).smallest,
                old(self).width,
                (GROUP_LEN * found.group_count) as nat,
                size,
            ),
        ensures
            final(self).is_in(bytes@, (first@ + last_place + 1) as nat),
    {
        let count = GROUP_LEN * found.group_count;
        let ghost before = *self;
        self.last = found.numbers[GROUP_LEN - 1];
        self.unpacked += count;
        self.left -= count;
        self.kept = found.numbers;
        self.kept_start = last_place % GROUP_LEN + 1;
        self.kept_end = GROUP_LEN;
        self.kept_size = size;
        self.differences =
        Ghost(before.differences@ + before.differences_here(bytes@, count as nat));
        proof {
            self.has_last_kept(before, bytes@, header@, count as nat);
        }
    }

    /// The next `count` numbers don't depend on how many differences after them are looked at.
    proof fn has_same_first_numbers(
        self,
        bytes: Seq<u8>,
        header: DeltaHeader,
        count: nat,
        most: nat,
    )
        requires
            count <= most,
        ensures
            forall|i: nat|
                i <= self.differences@.len() + count ==> #[trigger] number_after(
                    header.first_number,
                    self.differences@ + self.differences_here(bytes, most),
                    i,
                ) == number_after(
                    header.first_number,
                    self.differences@ + self.differences_here(bytes, count),
                    i,
                ),
    {
        let more = self.differences@ + self.differences_here(bytes, most);
        let less = self.differences@ + self.differences_here(bytes, count);
        assert forall|i: nat| i <= self.differences@.len() + count implies #[trigger] number_after(
            header.first_number,
            more,
            i,
        ) == number_after(header.first_number, less, i) by {
            sums_are_equal(more, less, i);
        }
    }

    /// The `places` have what the numbers of the rows that were found in the next `most` groups
    /// were converted to.
    proof fn has_picked<T, F: Fn(u64) -> T>(
        self,
        bytes: Seq<u8>,
        header: DeltaHeader,
        found: PickedNumbers,
        picked: Seq<u32>,
        ahead: usize,
        most: usize,
        places: Seq<T>,
        size: u64,
        convert: F,
    )
        requires
            delta_header(bytes) == Some(header),
            self.is_valid(bytes, header, 1),
            is_ascending(picked),
            found.count <= picked.len(),
            found.count <= places.len(),
            0 < found.group_count <= most,
            found.count > 0 ==> place_of(picked, ahead, found.count - 1) < GROUP_LEN
                * found.group_count,
            GROUP_LEN * most <= self.left,
            GROUP_LEN * most <= self.part_len - self.unpacked,
            is_size_of_next(
                self.last,
                self.smallest,
                self.width,
                (GROUP_LEN * found.group_count) as nat,
                size,
            ),
            forall|i: int|
                0 <= i < found.count ==> convert.ensures(
                    (number_after(
                        header.first_number,
                        self.differences@ + self.differences_here(bytes, (GROUP_LEN * most) as nat),
                        (self.differences@.len() + place_of(picked, ahead, i) + 1) as nat,
                    ),),
                    #[trigger] places[i],
                ),
        ensures
            forall|i: int|
                0 <= i < found.count ==> is_converted(
                    bytes,
                    (self.differences@.len() + 1 + place_of(picked, ahead, i)) as nat,
                    #[trigger] places[i],
                    size,
                    convert,
                ),
    {
        let count = (GROUP_LEN * found.group_count) as nat;
        self.has_same_first_numbers(bytes, header, count, (GROUP_LEN * most) as nat);
        assert forall|i: int| 0 <= i < found.count implies is_converted(
            bytes,
            (self.differences@.len() + 1 + place_of(picked, ahead, i)) as nat,
            #[trigger] places[i],
            size,
            convert,
        ) by {
            let place = place_of(picked, ahead, i) as nat;
            if i < found.count - 1 {
                assert(picked[i] < picked[found.count - 1]);
            }
            if 0 < i {
                assert(picked[0] < picked[i]);
            }
            assert(place < count);
            self.is_next_converted(bytes, header, count, place, places[i], size, convert);
        }
    }
}

/// Where in a part the number of the row at `i` is, if the first one comes after `ahead` others.
spec fn place_of(picked: Seq<u32>, ahead: usize, i: int) -> int {
    ahead + distance(picked, i)
}

/// Whether the numbers of the first `count` rows at `picked` are among the next `passed` numbers,
/// and those of the other rows are not. After the last row, there are no more of these numbers.
spec fn have_passed(picked: Seq<u32>, ahead: usize, count: usize, passed: usize) -> bool {
    &&& count <= picked.len()
    &&& count > 0 ==> place_of(picked, ahead, count - 1) < passed
    &&& if count < picked.len() {
        passed <= place_of(picked, ahead, count as int)
    } else {
        passed == place_of(picked, ahead, count - 1) + 1
    }
}

/// What was read from the groups of a part.
struct PickedNumbers {
    /// How many rows these are.
    count: usize,
    /// How many groups were read or left out. These are all if there are more rows to read, and
    /// otherwise those up to the one with the last row.
    group_count: usize,
    /// The last number of these groups.
    last: u64,
    /// All numbers of the last group that was read.
    numbers: [u64; GROUP_LEN],
}

impl PickedNumbers {
    /// Whether they are from the next `most` groups after the first `start` differences.
    spec fn are_from(
        &self,
        picked: Seq<u32>,
        ahead: usize,
        most: usize,
        first_number: int,
        all: Seq<int>,
        start: nat,
    ) -> bool {
        &&& self.count <= picked.len()
        &&& self.group_count <= most
        &&& self.last == number_after(
            first_number,
            all,
            (start + GROUP_LEN * self.group_count) as nat,
        )
        &&& self.count > 0 ==> place_of(picked, ahead, self.count - 1) < GROUP_LEN
            * self.group_count
        &&& if self.count < picked.len() {
            &&& self.group_count == most
            &&& GROUP_LEN * most <= place_of(picked, ahead, self.count as int)
        } else {
            self.has_last_group(picked, ahead, first_number, all, start)
        }
    }

    /// Whether the last row that was read is in the last of the groups, whose `numbers` these are.
    spec fn has_last_group(
        &self,
        picked: Seq<u32>,
        ahead: usize,
        first_number: int,
        all: Seq<int>,
        start: nat,
    ) -> bool {
        &&& 0 < self.count
        &&& 0 < self.group_count
        &&& place_of(picked, ahead, self.count - 1) / GROUP_LEN as int == self.group_count - 1
        &&& are_numbers_of_group(
            self.numbers,
            first_number,
            all,
            (start + GROUP_LEN * (self.group_count - 1)) as nat,
        )
    }
}

/// Whether these are the next numbers after the first `start` differences.
spec fn are_numbers_of_group(
    numbers: [u64; GROUP_LEN],
    first_number: int,
    all: Seq<int>,
    start: nat,
) -> bool {
    forall|i: int|
        0 <= i < GROUP_LEN ==> #[trigger] numbers[i] == number_after(
            first_number,
            all,
            (start + i + 1) as nat,
        )
}

/// Reads the numbers for those rows at `picked` that are in the next `group_count` groups, and
/// leaves out the others in these. The first of the rows comes after `ahead` others. `all` are the
/// differences of the page, where those of the groups start at `start`.
fn pick_from_groups<const WIDTH: u32, T: Copy, F: Fn(u64) -> T>(
    part: &[u8],
    first_group: usize,
    group_count: usize,
    smallest: i64,
    last: u64,
    ahead: usize,
    picked: &[u32],
    places: &mut [T],
    convert: &F,
    first_number: Ghost<int>,
    all: Ghost<Seq<int>>,
    start: Ghost<nat>,
) -> (found: PickedNumbers)
    requires
        WIDTH <= 64,
        first_group + group_count <= u32::MAX,
        WIDTH == 0 || (first_group + group_count) * WIDTH + 8 <= part.len(),
        start@ + GROUP_LEN * group_count <= all@.len(),
        last == number_after(first_number@, all@, start@),
        forall|i: int|
            0 <= i < GROUP_LEN * group_count ==> #[trigger] all@[start@ + i] == smallest
                + packed_number(part@, WIDTH as nat, GROUP_LEN * first_group + i),
        forall|number: u64| #[trigger] convert.requires((number,)),
        0 < picked.len() == old(places).len(),
        is_ascending(picked@),
        0 < group_count,
        ahead <= u32::MAX,
    ensures
        final(places).len() == old(places).len(),
        found.are_from(picked@, ahead, group_count, first_number@, all@, start@),
        forall|i: int|
            0 <= i < found.count ==> convert.ensures(
                (number_after(
                    first_number@,
                    all@,
                    (start@ + place_of(picked@, ahead, i) + 1) as nat,
                ),),
                #[trigger] final(places)[i],
            ),
{
    let first_row = picked[0];
    let mut found = PickedNumbers { count: 0, group_count: 0, last, numbers: [0;GROUP_LEN] };
    while found.count < picked.len() && ahead + ((picked[found.count] - first_row) as usize)
        < GROUP_LEN * group_count
        invariant
            WIDTH <= 64,
            first_group + group_count <= u32::MAX,
            WIDTH == 0 || (first_group + group_count) * WIDTH + 8 <= part.len(),
            start@ + GROUP_LEN * group_count <= all@.len(),
            are_differences_of::<WIDTH>(part@, first_group, group_count, smallest, all@, start@),
            forall|number: u64| #[trigger] convert.requires((number,)),
            0 < picked.len() == places.len() == old(places).len(),
            is_ascending(picked@),
            first_row == picked[0],
            ahead <= u32::MAX,
            found.count <= picked.len(),
            found.group_count <= group_count,
            found.last == number_after(
                first_number@,
                all@,
                (start@ + GROUP_LEN * found.group_count) as nat,
            ),
            found.count == 0 ==> found.group_count == 0,
            found.count > 0 ==> found.has_last_group(
                picked@,
                ahead,
                first_number@,
                all@,
                start@,
            ),
            found.count < picked.len() ==> GROUP_LEN * found.group_count <= place_of(
                picked@,
                ahead,
                found.count as int,
            ),
            forall|i: int|
                0 <= i < found.count ==> convert.ensures(
                    (number_after(
                        first_number@,
                        all@,
                        (start@ + place_of(picked@, ahead, i) + 1) as nat,
                    ),),
                    #[trigger] places[i],
                ),
        decreases picked.len() - found.count,
    {
        let group = (ahead + (picked[found.count] - first_row) as usize) / GROUP_LEN;
        proof {
            later_groups_have_differences::<WIDTH>(
                part@,
                first_group,
                group_count,
                found.group_count,
                smallest,
                all@,
                start@,
            );
            assert((first_group + group + 1) * WIDTH <= (first_group + group_count) * WIDTH)
                by (nonlinear_arith)
                requires
                    group + 1 <= group_count,
            ;
        }
        found.numbers =
        read_group_after::<WIDTH>(
            part,
            first_group + found.group_count,
            group - found.group_count,
            smallest,
            found.last,
            first_number,
            all,
            Ghost((start@ + GROUP_LEN * found.group_count) as nat),
        );
        found.last = found.numbers[GROUP_LEN - 1];
        found.group_count = group + 1;
        found.count =
        pick_from_group(
            &found.numbers,
            group,
            ahead,
            picked,
            found.count,
            places,
            convert,
            first_number,
            all,
            start,
        );
    }
    if found.count < picked.len() && found.group_count < group_count {
        proof {
            later_groups_have_differences::<WIDTH>(
                part@,
                first_group,
                group_count,
                found.group_count,
                smallest,
                all@,
                start@,
            );
        }
        found.last =
        add_up_groups::<WIDTH>(
            part,
            first_group + found.group_count,
            group_count - found.group_count,
            smallest,
            found.last,
            first_number,
            all,
            Ghost((start@ + GROUP_LEN * found.group_count) as nat),
        );
        found.group_count = group_count;
    }
    found
}

/// Whether the differences from `start` on are those that the numbers of `group_count` groups lead
/// to, from the one at `first_group` on.
spec fn are_differences_of<const WIDTH: u32>(
    part: Seq<u8>,
    first_group: usize,
    group_count: usize,
    smallest: i64,
    all: Seq<int>,
    start: nat,
) -> bool {
    forall|i: int|
        0 <= i < GROUP_LEN * group_count ==> #[trigger] all[start + i] == smallest + packed_number(
            part,
            WIDTH as nat,
            GROUP_LEN * first_group + i,
        )
}

proof fn later_groups_have_differences<const WIDTH: u32>(
    part: Seq<u8>,
    first_group: usize,
    group_count: usize,
    left_out: usize,
    smallest: i64,
    all: Seq<int>,
    start: nat,
)
    requires
        left_out <= group_count,
        are_differences_of::<WIDTH>(part, first_group, group_count, smallest, all, start),
    ensures
        forall|i: int|
            0 <= i < GROUP_LEN * (group_count - left_out) ==> #[trigger] all[(start + GROUP_LEN
                * left_out) as nat + i] == smallest + packed_number(
                part,
                WIDTH as nat,
                GROUP_LEN * (first_group + left_out) + i,
            ),
{
    let done = GROUP_LEN * left_out;
    assert forall|i: int| 0 <= i < GROUP_LEN * (group_count - left_out) implies #[trigger] all[(
    start + done) as nat + i] == smallest + packed_number(
        part,
        WIDTH as nat,
        GROUP_LEN * (first_group + left_out) + i,
    ) by {
        assert(all[start + (done + i)] == smallest + packed_number(
            part,
            WIDTH as nat,
            GROUP_LEN * first_group + (done + i),
        ));
    }
}

/// Leaves out `left_out` groups, from the one at `first_group` on, and returns the numbers of the
/// one after them. `last` is the number before the first of these groups.
#[inline(always)]
fn read_group_after<const WIDTH: u32>(
    part: &[u8],
    first_group: usize,
    left_out: usize,
    smallest: i64,
    last: u64,
    first_number: Ghost<int>,
    all: Ghost<Seq<int>>,
    start: Ghost<nat>,
) -> (numbers: [u64; GROUP_LEN])
    requires
        WIDTH <= 64,
        first_group + left_out + 1 <= u32::MAX,
        WIDTH == 0 || (first_group + left_out + 1) * WIDTH + 8 <= part.len(),
        start@ + GROUP_LEN * (left_out + 1) <= all@.len(),
        last == number_after(first_number@, all@, start@),
        forall|i: int|
            0 <= i < GROUP_LEN * (left_out + 1) ==> #[trigger] all@[start@ + i] == smallest
                + packed_number(part@, WIDTH as nat, GROUP_LEN * first_group + i),
    ensures
        are_numbers_of_group(
            numbers,
            first_number@,
            all@,
            (start@ + GROUP_LEN * left_out) as nat,
        ),
{
    let ghost group_start = (start@ + GROUP_LEN * left_out) as nat;
    proof {
        assert((first_group + left_out) * WIDTH + WIDTH == (first_group + left_out + 1) * WIDTH)
            by (nonlinear_arith);
        assert((first_group + left_out + 1) * WIDTH <= u32::MAX * 64) by (nonlinear_arith)
            requires
                first_group + left_out + 1 <= u32::MAX,
                WIDTH <= 64,
        ;
    }
    let last = if left_out > 0 {
        add_up_groups::<WIDTH>(
            part,
            first_group,
            left_out,
            smallest,
            last,
            first_number,
            all,
            start,
        )
    } else {
        last
    };
    let first_byte = (first_group + left_out) * WIDTH as usize;
    let packed = read_long_group::<WIDTH>(part, first_byte);
    proof {
        bits_of_signed(smallest);
        assert forall|i: int| 0 <= i < GROUP_LEN implies all@[group_start + i] == smallest
            + #[trigger] packed[i] by {
            let in_part = GROUP_LEN * first_group + (GROUP_LEN * left_out + i);
            assert(all@[start@ + (GROUP_LEN * left_out + i)] == smallest + packed_number(
                part@,
                WIDTH as nat,
                in_part,
            ));
            assert(in_part * WIDTH == 8 * first_byte + i * WIDTH) by (nonlinear_arith)
                requires
                    in_part == 8 * (first_group + left_out) + i,
                    first_byte == (first_group + left_out) * WIDTH,
            ;
            assert(packed[i] == number_at_bit(part@, (in_part * WIDTH) as nat, WIDTH as nat));
        }
    }
    add_up(
        last,
        smallest as u64,
        packed,
        first_number,
        all,
        Ghost(group_start),
        Ghost(smallest),
    )
}

/// Writes what `convert` makes of the `numbers` of a group to the places of the rows from the one
/// at `first` on that are in it. At least this one is. Returns how many rows have their number
/// then.
#[inline(always)]
fn pick_from_group<T: Copy, F: Fn(u64) -> T>(
    numbers: &[u64; GROUP_LEN],
    group: usize,
    ahead: usize,
    picked: &[u32],
    first: usize,
    places: &mut [T],
    convert: &F,
    first_number: Ghost<int>,
    all: Ghost<Seq<int>>,
    start: Ghost<nat>,
) -> (count: usize)
    requires
        first < picked.len() == old(places).len(),
        is_ascending(picked@),
        ahead <= GROUP_LEN * u32::MAX,
        place_of(picked@, ahead, first as int) / GROUP_LEN as int == group,
        are_numbers_of_group(
            *numbers,
            first_number@,
            all@,
            (start@ + GROUP_LEN * group) as nat,
        ),
        forall|number: u64| #[trigger] convert.requires((number,)),
    ensures
        final(places).len() == old(places).len(),
        first < count <= picked.len(),
        place_of(picked@, ahead, count - 1) / GROUP_LEN as int == group,
        count < picked.len() ==> GROUP_LEN * (group + 1) <= place_of(picked@, ahead, count as int),
        forall|i: int| 0 <= i < first ==> #[trigger] final(places)[i] == old(places)[i],
        forall|i: int|
            first <= i < count ==> convert.ensures(
                (number_after(
                    first_number@,
                    all@,
                    (start@ + place_of(picked@, ahead, i) + 1) as nat,
                ),),
                #[trigger] final(places)[i],
            ),
{
    let first_row = picked[0];
    let mut i = first;
    let mut place = ahead + (picked[i] - first_row) as usize;
    loop
        invariant
            first <= i < picked.len() == places.len() == old(places).len(),
            is_ascending(picked@),
            first_row == picked[0],
            ahead <= GROUP_LEN * u32::MAX,
            place == place_of(picked@, ahead, i as int),
            place as int / GROUP_LEN as int == group,
            are_numbers_of_group(
                *numbers,
                first_number@,
                all@,
                (start@ + GROUP_LEN * group) as nat,
            ),
            forall|number: u64| #[trigger] convert.requires((number,)),
            forall|k: int| 0 <= k < first ==> #[trigger] places[k] == old(places)[k],
            forall|k: int|
                first <= k < i ==> convert.ensures(
                    (number_after(
                        first_number@,
                        all@,
                        (start@ + place_of(picked@, ahead, k) + 1) as nat,
                    ),),
                    #[trigger] places[k],
                ),
        decreases picked.len() - i,
    {
        places[i] = convert(numbers[place % GROUP_LEN]);
        proof {
            let in_group = place as int % GROUP_LEN as int;
            assert(start@ + GROUP_LEN * group + in_group + 1 == start@ + place + 1);
        }
        i += 1;
        if i == picked.len() {
            return i;
        }
        place = ahead + (picked[i] - first_row) as usize;
        proof {
            assert(picked[i - 1] < picked[i as int]);
        }
        if place / GROUP_LEN != group {
            return i;
        }
    }
}

} // verus!

macro_rules! pick_with_constant_width {
    ($($width:literal)+) => {
        verus! {

        /// `pick_from_groups` for a width that is only known while the query runs.
        fn pick_from_groups_of<T: Copy, F: Fn(u64) -> T>(
            width: u32,
            part: &[u8],
            first_group: usize,
            group_count: usize,
            smallest: i64,
            last: u64,
            ahead: usize,
            picked: &[u32],
            places: &mut [T],
            convert: &F,
            first_number: Ghost<int>,
            all: Ghost<Seq<int>>,
            start: Ghost<nat>,
        ) -> (found: PickedNumbers)
            requires
                width <= 64,
                first_group + group_count <= u32::MAX,
                width == 0 || (first_group + group_count) * width + 8 <= part.len(),
                start@ + GROUP_LEN * group_count <= all@.len(),
                last == number_after(first_number@, all@, start@),
                forall|i: int|
                    0 <= i < GROUP_LEN * group_count ==> #[trigger] all@[start@ + i] == smallest
                        + packed_number(part@, width as nat, GROUP_LEN * first_group + i),
                forall|number: u64| #[trigger] convert.requires((number,)),
                0 < picked.len() == old(places).len(),
                is_ascending(picked@),
                0 < group_count,
                ahead <= u32::MAX,
            ensures
                final(places).len() == old(places).len(),
                found.are_from(picked@, ahead, group_count, first_number@, all@, start@),
                forall|i: int|
                    0 <= i < found.count ==> convert.ensures(
                        (number_after(
                            first_number@,
                            all@,
                            (start@ + place_of(picked@, ahead, i) + 1) as nat,
                        ),),
                        #[trigger] final(places)[i],
                    ),
        {
            match width {
                $($width => pick_from_groups::<$width, T, F>(
                    part,
                    first_group,
                    group_count,
                    smallest,
                    last,
                    ahead,
                    picked,
                    places,
                    convert,
                    first_number,
                    all,
                    start,
                ),)+
                _ => pick_from_groups::<MOST_BITS, T, F>(
                    part,
                    first_group,
                    group_count,
                    smallest,
                    last,
                    ahead,
                    picked,
                    places,
                    convert,
                    first_number,
                    all,
                    start,
                ),
            }
        }

        } // verus!
    };
}

pick_with_constant_width! {
    0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32
    33 34 35 36 37 38 39 40 41 42 43 44 45 46 47 48 49 50 51 52 53 54 55 56 57 58 59 60 61 62 63
}
