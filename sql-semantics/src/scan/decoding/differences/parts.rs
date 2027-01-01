//! Unpacks whole parts of a block, one after the other. Most numbers of a page are read this way if
//! all rows are needed.

use super::groups::read_groups_of;
#[cfg(verus_only)]
use super::is_converted;
use super::{DifferenceReader, find_size_of_next};
#[cfg(verus_only)]
use crate::facts::differences::bytes_after_both;
use crate::scan::decoding::packed_numbers::GROUP_LEN;
use crate::scan::decoding::pieces::{BytesToRead, Piece};
#[cfg(verus_only)]
use crate::scan::decoding::split_bytes::is_part_at;
#[cfg(verus_only)]
use crate::scan::delta_encoding::{DeltaHeader, delta_header, smaller_of};
use dispatch::UnaryError;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

impl DifferenceReader {
    /// The state at the start of the next part of the block, which has `width` bits for each
    /// difference.
    pub(super) open(super) spec fn at_next_part(self, width: u32) -> Self {
        DifferenceReader {
            part_start: self.part_end() as usize,
            width,
            unpacked: 0,
            widths_start: (self.widths_start + 1) as usize,
            parts_left: (self.parts_left - 1) as usize,
            ..self
        }
    }

    /// That state is valid if the page has all differences of the part that are needed.
    pub(super) proof fn is_valid_at_next_part(self, bytes: Seq<u8>, header: DeltaHeader, width: u32)
        requires
            self.is_valid(bytes, header, 1),
            self.left > 0,
            self.unpacked == self.part_len,
            self.parts_left > 0,
            width <= 64,
            width == bytes[self.widths_start as int],
            self.part_end() <= bytes.len() <= usize::MAX,
            smaller_of(self.part_len as nat, self.left as nat) * width <= 8 * (bytes.len()
                - self.part_end()),
        ensures
            self.at_next_part(width).is_valid(bytes, header, 1),
    {
        let next = self.at_next_part(width);
        let part_len = self.part_len as nat;
        let end = self.part_end();
        bytes_after_both(bytes, end, part_len * width as nat / 8);
        assert(self.widths(bytes).drop_first() =~= next.widths(bytes));
        assert(self.widths(bytes)[0] == width);
        assert forall|count: nat| 1 <= count <= next.left implies #[trigger] next.can_go_on(
            bytes,
            header,
            count,
        ) by {
            assert(self.can_go_on(bytes, header, count));
            let here = smaller_of(part_len, count);
            assert(here * width <= smaller_of(part_len, next.left as nat) * width)
                by (nonlinear_arith)
                requires
                    here <= smaller_of(part_len, next.left as nat),
            ;
            if let Some((later, _)) = next.later_differences(bytes, count) {
                let (all, _) = self.later_differences(bytes, count)->0;
                assert(all =~= later);
            }
        }
    }

    /// The state after all differences of the next part were unpacked, which lead to `last`.
    spec fn after_next_part(self, bytes: Seq<u8>, width: u32, last: u64) -> Self {
        let next = self.at_next_part(width);
        DifferenceReader {
            left: (self.left - self.part_len) as usize,
            unpacked: self.part_len,
            last,
            differences: Ghost(
                self.differences@ + next.differences_here(bytes, self.part_len as nat),
            ),
            ..next
        }
    }

    /// Unpacks the next parts of the block, as far as `places` have room for all numbers of a part
    /// and `piece` has its bytes. Returns how many numbers these are, and a size that they are
    /// within.
    #[inline(always)]
    pub(super) fn unpack_parts<T: Copy, F: Fn(u64) -> T>(
        &mut self,
        bytes: BytesToRead<'_>,
        piece: &Piece<'_>,
        places: &mut [T],
        convert: &F,
        first: Ghost<nat>,
    ) -> (result: Result<(usize, u64), UnaryError>)
        requires
            piece.is_of(bytes.bytes()),
            old(self).is_in(bytes.bytes(), first@),
            !old(self).has_kept(),
            old(self).unpacked == old(self).part_len,
            forall|number: u64| #[trigger] convert.requires((number,)),
        ensures
            final(places).len() == old(places).len(),
            result matches Ok((count, size)) ==> {
                &&& count <= final(places).len()
                &&& !final(self).has_kept()
                &&& final(self).is_in(bytes.bytes(), (first@ + count) as nat)
                &&& final(self).numbers_left() + count == old(self).numbers_left()
                &&& forall|i: int|
                    0 <= i < count ==> is_converted(
                        bytes.bytes(),
                        (first@ + i) as nat,
                        #[trigger] final(places)[i],
                        size,
                        *convert,
                    )
            },
    {
        let ghost all = bytes.bytes();
        let header = Ghost(delta_header(all)->0);
        let byte_count = bytes.count_bytes()?;
        let end = self.find_part_end(bytes, header)?;
        let widths = piece.get_some_from(self.widths_start, Ghost(all));
        let parts = piece.get_some_from(end, Ghost(all));
        let most_parts = if widths.len() < self.parts_left {
            widths.len()
        } else {
            self.parts_left
        };
        let most = if self.left < places.len() {
            self.left
        } else {
            places.len()
        };
        let part_len = self.part_len;
        let group_count = part_len / GROUP_LEN;
        let smallest = self.smallest;
        let mut last = self.last;
        let mut width = self.width;
        let mut size = 0;
        // Where the last part that was unpacked starts in `parts`, and the one after it.
        let mut part_start = 0;
        let mut next_start = 0;
        let mut part_count = 0;
        let mut done = 0;
        let ghost mut now = *self;
        while part_count < most_parts && part_len <= most - done
            invariant
                all == bytes.bytes(),
                all.len() == byte_count,
                delta_header(all) == Some(header@),
                old(self).is_in(all, first@),
                !old(self).has_kept(),
                *self == *old(self),
                part_len == self.part_len,
                part_len == GROUP_LEN * group_count,
                0 < part_len <= u32::MAX,
                smallest == self.smallest,
                is_part_at(all, widths@, self.widths_start as int),
                is_part_at(all, parts@, end as int),
                part_count <= most_parts <= self.parts_left,
                most_parts <= widths.len(),
                done <= most <= self.left,
                most <= places.len() == old(places).len(),
                part_start <= next_start <= parts.len(),
                now.is_valid(all, header@, 0),
                now.part_end() == end + next_start,
                now.differences@.len() == self.differences@.len() + done,
                now == (DifferenceReader {
                    part_start: now.part_start,
                    width,
                    unpacked: part_len,
                    widths_start: (self.widths_start + part_count) as usize,
                    parts_left: (self.parts_left - part_count) as usize,
                    left: (self.left - done) as usize,
                    last,
                    differences: now.differences,
                    ..*self
                }),
                if part_count == 0 {
                    now == *self && done == 0
                } else {
                    now.part_start == end + part_start
                },
                forall|number: u64| #[trigger] convert.requires((number,)),
                forall|i: int|
                    0 <= i < done ==> is_converted(
                        all,
                        (first@ + i) as nat,
                        #[trigger] places[i],
                        size,
                        *convert,
                    ),
            decreases most_parts - part_count,
        {
            let next_width = widths[part_count] as u32;
            if next_width > 64 {
                break ;
            }
            proof {
                assert(group_count * next_width <= u32::MAX * 64) by (nonlinear_arith)
                    requires
                        group_count <= u32::MAX,
                        next_width <= 64,
                ;
            }
            let len = group_count * next_width as usize;
            if parts.len() - next_start < len + 8 {
                break ;
            }
            let ghost before = now;
            let ghost next = now.at_next_part(next_width);
            let ghost places_before = places@;
            let ghost size_before = size;
            let part = slice_subrange(parts, next_start, parts.len());
            proof {
                assert(widths[part_count as int] == all[self.widths_start + part_count]) by {
                    assert(widths@[part_count as int] == all.subrange(
                        self.widths_start as int,
                        self.widths_start + widths.len(),
                    )[part_count as int]);
                }
                assert(part@ =~= all.subrange(end + next_start, end + next_start + part.len())) by {
                    assert(parts@ == all.subrange(end as int, end + parts.len()));
                }
                part_has_bytes(part_len as nat, group_count as nat, next_width as nat);
                now.is_valid_at_next_part(all, header@, next_width);
                next.has_differences_of_part(all, part@, part_len as nat);
            }
            let ghost differences = next.differences@ + next.differences_here(
                all,
                part_len as nat,
            );
            let (_, rest) = places.split_at_mut(done);
            let size_here = find_size_of_next(last, smallest, next_width, part_len);
            last = read_groups_of(
                next_width,
                part,
                0,
                group_count,
                smallest,
                last,
                rest,
                convert,
                Ghost(header@.first_number),
                Ghost(differences),
                Ghost(next.differences@.len()),
            );
            size = if size_here > size {
                size_here
            } else {
                size
            };
            proof {
                now = before.after_next_part(all, next_width, last);
                now.stays_valid(next, all, header@, part_len as nat);
                let read = rest@.take(part_len as int);
                next.are_converted(
                    all,
                    header@,
                    (first@ + done) as nat,
                    read,
                    size_here,
                    *convert,
                );
                assert forall|i: int| 0 <= i < done + part_len implies is_converted(
                    all,
                    (first@ + i) as nat,
                    #[trigger] places[i],
                    size,
                    *convert,
                ) by {
                    if i < done {
                        assert(places[i] == places_before[i]);
                        assert(is_converted(
                            all,
                            (first@ + i) as nat,
                            places_before[i],
                            size_before,
                            *convert,
                        ));
                    } else {
                        assert(places[i] == read[i - done]);
                    }
                }
            }
            width = next_width;
            part_start = next_start;
            next_start += len;
            part_count += 1;
            done += part_len;
        }
        if part_count > 0 {
            self.part_start = end + part_start;
            self.width = width;
            self.widths_start += part_count;
            self.parts_left -= part_count;
            self.left -= done;
            self.last = last;
            self.differences = Ghost(now.differences@);
        }
        proof {
            assert(*self == now);
        }
        Ok((done, size))
    }
}

/// The differences of a part take `width` bytes for each group.
proof fn part_has_bytes(part_len: nat, group_count: nat, width: nat)
    requires
        part_len == GROUP_LEN * group_count,
    ensures
        part_len * width == 8 * (group_count * width),
        part_len * width / 8 == group_count * width,
{
    assert(part_len * width == 8 * (group_count * width)) by (nonlinear_arith)
        requires
            part_len == 8 * group_count,
    ;
}

} // verus!
