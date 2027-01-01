//! Picks the selected rows out of values or bits that were read for all rows of a block.

#[cfg(verus_only)]
use super::open_page::marked_rows_are_counted;
use super::selected_rows::count_neighbors;
#[cfg(verus_only)]
use super::selected_rows::rows_are_neighbors;
#[cfg(verus_only)]
use crate::facts::row_bags::{is_ascending, positions_are_apart};
#[cfg(verus_only)]
use crate::pipeline::bitmaps::{count_set_bits, is_bit_set};
use crate::pipeline::blocks::write_block;
#[cfg(verus_only)]
use crate::pipeline::column::is_marked;
#[cfg(verus_only)]
use crate::pipeline::ring_memory::SlabValues;
#[cfg(verus_only)]
use crate::scan::decoding::marked_values::{bits_of_two_parts, count_is_bounded};
use dispatch::arrays::{BitmapBuilder, count_set};
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

/// How many rows a block has at most. Their values should fit in the first cache of the worker.
pub const BLOCK_LEN: usize = 2048;

/// How many rows are picked at once.
const GROUP_LEN: usize = 8;

/// If only one of so many rows of a block is picked, those between them should not be looked at.
pub const FEW_IN_BLOCK: usize = 8;

/// So many bits are copied at once if their rows follow each other.
const LONG_GROUP_LEN: usize = 64;

/// If at least so many rows follow each other, their bits are added without a block.
const LONG_STRETCH_OF_BITS: usize = 256;

/// Writes the values that `read` has for the rows at `picked`, where its first one is that of the
/// first row.
#[inline(never)]
pub fn pick_from_block<T: Copy>(read: &[T], picked: &[u32], places: &mut [T])
    requires
        0 < picked.len() == old(places).len(),
        is_ascending(picked@),
        picked[picked.len() - 1] - picked[0] < read.len(),
    ensures
        final(places).len() == old(places).len(),
        forall|i: int|
            0 <= i < final(places).len() ==> #[trigger] final(places)[i] == read[picked[i]
                - picked[0]],
{
    let get = |row: usize| -> (value: T)
        requires
            row < read.len(),
        ensures
            value == read[row as int],
        { unsafe { *read.get_unchecked(row) } };
    pick_values(get, picked, places);
    proof {
        assert forall|i: int| 0 <= i < places.len() implies #[trigger] places[i] == read[picked[i]
            - picked[0]] by {
            assert(get.ensures((row_in_block(picked@, i),), places[i]));
        }
    }
}

/// What a row has if its values are `read`, which are those of all rows with a set bit in `marks`.
/// The bit of the first row is at `first_bit`.
spec fn marked_value<T>(read: Seq<T>, marks: Seq<u8>, first_bit: int, row: int, default: T) -> T {
    if is_bit_set(marks, first_bit + row) {
        read[count_set_bits(marks, first_bit, row as nat) as int]
    } else {
        default
    }
}

/// Writes the values of the rows at `picked`, or `default` for one without a value. A row has one
/// if its bit in `marks` is set, where that of the first one is at `first_bit`. The values of all
/// rows up to the last one at `picked` are `read`.
pub fn pick_marked<T: Copy>(
    read: &[T],
    marks: &[u8],
    first_bit: usize,
    picked: &[u32],
    default: T,
    places: &mut [T],
)
    requires
        0 < picked.len() == old(places).len(),
        is_ascending(picked@),
        first_bit + (picked[picked.len() - 1] - picked[0]) < 8 * marks.len(),
        first_bit + (picked[picked.len() - 1] - picked[0]) <= usize::MAX,
        read.len() == count_set_bits(
            marks@,
            first_bit as int,
            (picked[picked.len() - 1] - picked[0] + 1) as nat,
        ),
    ensures
        final(places).len() == old(places).len(),
        forall|i: int|
            0 <= i < final(places).len() ==> {
                let row = picked[i] - picked[0];
                #[trigger] final(places)[i] == if is_bit_set(marks@, first_bit + row) {
                    read[count_set_bits(marks@, first_bit as int, row as nat) as int]
                } else {
                    default
                }
            },
{
    let first = picked[0];
    let ghost last = picked[picked.len() - 1] - first;
    let mut passed: usize = 0;
    let mut earlier: usize = 0;
    for i in 0..picked.len()
        invariant
            0 < picked.len() == places.len() == old(places).len(),
            is_ascending(picked@),
            first == picked[0],
            last == picked[picked.len() - 1] - first,
            first_bit + last < 8 * marks.len(),
            first_bit + last <= usize::MAX,
            read.len() == count_set_bits(marks@, first_bit as int, (last + 1) as nat),
            passed == if i == 0 {
                0
            } else {
                picked[i - 1] - first
            },
            earlier == count_set_bits(marks@, first_bit as int, passed as nat),
            forall|k: int|
                0 <= k < i ==> #[trigger] places[k] == marked_value(
                    read@,
                    marks@,
                    first_bit as int,
                    picked[k] - first,
                    default,
                ),
    {
        proof {
            positions_are_apart(picked@, 0, i as int);
            positions_are_apart(picked@, i as int, picked.len() - 1);
            assert(i > 0 ==> picked[i - 1] < picked[i as int]);
        }
        let row = (picked[i] - first) as usize;
        proof {
            goes_on_to_row(marks@, first_bit as int, passed as nat, row as nat, (last + 1) as nat);
        }
        earlier += count_set(marks, first_bit + passed, row - passed);
        passed = row;
        places[i] = if count_set(marks, first_bit + row, 1) == 1 {
            read[earlier]
        } else {
            default
        };
    }
    proof {
        assert forall|i: int| 0 <= i < places.len() implies {
            let row = picked[i] - picked[0];
            #[trigger] places[i] == if is_bit_set(marks@, first_bit + row) {
                read[count_set_bits(marks@, first_bit as int, row as nat) as int]
            } else {
                default
            }
        } by {
            assert(places[i] == marked_value(
                read@,
                marks@,
                first_bit as int,
                picked[i] - first,
                default,
            ));
        }
    }
}

/// How many bits are set before the one of `row`, if those before `passed` were counted. There are
/// less than in all `count` bits if that of the row is set.
proof fn goes_on_to_row(marks: Seq<u8>, first: int, passed: nat, row: nat, count: nat)
    requires
        passed <= row < count,
    ensures
        count_set_bits(marks, first, passed) + count_set_bits(
            marks,
            first + passed,
            (row - passed) as nat,
        ) == count_set_bits(marks, first, row),
        count_set_bits(marks, first, row) <= row,
        count_set_bits(marks, first + row, 1) == 1 <==> is_bit_set(marks, first + row),
        is_bit_set(marks, first + row) ==> count_set_bits(marks, first, row) < count_set_bits(
            marks,
            first,
            count,
        ),
{
    bits_of_two_parts(marks, first, passed, (row - passed) as nat);
    count_is_bounded(marks, first, row);
    reveal_with_fuel(count_set_bits, 2);
    if is_bit_set(marks, first + row) {
        marked_rows_are_counted(marks, first, row as int, count as int);
    }
}

/// The row at `picked[i]`, counted from the first of them.
pub open spec fn row_in_block(picked: Seq<u32>, i: int) -> usize {
    (picked[i] - picked[0]) as usize
}

/// Writes what `read` returns for each of the rows at `picked`, counted from the first of them.
#[inline(always)]
pub fn pick_values<T: Copy, F: Fn(usize) -> T>(read: F, picked: &[u32], places: &mut [T])
    requires
        0 < picked.len() == old(places).len(),
        is_ascending(picked@),
        forall|row: usize|
            row <= picked[picked.len() - 1] - picked[0] ==> #[trigger] read.requires((row,)),
    ensures
        final(places).len() == old(places).len(),
        forall|i: int|
            0 <= i < final(places).len() ==> read.ensures(
                (row_in_block(picked@, i),),
                #[trigger] final(places)[i],
            ),
{
    let ghost rows = picked@;
    let first = picked[0];
    let len = places.len();
    let picked = slice_subrange(picked, 0, len);
    proof {
        assert(picked@ =~= rows);
    }
    let mut done = 0;
    while len - done >= GROUP_LEN
        invariant
            done <= len == places.len() == picked.len(),
            picked@ == rows,
            first == rows[0],
            is_ascending(rows),
            forall|row: usize| row <= rows[len - 1] - rows[0] ==> #[trigger] read.requires((row,)),
            forall|i: int|
                0 <= i < done ==> read.ensures((row_in_block(rows, i),), #[trigger] places[i]),
        decreases len - done,
    {
        proof {
            positions_are_apart(rows, 0, done as int);
            positions_are_apart(rows, done as int, done + GROUP_LEN - 1);
            positions_are_apart(rows, done + GROUP_LEN - 1, len - 1);
        }
        let start = (picked[done] - first) as usize;
        if LONG_GROUP_LEN <= len - done {
            proof {
                positions_are_apart(rows, done as int, done + LONG_GROUP_LEN - 1);
                positions_are_apart(rows, done + LONG_GROUP_LEN - 1, len - 1);
            }
            if (picked[done + (LONG_GROUP_LEN - 1)] - first) as usize == start + (LONG_GROUP_LEN
                - 1) {
                proof {
                    rows_are_neighbors(rows, done as int, done + LONG_GROUP_LEN - 1);
                }
                let ghost before = places@;
                read_neighbors(&read, start, places, done, LONG_GROUP_LEN);
                proof {
                    neighbors_are_picked(read, rows, before, places@, done as int, LONG_GROUP_LEN);
                }
                done += LONG_GROUP_LEN;
                continue ;
            }
        }
        if (picked[done + (GROUP_LEN - 1)] - first) as usize == start + (GROUP_LEN - 1) {
            proof {
                rows_are_neighbors(rows, done as int, done + GROUP_LEN - 1);
            }
            let ghost before = places@;
            read_neighbors(&read, start, places, done, GROUP_LEN);
            proof {
                neighbors_are_picked(read, rows, before, places@, done as int, GROUP_LEN);
            }
        } else {
            for i in 0..GROUP_LEN
                invariant
                    done + GROUP_LEN <= len == places.len(),
                    len == rows.len(),
                    picked@ == rows,
                    first == rows[0],
                    is_ascending(rows),
                    forall|row: usize|
                        row <= rows[len - 1] - rows[0] ==> #[trigger] read.requires((row,)),
                    forall|i: int|
                        0 <= i < done ==> read.ensures(
                            (row_in_block(rows, i),),
                            #[trigger] places[i],
                        ),
                    forall|k: int|
                        done <= k < done + i ==> read.ensures(
                            (row_in_block(rows, k),),
                            #[trigger] places[k],
                        ),
            {
                proof {
                    positions_are_apart(rows, 0, done + i);
                    positions_are_apart(rows, done + i, len - 1);
                }
                places[done + i] = read((picked[done + i] - first) as usize);
            }
        }
        done += GROUP_LEN;
    }
    while done < len
        invariant
            done <= len == places.len() == picked.len(),
            picked@ == rows,
            first == rows[0],
            is_ascending(rows),
            forall|row: usize| row <= rows[len - 1] - rows[0] ==> #[trigger] read.requires((row,)),
            forall|i: int|
                0 <= i < done ==> read.ensures((row_in_block(rows, i),), #[trigger] places[i]),
        decreases len - done,
    {
        proof {
            positions_are_apart(rows, 0, done as int);
            positions_are_apart(rows, done as int, len - 1);
        }
        places[done] = read((picked[done] - first) as usize);
        done += 1;
    }
}

/// Writes what `read` returns for `count` rows that follow each other to the places from `done` on.
/// These are whole groups, and the values of a group are written at once.
#[inline(always)]
fn read_neighbors<T: Copy, F: Fn(usize) -> T>(
    read: &F,
    start: usize,
    places: &mut [T],
    done: usize,
    count: usize,
)
    requires
        count % GROUP_LEN == 0,
        done + count <= old(places).len(),
        start + count <= usize::MAX,
        forall|row: usize| start <= row < start + count ==> #[trigger] read.requires((row,)),
    ensures
        final(places).len() == old(places).len(),
        forall|i: int|
            0 <= i < final(places).len() ==> if done <= i < done + count {
                read.ensures(((start + (i - done)) as usize,), #[trigger] final(places)[i])
            } else {
                final(places)[i] == old(places)[i]
            },
{
    let mut written = 0;
    while written < count
        invariant
            written <= count,
            written % GROUP_LEN == 0,
            count % GROUP_LEN == 0,
            done + count <= places.len() == old(places).len(),
            start + count <= usize::MAX,
            forall|row: usize| start <= row < start + count ==> #[trigger] read.requires((row,)),
            forall|k: int|
                0 <= k < places.len() ==> if done <= k < done + written {
                    read.ensures(((start + (k - done)) as usize,), #[trigger] places[k])
                } else {
                    places[k] == old(places)[k]
                },
        decreases count - written,
    {
        let row = start + written;
        let group = [
            read(row),
            read(row + 1),
            read(row + 2),
            read(row + 3),
            read(row + 4),
            read(row + 5),
            read(row + 6),
            read(row + 7),
        ];
        let ghost before = places@;
        write_block(places, done + written, group);
        proof {
            assert forall|k: int| 0 <= k < places.len() implies if done <= k < done + written
                + GROUP_LEN {
                read.ensures(((start + (k - done)) as usize,), #[trigger] places[k])
            } else {
                places[k] == old(places)[k]
            } by {
                let in_group = k - done - written;
                if 0 <= in_group < GROUP_LEN {
                    assert(places[k] == group[in_group]);
                    assert(read.ensures(((row + in_group) as usize,), group[in_group]));
                } else {
                    assert(places[k] == before[k]);
                }
            }
        }
        written += GROUP_LEN;
    }
}

/// The places are those of the rows at `picked` if `count` of these follow each other.
proof fn neighbors_are_picked<T, F: Fn(usize) -> T>(
    read: F,
    picked: Seq<u32>,
    before: Seq<T>,
    places: Seq<T>,
    done: int,
    count: usize,
)
    requires
        0 <= done,
        0 < count,
        done + count <= places.len() == before.len() == picked.len(),
        is_ascending(picked),
        forall|k: int|
            done <= k < done + count ==> #[trigger] picked[k] == picked[done] + (k - done),
        forall|i: int|
            0 <= i < done ==> read.ensures((row_in_block(picked, i),), #[trigger] before[i]),
        forall|i: int|
            0 <= i < places.len() ==> if done <= i < done + count {
                read.ensures(
                    ((row_in_block(picked, done) + (i - done)) as usize,),
                    #[trigger] places[i],
                )
            } else {
                places[i] == before[i]
            },
    ensures
        forall|i: int|
            0 <= i < done + count ==> read.ensures(
                (row_in_block(picked, i),),
                #[trigger] places[i],
            ),
{
    assert forall|i: int| 0 <= i < done + count implies read.ensures(
        (row_in_block(picked, i),),
        #[trigger] places[i],
    ) by {
        positions_are_apart(picked, 0, i);
        if i < done {
            assert(places[i] == before[i]);
        } else {
            positions_are_apart(picked, 0, done);
            assert(picked[i] == picked[done] + (i - done));
            assert(row_in_block(picked, i) == (row_in_block(picked, done) + (i - done)) as usize);
        }
    }
}

/// Adds the bits that `bytes` have for the rows at `picked`, where that of the first one is at
/// `first_bit`.
pub fn append_picked_bits(
    bits: &mut BitmapBuilder,
    bytes: &[u8],
    first_bit: usize,
    picked: &[u32],
)
    requires
        0 < picked.len(),
        is_ascending(picked@),
        first_bit + (picked[picked.len() - 1] - picked[0]) < 8 * bytes.len(),
        first_bit + (picked[picked.len() - 1] - picked[0]) <= usize::MAX,
        old(bits).values().len() + picked.len() <= old(bits).capacity(),
    ensures
        final(bits).capacity() == old(bits).capacity(),
        final(bits).values() == old(bits).values() + Seq::new(
            picked.len() as nat,
            |i: int| is_bit_set(bytes@, first_bit + (picked[i] - picked[0])),
        ),
{
    let ghost before = bits.values();
    let ghost wanted = |i: int| is_bit_set(bytes@, first_bit + (picked[i] - picked[0]));
    let mut done = 0;
    proof {
        assert(before =~= before + Seq::new(0, wanted));
    }
    while done < picked.len()
        invariant
            done <= picked.len(),
            is_ascending(picked@),
            first_bit + (picked[picked.len() - 1] - picked[0]) < 8 * bytes.len(),
            first_bit + (picked[picked.len() - 1] - picked[0]) <= usize::MAX,
            bits.capacity() == old(bits).capacity(),
            before.len() + picked.len() <= bits.capacity(),
            wanted == |i: int| is_bit_set(bytes@, first_bit + (picked[i] - picked[0])),
            bits.values() == before + Seq::new(done as nat, wanted),
        decreases picked.len() - done,
    {
        let left = picked.len() - done;
        let last = LONG_STRETCH_OF_BITS - 1;
        if LONG_STRETCH_OF_BITS <= left && picked[done + last] - picked[done] == last as u32 {
            let count = count_neighbors(picked, done, left);
            proof {
                positions_are_apart(picked@, 0, done as int);
                positions_are_apart(picked@, done as int, done + count - 1);
                positions_are_apart(picked@, done + count - 1, picked.len() - 1);
            }
            let start = first_bit + (picked[done] - picked[0]) as usize;
            bits.append_bits(bytes, start, count);
            proof {
                assert forall|i: int| 0 <= i < count implies #[trigger] is_bit_set(
                    bytes@,
                    start + i,
                ) == wanted(done + i) by {
                    assert(picked[done + i] == picked[done as int] + i);
                }
                assert(bits.values() =~= before + Seq::new((done + count) as nat, wanted));
            }
            done += count;
            continue ;
        }
        let count = if left < BLOCK_LEN {
            left
        } else {
            BLOCK_LEN
        };
        let next = slice_subrange(picked, done, done + count);
        proof {
            positions_are_apart(picked@, 0, done as int);
            positions_are_apart(picked@, done as int, done + count - 1);
            positions_are_apart(picked@, done + count - 1, picked.len() - 1);
            assert(next[count - 1] == picked[done + count - 1]);
        }
        let start = first_bit + (picked[done] - picked[0]) as usize;
        append_block_of_bits(bits, bytes, start, next);
        proof {
            assert forall|i: int| 0 <= i < count implies #[trigger] is_bit_set(
                bytes@,
                start + (next[i] - next[0]),
            ) == wanted(done + i) by {
                assert(next[i] == picked[done + i]);
            }
            assert(bits.values() =~= before + Seq::new((done + count) as nat, wanted));
        }
        done += count;
    }
}

/// Does the same for at most `BLOCK_LEN` rows.
#[inline(never)]
fn append_block_of_bits(
    bits: &mut BitmapBuilder,
    bytes: &[u8],
    first_bit: usize,
    picked: &[u32],
)
    requires
        0 < picked.len() <= BLOCK_LEN,
        is_ascending(picked@),
        first_bit + (picked[picked.len() - 1] - picked[0]) < 8 * bytes.len(),
        first_bit + (picked[picked.len() - 1] - picked[0]) <= usize::MAX,
        old(bits).values().len() + picked.len() <= old(bits).capacity(),
    ensures
        final(bits).capacity() == old(bits).capacity(),
        final(bits).values() == old(bits).values() + Seq::new(
            picked.len() as nat,
            |i: int| is_bit_set(bytes@, first_bit + (picked[i] - picked[0])),
        ),
{
    let ghost rows = picked@;
    let ghost expected = bits.values() + Seq::new(
        picked.len() as nat,
        |i: int| is_bit_set(bytes@, first_bit + (rows[i] - rows[0])),
    );
    let first = picked[0];
    let len = picked.len();
    let mut packed = [0u8;BLOCK_LEN / 8];
    let mut done = 0;
    while done < len
        invariant
            len == picked.len() <= BLOCK_LEN,
            done <= len,
            done % 8 == 0 || done == len,
            picked@ == rows,
            first == rows[0],
            is_ascending(rows),
            first_bit + (rows[len - 1] - rows[0]) < 8 * bytes.len(),
            first_bit + (rows[len - 1] - rows[0]) <= usize::MAX,
            forall|i: int|
                0 <= i < done ==> #[trigger] is_bit_set(packed@, i) == is_bit_set(
                    bytes@,
                    first_bit + (rows[i] - rows[0]),
                ),
        decreases len - done,
    {
        if LONG_GROUP_LEN <= len - done {
            let last = done + (LONG_GROUP_LEN - 1);
            proof {
                positions_are_apart(rows, 0, done as int);
                positions_are_apart(rows, done as int, last as int);
                positions_are_apart(rows, last as int, len - 1);
            }
            let start = (picked[done] - first) as usize;
            if (picked[last] - first) as usize == start + (LONG_GROUP_LEN - 1) {
                proof {
                    rows_are_neighbors(rows, done as int, last as int);
                }
                copy_long_group(bytes, first_bit + start, &mut packed, done / 8);
                done += LONG_GROUP_LEN;
                continue ;
            }
        }
        let count = if len - done < GROUP_LEN {
            len - done
        } else {
            GROUP_LEN
        };
        let last = done + (count - 1);
        proof {
            positions_are_apart(rows, 0, done as int);
            positions_are_apart(rows, done as int, last as int);
            positions_are_apart(rows, last as int, len - 1);
        }
        let start = (picked[done] - first) as usize;
        let ghost before = packed@;
        let byte = if count == GROUP_LEN && (picked[last] - first) as usize == start + (GROUP_LEN
            - 1) {
            proof {
                rows_are_neighbors(rows, done as int, last as int);
            }
            read_eight_bits(bytes, first_bit + start)
        } else {
            pick_bits(bytes, first_bit, first, slice_subrange(picked, done, done + count))
        };
        packed[done / 8] = byte;
        proof {
            assert forall|i: int| 0 <= i < done + count implies #[trigger] is_bit_set(packed@, i)
                == is_bit_set(bytes@, first_bit + (rows[i] - rows[0])) by {
                if i < done {
                    assert(is_bit_set(before, i) == is_bit_set(packed@, i));
                } else {
                    assert(packed@[i / 8] == byte);
                    assert(i % 8 == i - done);
                    assert(is_marked(byte, i - done) == is_bit_set(
                        bytes@,
                        first_bit + (rows[done + (i - done)] - rows[0]),
                    ));
                }
            }
        }
        done += count;
    }
    bits.append_bits(&packed, 0, len);
    proof {
        assert(bits.values() =~= expected);
    }
}

/// Copies 64 bits from the one at `bit` on to the 8 bytes at `place`.
#[inline(always)]
fn copy_long_group(bytes: &[u8], bit: usize, packed: &mut [u8; BLOCK_LEN / 8], place: usize)
    requires
        bit + 63 < 8 * bytes.len(),
        bit + 63 <= usize::MAX,
        place + 8 <= BLOCK_LEN / 8,
    ensures
        forall|i: int|
            0 <= i < BLOCK_LEN ==> #[trigger] is_bit_set(final(packed)@, i) == if 8 * place <= i < 8
                * place + 64 {
                is_bit_set(bytes@, bit + (i - 8 * place))
            } else {
                is_bit_set(old(packed)@, i)
            },
{
    for k in 0..8usize
        invariant
            bit + 63 < 8 * bytes.len(),
            bit + 63 <= usize::MAX,
            place + 8 <= BLOCK_LEN / 8,
            forall|i: int|
                0 <= i < BLOCK_LEN ==> #[trigger] is_bit_set(packed@, i) == if 8 * place <= i < 8
                    * place + 8 * k {
                    is_bit_set(bytes@, bit + (i - 8 * place))
                } else {
                    is_bit_set(old(packed)@, i)
                },
    {
        let ghost before = packed@;
        let byte = read_eight_bits(bytes, bit + 8 * k);
        packed[place + k] = byte;
        proof {
            assert forall|i: int| 0 <= i < BLOCK_LEN implies #[trigger] is_bit_set(packed@, i)
                == if 8 * place <= i < 8 * place + 8 * (k + 1) {
                is_bit_set(bytes@, bit + (i - 8 * place))
            } else {
                is_bit_set(old(packed)@, i)
            } by {
                if i / 8 == place + k {
                    assert(is_marked(byte, i % 8) == is_bit_set(bytes@, bit + 8 * k + i % 8));
                } else {
                    assert(is_bit_set(packed@, i) == is_bit_set(before, i));
                }
            }
        }
    }
}

/// The eight bits from the one at `bit` on.
#[inline(always)]
fn read_eight_bits(bytes: &[u8], bit: usize) -> (bits: u8)
    requires
        bit + 7 < 8 * bytes.len(),
        bit + 7 <= usize::MAX,
    ensures
        forall|i: int| 0 <= i < 8 ==> #[trigger] is_marked(bits, i) == is_bit_set(bytes@, bit + i),
{
    let (low, high) = (bytes[bit / 8], bytes[(bit + 7) / 8]);
    let left_out = (bit % 8) as u16;
    let both = low as u16 | (high as u16) << 8;
    let bits = (both >> left_out) as u8;
    proof {
        assert forall|i: int| 0 <= i < 8 implies #[trigger] is_marked(bits, i) == is_bit_set(
            bytes@,
            bit + i,
        ) by {
            let i = i as u16;
            assert(left_out + i < 8 ==> ((((low as u16 | (high as u16) << 8) >> left_out) as u8)
                >> (i as u8)) & 1 == (low >> ((left_out + i) as u8)) & 1) by (bit_vector)
                requires
                    left_out < 8,
                    i < 8,
            ;
            assert(left_out + i >= 8 ==> ((((low as u16 | (high as u16) << 8) >> left_out) as u8)
                >> (i as u8)) & 1 == (high >> ((left_out + i - 8) as u8)) & 1) by (bit_vector)
                requires
                    left_out < 8,
                    i < 8,
            ;
            if left_out + i < 8 {
                assert((bit + i) / 8 == bit / 8 && (bit + i) % 8 == left_out + i);
            } else {
                assert((bit + i) / 8 == (bit + 7) / 8 && (bit + i) % 8 == left_out + i - 8);
            }
        }
    }
    bits
}

/// The bits of up to eight rows, where that of the row at `first` is at `first_bit`.
#[inline(always)]
fn pick_bits(bytes: &[u8], first_bit: usize, first: u32, picked: &[u32]) -> (bits: u8)
    requires
        picked.len() <= 8,
        forall|i: int|
            0 <= i < picked.len() ==> {
                &&& first <= #[trigger] picked[i]
                &&& first_bit + (picked[i] - first) < 8 * bytes.len()
                &&& first_bit + (picked[i] - first) <= usize::MAX
            },
    ensures
        forall|i: int|
            0 <= i < picked.len() ==> #[trigger] is_marked(bits, i) == is_bit_set(
                bytes@,
                first_bit + (picked[i] - first),
            ),
{
    let mut bits = 0u8;
    proof {
        assert forall|other: int| 0 <= other < 8 implies !#[trigger] is_marked(0, other) by {
            let other = other as u8;
            assert((0u8 >> other) & 1 == 0) by (bit_vector);
        }
    }
    for i in 0..picked.len()
        invariant
            picked.len() <= 8,
            forall|i: int|
                0 <= i < picked.len() ==> {
                    &&& first <= #[trigger] picked[i]
                    &&& first_bit + (picked[i] - first) < 8 * bytes.len()
                    &&& first_bit + (picked[i] - first) <= usize::MAX
                },
            forall|other: int|
                0 <= other < 8 ==> #[trigger] is_marked(bits, other) == (other < i && is_bit_set(
                    bytes@,
                    first_bit + (picked[other] - first),
                )),
    {
        let bit = first_bit + (picked[i] - first) as usize;
        let next = (bytes[bit / 8] >> (bit % 8) as u8) & 1;
        let ghost before = bits;
        bits |= next << (i as u8);
        proof {
            assert(next <= 1) by {
                let byte = bytes[bit as int / 8];
                let place = (bit % 8) as u8;
                assert((byte >> place) & 1 <= 1) by (bit_vector);
            }
            assert forall|other: int| 0 <= other < 8 implies #[trigger] is_marked(bits, other) == (
            other < i + 1 && is_bit_set(bytes@, first_bit + (picked[other] - first))) by {
                assert(is_marked(before, other) == (other < i && is_bit_set(
                    bytes@,
                    first_bit + (picked[other] - first),
                )));
                let (own, other) = (i as u8, other as u8);
                assert(((before | next << own) >> other) & 1 == if other == own {
                    (before >> other) & 1 | next
                } else {
                    (before >> other) & 1
                }) by (bit_vector)
                    requires
                        next <= 1,
                        own < 8,
                        other < 8,
                ;
                assert(0u8 | next == next) by (bit_vector);
                assert((before >> other) & 1 <= 1) by (bit_vector);
            }
        }
    }
    bits
}

} // verus!
