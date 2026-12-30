//! Reads the values that a column has in a few rows of a range, from the pages of the column
//! as they are stored. The column has 32-bit integers, or decimals of at most 18 digits that
//! the file stores as 32-bit integers. They are called keys here, as most of them are.
//!
//! Nothing is written for the rows in between. Whether they have a key is only counted, a run
//! of levels at a time; the positions in the dictionary are stored in runs too, and those
//! between two rows that are read are left out one run at a time. A page that has the
//! differences between its keys is different: a key is the sum of all differences before it, so
//! all of them up to the last row that is read are added up, a part of the page at a time, and
//! keys are only written out for a part that has a row that is read.
//!
//! A column that is stored in another way is left to the reader of the spec library:
//! `read_keys_at_rows` returns `None` then.

use super::page_level_counts::{count_ones_below, has_bit, is_bit_set, ones_below};
use super::page_column_rows::are_values_in_rows;
use super::page_differences::{DifferenceCursor, read_numbers_at_places};
use super::page_key_rows::a_page_has_the_value;
use super::page_levels::{LevelCursor, LevelPlace, level_says, values_before};
use sql_semantics::facts::differences::a_page_has_each_number;
use sql_semantics::examples::read_pages::columns::RowsToRead;
use sql_semantics::examples::read_pages::open_page::joined_bytes_of;
use sql_semantics::calculations::find_power_of_ten;
use sql_semantics::pipeline::batch::ColumnValues;
use sql_semantics::pipeline::bitmaps::ExBitmapBuilder;
use sql_semantics::pipeline::bytes::{number_of, read_u32};
use sql_semantics::pipeline::column_type::{has_digits, is_narrow_decimal};
use sql_semantics::pipeline::column_value::value_or_null;
use sql_semantics::pipeline::new_column::{
    DecimalDigits, create_column_with_nulls, create_decimal_column, has_mark, most_digits, values_or_nulls,
};
use sql_semantics::pipeline::stored_integer::stored_value;
use sql_semantics::pipeline::new_column::MAX_NEW_ROWS;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::ring_memory::{
    SlabAllocator, SlabValues, create_slab_column, group_ring_memory,
};
use sql_semantics::scan::decoding::joined_buffers::join_buffers;
use sql_semantics::scan::decoding::packed_numbers::{MAX_WIDTH, read_packed_number};
use sql_semantics::scan::decoding::page_parts::find_page_parts;
use sql_semantics::scan::decoding::runs::{
    Run, RunReader, are_next_numbers, next_numbers_of_run, numbers_after_more,
};
use sql_semantics::scan::decoding::varints::skip_bytes;
use sql_semantics::scan::delta_encoding::numbers_from_differences;
use sql_semantics::scan::page_encoding::{
    ValueEncoding, after, bytes_at, count_values, encoded_value, numbers_in_runs, page_levels,
    page_positions, repeat, unpack, varint,
    plain_value, split_page, value_in_page, value_of_32_bits, value_of_digits,
};
use sql_semantics::scan::scan_operators::RowsToDecode;
use sql_semantics::scan::stored_pages::{
    are_in_order, buffer_bytes, encoded_page, has_page_with, has_position, has_values_of,
    is_same_buffer, is_same_page, joined, page_with, stored_at, stored_value_of, type_in_range,
    value_in_table,
};
use sql_semantics::sql::value::Value;
use arrow_array::ArrayRef;
use bytes::Bytes;
use dispatch::UnaryError;
use dispatch::arrays::BitmapBuilder;
use parquet_engine::{DecodeRange, PageBytes, PhysicalType, StoredColumn, StoredPage};
use planner::types::Type;
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use group_ring_memory;

/// Whether `value` says which of the keys of a page the row at `row` of the page has: how many
/// of the rows before it have a key, less the `values_done` of them that were passed earlier.
/// `u32::MAX` stands for a row without a key.
spec fn is_value_of_row(
    level_bytes: Seq<u8>,
    max_level: nat,
    row: int,
    values_done: int,
    value: u32,
) -> bool {
    match level_says(level_bytes, max_level, row as nat) {
        Some(has_key) => if has_key {
            let earlier = values_before(level_bytes, max_level, row as nat) - values_done;
            &&& 0 <= earlier < u32::MAX
            &&& value == earlier
        } else {
            value == u32::MAX
        },
        None => false,
    }
}

/// Whether `number` is the one of `all` at the place `value`, and below `limit`. Nothing is
/// said where `value` is `u32::MAX`.
spec fn is_number_of_row(
    all: Seq<nat>,
    value_count: int,
    limit: int,
    value: u32,
    number: u32,
) -> bool {
    value != u32::MAX ==> {
        &&& value < value_count
        &&& value < all.len()
        &&& number == all[value as int]
        &&& number < limit
    }
}

/// The number at `offset` of a run.
#[inline(always)]
fn read_number_of_run(run: Run<'_>, width: u32, offset: usize) -> (number: u32)
    requires
        width <= MAX_WIDTH,
        run.is_complete(width),
        offset < run.numbers(width).len(),
    ensures
        number == run.numbers(width)[offset as int],
{
    match run {
        Run::Repeated { number, .. } => number,
        Run::Packed { bytes, first, count } => {
            proof {
                assert((first + offset + 1) * width <= (first + count) * width) by (nonlinear_arith)
                    requires
                        offset < count,
                ;
            }
            read_packed_number(bytes, width, first + offset)
        },
    }
}

/// How many numbers the run has that starts at `start`, and where the next one does. `None` if
/// not all of it is there, or if its header has more than one byte. The kind of the run and the
/// shortest length of a packed one are decided by branches: a processor that guesses them
/// right looks at the next header before it has this one.
#[inline(always)]
fn find_end_of_small_run(bytes: &[u8], width: u32, start: usize) -> (found: Option<(usize, usize)>)
    requires
        width <= MAX_WIDTH,
        start < bytes.len(),
    ensures
        found matches Some((count, end)) ==> {
            &&& start < end <= bytes.len()
            &&& are_next_numbers(
                numbers_in_runs(after(bytes@, start as nat), width as nat),
                numbers_in_runs(after(bytes@, end as nat), width as nat),
                count,
            )
        },
{
    let header = bytes[start];
    if header >= 128 {
        return None;
    }
    let ghost rest = after(bytes@, start as nat);
    let half = (header / 2) as usize;
    let left = bytes.len() - start - 1;
    let ghost run = after(rest, 1);
    proof {
        assert(varint(rest) == Some((header as nat, 1nat)));
        assert(half * width <= 64 * MAX_WIDTH) by (nonlinear_arith)
            requires
                half <= 64,
                width <= MAX_WIDTH,
        ;
    }
    let (count, len) = if header % 2 == 0 {
        (half, (width as usize + 7) / 8)
    } else if header == 3 {
        (8, width as usize)
    } else {
        (half * 8, half * width as usize)
    };
    if len > left {
        return None;
    }
    let end = start + 1 + len;
    proof {
        let later = numbers_in_runs(after(bytes@, end as nat), width as nat);
        assert(after(run, len as nat) =~= after(bytes@, end as nat));
        let numbers = if header % 2 == 0 {
            repeat(number_of(run.take(len as int)), half as nat)
        } else {
            unpack(run, width as nat, count as nat)
        };
        let whole = header as nat;
        assert(whole / 2 == half && whole % 2 == header % 2);
        if header == 3 {
            assert(half * width == width) by (nonlinear_arith)
                requires
                    half == 1,
            ;
        }
        assert(len == if whole % 2 == 0 {
            (width as nat + 7) / 8
        } else {
            whole / 2 * width as nat
        });
        assert(count == if whole % 2 == 0 {
            whole / 2
        } else {
            whole / 2 * 8
        });
        assert(run == after(rest, 1nat));
        assert(len <= run.len());
        assert(numbers_in_runs(rest, width as nat) == numbers + later);
        assert((numbers + later).skip(count as int) =~= later);
    }
    Some((count, end))
}

/// Leaves out the next runs, as many as have `most` numbers together at the most, and returns
/// how many numbers they have. None are left out if there are numbers left of the last run.
#[inline(never)]
fn pass_whole_runs(reader: &mut RunReader, bytes: &[u8], most: usize) -> (count: usize)
    requires
        old(reader).is_in(bytes@),
    ensures
        count <= most,
        final(reader).is_in(bytes@),
        final(reader).width() == old(reader).width(),
        are_next_numbers(
            old(reader).numbers_left(bytes@),
            final(reader).numbers_left(bytes@),
            count,
        ),
{
    let ghost all = reader.numbers_left(bytes@);
    let width = reader.get_width();
    proof {
        assert(all.skip(0) =~= all);
    }
    let Some(start) = reader.find_next_run() else {
        return 0;
    };
    let mut next = start;
    let mut passed: usize = 0;
    while next < bytes.len()
        invariant
            width <= MAX_WIDTH,
            passed <= most,
            next <= bytes.len(),
            are_next_numbers(
                all,
                numbers_in_runs(after(bytes@, next as nat), width as nat),
                passed,
            ),
        decreases bytes.len() - next,
    {
        let Some((count, end)) = find_end_of_small_run(bytes, width, next) else {
            break ;
        };
        if count > most - passed {
            break ;
        }
        proof {
            numbers_after_more(
                all,
                numbers_in_runs(after(bytes@, next as nat), width as nat),
                numbers_in_runs(after(bytes@, end as nat), width as nat),
                passed,
                count,
            );
        }
        next = end;
        passed += count;
    }
    reader.go_to_run(bytes, next);
    passed
}

/// Leaves out the next `count` numbers of `reader`: what is left of the run that it is in, then
/// all runs that end before the number after them, of which only the lengths are looked at, and
/// then the start of the run that has that number. Fails if there are less numbers.
fn leave_out_numbers(reader: &mut RunReader, bytes: &[u8], count: usize) -> (result: Result<
    (),
    UnaryError,
>)
    requires
        old(reader).is_in(bytes@),
    ensures
        final(reader).width() == old(reader).width(),
        result is Ok ==> {
            &&& final(reader).is_in(bytes@)
            &&& count <= old(reader).numbers_left(bytes@).len()
            &&& final(reader).numbers_left(bytes@) == old(reader).numbers_left(bytes@).skip(
                count as int,
            )
        },
{
    let ghost all = reader.numbers_left(bytes@);
    proof {
        assert(all.skip(0) =~= all);
    }
    if count == 0 {
        return Ok(());
    }
    let Some(run) = reader.read_run(bytes, count)? else {
        return Err(create_error("a page has less numbers than rows"));
    };
    let first = run.count();
    let ghost width = reader.width();
    proof {
        assert(first == run.numbers(width).len());
        next_numbers_of_run(all, all, run.numbers(width), reader.numbers_left(bytes@), 0);
    }
    let ghost after_first = reader.numbers_left(bytes@);
    let passed = pass_whole_runs(reader, bytes, count - first);
    let ghost after_passed = reader.numbers_left(bytes@);
    reader.skip_numbers(bytes, count - first - passed)?;
    proof {
        assert(after_passed =~= all.skip(first + passed));
        assert(reader.numbers_left(bytes@) =~= all.skip(count as int));
    }
    Ok(())
}

/// Reads, for each row, one of the next `value_count` numbers that `reader` has in `bytes`: the
/// one at the place that `value_of_row` says, where `u32::MAX` stands for none. The places
/// ascend. The numbers between them are left out one run at a time, and `reader` is left after
/// all `value_count` of them. It fails if the places do not ascend, if one is not below
/// `value_count`, or if a number that it reads is not below `limit`.
fn read_numbers_at(
    reader: &mut RunReader,
    bytes: &[u8],
    value_count: usize,
    value_of_row: &[u32],
    number_of_row: &mut [u32],
    limit: usize,
) -> (result: Result<(), UnaryError>)
    requires
        old(reader).is_in(bytes@),
        old(number_of_row).len() == value_of_row.len(),
        value_count <= u32::MAX,
    ensures
        result is Ok ==> {
            let all = old(reader).numbers_left(bytes@);
            &&& final(reader).is_in(bytes@)
            &&& are_next_numbers(all, final(reader).numbers_left(bytes@), value_count)
            &&& final(number_of_row).len() == value_of_row.len()
            &&& forall|k: int|
                0 <= k < value_of_row.len() ==> is_number_of_row(
                    all,
                    value_count as int,
                    limit as int,
                    value_of_row[k],
                    #[trigger] final(number_of_row)[k],
                )
        },
{
    let row_count = value_of_row.len();
    let ghost all = reader.numbers_left(bytes@);
    // How many of the numbers `reader` has gone past.
    let mut consumed: usize = 0;
    let mut k: usize = 0;
    proof {
        assert(all.skip(0) =~= all);
    }
    while k < row_count
        invariant
            reader.is_in(bytes@),
            value_count <= u32::MAX,
            k <= row_count == value_of_row.len() == number_of_row.len(),
            consumed <= value_count,
            are_next_numbers(all, reader.numbers_left(bytes@), consumed),
            forall|j: int|
                0 <= j < k ==> is_number_of_row(
                    all,
                    value_count as int,
                    limit as int,
                    value_of_row[j],
                    #[trigger] number_of_row[j],
                ),
        decreases row_count - k,
    {
        if value_of_row[k] == u32::MAX {
            k += 1;
        } else {
            let target = value_of_row[k] as usize;
            if target < consumed || target >= value_count {
                return Err(create_error("the keys of the rows of a page are not in their order"));
            }
            leave_out_numbers(reader, bytes, target - consumed)?;
            proof {
                assert(all.skip(consumed as int).skip(target - consumed) =~= all.skip(target as int));
            }
            let ghost left_before = reader.numbers_left(bytes@);
            let Some(run) = reader.read_run(bytes, value_count - target)? else {
                return Err(create_error("a page has less numbers than rows"));
            };
            let run_count = run.count();
            let width = reader.get_width();
            let ghost of_run = run.numbers(width);
            proof {
                next_numbers_of_run(all, left_before, of_run, reader.numbers_left(bytes@), target);
            }
            consumed = target + run_count;
            let number = read_number_of_run(run, width, 0);
            if number as usize >= limit {
                return Err(create_error("a page has a position that its dictionary has not"));
            }
            let ghost numbers_before = number_of_row@;
            number_of_row[k] = number;
            proof {
                assert(of_run[0] == all[target + 0]);
                assert forall|j: int| 0 <= j < k + 1 implies is_number_of_row(
                    all,
                    value_count as int,
                    limit as int,
                    value_of_row[j],
                    #[trigger] number_of_row[j],
                ) by {
                    if j < k {
                        assert(number_of_row[j] == numbers_before[j]);
                    }
                }
            }
            let ghost first_of_run = k;
            k += 1;
            // The rows after it whose numbers are in the same run.
            while k < row_count
                invariant
                    first_of_run < k,
                    value_count <= u32::MAX,
                    k <= row_count == value_of_row.len() == number_of_row.len(),
                    width <= MAX_WIDTH,
                    run.is_complete(width),
                    of_run == run.numbers(width),
                    of_run.len() == run_count,
                    consumed == target + run_count <= value_count,
                    forall|i: int| 0 <= i < run_count ==> #[trigger] of_run[i] == all[target + i],
                    all.len() >= target + run_count,
                    forall|j: int|
                        0 <= j < k ==> is_number_of_row(
                            all,
                            value_count as int,
                            limit as int,
                            value_of_row[j],
                            #[trigger] number_of_row[j],
                        ),
                decreases row_count - k,
            {
                let ghost numbers_before = number_of_row@;
                if value_of_row[k] != u32::MAX {
                    let at = value_of_row[k] as usize;
                    if at < target || at >= consumed {
                        break ;
                    }
                    let number = read_number_of_run(run, width, at - target);
                    if number as usize >= limit {
                        return Err(
                            create_error("a page has a position that its dictionary has not"),
                        );
                    }
                    number_of_row[k] = number;
                    proof {
                        assert(of_run[at - target] == all[target + (at - target)]);
                    }
                }
                proof {
                    assert forall|j: int| 0 <= j < k + 1 implies is_number_of_row(
                        all,
                        value_count as int,
                        limit as int,
                        value_of_row[j],
                        #[trigger] number_of_row[j],
                    ) by {
                        if j < k {
                            assert(number_of_row[j] == numbers_before[j]);
                        }
                    }
                }
                k += 1;
            }
        }
    }
    leave_out_numbers(reader, bytes, value_count - consumed)?;
    proof {
        assert(all.skip(consumed as int).skip(value_count - consumed) =~= all.skip(
            value_count as int,
        ));
    }
    Ok(())
}

/// Says for each of the rows at `positions` which of the keys of its page it has, as
/// `is_value_of_row` puts it. The positions are those in the row group; the row at `first` of
/// the row group is the row at `base` of the page. The levels are read from `place` on, where
/// `row` rows were passed, of which `values_done` have a key; it returns where they were read
/// up to: the place, the rows that were passed, and how many of them have a key.
fn find_values_of_rows(
    level_bytes: &[u8],
    place: LevelPlace,
    base: usize,
    first: usize,
    count: usize,
    positions: &[u32],
    value_of_row: &mut [u32],
    max_level: Ghost<nat>,
    row: Ghost<nat>,
    values_done: Ghost<nat>,
) -> (result: Result<(LevelPlace, usize, usize), UnaryError>)
    requires
        place.is_of(level_bytes@, max_level@, row@, values_done@),
        row@ <= base,
        base + count <= usize::MAX,
        old(value_of_row).len() == positions.len(),
        0 < positions.len(),
        forall|k: int| 0 <= k < positions.len() ==> first <= #[trigger] positions[k] < first + count,
        forall|j: int, k: int|
            0 <= j < k < positions.len() ==> #[trigger] positions[j] < #[trigger] positions[k],
    ensures
        result matches Ok((new_place, new_row, new_values)) ==> {
            &&& new_place.is_of(level_bytes@, max_level@, new_row as nat, new_values as nat)
            &&& new_row == base + (positions[positions.len() - 1] - first) + 1
            &&& values_done@ <= new_values
            &&& final(value_of_row).len() == positions.len()
            &&& forall|k: int|
                0 <= k < positions.len() ==> is_value_of_row(
                    level_bytes@,
                    max_level@,
                    base + (positions[k] - first),
                    values_done@ as int,
                    #[trigger] final(value_of_row)[k],
                )
        },
{
    let row_count = positions.len();
    let mut cursor = LevelCursor::restore(level_bytes, place, max_level, row, values_done);
    let start_values = cursor.count_values();
    let last_row = base + (positions[row_count - 1] as usize - first);
    let mut k: usize = 0;
    while k < row_count
        invariant
            cursor.is_right(),
            cursor.level_bytes() == level_bytes@,
            cursor.max_level() == max_level@,
            start_values == values_done@,
            base + count <= usize::MAX,
            k <= row_count == positions.len() == value_of_row.len(),
            row_count > 0,
            last_row == base + (positions[row_count - 1] - first),
            forall|k: int| 0 <= k < positions.len() ==> first <= #[trigger] positions[k] < first + count,
            forall|j: int, k: int|
                0 <= j < k < positions.len() ==> #[trigger] positions[j] < #[trigger] positions[k],
            k < row_count ==> cursor.row() <= base + (positions[k as int] - first),
            k == row_count ==> cursor.row() == last_row + 1,
            forall|j: int|
                0 <= j < k ==> is_value_of_row(
                    level_bytes@,
                    max_level@,
                    base + (positions[j] - first),
                    start_values as int,
                    #[trigger] value_of_row[j],
                ),
        decreases row_count - k,
    {
        let target = base + (positions[k] as usize - first);
        let passed = cursor.count_rows();
        cursor.skip_rows(target - passed)?;
        proof {
            if k < row_count - 1 {
                assert(positions[k as int] < positions[row_count - 1]);
            }
        }
        let earlier = cursor.count_values();
        if cursor.is_in_long_run() {
            // The rows of a run all have a value or all have none: a value is as far from the
            // first one as its row is.
            let (alike, is_present) = cursor.take_same(last_row - target + 1)?;
            if earlier < start_values || alike >= u32::MAX as usize || earlier - start_values
                >= u32::MAX as usize - alike {
                return Err(create_error("a page has more values than can be counted"));
            }
            let before = earlier - start_values;
            let ghost first_of_run = k;
            while k < row_count && base + (positions[k] as usize - first) - target < alike
                invariant
                    base + count <= usize::MAX,
                    first_of_run <= k <= row_count == positions.len() == value_of_row.len(),
                    first_of_run < row_count,
                    target == base + (positions[first_of_run as int] - first),
                    0 < alike,
                    last_row == base + (positions[row_count - 1] - first),
                    target + alike <= last_row + 1,
                    before == earlier - start_values,
                    before + alike < u32::MAX,
                    forall|k: int|
                        0 <= k < positions.len() ==> first <= #[trigger] positions[k] < first + count,
                    forall|j: int, k: int|
                        0 <= j < k < positions.len() ==> #[trigger] positions[j] < #[trigger] positions[k],
                    forall|j: int|
                        first_of_run <= j < k ==> base + (#[trigger] positions[j] - first) < target
                            + alike,
                    forall|j: nat|
                        j < alike ==> #[trigger] level_says(
                            level_bytes@,
                            max_level@,
                            (target + j) as nat,
                        ) == Some(is_present),
                    forall|j: nat|
                        j < alike ==> #[trigger] values_before(
                            level_bytes@,
                            max_level@,
                            (target + j) as nat,
                        ) == earlier + if is_present {
                            j
                        } else {
                            0
                        },
                    forall|j: int|
                        0 <= j < k ==> is_value_of_row(
                            level_bytes@,
                            max_level@,
                            base + (positions[j] - first),
                            start_values as int,
                            #[trigger] value_of_row[j],
                        ),
                decreases row_count - k,
            {
                proof {
                    if first_of_run < k {
                        assert(positions[first_of_run as int] < positions[k as int]);
                    }
                }
                let offset = base + (positions[k] as usize - first) - target;
                let ghost values_before_this = value_of_row@;
                proof {
                    assert(level_says(level_bytes@, max_level@, (target + offset as nat) as nat)
                        == Some(is_present));
                    assert(values_before(level_bytes@, max_level@, (target + offset as nat) as nat)
                        == earlier + if is_present {
                        offset as nat
                    } else {
                        0
                    });
                }
                value_of_row[k] = if is_present {
                    (before + offset) as u32
                } else {
                    u32::MAX
                };
                proof {
                    assert forall|j: int| 0 <= j < k + 1 implies is_value_of_row(
                        level_bytes@,
                        max_level@,
                        base + (positions[j] - first),
                        start_values as int,
                        #[trigger] value_of_row[j],
                    ) by {
                        if j < k {
                            assert(value_of_row[j] == values_before_this[j]);
                        }
                    }
                }
                k += 1;
            }
            proof {
                if k < row_count {
                    assert(positions[first_of_run as int] <= positions[k as int]);
                } else {
                    assert(base + (positions[row_count - 1] - first) < target + alike);
                }
            }
            continue ;
        }
        // Rows that are asked for are often next to each other, so the marks of the next rows
        // are read once for all of them.
        let (taken, bits) = cursor.take_word(last_row - target + 1)?;
        if earlier < start_values || earlier - start_values >= u32::MAX as usize - 32 {
            return Err(create_error("a page has more values than can be counted"));
        }
        let before = (earlier - start_values) as u32;
        let ghost first_of_word = k;
        let mut is_in_word = true;
        while k < row_count && is_in_word
            invariant
                base + count <= usize::MAX,
                first_of_word <= k <= row_count == positions.len() == value_of_row.len(),
                first_of_word < row_count,
                target == base + (positions[first_of_word as int] - first),
                k == first_of_word ==> is_in_word,
                0 < taken <= 32,
                last_row == base + (positions[row_count - 1] - first),
                target + taken <= last_row + 1,
                before == earlier - start_values,
                before < u32::MAX - 32,
                forall|k: int|
                    0 <= k < positions.len() ==> first <= #[trigger] positions[k] < first + count,
                forall|j: int, k: int|
                    0 <= j < k < positions.len() ==> #[trigger] positions[j] < #[trigger] positions[k],
                forall|j: nat|
                    j < taken ==> {
                        &&& #[trigger] level_says(level_bytes@, max_level@, (target + j) as nat)
                            == Some(is_bit_set(bits, j))
                        &&& values_before(level_bytes@, max_level@, (target + j) as nat) == earlier
                            + ones_below(bits, j)
                    },
                !is_in_word ==> k < row_count && base + (positions[k as int] - first) >= target
                    + taken,
                forall|j: int|
                    first_of_word <= j < k ==> base + (#[trigger] positions[j] - first) < target
                        + taken,
                forall|j: int|
                    0 <= j < k ==> is_value_of_row(
                        level_bytes@,
                        max_level@,
                        base + (positions[j] - first),
                        start_values as int,
                        #[trigger] value_of_row[j],
                    ),
            decreases row_count - k + if is_in_word { 1int } else { 0 },
        {
            proof {
                if first_of_word < k {
                    assert(positions[first_of_word as int] < positions[k as int]);
                }
            }
            let offset = base + (positions[k] as usize - first) - target;
            if offset >= taken {
                is_in_word = false;
            } else {
                let ghost values_before_this = value_of_row@;
                proof {
                    assert(level_says(level_bytes@, max_level@, (target + offset as nat) as nat)
                        == Some(is_bit_set(bits, offset as nat)));
                }
                value_of_row[k] = if has_bit(bits, offset) {
                    before + count_ones_below(bits, offset) as u32
                } else {
                    u32::MAX
                };
                proof {
                    assert forall|j: int| 0 <= j < k + 1 implies is_value_of_row(
                        level_bytes@,
                        max_level@,
                        base + (positions[j] - first),
                        start_values as int,
                        #[trigger] value_of_row[j],
                    ) by {
                        if j < k {
                            assert(value_of_row[j] == values_before_this[j]);
                        }
                    }
                }
                k += 1;
            }
        }
        proof {
            if k == row_count {
                assert(base + (positions[row_count - 1] - first) < target + taken);
            }
        }
    }
    let new_values = cursor.count_values();
    if new_values < start_values {
        return Err(create_error("a page has more values than can be counted"));
    }
    Ok((cursor.place(), cursor.count_rows(), new_values))
}

/// Whether the values of a column of this type are read here, if the file stores them as
/// 32-bit integers.
pub open spec fn is_read_at_rows(column_type: Type) -> bool {
    column_type is Int32 || is_narrow_decimal(column_type)
}

pub fn can_read_at_rows(column_type: &Type) -> (can_read: bool)
    ensures
        can_read == is_read_at_rows(*column_type),
{
    match column_type {
        Type::Int32 => true,
        Type::Decimal { precision, .. } => *precision <= 18,
        _ => false,
    }
}

/// The 32 bits that the entry at `place` of a dictionary has.
spec fn entry_bits(dictionary: Seq<u8>, place: int) -> u32 {
    number_of(dictionary.subrange(place * 4, place * 4 + 4)) as u32
}

/// Whether `bits` are what a row has: the 32 bits that `stored` has for each row for which
/// `value_of_row` is not `u32::MAX`.
spec fn are_bits_of_rows(value_of_row: Seq<u32>, bits: Seq<u32>, stored: spec_fn(int) -> u32) -> bool {
    &&& bits.len() == value_of_row.len()
    &&& forall|k: int|
        0 <= k < value_of_row.len() && value_of_row[k] != u32::MAX ==> #[trigger] bits[k] == stored(
            k,
        )
}

/// Reads the entry of the dictionary at the place `number_of_row` says, for each row for which
/// `value_of_row` is not `u32::MAX`.
fn read_entries(
    dictionary: &[u8],
    value_of_row: &[u32],
    number_of_row: &[u32],
    bits_of_row: &mut [u32],
)
    requires
        value_of_row.len() == number_of_row.len() == old(bits_of_row).len(),
        forall|k: int|
            0 <= k < value_of_row.len() && value_of_row[k] != u32::MAX ==> (
            #[trigger] number_of_row[k]) < dictionary.len() / 4,
    ensures
        are_bits_of_rows(
            value_of_row@,
            final(bits_of_row)@,
            |k: int| entry_bits(dictionary@, number_of_row[k] as int),
        ),
{
    let row_count = value_of_row.len();
    let ghost stored = |k: int| entry_bits(dictionary@, number_of_row[k] as int);
    let mut k: usize = 0;
    while k < row_count
        invariant
            k <= row_count == value_of_row.len() == number_of_row.len() == bits_of_row.len(),
            stored == |k: int| entry_bits(dictionary@, number_of_row[k] as int),
            forall|k: int|
                0 <= k < value_of_row.len() && value_of_row[k] != u32::MAX ==> (
                #[trigger] number_of_row[k]) < dictionary.len() / 4,
            forall|j: int|
                0 <= j < k && value_of_row[j] != u32::MAX ==> #[trigger] bits_of_row[j] == stored(j),
        decreases row_count - k,
    {
        let ghost earlier = bits_of_row@;
        if value_of_row[k] != u32::MAX {
            let place = number_of_row[k] as usize;
            bits_of_row[k] = read_u32(dictionary, place * 4);
        }
        proof {
            assert forall|j: int| 0 <= j < k + 1 && value_of_row[j] != u32::MAX implies
                #[trigger] bits_of_row[j] == stored(j) by {
                if j < k {
                    assert(bits_of_row[j] == earlier[j]);
                }
            }
        }
        k += 1;
    }
}

/// Whether `values` are what rows have whose values are stored as `bits_of_row`, where they
/// have one: no value for a row for which `value_of_row` is `u32::MAX`.
spec fn are_values_of_bits(
    values: Seq<Value>,
    column_type: Type,
    value_of_row: Seq<u32>,
    bits_of_row: Seq<u32>,
) -> bool {
    &&& values.len() == value_of_row.len()
    &&& forall|k: int|
        0 <= k < value_of_row.len() ==> Some(#[trigger] values[k]) == if value_of_row[k]
            == u32::MAX {
            Some(Value::Null)
        } else {
            value_of_32_bits(bits_of_row[k], column_type)
        }
}

/// A mark for each row that has a value: one for which `value_of_row` is not `u32::MAX`.
fn mark_rows_with_values(allocator: &mut SlabAllocator, value_of_row: &[u32]) -> (marks:
    BitmapBuilder)
    requires
        value_of_row.len() <= MAX_NEW_ROWS,
    ensures
        marks.values().len() == value_of_row.len(),
        forall|j: int|
            0 <= j < value_of_row.len() ==> #[trigger] marks.values()[j] == (value_of_row[j]
                != u32::MAX),
{
    let row_count = value_of_row.len();
    let mut marks = BitmapBuilder::with_capacity(allocator, row_count);
    // The rows from this one on have no mark yet. They all have a value, so they get their marks
    // together.
    let mut unmarked: usize = 0;
    let mut k: usize = 0;
    while k < row_count
        invariant
            unmarked <= k <= row_count == value_of_row.len(),
            forall|j: int| unmarked <= j < k ==> #[trigger] value_of_row[j] != u32::MAX,
            marks.values().len() == unmarked,
            marks.capacity() == row_count,
            forall|j: int|
                0 <= j < unmarked ==> #[trigger] marks.values()[j] == (value_of_row[j] != u32::MAX),
        decreases row_count - k,
    {
        if value_of_row[k] == u32::MAX {
            let ghost earlier = marks.values();
            marks.append_run(true, k - unmarked);
            marks.append_run(false, 1);
            unmarked = k + 1;
            proof {
                assert forall|j: int| 0 <= j < unmarked implies #[trigger] marks.values()[j] == (
                value_of_row[j] != u32::MAX) by {
                    if j < earlier.len() {
                        assert(marks.values()[j] == earlier[j]);
                    }
                }
            }
        }
        k += 1;
    }
    marks.append_run(true, row_count - unmarked);
    marks
}

/// Writes the integers that are stored as `bits_of_row`.
fn write_integers(bits_of_row: &[u32], integers: &mut [i32])
    requires
        bits_of_row.len() == old(integers).len(),
    ensures
        final(integers).len() == old(integers).len(),
        forall|j: int|
            0 <= j < bits_of_row.len() ==> #[trigger] final(integers)[j] == bits_of_row[j] as i32,
{
    let mut k: usize = 0;
    while k < bits_of_row.len() && k < integers.len()
        invariant
            k <= bits_of_row.len() == integers.len(),
            integers.len() == old(integers).len(),
            forall|j: int| 0 <= j < k ==> #[trigger] integers[j] == bits_of_row[j] as i32,
        decreases bits_of_row.len() - k,
    {
        integers[k] = bits_of_row[k] as i32;
        k += 1;
    }
}

/// Writes the digits that are stored as `bits_of_row`, and says whether those of each row that
/// has a value are less than `limit` from zero.
fn write_digits(value_of_row: &[u32], bits_of_row: &[u32], limit: i64, digits: &mut [i64]) -> (are_in_limit:
    bool)
    requires
        0 < limit,
        value_of_row.len() == bits_of_row.len() == old(digits).len(),
    ensures
        final(digits).len() == old(digits).len(),
        forall|j: int|
            0 <= j < bits_of_row.len() ==> #[trigger] final(digits)[j]
                == bits_of_row[j] as i32 as i64,
        are_in_limit ==> forall|j: int|
            0 <= j < bits_of_row.len() && value_of_row[j] != u32::MAX ==> -limit
                < #[trigger] final(digits)[j] < limit,
{
    let mut are_in_limit = true;
    let mut k: usize = 0;
    while k < bits_of_row.len() && k < value_of_row.len() && k < digits.len()
        invariant
            0 < limit,
            k <= value_of_row.len() == bits_of_row.len() == digits.len(),
            digits.len() == old(digits).len(),
            forall|j: int| 0 <= j < k ==> #[trigger] digits[j] == bits_of_row[j] as i32 as i64,
            are_in_limit ==> forall|j: int|
                0 <= j < k && value_of_row[j] != u32::MAX ==> -limit < #[trigger] digits[j] < limit,
        decreases bits_of_row.len() - k,
    {
        let number = bits_of_row[k] as i32 as i64;
        digits[k] = number;
        if value_of_row[k] != u32::MAX && (number <= -limit || number >= limit) {
            are_in_limit = false;
        }
        k += 1;
    }
    are_in_limit
}

/// A column of 32-bit integers with the values that are stored as `bits_of_row`.
fn create_column_of_integers(
    allocator: &mut SlabAllocator,
    value_of_row: &[u32],
    bits_of_row: &[u32],
) -> (result: Result<ArrayRef, UnaryError>)
    requires
        value_of_row.len() == bits_of_row.len() <= MAX_NEW_ROWS,
    ensures
        result matches Ok(column) ==> {
            &&& column.column_type() == Type::Int32
            &&& are_values_of_bits(column.values(), Type::Int32, value_of_row@, bits_of_row@)
        },
{
    let row_count = value_of_row.len();
    let mut integers = create_slab_column::<i32>(allocator, row_count)?;
    write_integers(bits_of_row, integers.spare_mut(row_count));
    let marks = mark_rows_with_values(allocator, value_of_row);
    let ghost all_integers = integers.values();
    let ghost all_marks = marks.values();
    let column = create_column_with_nulls(integers, marks);
    proof {
        assert forall|k: int| 0 <= k < value_of_row.len() implies Some(#[trigger] column.values()[k])
            == if value_of_row[k] == u32::MAX {
            Some(Value::Null)
        } else {
            value_of_32_bits(bits_of_row[k], Type::Int32)
        } by {
            assert(all_marks[k] == (value_of_row[k] != u32::MAX));
            assert(all_integers[k] == bits_of_row[k] as i32);
        }
    }
    Ok(column)
}

/// A column of decimals with the digits that are stored as `bits_of_row`. Fails if a row has
/// more digits than the column can have.
fn create_column_of_decimals(
    allocator: &mut SlabAllocator,
    column_type: &Type,
    value_of_row: &[u32],
    bits_of_row: &[u32],
) -> (result: Result<ArrayRef, UnaryError>)
    requires
        is_narrow_decimal(*column_type),
        value_of_row.len() == bits_of_row.len() <= MAX_NEW_ROWS,
    ensures
        result matches Ok(column) ==> {
            &&& column.column_type() == *column_type
            &&& are_values_of_bits(column.values(), *column_type, value_of_row@, bits_of_row@)
        },
{
    let Type::Decimal { precision, .. } = column_type else {
        return Err(create_error("a column of decimals has another type"));
    };
    let ghost digit_count = *precision as nat;
    let limit = find_power_of_ten(*precision as u32) as i64;
    let row_count = value_of_row.len();
    let mut digits = create_slab_column::<i64>(allocator, row_count)?;
    if !write_digits(value_of_row, bits_of_row, limit, digits.spare_mut(row_count)) {
        return Err(create_error("a decimal has more digits than its column can have"));
    }
    let marks = mark_rows_with_values(allocator, value_of_row);
    let ghost all_digits = digits.values();
    let ghost all_marks = marks.values();
    proof {
        assert forall|k: int| 0 <= k < value_of_row.len() && value_of_row[k] != u32::MAX implies {
            &&& #[trigger] all_digits[k] == bits_of_row[k] as i32 as i64
            &&& has_digits(all_digits[k] as int, digit_count)
        } by {}
    }
    let column = create_decimal_column(digits, Some(marks), column_type)?;
    proof {
        assert forall|k: int| 0 <= k < value_of_row.len() implies Some(#[trigger] column.values()[k])
            == if value_of_row[k] == u32::MAX {
            Some(Value::Null)
        } else {
            value_of_32_bits(bits_of_row[k], *column_type)
        } by {
            assert(all_marks[k] == (value_of_row[k] != u32::MAX));
            if value_of_row[k] != u32::MAX {
                assert(all_digits[k] == bits_of_row[k] as i32 as i64);
                assert(has_digits(all_digits[k] as int, digit_count));
            }
        }
    }
    Ok(column)
}

/// A column of type `column_type` with the values that are stored as `bits_of_row`.
fn create_column_of_bits(
    allocator: &mut SlabAllocator,
    column_type: &Type,
    value_of_row: &[u32],
    bits_of_row: &[u32],
) -> (result: Result<ArrayRef, UnaryError>)
    requires
        is_read_at_rows(*column_type),
        value_of_row.len() == bits_of_row.len() <= MAX_NEW_ROWS,
    ensures
        result matches Ok(column) ==> {
            &&& column.column_type() == *column_type
            &&& are_values_of_bits(column.values(), *column_type, value_of_row@, bits_of_row@)
        },
{
    match column_type {
        Type::Int32 => create_column_of_integers(allocator, value_of_row, bits_of_row),
        _ => create_column_of_decimals(allocator, column_type, value_of_row, bits_of_row),
    }
}

/// What a page has in a row follows from the level of the row: no value, or the one of its
/// values that comes after those of the rows before.
proof fn a_row_has_what_its_level_says(
    page: Seq<u8>,
    max_level: nat,
    row: nat,
    encoding: ValueEncoding,
    column_type: Type,
)
    requires
        split_page(page, max_level) is Some,
        level_says(split_page(page, max_level)->Some_0.0, max_level, row) is Some,
    ensures
        value_in_page(page, max_level, row, encoding, PhysicalType::Int32, column_type) == {
            let (level_bytes, value_bytes) = split_page(page, max_level)->Some_0;
            if level_says(level_bytes, max_level, row)->Some_0 {
                encoded_value(
                    value_bytes,
                    encoding,
                    PhysicalType::Int32,
                    column_type,
                    values_before(level_bytes, max_level, row),
                )
            } else {
                Some(Value::Null)
            }
        },
{
    hide(encoded_value);
}

/// A row of a page with positions in a dictionary has the value that the entry is whose place
/// was read for it, or no value.
proof fn a_row_has_its_entry(
    page: Seq<u8>,
    max_level: nat,
    row: nat,
    dictionary: Seq<u8>,
    values_done: int,
    value_count: int,
    value: u32,
    number: u32,
    column_type: Type,
)
    requires
        split_page(page, max_level) matches Some((level_bytes, value_bytes)) && {
            &&& is_value_of_row(level_bytes, max_level, row as int, values_done, value)
            &&& 0 <= values_done <= page_positions(value_bytes).len()
            &&& is_number_of_row(
                page_positions(value_bytes).skip(values_done),
                value_count,
                (dictionary.len() / 4) as int,
                value,
                number,
            )
        },
    ensures
        value_in_page(
            page,
            max_level,
            row,
            ValueEncoding::Dictionary(dictionary),
            PhysicalType::Int32,
            column_type,
        ) == if value == u32::MAX {
            Some(Value::Null)
        } else {
            value_of_32_bits(entry_bits(dictionary, number as int), column_type)
        },
{
    hide(value_in_page);
    let (level_bytes, value_bytes) = split_page(page, max_level)->Some_0;
    a_row_has_what_its_level_says(
        page,
        max_level,
        row,
        ValueEncoding::Dictionary(dictionary),
        column_type,
    );
    if value != u32::MAX {
        let earlier = values_before(level_bytes, max_level, row);
        let places = page_positions(value_bytes);
        assert(places.skip(values_done)[value as int] == places[earlier as int]);
        let place = places[earlier as int];
        assert(bytes_at(dictionary, 4, place) == Some(
            dictionary.subrange(place as int * 4, place as int * 4 + 4),
        ));
    }
}

/// A row of a page with differences has the value that the number at its place is, or no
/// value.
proof fn a_row_has_its_number(
    page: Seq<u8>,
    max_level: nat,
    row: nat,
    numbers: Seq<u64>,
    values_done: int,
    value: u32,
    column_type: Type,
)
    requires
        split_page(page, max_level) matches Some((level_bytes, value_bytes)) && {
            &&& is_value_of_row(level_bytes, max_level, row as int, values_done, value)
            &&& numbers_from_differences(value_bytes) matches Some((all, _)) && all == numbers
        },
        0 <= values_done,
        value != u32::MAX ==> values_done + value < numbers.len(),
    ensures
        value_in_page(
            page,
            max_level,
            row,
            ValueEncoding::DeltaBinaryPacked,
            PhysicalType::Int32,
            column_type,
        ) == if value == u32::MAX {
            Some(Value::Null)
        } else {
            value_of_32_bits(numbers[values_done + value] as u32, column_type)
        },
{
    hide(value_in_page);
    if value != u32::MAX {
        let (_, value_bytes) = split_page(page, max_level).unwrap();
        a_page_has_each_number(value_bytes, (values_done + value) as nat);
    }
    a_row_has_what_its_level_says(
        page,
        max_level,
        row,
        ValueEncoding::DeltaBinaryPacked,
        column_type,
    );
}

/// How a page that is being read has its keys.
enum SparseValues {
    /// As positions in a dictionary. The reader is at the position of the next key.
    Positions(RunReader),
    /// As differences. The cursor is where they were added up to.
    Differences(DifferenceCursor),
}

/// A page of a column of which some rows are read. The next range often has rows after those
/// that were read.
struct OpenSparsePage {
    page: Arc<StoredPage>,
    row_count: usize,
    /// The level that a row with a key has. It is 0 if no key can be missing.
    max_level: u16,
    /// All bytes of the page.
    bytes: Bytes,
    /// Where the levels of the rows start that were not passed yet.
    place: LevelPlace,
    /// How many rows were passed.
    row: usize,
    /// How many of them have a key.
    values_done: usize,
    values: SparseValues,
    /// The bytes of the dictionary, if the page has positions in one.
    dictionary: Ghost<Seq<u8>>,
}

impl OpenSparsePage {
    /// How the page stores its keys.
    spec fn encoding(&self) -> ValueEncoding {
        match self.values {
            SparseValues::Positions(_) => ValueEncoding::Dictionary(self.dictionary@),
            SparseValues::Differences(_) => ValueEncoding::DeltaBinaryPacked,
        }
    }

    spec fn level_bytes(&self) -> Seq<u8> {
        split_page(buffer_bytes(self.bytes), self.max_level as nat)->Some_0.0
    }

    spec fn value_bytes(&self) -> Seq<u8> {
        split_page(buffer_bytes(self.bytes), self.max_level as nat)->Some_0.1
    }

    spec fn is_valid(&self) -> bool {
        let max_level = self.max_level as nat;
        let value_bytes = self.value_bytes();
        &&& self.row_count == self.page.row_count()
        &&& joined_bytes_of(self.page.bytes()) == Some(buffer_bytes(self.bytes))
        &&& split_page(buffer_bytes(self.bytes), max_level) is Some
        &&& self.place.is_of(
            self.level_bytes(),
            max_level,
            self.row as nat,
            self.values_done as nat,
        )
        &&& match self.values {
            SparseValues::Positions(reader) => {
                &&& self.page.bytes() is Dictionary
                &&& value_bytes.len() > 0
                &&& reader.is_in(value_bytes.skip(1))
                &&& self.values_done <= page_positions(value_bytes).len()
                &&& reader.numbers_left(value_bytes.skip(1)) == page_positions(value_bytes).skip(
                    self.values_done as int,
                )
            },
            SparseValues::Differences(cursor) => {
                &&& self.page.bytes() is DeltaBinaryPacked
                &&& cursor.is_in(value_bytes)
            },
        }
    }

    /// The value of the page's row at `row`, for a column of type `column_type`.
    spec fn value(&self, row: int, column_type: Type) -> Option<Value> {
        value_in_page(
            buffer_bytes(self.bytes),
            self.max_level as nat,
            row as nat,
            self.encoding(),
            PhysicalType::Int32,
            column_type,
        )
    }

    /// Whether this is the same page, but maybe with other rows passed.
    spec fn has_same_page(&self, other: Self) -> bool {
        &&& self.page == other.page
        &&& self.row_count == other.row_count
        &&& self.max_level == other.max_level
        &&& self.bytes == other.bytes
        &&& self.dictionary == other.dictionary
        &&& self.encoding() == other.encoding()
    }

    /// Whether this is the page at `i` of a column that the file stores as 32-bit integers.
    spec fn is_page_at(&self, stored: StoredColumn<'_>, i: int) -> bool {
        &&& self.is_valid()
        &&& *self.page == *stored.pages()[i]
        &&& self.max_level == stored.max_definition_level()
        &&& stored.physical_type() == PhysicalType::Int32
        &&& self.values is Positions ==> (stored.dictionary_page() matches Some(dictionary)
            && joined(dictionary.buffers@) == self.dictionary@)
    }

    /// Starts before the first row of a page. If it has positions in a dictionary, that has the
    /// bytes `dictionary`. `None` if the page stores its values in another way than these two,
    /// or if they are nested.
    fn open(
        allocator: &mut SlabAllocator,
        page: &Arc<StoredPage>,
        max_level: u16,
        dictionary: Ghost<Seq<u8>>,
    ) -> (result: Result<Option<Self>, UnaryError>)
        ensures
            result matches Ok(Some(open)) ==> {
                &&& open.is_valid()
                &&& *open.page == **page
                &&& open.row == 0
                &&& open.max_level == max_level
                &&& open.dictionary@ == dictionary@
                &&& (open.values is Positions) == (page.bytes() is Dictionary)
            },
    {
        if max_level > 1 {
            return Ok(None);
        }
        let row_count = page.row_count() as usize;
        let encoded = page.bytes();
        let buffers = match encoded {
            PageBytes::Dictionary(buffers) | PageBytes::DeltaBinaryPacked(buffers) => buffers,
            _ => {
                return Ok(None);
            },
        };
        let joined = join_buffers(allocator, buffers)?;
        let bytes: &[u8] = &joined;
        let parts = find_page_parts(bytes, max_level)?;
        let cursor = LevelCursor::new(parts.levels, max_level)?;
        let place = cursor.place();
        let values = match encoded {
            PageBytes::Dictionary(_) => {
                if parts.values.len() == 0 {
                    return Ok(None);
                }
                let width = parts.values[0] as u32;
                if width > MAX_WIDTH {
                    return Err(create_error("the positions of a page have too many bits"));
                }
                proof {
                    assert(page_positions(parts.values@).skip(0) =~= page_positions(
                        parts.values@,
                    ));
                }
                SparseValues::Positions(RunReader::new(skip_bytes(parts.values, 1), width))
            },
            _ => {
                let Some(cursor) = DifferenceCursor::open(parts.values)? else {
                    return Ok(None);
                };
                SparseValues::Differences(cursor)
            },
        };
        Ok(
            Some(
                OpenSparsePage {
                    page: page.clone(),
                    row_count,
                    max_level,
                    bytes: joined,
                    place,
                    row: 0,
                    values_done: 0,
                    values,
                    dictionary,
                },
            ),
        )
    }

    /// Reads what the rows at `positions` of the row group have, which ascend: for each, into
    /// `value_of_row` whether it has a value (`u32::MAX` if not), and into `bits_of_row` the 32
    /// bits that its value is stored as. The rows are among the `count` rows from the one at
    /// `first` of the row group on, which is the row at `base` of the page. `dictionary` has
    /// the bytes of the dictionary, if the page has positions in one.
    fn read_bits_at(
        &mut self,
        allocator: &mut SlabAllocator,
        base: usize,
        first: usize,
        count: usize,
        positions: &[u32],
        dictionary: &[u8],
        value_of_row: &mut [u32],
        bits_of_row: &mut [u32],
        column_type: Ghost<Type>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_valid(),
            old(self).row <= base,
            base + count <= old(self).row_count,
            0 < positions.len() <= MAX_NEW_ROWS,
            old(value_of_row).len() == positions.len(),
            old(bits_of_row).len() == positions.len(),
            forall|k: int|
                0 <= k < positions.len() ==> first <= #[trigger] positions[k] < first + count,
            forall|j: int, k: int|
                0 <= j < k < positions.len() ==> #[trigger] positions[j] < #[trigger] positions[k],
            old(self).values is Positions ==> dictionary@ == old(self).dictionary@,
        ensures
            result is Ok ==> {
                &&& final(value_of_row).len() == positions.len()
                &&& final(bits_of_row).len() == positions.len()
                &&& final(self).is_valid()
                &&& final(self).has_same_page(*old(self))
                &&& forall|k: int|
                    0 <= k < positions.len() ==> #[trigger] old(self).value(
                        base + (positions[k] - first),
                        column_type@,
                    ) == if final(value_of_row)[k] == u32::MAX {
                        Some(Value::Null)
                    } else {
                        value_of_32_bits(final(bits_of_row)[k], column_type@)
                    }
            },
    {
        hide(value_in_page);
        hide(encoded_value);
        let ghost before = *self;
        let ghost page_bytes = buffer_bytes(self.bytes);
        let ghost max_level = self.max_level as nat;
        let start = self.values_done;
        let ghost done = start as int;
        let row_count = positions.len();
        let page: &[u8] = &self.bytes;
        let parts = find_page_parts(page, self.max_level)?;
        let (place, row, values_done) = find_values_of_rows(
            parts.levels,
            self.place,
            base,
            first,
            count,
            positions,
            value_of_row,
            Ghost(max_level),
            Ghost(self.row as nat),
            Ghost(start as nat),
        )?;
        let value_count = values_done - start;
        if value_count > u32::MAX as usize {
            return Err(create_error("a page has more values than can be counted"));
        }
        match &mut self.values {
            SparseValues::Positions(reader) => {
                let mut numbers_column = create_slab_column::<u32>(allocator, row_count)?;
                let number_of_row = numbers_column.spare_mut(row_count);
                let limit = dictionary.len() / 4;
                let ghost places = page_positions(parts.values@).skip(done);
                read_numbers_at(
                    reader,
                    skip_bytes(parts.values, 1),
                    value_count,
                    value_of_row,
                    number_of_row,
                    limit,
                )?;
                read_entries(dictionary, value_of_row, number_of_row, bits_of_row);
                proof {
                    assert(page_positions(parts.values@).skip(done).skip(value_count as int)
                        =~= page_positions(parts.values@).skip(values_done as int));
                    assert forall|k: int| 0 <= k < positions.len() implies #[trigger] before.value(
                        base + (positions[k] - first),
                        column_type@,
                    ) == if value_of_row[k] == u32::MAX {
                        Some(Value::Null)
                    } else {
                        value_of_32_bits(bits_of_row[k], column_type@)
                    } by {
                        assert(is_number_of_row(
                            places,
                            value_count as int,
                            limit as int,
                            value_of_row[k],
                            number_of_row[k],
                        ));
                        a_row_has_its_entry(
                            page_bytes,
                            max_level,
                            (base + (positions[k] - first)) as nat,
                            dictionary@,
                            done,
                            value_count as int,
                            value_of_row[k],
                            number_of_row[k],
                            column_type@,
                        );
                        if value_of_row[k] != u32::MAX {
                            assert(bits_of_row[k] == entry_bits(
                                dictionary@,
                                number_of_row[k] as int,
                            ));
                        }
                    }
                }
            },
            SparseValues::Differences(cursor) => {
                read_numbers_at_places(cursor, parts.values, start, value_of_row, bits_of_row)?;
                proof {
                    let all = numbers_from_differences(parts.values@)->Some_0.0;
                    assert forall|k: int| 0 <= k < positions.len() implies #[trigger] before.value(
                        base + (positions[k] - first),
                        column_type@,
                    ) == if value_of_row[k] == u32::MAX {
                        Some(Value::Null)
                    } else {
                        value_of_32_bits(bits_of_row[k], column_type@)
                    } by {
                        if value_of_row[k] != u32::MAX {
                            assert(start + value_of_row[k] < all.len());
                            assert(bits_of_row[k] == all[start + value_of_row[k]] as u32);
                        }
                        a_row_has_its_number(
                            page_bytes,
                            max_level,
                            (base + (positions[k] - first)) as nat,
                            all,
                            done,
                            value_of_row[k],
                            column_type@,
                        );
                    }
                }
            },
        }
        self.place = place;
        self.row = row;
        self.values_done = values_done;
        Ok(())
    }
}

/// What an open page has in a row is what the table has there.
proof fn a_row_has_the_value_of_its_page(
    open: OpenSparsePage,
    stored: StoredColumn<'_>,
    i: int,
    range: DecodeRange,
    column: int,
    row: int,
)
    requires
        are_in_order(stored.pages()@),
        0 <= i < stored.pages().len(),
        0 <= row < stored.pages()[i].row_count(),
        open.is_page_at(stored, i),
        has_values_of(stored, range, column),
        stored.pages()[i].first_row() + row < range.request().row_group_rows().len(),
    ensures
        open.value(row, type_in_range(range, column)) matches Some(value) ==> value_in_table(
            range,
            column,
            stored.pages()[i].first_row() + row,
        ) == value,
{
    hide(value_in_page);
    let position = stored.pages()[i].first_row() + row;
    let column_type = type_in_range(range, column);
    assert(has_position(*stored.pages()[i], position));
    a_page_has_the_value(stored, i, position);
    assert(encoded_page(stored.pages()[i].bytes(), stored.dictionary_page()) == Some(
        (buffer_bytes(open.bytes), open.encoding()),
    ));
    assert(stored_at(stored, column_type, position) == open.value(row, column_type));
}

/// Whether each of `kept` is valid.
pub open spec fn are_all_kept(kept: Seq<KeptSparseKeys>) -> bool {
    forall|column: int| 0 <= column < kept.len() ==> (#[trigger] kept[column]).is_valid()
}

/// What a selector keeps between ranges of a column of which it reads some rows.
pub struct KeptSparseKeys {
    open: Option<OpenSparsePage>,
    /// The dictionary that the open page has positions in, if it has.
    dictionary: Option<Bytes>,
}

impl KeptSparseKeys {
    pub closed spec fn is_valid(&self) -> bool {
        self.open matches Some(open) ==> {
            &&& open.is_valid()
            &&& open.values is Positions ==> (self.dictionary matches Some(dictionary)
                && buffer_bytes(dictionary) == open.dictionary@)
        }
    }

    pub fn create() -> (kept: Self)
        ensures
            kept.is_valid(),
    {
        KeptSparseKeys { open: None, dictionary: None }
    }
}

/// Opens the page of `stored` that has the row at `first` of its row group and the `count - 1`
/// rows after it, unless it is open and no row from that one on was passed. Returns which page
/// that is, and which of its rows the one at `first` is. `None` if no page has them all, or if
/// the page is not stored in a way that is read here.
fn go_to_page(
    kept: &mut KeptSparseKeys,
    allocator: &mut SlabAllocator,
    stored: StoredColumn<'_>,
    first: usize,
    count: usize,
) -> (result: Result<Option<(Ghost<int>, usize)>, UnaryError>)
    requires
        old(kept).is_valid(),
        0 < count,
    ensures
        result is Ok ==> final(kept).is_valid(),
        result matches Ok(Some((i, base))) ==> {
            &&& are_in_order(stored.pages()@)
            &&& 0 <= i@ < stored.pages().len()
            &&& final(kept).open matches Some(open) && {
                &&& open.is_page_at(stored, i@)
                &&& stored.pages()[i@].first_row() + base == first
                &&& open.row <= base
                &&& base + count <= open.row_count
            }
        },
{
    match stored.physical_type() {
        PhysicalType::Int32 => {},
        _ => {
            return Ok(None);
        },
    }
    let pages = stored.pages();
    let mut i: usize = 0;
    while i < pages.len()
        invariant
            pages == stored.pages(),
            i <= pages.len(),
        decreases pages.len() - i,
    {
        let page_first = pages[i].first_row() as usize;
        if page_first <= first && first - page_first < pages[i].row_count() as usize {
            break ;
        }
        i += 1;
    }
    if i == pages.len() {
        return Ok(None);
    }
    let page = &pages[i];
    let page_first = page.first_row() as usize;
    let page_rows = page.row_count() as usize;
    if first < page_first || first - page_first >= page_rows {
        return Ok(None);
    }
    let base = first - page_first;
    if count > page_rows - base {
        // The rows are in more than one page.
        return Ok(None);
    }
    let max_level = stored.max_definition_level();
    let ghost mut dictionary_bytes = Seq::<u8>::empty();
    match page.bytes() {
        PageBytes::Dictionary(_) => {
            let Some(dictionary_page) = stored.dictionary_page() else {
                return Ok(None);
            };
            if dictionary_page.buffers.len() != 1 {
                return Ok(None);
            }
            let dictionary = join_buffers(allocator, &dictionary_page.buffers)?;
            let is_same = match &kept.dictionary {
                Some(kept_dictionary) => is_same_buffer(kept_dictionary, &dictionary),
                None => false,
            };
            proof {
                dictionary_bytes = buffer_bytes(dictionary);
            }
            if !is_same {
                kept.open = None;
                kept.dictionary = Some(dictionary);
            }
        },
        PageBytes::DeltaBinaryPacked(_) => {},
        _ => {
            return Ok(None);
        },
    }
    let can_go_on = match &kept.open {
        Some(open) => is_same_page(&open.page, page) && open.max_level == max_level && open.row
            <= base,
        None => false,
    };
    if !can_go_on {
        kept.open = None;
        let Some(open) = OpenSparsePage::open(allocator, page, max_level, Ghost(dictionary_bytes))?
        else {
            return Ok(None);
        };
        kept.open = Some(open);
    }
    Ok(Some((Ghost(i as int), base)))
}

/// Reads what the rows at `positions` have from the open page, whose row at `base` is the one
/// at `first` of its row group, and which has the `count - 1` rows after it.
fn read_bits_of_open_page(
    kept: &mut KeptSparseKeys,
    allocator: &mut SlabAllocator,
    base: usize,
    first: usize,
    count: usize,
    positions: &[u32],
    value_of_row: &mut [u32],
    bits_of_row: &mut [u32],
    column_type: Ghost<Type>,
) -> (result: Result<(), UnaryError>)
    requires
        old(kept).is_valid(),
        old(kept).open matches Some(open) && open.row <= base && base + count <= open.row_count,
        0 < positions.len() <= MAX_NEW_ROWS,
        old(value_of_row).len() == positions.len(),
        old(bits_of_row).len() == positions.len(),
        forall|k: int| 0 <= k < positions.len() ==> first <= #[trigger] positions[k] < first + count,
        forall|j: int, k: int|
            0 <= j < k < positions.len() ==> #[trigger] positions[j] < #[trigger] positions[k],
    ensures
        result is Ok ==> {
            let open = old(kept).open->Some_0;
            &&& final(value_of_row).len() == positions.len()
            &&& final(bits_of_row).len() == positions.len()
            &&& final(kept).is_valid()
            &&& forall|k: int|
                0 <= k < positions.len() ==> #[trigger] open.value(
                    base + (positions[k] - first),
                    column_type@,
                ) == if final(value_of_row)[k] == u32::MAX {
                    Some(Value::Null)
                } else {
                    value_of_32_bits(final(bits_of_row)[k], column_type@)
                }
        },
{
    hide(value_in_page);
    hide(encoded_value);
    let Some(open) = &mut kept.open else {
        return Err(create_error("a page was not opened"));
    };
    let has_positions = match &open.values {
        SparseValues::Positions(_) => true,
        SparseValues::Differences(_) => false,
    };
    if has_positions {
        let Some(dictionary) = &kept.dictionary else {
            return Err(create_error("the dictionary of a page is missing"));
        };
        let entries: &[u8] = dictionary;
        open.read_bits_at(
            allocator,
            base,
            first,
            count,
            positions,
            entries,
            value_of_row,
            bits_of_row,
            column_type,
        )
    } else {
        let no_entries: [u8; 0] = [];
        open.read_bits_at(
            allocator,
            base,
            first,
            count,
            positions,
            &no_entries,
            value_of_row,
            bits_of_row,
            column_type,
        )
    }
}

/// Reads the values that `column` of `range` has in the rows at `positions`: positions in the
/// row group, which ascend and are among the `count` rows of the range from `first` on. `None`
/// if the column is not stored in a way that is read here.
pub fn read_keys_at_rows(
    kept: &mut KeptSparseKeys,
    allocator: &mut SlabAllocator,
    range: &DecodeRange,
    column: usize,
    column_type: &Type,
    first: usize,
    count: usize,
    positions: &[u32],
) -> (result: Result<Option<ArrayRef>, UnaryError>)
    requires
        old(kept).is_valid(),
        column < range.request().columns.len(),
        *column_type == type_in_range(*range, column as int),
        is_read_at_rows(*column_type),
        first + count <= range.request().row_group_rows().len(),
        0 < count,
        0 < positions.len() <= MAX_NEW_ROWS,
        forall|k: int| 0 <= k < positions.len() ==> first <= #[trigger] positions[k] < first + count,
        forall|j: int, k: int|
            0 <= j < k < positions.len() ==> #[trigger] positions[j] < #[trigger] positions[k],
    ensures
        result is Ok ==> final(kept).is_valid(),
        result matches Ok(Some(values)) ==> are_values_in_rows(
            *range,
            column as int,
            RowsToRead::At(positions),
            values,
        ),
{
    hide(value_in_page);
    hide(encoded_value);
    let Some(stored) = range.stored_column(column) else {
        return Ok(None);
    };
    let Some((page_index, base)) = go_to_page(kept, allocator, stored, first, count)? else {
        return Ok(None);
    };
    let ghost i = page_index@;
    let ghost before = kept.open->Some_0;
    let row_count = positions.len();
    let mut values_column = create_slab_column::<u32>(allocator, row_count)?;
    let value_of_row = values_column.spare_mut(row_count);
    let mut bits_column = create_slab_column::<u32>(allocator, row_count)?;
    let bits_of_row = bits_column.spare_mut(row_count);
    read_bits_of_open_page(
        kept,
        allocator,
        base,
        first,
        count,
        positions,
        value_of_row,
        bits_of_row,
        Ghost(*column_type),
    )?;
    let values = create_column_of_bits(allocator, column_type, value_of_row, bits_of_row)?;
    proof {
        let rows = RowsToRead::At(positions);
        assert forall|k: int| 0 <= k < rows.len() implies #[trigger] value_in_table(
            *range,
            column as int,
            rows.position(k),
        ) == values.values()[k] by {
            a_row_has_the_value_of_its_page(
                before,
                stored,
                i,
                *range,
                column as int,
                base + (positions[k] - first),
            );
            assert(before.value(base + (positions[k] - first), *column_type) == Some(
                values.values()[k],
            ));
        }
    }
    Ok(Some(values))
}

} // verus!
