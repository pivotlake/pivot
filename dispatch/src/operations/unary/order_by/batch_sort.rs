//! Batch-level ordering helpers used before runs enter the k-way merge.
//!
//! A helper that compares through the key columns takes the
//! [`KeyOrdering`] bound to the batches its positions name.

use std::cmp::Ordering;

use super::keys::{KeyOrdering, KeyedRow, PackedKeyPrefix, SortKey};
use crate::RECORD_BATCH_SIZE;

/// A merge output slice is capped at one normal record batch.
pub(super) const MERGE_SLICE_ROWS: usize = RECORD_BATCH_SIZE;

/// The most key bytes that [`KeyedRow::sort_by_radix`] orders rows by. Rows
/// that agree on those bytes are then ordered by comparing them. With fewer
/// bytes more is left to the comparisons: 4 bytes measured slower than 8 on
/// a key of four columns, and the same on keys of one column.
const RADIX_KEY_BYTES: usize = 8;

/// The fewest rows that are ordered by a radix sort. Before a radix sort
/// moves a row it counts, for every key byte, how many rows hold each of the
/// byte's 256 values, and shorter lists go to the standard library's sorts
/// instead of paying for that. The number is not tuned.
const MIN_RADIX_ROWS: usize = 1024;

/// Sorts `rows`, each a `(chunk, row)` position into the ordering's chunks,
/// from lowest key to highest. The ordering must have those chunks as both its
/// left and right input.
///
/// With `rows_are_sorted_runs`, `rows` is a sequence of stretches that are
/// each already in key order. The sort then merges those stretches, which
/// takes fewer comparisons than sorting from scratch, and rows with equal
/// keys stay in the order they were given. Without it, equal keys may appear
/// in any order allowed by SQL.
pub(super) fn sort_chunked_row_positions(
    ordering: &KeyOrdering,
    rows: &mut [(u32, u32)],
    rows_are_sorted_runs: bool,
) {
    let compare =
        |&left: &(u32, u32), &right: &(u32, u32)| ordering.compare(left.into(), right.into());
    if rows_are_sorted_runs {
        rows.sort_by(compare);
    } else {
        rows.sort_unstable_by(compare);
    }
}

impl<Key: SortKey> KeyedRow<Key> {
    /// Reorders `rows`, each a `(chunk, row)` position into the chunks that
    /// `packed_key_prefix` and `ordering` are bound to, from lowest key to
    /// highest. `scratch` is space reused from call to call.
    ///
    /// The rows' leading key columns are packed into `Key`s, each column in
    /// the bits `column_bits` gives it, which must be what
    /// [`PackedKeyPrefix::plan_column_bits`] returned for these `rows`. The
    /// sort orders the rows by those keys: a list of [`MIN_RADIX_ROWS`] rows
    /// or more by a radix sort (see [`sort_by_radix`](Self::sort_by_radix)),
    /// a shorter one by comparing the keys. When the keys do not order the
    /// rows by themselves, rows whose packed keys are equal are ordered by
    /// `ordering`.
    ///
    /// With `sorted_run_lengths`, `rows` is a sequence of stretches of those
    /// lengths that are each already in key order, and rows with equal keys
    /// stay in the order they were given. Without it, equal keys may appear
    /// in any order allowed by SQL.
    pub(super) fn sort_positions(
        scratch: &mut Vec<Self>,
        packed_key_prefix: &PackedKeyPrefix,
        column_bits: &[u32],
        ordering: &KeyOrdering,
        rows: &mut [(u32, u32)],
        sorted_run_lengths: Option<&[usize]>,
    ) {
        let packed_keys_order_the_rows = packed_key_prefix.pack_rows(column_bits, rows, scratch);
        let keyed_rows = scratch.as_mut_slice();
        match sorted_run_lengths {
            _ if keyed_rows.len() < MIN_RADIX_ROWS => Self::sort_by_comparing(
                keyed_rows,
                packed_keys_order_the_rows,
                ordering,
                sorted_run_lengths,
            ),
            None => Self::sort_by_radix(keyed_rows, packed_keys_order_the_rows, ordering, false),
            Some(run_lengths) if packed_keys_order_the_rows => {
                Self::merge_runs_by_radix(keyed_rows, run_lengths, ordering)
            }
            // Rows whose packed keys are equal still have to be compared on
            // the key columns, and merging the stretches makes the fewest of
            // those comparisons.
            Some(_) => Self::sort_by_comparing(
                keyed_rows,
                packed_keys_order_the_rows,
                ordering,
                sorted_run_lengths,
            ),
        }
        for (position, keyed_row) in rows.iter_mut().zip(scratch.iter()) {
            *position = (keyed_row.chunk, keyed_row.row);
        }
    }

    /// Compares two rows by their packed keys, and by the key columns when
    /// those are equal.
    fn compare_whole_keys(left: &Self, right: &Self, ordering: &KeyOrdering) -> Ordering {
        left.key.cmp(&right.key).then_with(|| {
            ordering.compare(
                (left.chunk, left.row).into(),
                (right.chunk, right.row).into(),
            )
        })
    }

    /// Orders `keyed_rows` from lowest key to highest by comparing them.
    /// `packed_keys_order_the_rows` and `sorted_run_lengths` mean what they
    /// do in [`sort_positions`](Self::sort_positions).
    fn sort_by_comparing(
        keyed_rows: &mut [Self],
        packed_keys_order_the_rows: bool,
        ordering: &KeyOrdering,
        sorted_run_lengths: Option<&[usize]>,
    ) {
        if packed_keys_order_the_rows {
            // Comparing two packed keys is so cheap that the standard sort,
            // whose loops have no branches to mispredict, orders even many
            // short sorted stretches faster than merging them does.
            if sorted_run_lengths.is_some() {
                keyed_rows.sort_by_key(|keyed_row| keyed_row.key);
            } else {
                keyed_rows.sort_unstable_by_key(|keyed_row| keyed_row.key);
            }
        } else {
            let compare =
                |left: &Self, right: &Self| Self::compare_whole_keys(left, right, ordering);
            // Here a comparison may have to read the key columns, so the
            // number of comparisons is what counts, and merging the
            // stretches makes the fewest.
            match sorted_run_lengths {
                Some(run_lengths) => Self::merge_adjacent_runs(keyed_rows, run_lengths, compare),
                None => keyed_rows.sort_unstable_by(compare),
            }
        }
    }

    /// Orders `keyed_rows` from lowest key to highest by a radix sort on
    /// their packed keys, and by comparisons for what that leaves undecided.
    ///
    /// The radix sort looks only at the key bytes that are not the same in
    /// every row, and of those at the highest [`RADIX_KEY_BYTES`]. For each
    /// of them, from the lowest to the highest, it moves every row once,
    /// between `keyed_rows` and a second list: rows are grouped by the
    /// byte's value, and within a group they keep the order they had. After
    /// the highest byte the rows are in the order of all those bytes. No
    /// step depends on what order the rows arrived in, and none branches on
    /// a comparison of two rows.
    ///
    /// Rows that agree on those bytes are then next to each other. When
    /// lower key bytes differ too, or the packed keys do not order the rows
    /// by themselves (`packed_keys_order_the_rows` is false), each such
    /// group is ordered by comparing its rows.
    ///
    /// With `keeps_equal_keys_in_order`, rows with equal keys stay in the
    /// order they were given.
    fn sort_by_radix(
        keyed_rows: &mut [Self],
        packed_keys_order_the_rows: bool,
        ordering: &KeyOrdering,
        keeps_equal_keys_in_order: bool,
    ) {
        // Rows that are already in order cost one pass, which stops at the
        // first row that is out of order.
        if packed_keys_order_the_rows && keyed_rows.is_sorted_by_key(|keyed_row| keyed_row.key) {
            return;
        }
        let first_key = keyed_rows[0].key;
        let mut differing_bits = Key::EMPTY;
        for keyed_row in keyed_rows.iter() {
            differing_bits.mark_differing_bits(&keyed_row.key, &first_key);
        }
        // The bytes that differ between rows, highest first.
        let differing_bytes: Vec<u32> = (0..Key::BITS / 8)
            .rev()
            .filter(|&byte_index| differing_bits.get_byte(byte_index) != 0)
            .collect();
        let radix_bytes = &differing_bytes[..differing_bytes.len().min(RADIX_KEY_BYTES)];

        if !radix_bytes.is_empty() {
            // How many rows hold each value of each radix byte.
            let mut value_counts = vec![[0usize; 256]; radix_bytes.len()];
            for keyed_row in keyed_rows.iter() {
                for (counts, &byte_index) in value_counts.iter_mut().zip(radix_bytes) {
                    counts[keyed_row.key.get_byte(byte_index) as usize] += 1;
                }
            }
            let mut other_rows = keyed_rows.to_vec();
            let mut source: &mut [Self] = keyed_rows;
            let mut target: &mut [Self] = &mut other_rows;
            let mut rows_are_in_other_rows = false;
            for (counts, &byte_index) in value_counts.iter().zip(radix_bytes).rev() {
                // Where the next row with each value goes: after all the
                // rows with lower values.
                let mut next_position = [0usize; 256];
                let mut position = 0;
                for (value_position, &count) in next_position.iter_mut().zip(counts) {
                    *value_position = position;
                    position += count;
                }
                for keyed_row in source.iter() {
                    let value = keyed_row.key.get_byte(byte_index) as usize;
                    target[next_position[value]] = *keyed_row;
                    next_position[value] += 1;
                }
                std::mem::swap(&mut source, &mut target);
                rows_are_in_other_rows = !rows_are_in_other_rows;
            }
            if rows_are_in_other_rows {
                keyed_rows.copy_from_slice(&other_rows);
            }
        }
        if packed_keys_order_the_rows && radix_bytes.len() == differing_bytes.len() {
            return;
        }

        let compare = |left: &Self, right: &Self| {
            if packed_keys_order_the_rows {
                left.key.cmp(&right.key)
            } else {
                Self::compare_whole_keys(left, right, ordering)
            }
        };
        let mut group_start = 0;
        while group_start < keyed_rows.len() {
            let group_key = keyed_rows[group_start].key;
            let group_rows = keyed_rows[group_start..]
                .iter()
                .take_while(|keyed_row| {
                    radix_bytes.iter().all(|&byte_index| {
                        keyed_row.key.get_byte(byte_index) == group_key.get_byte(byte_index)
                    })
                })
                .count();
            let group = &mut keyed_rows[group_start..group_start + group_rows];
            if keeps_equal_keys_in_order {
                group.sort_by(compare);
            } else {
                group.sort_unstable_by(compare);
            }
            group_start += group_rows;
        }
    }

    /// Orders `keyed_rows`, a sequence of stretches of `run_lengths` rows
    /// that are each in the order of their packed keys, when those keys
    /// order the rows by themselves. Rows with equal keys stay in the order
    /// they were given.
    ///
    /// Short stretches whose keys interleave are ordered faster by a radix
    /// sort than by merging them, and a few long stretches faster by
    /// merging. So a stretch is kept as it is when it holds more than the
    /// row count divided by its base-2 logarithm, which no more stretches
    /// than that logarithm can. Neighbouring stretches that are in order
    /// across their boundary count as one stretch. The shorter stretches
    /// between two kept ones are ordered together by a radix sort. That
    /// leaves a few pieces, each in key order, which the standard library's
    /// stable sort finds and merges.
    fn merge_runs_by_radix(keyed_rows: &mut [Self], run_lengths: &[usize], ordering: &KeyOrdering) {
        let row_count = keyed_rows.len();
        let longest_radix_stretch = row_count / row_count.ilog2() as usize;
        let sort_short_stretches = |short_stretches: &mut [Self]| {
            if short_stretches.len() < MIN_RADIX_ROWS {
                short_stretches.sort_by_key(|keyed_row| keyed_row.key);
            } else {
                Self::sort_by_radix(short_stretches, true, ordering, true);
            }
        };
        let mut kept_a_stretch = false;
        // Where the short stretches since the last kept stretch begin.
        let mut short_stretches_start = 0;
        let mut stretch_start = 0;
        let mut stretch_end = 0;
        for &run_length in run_lengths {
            if run_length == 0 {
                continue;
            }
            stretch_end += run_length;
            if stretch_end < row_count
                && keyed_rows[stretch_end - 1].key <= keyed_rows[stretch_end].key
            {
                // In order across the boundary: the stretch goes on.
                continue;
            }
            if stretch_end - stretch_start == row_count {
                // One stretch holds every row: they are in order already.
                return;
            }
            if stretch_end - stretch_start > longest_radix_stretch {
                kept_a_stretch = true;
                sort_short_stretches(&mut keyed_rows[short_stretches_start..stretch_start]);
                short_stretches_start = stretch_end;
            }
            stretch_start = stretch_end;
        }
        assert_eq!(stretch_end, row_count);
        if !kept_a_stretch {
            Self::sort_by_radix(keyed_rows, true, ordering, true);
            return;
        }
        sort_short_stretches(&mut keyed_rows[short_stretches_start..]);
        keyed_rows.sort_by_key(|keyed_row| keyed_row.key);
    }

    /// Merges `keyed_rows`, a sequence of stretches of `run_lengths` rows
    /// that are each in the order of `compare`, into that order. Rows that
    /// compare equal stay in the order they were given.
    ///
    /// Neighbouring stretches are merged in pairs, then the merged pairs,
    /// and so on until one stretch is left. Every row is moved once per
    /// round and the number of rounds is the logarithm of the number of
    /// stretches, however short the stretches are. A general sort that looks
    /// for sorted stretches by itself only uses long ones, and sorts from
    /// scratch when many short stretches make up the rows.
    fn merge_adjacent_runs(
        keyed_rows: &mut [Self],
        run_lengths: &[usize],
        mut compare: impl FnMut(&Self, &Self) -> Ordering,
    ) {
        // Where each stretch ends. Empty stretches are left out.
        let mut run_ends = Vec::with_capacity(run_lengths.len());
        let mut row_count = 0;
        for &run_length in run_lengths {
            if run_length > 0 {
                row_count += run_length;
                run_ends.push(row_count);
            }
        }
        assert_eq!(row_count, keyed_rows.len());

        // Each round reads the stretches from one of two buffers and writes
        // the merged stretches to the other.
        let mut other_buffer = keyed_rows.to_vec();
        let mut source: &mut [Self] = keyed_rows;
        let mut target: &mut [Self] = &mut other_buffer;
        let mut rows_are_in_other_buffer = false;
        let mut merged_run_ends = Vec::with_capacity(run_ends.len().div_ceil(2));
        while run_ends.len() > 1 {
            merged_run_ends.clear();
            let mut start = 0;
            for pair in run_ends.chunks(2) {
                let end = pair[pair.len() - 1];
                let middle = pair[0];
                let (mut left, mut right, mut output) = (start, middle, start);
                while left < middle && right < end {
                    // The right row goes first only when it is strictly
                    // lower, which keeps equal rows in the order they were
                    // given.
                    if compare(&source[right], &source[left]) == Ordering::Less {
                        target[output] = source[right];
                        right += 1;
                    } else {
                        target[output] = source[left];
                        left += 1;
                    }
                    output += 1;
                }
                let left_rest = middle - left;
                target[output..output + left_rest].copy_from_slice(&source[left..middle]);
                target[output + left_rest..end].copy_from_slice(&source[right..end]);
                merged_run_ends.push(end);
                start = end;
            }
            std::mem::swap(&mut run_ends, &mut merged_run_ends);
            std::mem::swap(&mut source, &mut target);
            rows_are_in_other_buffer = !rows_are_in_other_buffer;
        }
        if rows_are_in_other_buffer {
            target.copy_from_slice(source);
        }
    }
}
