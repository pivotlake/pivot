//! Batch-level ordering helpers used before runs enter the k-way merge.
//!
//! A helper that compares through the key columns takes the
//! [`KeyOrdering`] bound to the batches its positions name.

use std::cmp::Ordering;
use std::ops::Range;

use super::keys::{KeyOrdering, KeyedRow, PackedKeyPrefix, SortKey};
use crate::RECORD_BATCH_SIZE;

/// A merge output slice is capped at one normal record batch.
pub(super) const MERGE_SLICE_ROWS: usize = RECORD_BATCH_SIZE;

/// The fewest rows that are ordered by a radix sort. Before a radix sort
/// moves a row it counts, for every key byte, how many rows hold each of the
/// byte's 256 values, and shorter lists go to the standard library's sorts
/// instead of paying for that. The number is not tuned.
const MIN_RADIX_ROWS: usize = 1024;

/// What one pass of a radix sort over a list costs, in tenths of one round
/// of a comparison sort over the same list, when the packed keys are one
/// word (32 or 64 bits). A radix sort makes one pass per key byte it orders
/// by, and a comparison sort about as many rounds as the base-2 logarithm of
/// the row count, so this number says which of the two is cheaper for a
/// list (see [`KeyedRow::is_radix_cheaper`]). Measured on lists of 4,000 to
/// 130,000 rows: a radix pass took about 3 ns per row whatever the width of
/// the keys, and a comparison round about 1 ns per row.
const RADIX_PASS_COST_FOR_ONE_WORD_KEYS: usize = 30;

/// The same for packed keys of more than one word. Those take longer to
/// compare: a comparison round took 2 to 2.8 ns per row.
const RADIX_PASS_COST_FOR_WIDER_KEYS: usize = 15;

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
        let packed_keys = packed_key_prefix.pack_rows(column_bits, rows, scratch);
        let packed_keys_order_the_rows = packed_keys.order_the_rows;
        let keyed_rows = scratch.as_mut_slice();
        match sorted_run_lengths {
            _ if keyed_rows.len() < MIN_RADIX_ROWS => Self::sort_by_comparing(
                keyed_rows,
                packed_keys_order_the_rows,
                ordering,
                sorted_run_lengths,
            ),
            None => {
                let long_runs = if packed_keys_order_the_rows {
                    Self::find_long_runs(keyed_rows)
                } else {
                    Vec::new()
                };
                if long_runs.is_empty() {
                    Self::sort_by_radix(
                        keyed_rows,
                        packed_keys_order_the_rows,
                        packed_keys.bits_from_first_cut_off_column,
                        ordering,
                        false,
                    );
                } else {
                    Self::sort_between_sorted_runs(keyed_rows, &long_runs, ordering, false);
                }
            }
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
    /// every row. For each of them, from the lowest to the highest, it moves
    /// every row once, between `keyed_rows` and a second list: rows are
    /// grouped by the byte's value, and within a group they keep the order
    /// they had. After the highest byte the rows are in the order of all
    /// those bytes. No step depends on what order the rows arrived in, and
    /// none branches on a comparison of two rows.
    ///
    /// When the packed keys order the rows by themselves
    /// (`packed_keys_order_the_rows`), that is the whole sort.
    ///
    /// When they do not, rows with equal packed keys have to be compared on
    /// the key columns in any case. The radix sort then leaves out every key
    /// byte that reaches into a key's lowest `bits_from_first_cut_off_column`
    /// bits (see [`PackedKeys`](super::keys::PackedKeys)): from the first
    /// column that holds only the start of some row's value down, a pass
    /// would move every row to order bits that the comparisons have to go
    /// over again. Rows that agree on the bytes above are next to each other
    /// afterwards, and each such group is ordered by comparing its rows.
    ///
    /// A list that would take more radix passes than they are worth (see
    /// [`is_radix_cheaper`](Self::is_radix_cheaper)) is ordered by comparing
    /// its rows.
    ///
    /// With `keeps_equal_keys_in_order`, rows with equal keys stay in the
    /// order they were given.
    fn sort_by_radix(
        keyed_rows: &mut [Self],
        packed_keys_order_the_rows: bool,
        bits_from_first_cut_off_column: u32,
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
        // Of those, the bytes that lie wholly above the first cut-off column.
        let radix_byte_count = differing_bytes
            .iter()
            .take_while(|&&byte_index| 8 * byte_index >= bits_from_first_cut_off_column)
            .count();
        let radix_bytes = &differing_bytes[..radix_byte_count];

        let compare_whole_keys =
            |left: &Self, right: &Self| Self::compare_whole_keys(left, right, ordering);
        if !Self::is_radix_cheaper(radix_bytes.len(), keyed_rows.len()) {
            match (packed_keys_order_the_rows, keeps_equal_keys_in_order) {
                (true, true) => keyed_rows.sort_by_key(|keyed_row| keyed_row.key),
                (true, false) => keyed_rows.sort_unstable_by_key(|keyed_row| keyed_row.key),
                (false, true) => keyed_rows.sort_by(compare_whole_keys),
                (false, false) => keyed_rows.sort_unstable_by(compare_whole_keys),
            }
            return;
        }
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
        if packed_keys_order_the_rows {
            // The radix sort ordered the rows by every byte that differs.
            return;
        }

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
            if group_rows > 1 && keeps_equal_keys_in_order {
                group.sort_by(compare_whole_keys);
            } else if group_rows > 1 {
                group.sort_unstable_by(compare_whole_keys);
            }
            group_start += group_rows;
        }
    }

    /// Whether `passes` passes of a radix sort over `row_count` rows cost no
    /// more than a comparison sort of those rows, which makes about as many
    /// rounds over them as the base-2 logarithm of their number.
    fn is_radix_cheaper(passes: usize, row_count: usize) -> bool {
        let pass_cost = if Key::BITS <= u64::BITS {
            RADIX_PASS_COST_FOR_ONE_WORD_KEYS
        } else {
            RADIX_PASS_COST_FOR_WIDER_KEYS
        };
        passes * pass_cost <= 10 * row_count.ilog2() as usize
    }

    /// Finds the runs of `keyed_rows` that are already in the order of their
    /// packed keys, or in the reverse of it, and hold more rows than the row
    /// count divided by its base-2 logarithm, which no more runs than that
    /// logarithm can. A run in reverse order is turned around. Returns where
    /// the runs are, in row order.
    ///
    /// A run that long holds a row whose number is a multiple of that
    /// length. So only the rows around those few are looked at, and a list
    /// without long runs costs a few dozen comparisons.
    ///
    /// Turning a run around also reverses its rows with equal keys, so this
    /// is for a sort that may leave equal keys in any order, and for packed
    /// keys that order the rows by themselves.
    fn find_long_runs(keyed_rows: &mut [Self]) -> Vec<Range<usize>> {
        let row_count = keyed_rows.len();
        let longest_short_run = row_count / row_count.ilog2() as usize;
        let mut long_runs = Vec::new();
        let mut rows_in_found_runs = 0;
        let mut probe = longest_short_run;
        while probe < row_count {
            // The first two neighbours from `probe` on whose keys differ
            // tell which way the run through `probe` goes.
            let mut differing = probe;
            while differing < row_count
                && keyed_rows[differing - 1].key == keyed_rows[differing].key
            {
                differing += 1;
            }
            let is_reversed =
                differing < row_count && keyed_rows[differing - 1].key > keyed_rows[differing].key;
            let continues_run = |earlier: &Self, later: &Self| {
                if is_reversed {
                    earlier.key >= later.key
                } else {
                    earlier.key <= later.key
                }
            };
            let mut run_start = probe - 1;
            while run_start > rows_in_found_runs
                && continues_run(&keyed_rows[run_start - 1], &keyed_rows[run_start])
            {
                run_start -= 1;
            }
            let mut run_end = probe;
            while run_end < row_count
                && continues_run(&keyed_rows[run_end - 1], &keyed_rows[run_end])
            {
                run_end += 1;
            }
            if run_end - run_start > longest_short_run {
                if is_reversed {
                    keyed_rows[run_start..run_end].reverse();
                }
                long_runs.push(run_start..run_end);
                rows_in_found_runs = run_end;
            }
            // The next multiple of the length that lies past this run.
            probe = (run_end.max(probe) / longest_short_run + 1) * longest_short_run;
        }
        long_runs
    }

    /// Orders `keyed_rows` by packed key, given the `sorted_runs` of them
    /// that are in key order already: the rows between two runs are ordered
    /// together, and the standard library's stable sort, which finds pieces
    /// that are in order, merges the runs and what was between them. The
    /// packed keys must order the rows by themselves.
    ///
    /// With `keeps_equal_keys_in_order`, rows with equal keys stay in the
    /// order they were given.
    fn sort_between_sorted_runs(
        keyed_rows: &mut [Self],
        sorted_runs: &[Range<usize>],
        ordering: &KeyOrdering,
        keeps_equal_keys_in_order: bool,
    ) {
        let row_count = keyed_rows.len();
        if sorted_runs.len() == 1 && sorted_runs[0].len() == row_count {
            return;
        }
        let run_starts = sorted_runs.iter().map(|run| run.start);
        let run_ends = sorted_runs.iter().map(|run| run.end);
        let rows_between_runs = std::iter::once(0)
            .chain(run_ends)
            .zip(run_starts.chain(std::iter::once(row_count)));
        for (start, end) in rows_between_runs {
            let unsorted_rows = &mut keyed_rows[start..end];
            if unsorted_rows.len() < MIN_RADIX_ROWS {
                unsorted_rows.sort_by_key(|keyed_row| keyed_row.key);
            } else {
                Self::sort_by_radix(unsorted_rows, true, 0, ordering, keeps_equal_keys_in_order);
            }
        }
        keyed_rows.sort_by_key(|keyed_row| keyed_row.key);
    }

    /// Orders `keyed_rows`, a sequence of stretches of `run_lengths` rows
    /// that are each in the order of their packed keys, when those keys
    /// order the rows by themselves. Rows with equal keys stay in the order
    /// they were given.
    ///
    /// Short stretches whose keys interleave are ordered faster by a radix
    /// sort than by merging them, and a few long stretches faster by
    /// merging. So a stretch is kept as it is when it holds more than the
    /// row count divided by its base-2 logarithm. Neighbouring stretches
    /// that are in order across their boundary count as one stretch. The
    /// shorter stretches between two kept ones are ordered together, and
    /// the pieces are merged (see
    /// [`sort_between_sorted_runs`](Self::sort_between_sorted_runs)).
    fn merge_runs_by_radix(keyed_rows: &mut [Self], run_lengths: &[usize], ordering: &KeyOrdering) {
        let row_count = keyed_rows.len();
        let longest_radix_stretch = row_count / row_count.ilog2() as usize;
        let mut kept_stretches = Vec::new();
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
            if stretch_end - stretch_start > longest_radix_stretch {
                kept_stretches.push(stretch_start..stretch_end);
            }
            stretch_start = stretch_end;
        }
        assert_eq!(stretch_end, row_count);
        if kept_stretches.is_empty() {
            Self::sort_by_radix(keyed_rows, true, 0, ordering, true);
        } else {
            Self::sort_between_sorted_runs(keyed_rows, &kept_stretches, ordering, true);
        }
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
