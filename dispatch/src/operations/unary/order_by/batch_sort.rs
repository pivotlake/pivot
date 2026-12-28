//! Batch-level ordering helpers used before runs enter the k-way merge.
//!
//! A helper that compares through the key columns takes the
//! [`KeyOrdering`] bound to the batches its entries name.

use std::cmp::Ordering;
use std::ops::Range;

use super::keys::{KeyOrdering, KeyedRow, PackedKeys, SortKey};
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

/// The most distinct keys a list can hold and be ordered by moving every
/// row once (see [`KeyedRow::try_order_few_distinct_keys`]): as many as one
/// pass of the radix sort tells apart.
const MAX_DISTINCT_KEYS_OF_ONE_PASS: usize = 256;

/// How many places the table of a list's distinct keys has. Four times the
/// most keys it holds, so that a key is nearly always found in the first
/// place looked at. A power of two.
const DISTINCT_KEY_TABLE_PLACES: usize = 4 * MAX_DISTINCT_KEYS_OF_ONE_PASS;

/// The fewest key bytes that must differ between the rows of a list for its
/// distinct keys to be counted. A radix sort makes one pass per such byte,
/// so with one byte it moves every row once already.
const MIN_DIFFERING_BYTES_TO_COUNT_DISTINCT_KEYS: usize = 2;

impl<Key: SortKey> KeyedRow<Key> {
    /// Orders `keyed_rows` from lowest key to highest. `packed_keys` is what
    /// the packing reported about the keys. When they do not order the rows
    /// by themselves, rows whose packed keys are equal are ordered by
    /// `ordering`. Rows with equal keys may end up in any order.
    ///
    /// A list of [`MIN_RADIX_ROWS`] rows or more is ordered by a radix sort
    /// (see [`sort_by_radix`](Self::sort_by_radix)) around the long runs it
    /// holds already (see [`find_long_runs`](Self::find_long_runs)), and a
    /// shorter one by comparing its rows.
    ///
    /// `spare_rows` is a list the sort may fill with the same rows and move
    /// them to and from. What it held is lost. A caller that sorts again
    /// and again hands the same list in each time, so that its memory is
    /// used again and a sort allocates none.
    pub(super) fn sort_packed_rows(
        keyed_rows: &mut [Self],
        packed_keys: &PackedKeys,
        ordering: &KeyOrdering,
        spare_rows: &mut Vec<Self>,
    ) {
        if keyed_rows.len() < MIN_RADIX_ROWS {
            match packed_keys.order_the_rows {
                true => keyed_rows.sort_unstable_by_key(|keyed_row| keyed_row.key),
                false => keyed_rows.sort_unstable_by(|left, right| {
                    Self::compare_whole_keys(left, right, ordering)
                }),
            }
            return;
        }
        let long_runs = match packed_keys.order_the_rows {
            true => Self::find_long_runs(keyed_rows),
            false => Vec::new(),
        };
        if long_runs.is_empty() {
            Self::sort_by_radix(keyed_rows, packed_keys, ordering, false, spare_rows);
        } else {
            Self::sort_between_sorted_runs(keyed_rows, &long_runs, ordering, false, spare_rows);
        }
    }

    /// Orders `keyed_rows`, a sequence of stretches of `stretch_lengths`
    /// rows that are each in key order already, from lowest key to highest.
    /// Rows with equal keys stay in the order they were given.
    /// `keys_order_the_rows` says whether the packed keys order the rows by
    /// themselves. `ordering` and `spare_rows` are as in
    /// [`sort_packed_rows`](Self::sort_packed_rows).
    pub(super) fn merge_sorted_stretches(
        keyed_rows: &mut [Self],
        keys_order_the_rows: bool,
        stretch_lengths: &[usize],
        ordering: &KeyOrdering,
        spare_rows: &mut Vec<Self>,
    ) {
        if !keys_order_the_rows {
            // A comparison may have to read the key columns, so the number
            // of comparisons is what counts, and merging the stretches makes
            // the fewest.
            let compare =
                |left: &Self, right: &Self| Self::compare_whole_keys(left, right, ordering);
            let repeats_key = |row_before: &Self, row: &Self| {
                row_before.chunk == row.chunk
                    && row_before.key == row.key
                    && ordering.rows_hold_the_same_bits(
                        row.chunk as usize,
                        row_before.row as usize,
                        row.row as usize,
                    )
            };
            Self::merge_adjacent_runs(
                keyed_rows,
                stretch_lengths,
                repeats_key,
                compare,
                spare_rows,
            );
        } else if keyed_rows.len() < MIN_RADIX_ROWS {
            // Comparing two packed keys is so cheap that the standard sort,
            // whose loops have no branches to mispredict, orders even many
            // short sorted stretches faster than merging them does.
            keyed_rows.sort_by_key(|keyed_row| keyed_row.key);
        } else {
            Self::merge_runs_by_radix(keyed_rows, stretch_lengths, ordering, spare_rows);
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
    /// When the packed keys order the rows by themselves, that is the whole
    /// sort.
    ///
    /// When they do not, rows with equal packed keys have to be compared on
    /// the key columns in any case. The radix sort then leaves out every key
    /// byte that reaches into the bits from the first cut-off column on (see
    /// [`PackedKeys::bits_from_first_cut_off_column`]): from the first column that holds only the
    /// start of some row's value down, a pass would move every row to order
    /// bits that the comparisons have to go over again. Rows that agree on
    /// the bytes above are next to each other afterwards, and each such
    /// group is ordered by comparing its rows.
    ///
    /// A list that would take more radix passes than they are worth (see
    /// [`is_radix_cheaper`](Self::is_radix_cheaper)) is ordered by comparing
    /// its rows.
    ///
    /// Before either, a list whose rows differ in more than one of those
    /// bytes is ordered by moving every row once if it holds few distinct
    /// keys (see [`try_order_few_distinct_keys`](Self::try_order_few_distinct_keys)).
    ///
    /// With `keeps_equal_keys_in_order`, which is for packed keys that order
    /// the rows by themselves, rows with equal keys stay in the order they
    /// were given.
    fn sort_by_radix(
        keyed_rows: &mut [Self],
        packed_keys: &PackedKeys,
        ordering: &KeyOrdering,
        keeps_equal_keys_in_order: bool,
        spare_rows: &mut Vec<Self>,
    ) {
        let &PackedKeys {
            order_the_rows: packed_keys_order_the_rows,
            bits_from_first_cut_off_column,
        } = packed_keys;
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
        // The key bits below the radix bytes, which the radix sort leaves
        // out. Bytes that are the same in every row need no leaving out.
        let bits_below_radix_bytes = match radix_byte_count == differing_bytes.len() {
            true => 0,
            false => bits_from_first_cut_off_column.next_multiple_of(8),
        };
        let rows_are_in_radix_byte_order = radix_bytes.len()
            >= MIN_DIFFERING_BYTES_TO_COUNT_DISTINCT_KEYS
            && Self::try_order_few_distinct_keys(keyed_rows, bits_below_radix_bytes, spare_rows);
        if rows_are_in_radix_byte_order {
            // Nothing is left for the radix passes to do.
        } else if !Self::is_radix_cheaper(radix_bytes.len(), keyed_rows.len()) {
            match (packed_keys_order_the_rows, keeps_equal_keys_in_order) {
                (true, true) => keyed_rows.sort_by_key(|keyed_row| keyed_row.key),
                (true, false) => keyed_rows.sort_unstable_by_key(|keyed_row| keyed_row.key),
                (false, _) => keyed_rows.sort_unstable_by(compare_whole_keys),
            }
            return;
        } else if !radix_bytes.is_empty() {
            // How many rows hold each value of each radix byte.
            let mut value_counts = vec![[0usize; 256]; radix_bytes.len()];
            for keyed_row in keyed_rows.iter() {
                for (counts, &byte_index) in value_counts.iter_mut().zip(radix_bytes) {
                    counts[keyed_row.key.get_byte(byte_index) as usize] += 1;
                }
            }
            // Where the next row with each value of a byte goes: after all
            // the rows with lower values.
            let find_next_positions = |counts: &[usize; 256]| {
                let mut next_position = [0usize; 256];
                let mut position = 0;
                for (value_position, &count) in next_position.iter_mut().zip(counts) {
                    *value_position = position;
                    position += count;
                }
                next_position
            };
            let mut passes = value_counts.iter().zip(radix_bytes).rev();
            // The first pass moves the rows into memory of the second list
            // that holds nothing yet, so that list is not filled first.
            let (counts, &byte_index) = passes.next().expect("there is a byte to order by");
            spare_rows.clear();
            spare_rows.reserve(keyed_rows.len());
            let mut next_position = find_next_positions(counts);
            let unfilled_rows = &mut spare_rows.spare_capacity_mut()[..keyed_rows.len()];
            for keyed_row in keyed_rows.iter() {
                let value = keyed_row.key.get_byte(byte_index) as usize;
                unfilled_rows[next_position[value]].write(*keyed_row);
                next_position[value] += 1;
            }
            // SAFETY: the pass wrote every one of the rows, each to a place
            // of its own: a value's places are as many as the rows that
            // hold it, and lie after those of all lower values.
            unsafe { spare_rows.set_len(keyed_rows.len()) };
            let mut source: &mut [Self] = spare_rows.as_mut_slice();
            let mut target: &mut [Self] = keyed_rows;
            let mut rows_are_in_other_rows = true;
            for (counts, &byte_index) in passes {
                let mut next_position = find_next_positions(counts);
                for keyed_row in source.iter() {
                    let value = keyed_row.key.get_byte(byte_index) as usize;
                    target[next_position[value]] = *keyed_row;
                    next_position[value] += 1;
                }
                std::mem::swap(&mut source, &mut target);
                rows_are_in_other_rows = !rows_are_in_other_rows;
            }
            if rows_are_in_other_rows {
                keyed_rows.copy_from_slice(spare_rows);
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
            group.sort_unstable_by(compare_whole_keys);
            group_start += group_rows;
        }
    }

    /// Orders `keyed_rows` by their keys without the lowest
    /// `bits_below_radix_bytes` bits, if those hold no more than
    /// [`MAX_DISTINCT_KEYS_OF_ONE_PASS`] distinct values, and returns
    /// whether it did. Rows with the same value keep the order they had.
    ///
    /// A radix sort moves every row once for each key byte that differs
    /// between rows, however few values the keys take: seven values that
    /// differ in five bytes cost five passes. Here every row is moved once.
    /// One pass over the rows looks each key up in a table of the distinct
    /// keys seen so far and notes which of them the row holds. The distinct
    /// keys are then ordered by comparing them, and every row goes to its
    /// place after all the rows with lower keys.
    ///
    /// The pass stops at the first key that would be one too many for the
    /// table, and the list is then left as it was. A list of many distinct
    /// keys reaches that key within a few hundred rows.
    fn try_order_few_distinct_keys(
        keyed_rows: &mut [Self],
        bits_below_radix_bytes: u32,
        spare_rows: &mut Vec<Self>,
    ) -> bool {
        // For every place of the table, one more than the number of the
        // distinct key that lies there, and zero for an empty place.
        let mut table = [0u16; DISTINCT_KEY_TABLE_PLACES];
        let mut distinct_keys: Vec<Key> = Vec::with_capacity(MAX_DISTINCT_KEYS_OF_ONE_PASS);
        let mut row_counts = [0usize; MAX_DISTINCT_KEYS_OF_ONE_PASS];
        // For every row, the number of its distinct key.
        let mut key_numbers: Vec<u8> = Vec::with_capacity(keyed_rows.len());
        for keyed_row in keyed_rows.iter() {
            let mut key = keyed_row.key;
            key.clear_lowest_bits(bits_below_radix_bytes);
            let mut place = (key.compute_table_hash()
                >> (u64::BITS - DISTINCT_KEY_TABLE_PLACES.ilog2()))
                as usize;
            let key_number = loop {
                match table[place] {
                    0 if distinct_keys.len() == MAX_DISTINCT_KEYS_OF_ONE_PASS => return false,
                    0 => {
                        distinct_keys.push(key);
                        table[place] = distinct_keys.len() as u16;
                        break distinct_keys.len() - 1;
                    }
                    number_plus_one if distinct_keys[number_plus_one as usize - 1] == key => {
                        break number_plus_one as usize - 1;
                    }
                    _ => place = (place + 1) % DISTINCT_KEY_TABLE_PLACES,
                }
            };
            row_counts[key_number] += 1;
            key_numbers.push(key_number as u8);
        }

        let mut key_numbers_in_key_order: Vec<usize> = (0..distinct_keys.len()).collect();
        key_numbers_in_key_order.sort_unstable_by_key(|&key_number| distinct_keys[key_number]);
        // Where the next row with each distinct key goes: after all the
        // rows with lower keys.
        let mut next_position = [0usize; MAX_DISTINCT_KEYS_OF_ONE_PASS];
        let mut position = 0;
        for key_number in key_numbers_in_key_order {
            next_position[key_number] = position;
            position += row_counts[key_number];
        }
        spare_rows.clear();
        spare_rows.extend_from_slice(keyed_rows);
        for (keyed_row, &key_number) in spare_rows.iter().zip(&key_numbers) {
            keyed_rows[next_position[key_number as usize]] = *keyed_row;
            next_position[key_number as usize] += 1;
        }
        true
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
        spare_rows: &mut Vec<Self>,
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
                Self::sort_by_radix(
                    unsorted_rows,
                    &PackedKeys::WHOLE,
                    ordering,
                    keeps_equal_keys_in_order,
                    spare_rows,
                );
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
    fn merge_runs_by_radix(
        keyed_rows: &mut [Self],
        run_lengths: &[usize],
        ordering: &KeyOrdering,
        spare_rows: &mut Vec<Self>,
    ) {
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
            Self::sort_by_radix(keyed_rows, &PackedKeys::WHOLE, ordering, true, spare_rows);
        } else {
            Self::sort_between_sorted_runs(keyed_rows, &kept_stretches, ordering, true, spare_rows);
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
    ///
    /// Compare only the first row of each run of equal keys. When
    /// `repeats_key` cannot prove equality, compare the rows normally.
    /// Adjacent equal runs can then merge as one in subsequent rounds.
    fn merge_adjacent_runs(
        keyed_rows: &mut [Self],
        run_lengths: &[usize],
        mut repeats_key: impl FnMut(&Self, &Self) -> bool,
        mut compare: impl FnMut(&Self, &Self) -> Ordering,
        spare_rows: &mut Vec<Self>,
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

        // For each row, whether it is known to hold the key of the row
        // before it. The first row of a stretch never is.
        let mut row_repeats_key = vec![false; keyed_rows.len()];
        let mut run_start = 0;
        for &run_end in &run_ends {
            for row in run_start + 1..run_end {
                row_repeats_key[row] = repeats_key(&keyed_rows[row - 1], &keyed_rows[row]);
            }
            run_start = run_end;
        }

        // Each round reads the stretches from one of two buffers and writes
        // the merged stretches to the other.
        spare_rows.clear();
        spare_rows.extend_from_slice(keyed_rows);
        let mut other_row_repeats_key = row_repeats_key.clone();
        let mut source: &mut [Self] = keyed_rows;
        let mut target: &mut [Self] = spare_rows.as_mut_slice();
        let mut source_repeats_key: &mut [bool] = &mut row_repeats_key;
        let mut target_repeats_key: &mut [bool] = &mut other_row_repeats_key;
        let mut rows_are_in_other_buffer = false;
        let mut merged_run_ends = Vec::with_capacity(run_ends.len().div_ceil(2));
        while run_ends.len() > 1 {
            merged_run_ends.clear();
            let mut start = 0;
            for pair in run_ends.chunks(2) {
                let end = pair[pair.len() - 1];
                let middle = pair[0];
                let (mut left, mut right, mut output) = (start, middle, start);
                // Whether the right stretch's next row holds the key of the
                // row written last.
                let mut right_repeats_written_key = false;
                while left < middle && right < end {
                    // The right row goes first only when it is strictly
                    // lower, which keeps equal rows in the order they were
                    // given.
                    let ordering = compare(&source[right], &source[left]);
                    let (first, stretch_end) = if ordering == Ordering::Less {
                        (right, end)
                    } else {
                        (left, middle)
                    };
                    // The rows that repeat its key go with it.
                    let group_end = first
                        + 1
                        + source_repeats_key[first + 1..stretch_end]
                            .iter()
                            .take_while(|&&repeats| repeats)
                            .count();
                    let output_end = output + (group_end - first);
                    target[output..output_end].copy_from_slice(&source[first..group_end]);
                    target_repeats_key[output..output_end]
                        .copy_from_slice(&source_repeats_key[first..group_end]);
                    if ordering == Ordering::Less {
                        target_repeats_key[output] = right_repeats_written_key;
                        right_repeats_written_key = false;
                        right = group_end;
                    } else {
                        right_repeats_written_key = ordering == Ordering::Equal;
                        left = group_end;
                    }
                    output = output_end;
                }
                let left_rest = middle - left;
                target[output..output + left_rest].copy_from_slice(&source[left..middle]);
                target_repeats_key[output..output + left_rest]
                    .copy_from_slice(&source_repeats_key[left..middle]);
                target[output + left_rest..end].copy_from_slice(&source[right..end]);
                target_repeats_key[output + left_rest..end]
                    .copy_from_slice(&source_repeats_key[right..end]);
                if right < end {
                    target_repeats_key[output] = right_repeats_written_key;
                }
                merged_run_ends.push(end);
                start = end;
            }
            std::mem::swap(&mut run_ends, &mut merged_run_ends);
            std::mem::swap(&mut source, &mut target);
            std::mem::swap(&mut source_repeats_key, &mut target_repeats_key);
            rows_are_in_other_buffer = !rows_are_in_other_buffer;
        }
        if rows_are_in_other_buffer {
            target.copy_from_slice(source);
        }
    }
}
