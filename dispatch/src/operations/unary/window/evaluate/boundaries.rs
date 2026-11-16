//! Finds where each partition, and each group of tied rows, starts and ends
//! in the sorted rows of a bucket.
//!
//! # What a partition and a tie group are
//!
//! A window function computes a value for a row from the rows around it:
//!
//! ```text
//! SELECT rank() OVER (PARTITION BY team ORDER BY score) FROM results
//! ```
//!
//! `PARTITION BY team` splits the rows into one partition per team, and the
//! function starts over in each of them. `ORDER BY score` puts the rows of
//! a partition in order. Two rows of a partition with the same score are
//! tied: SQL defines no order between them, and `rank()` gives them the
//! same number. The rows tied with each other are a tie group. A row tied
//! with no other row is a tie group of one.
//!
//! Every function needs to know where these groups are. `row_number()`
//! counts from the first row of the partition. `rank()` also needs the
//! first row of the tie group. A running sum whose rows also cover the rows
//! tied with them adds up to the last row of the tie group, and `lag()` and
//! `lead()` must not read past either end of the partition.
//!
//! # How they are found
//!
//! The rows arrive here already sorted by the partition columns and then by
//! the order columns. In that order the rows of a partition lie next to
//! each other, and so do the rows of a tie group. So:
//!
//! - a partition starts at every row whose partition columns differ from
//!   the row before it;
//! - a tie group starts at every row where a partition starts, or whose
//!   order columns differ from the row before it.
//!
//! [`SequenceBoundaries::find`] compares every row with the row before it
//! and keeps two bits per row: whether a partition starts there, and
//! whether a tie group starts there (a [`GroupStarts`] for each). It does
//! this once for all the rows, before any function is evaluated.
//!
//! # Example
//!
//! Five rows, sorted by team and then by score:
//!
//! ```text
//!                    starts a    starts a     partition     tie group
//!  row  team  score  partition?  tie group?   begin..end    begin..end
//!  0    a     3      yes         yes          0..4          0..1
//!  1    a     9      no          yes          0..4          1..3
//!  2    a     9      no          no           0..4          1..3
//!  3    a     12     no          yes          0..4          3..4
//!  4    b     1      yes         yes          4..5          4..5
//! ```
//!
//! Row 0 is the first row, so both groups start there. At row 1 the team is
//! still `a` but the score changes from 3 to 9, so only a tie group starts.
//! Row 2 equals row 1 in both, so nothing starts, and rows 1 and 2 are one
//! tie group. At row 4 the team changes, so a partition starts, and with it
//! a tie group.
//!
//! "Begin" is the first row of the group and "end" is the row after its
//! last one, both counted from the first row of the bucket. A function
//! reads its answer off them. For row 2:
//!
//! - `row_number()` is the row minus the partition's begin, plus one:
//!   `2 - 0 + 1 = 3`.
//! - `rank()` is the tie group's begin minus the partition's begin, plus
//!   one: `1 - 0 + 1 = 2`, the same as for row 1.
//!
//! # Rows spread over several batches
//!
//! The rows of a bucket are held in several record batches, and a partition
//! or a tie group can begin in one batch and end in a later one. The begins
//! and ends are row numbers in the whole bucket, not in a batch, and all of
//! them are known before the first function runs. A function evaluating one
//! batch therefore gets the right begin and end for every row, even when
//! they lie in another batch, and keeps no state from one batch to the
//! next.
//!
//! # NULLs
//!
//! The rows are compared one column at a time over a whole batch, with
//! Arrow's `distinct` kernel. It treats two NULLs as equal, as SQL does
//! both for PARTITION BY and for ties.

use std::ops::Range;

use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder};
use arrow_ord::cmp::distinct;
use arrow_schema::ArrowError;

/// The rows at which a group (a partition, or a tie group) starts in a
/// sequence of batches, with what each batch needs to know about the groups
/// that cross its edges.
pub struct GroupStarts {
    /// One bit per row of the sequence, set where a group starts.
    starts: BooleanBuffer,
    /// Per batch, the first row of the group its first row belongs to.
    group_begin_at_batch_start: Vec<usize>,
    /// Per batch, the first group start after its last row, or the
    /// sequence's row count when no group starts after it.
    next_start_after_batch: Vec<usize>,
    /// Per batch, the last group start inside it, if any.
    last_start_in_batch: Vec<Option<usize>>,
}

impl GroupStarts {
    /// `starts` holds one bit per row of the sequence, and `batch_first_rows`
    /// each batch's first row followed by the sequence's row count.
    fn new(starts: BooleanBuffer, batch_first_rows: &[usize]) -> Self {
        let batch_count = batch_first_rows.len() - 1;
        let row_count = batch_first_rows[batch_count];
        let mut first_start_in_batch = Vec::with_capacity(batch_count);
        let mut last_start_in_batch = Vec::with_capacity(batch_count);
        for batch in 0..batch_count {
            let first_row = batch_first_rows[batch];
            let batch_starts = starts.slice(first_row, batch_first_rows[batch + 1] - first_row);
            let mut start_rows = batch_starts.set_indices().map(|row| first_row + row);
            let first_start = start_rows.next();
            first_start_in_batch.push(first_start);
            last_start_in_batch.push(start_rows.last().or(first_start));
        }

        let mut group_begin_at_batch_start = Vec::with_capacity(batch_count);
        let mut latest_start = 0;
        for batch in 0..batch_count {
            if first_start_in_batch[batch] == Some(batch_first_rows[batch]) {
                latest_start = batch_first_rows[batch];
            }
            group_begin_at_batch_start.push(latest_start);
            if let Some(last_start) = last_start_in_batch[batch] {
                latest_start = last_start;
            }
        }

        let mut next_start_after_batch = vec![row_count; batch_count];
        let mut next_start = row_count;
        for batch in (0..batch_count).rev() {
            next_start_after_batch[batch] = next_start;
            if let Some(first_start) = first_start_in_batch[batch] {
                next_start = first_start;
            }
        }

        Self {
            starts,
            group_begin_at_batch_start,
            next_start_after_batch,
            last_start_in_batch,
        }
    }

    /// One bit per row of the sequence, set where a group starts.
    pub fn starts(&self) -> &BooleanBuffer {
        &self.starts
    }

    /// The last group start inside batch `batch_index`, if any.
    pub fn last_start_in_batch(&self, batch_index: usize) -> Option<usize> {
        self.last_start_in_batch[batch_index]
    }

    /// Replaces `group_begins` with, for every row of batch `batch_index`
    /// (rows `rows` of the sequence), the first row of the row's group.
    pub fn fill_group_begins(
        &self,
        batch_index: usize,
        rows: Range<usize>,
        group_begins: &mut Vec<u64>,
    ) {
        let mut group_begin = self.group_begin_at_batch_start[batch_index] as u64;
        let batch_starts = self.starts.slice(rows.start, rows.len());
        group_begins.clear();
        group_begins.extend(batch_starts.iter().zip(rows).map(|(starts_group, row)| {
            if starts_group {
                group_begin = row as u64;
            }
            group_begin
        }));
    }

    /// Replaces `group_ends` with, for every row of batch `batch_index` (rows
    /// `rows` of the sequence), the row after the last row of the row's
    /// group.
    pub fn fill_group_ends(
        &self,
        batch_index: usize,
        rows: Range<usize>,
        group_ends: &mut Vec<u64>,
    ) {
        let mut group_end = self.next_start_after_batch[batch_index] as u64;
        group_ends.clear();
        group_ends.resize(rows.len(), 0);
        // Walk backward: a group ends where the next one starts.
        for (group_end_of_row, row) in group_ends.iter_mut().zip(rows.clone()).rev() {
            *group_end_of_row = group_end;
            if self.starts.value(row) {
                group_end = row as u64;
            }
        }
    }
}

/// The partitions and tie groups of one sorted sequence of batches (see the
/// module docs).
pub struct SequenceBoundaries {
    /// Each batch's first row, followed by the sequence's row count.
    batch_first_rows: Vec<usize>,
    pub partitions: GroupStarts,
    /// A row that starts a partition also starts a tie group.
    pub tie_groups: GroupStarts,
}

impl SequenceBoundaries {
    /// Finds the boundaries of `batches`, which hold one sorted sequence in
    /// order and are not empty. `order_columns` is `None` when nothing will
    /// ask about tie groups, which saves comparing the order keys.
    pub fn find(
        batches: &[RecordBatch],
        partition_columns: &[usize],
        order_columns: Option<&[usize]>,
    ) -> Result<Self, ArrowError> {
        let mut batch_first_rows = Vec::with_capacity(batches.len() + 1);
        let mut row_count = 0;
        for batch in batches {
            batch_first_rows.push(row_count);
            row_count += batch.num_rows();
        }
        batch_first_rows.push(row_count);

        let starts_partition = Self::mark_changes(batches, partition_columns, row_count)?;
        let starts_tie_group = match order_columns {
            None => starts_partition.clone(),
            Some(order_columns) => {
                &starts_partition | &Self::mark_changes(batches, order_columns, row_count)?
            }
        };
        Ok(Self {
            partitions: GroupStarts::new(starts_partition, &batch_first_rows),
            tie_groups: GroupStarts::new(starts_tie_group, &batch_first_rows),
            batch_first_rows,
        })
    }

    /// Returns one bit per row of `batches`, set when the row's values in
    /// `columns` differ from those of the row before it. The first row has no
    /// row before it and is always marked.
    fn mark_changes(
        batches: &[RecordBatch],
        columns: &[usize],
        row_count: usize,
    ) -> Result<BooleanBuffer, ArrowError> {
        let mut changes = BooleanBufferBuilder::new(row_count);
        // The watched columns of the previous batch's last row, each a
        // one-row array.
        let mut last_row: Option<Vec<ArrayRef>> = None;
        for batch in batches {
            let batch_row_count = batch.num_rows();
            let first_row_changes = match &last_row {
                None => true,
                Some(last_row) => {
                    let mut first_row_changes = false;
                    for (&column, last_value) in columns.iter().zip(last_row) {
                        let first_value = batch.column(column).slice(0, 1);
                        first_row_changes |= distinct(last_value, &first_value)?.value(0);
                    }
                    first_row_changes
                }
            };
            changes.append(first_row_changes);

            // Compare rows 1.. against rows ..n-1, a column at a time.
            let mut later_rows_change: Option<BooleanBuffer> = None;
            if batch_row_count > 1 {
                for &column in columns {
                    let values = batch.column(column);
                    let previous = values.slice(0, batch_row_count - 1);
                    let current = values.slice(1, batch_row_count - 1);
                    let column_changes = distinct(&current, &previous)?.into_parts().0;
                    later_rows_change = Some(match later_rows_change {
                        None => column_changes,
                        Some(changes) => &changes | &column_changes,
                    });
                }
            }
            match later_rows_change {
                Some(later_rows_change) => changes.append_buffer(&later_rows_change),
                None => changes.append_n(batch_row_count - 1, false),
            }

            last_row = Some(
                columns
                    .iter()
                    .map(|&column| batch.column(column).slice(batch_row_count - 1, 1))
                    .collect(),
            );
        }
        Ok(changes.finish())
    }

    /// Each batch's first row, followed by the sequence's row count.
    pub fn batch_first_rows(&self) -> &[usize] {
        &self.batch_first_rows
    }

    /// The rows of the sequence that batch `batch_index` holds.
    pub fn batch_rows(&self, batch_index: usize) -> Range<usize> {
        self.batch_first_rows[batch_index]..self.batch_first_rows[batch_index + 1]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    /// A batch of `(team, score)` rows.
    fn team_score_batch(rows: &[(Option<i64>, i64)]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("team", DataType::Int64, true),
            Field::new("score", DataType::Int64, false),
        ]));
        let teams: Int64Array = rows.iter().map(|&(team, _)| team).collect();
        let scores: Int64Array = rows.iter().map(|&(_, score)| Some(score)).collect();
        RecordBatch::try_new(schema, vec![Arc::new(teams), Arc::new(scores)]).unwrap()
    }

    /// The `(begin, end)` of each row's group, for every batch in turn.
    fn group_ranges(boundaries: &SequenceBoundaries, groups: &GroupStarts) -> Vec<(u64, u64)> {
        let batch_count = boundaries.batch_first_rows.len() - 1;
        let mut ranges = Vec::new();
        for batch_index in 0..batch_count {
            let rows = boundaries.batch_rows(batch_index);
            let (mut begins, mut ends) = (Vec::new(), Vec::new());
            groups.fill_group_begins(batch_index, rows.clone(), &mut begins);
            groups.fill_group_ends(batch_index, rows, &mut ends);
            ranges.extend(begins.into_iter().zip(ends));
        }
        ranges
    }

    #[test]
    fn a_partition_spanning_batches_has_one_begin_and_one_end() {
        let batches = [
            team_score_batch(&[(Some(1), 3), (Some(1), 9)]),
            team_score_batch(&[(Some(1), 9), (None, 1)]),
            team_score_batch(&[(None, 2)]),
        ];

        let boundaries = SequenceBoundaries::find(&batches, &[0], None).unwrap();

        assert_eq!(
            group_ranges(&boundaries, &boundaries.partitions),
            vec![(0, 3), (0, 3), (0, 3), (3, 5), (3, 5)]
        );
    }

    #[test]
    fn tie_groups_end_where_the_order_key_or_the_partition_changes() {
        let batches = [
            team_score_batch(&[(Some(1), 3), (Some(1), 9)]),
            team_score_batch(&[(Some(1), 9), (Some(2), 9)]),
        ];

        let boundaries = SequenceBoundaries::find(&batches, &[0], Some(&[1])).unwrap();

        assert_eq!(
            group_ranges(&boundaries, &boundaries.tie_groups),
            vec![(0, 1), (1, 3), (1, 3), (3, 4)]
        );
    }

    #[test]
    fn with_no_partition_columns_the_whole_sequence_is_one_partition() {
        let batches = [
            team_score_batch(&[(Some(1), 3), (Some(2), 9)]),
            team_score_batch(&[(Some(3), 9)]),
        ];

        let boundaries = SequenceBoundaries::find(&batches, &[], None).unwrap();

        assert_eq!(
            group_ranges(&boundaries, &boundaries.partitions),
            vec![(0, 3), (0, 3), (0, 3)]
        );
    }
}
