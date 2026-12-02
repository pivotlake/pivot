//! The row order of one output row group, as the merge decided it.

use std::ops::Range;
use std::sync::Arc;

use crate::writing::compacting::read::output::FileRun;

/// Consecutive rows of the output: at most
/// [`pull_rows`](crate::writing::compacting::MergeSortSettings::pull_rows) of them. The rows of
/// an output row group are sent on one merged batch at a time.
pub(crate) struct MergedBatch {
    /// The runs the batch consists of, in output order. They are shared
    /// with the columns of the batch that were sent on.
    pub(crate) runs: Arc<Vec<FileRun>>,
    /// For each input file, the file rows the batch takes from it. For a
    /// file the batch takes no row from, it is empty and lies at the file's
    /// next row to merge. So every range ends where the rows end that the
    /// output takes from the file up to and including this batch.
    pub(crate) rows_per_file: Vec<Range<u64>>,
}

impl MergedBatch {
    /// How many rows the batch holds: the rows it takes from each file.
    fn count_rows(&self) -> usize {
        let rows_per_file = self.rows_per_file.iter();
        rows_per_file
            .map(|rows| (rows.end - rows.start) as usize)
            .sum()
    }
}

/// One merged batch of one column of an output row group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ColumnBatch {
    pub(crate) column: usize,
    /// The merged batch's place among the row group's merged batches.
    pub(crate) batch: usize,
}

/// The rows of one output row group, in output order, and how far each
/// column of them has got.
pub(crate) struct OutputRowGroup {
    /// How many rows the row group holds when it is full.
    pub(crate) row_limit: usize,
    /// How many rows a merged batch holds when it is full.
    merged_batch_rows: usize,
    /// How many input files the merge is of.
    file_count: usize,
    /// The row group's place among the output row groups, which are
    /// numbered from 0 in output order.
    pub(crate) output_idx: usize,
    pub(crate) merged_batches: Vec<MergedBatch>,
    /// For each input file, its first file row that neither this row group
    /// nor an earlier one takes.
    next_row_per_file: Vec<u64>,
    /// The first merged batch of a column whose rows' decoding was not
    /// started yet. The columns are started in order, and each column's
    /// merged batches in order, so the decoding of everything before this
    /// was started.
    next_to_decode: ColumnBatch,
    /// For each column, how many of the merged batches, from the first,
    /// were sent on.
    sent_batches: Vec<usize>,
    /// Every column before this one was sent on in every merged batch.
    first_unsent_column: usize,
}

impl OutputRowGroup {
    /// The first output row group, with no rows yet, of a merge of
    /// `file_count` files of a table of `column_count` columns. It is full
    /// at `row_limit` rows, and its merged batches at `merged_batch_rows`.
    pub(crate) fn new(
        column_count: usize,
        file_count: usize,
        row_limit: usize,
        merged_batch_rows: usize,
    ) -> Self {
        Self {
            row_limit,
            merged_batch_rows,
            file_count,
            output_idx: 0,
            merged_batches: Vec::new(),
            next_row_per_file: vec![0; file_count],
            next_to_decode: ColumnBatch {
                column: 0,
                batch: 0,
            },
            sent_batches: vec![0; column_count],
            first_unsent_column: 0,
        }
    }

    /// The output row group after this one, with no rows yet.
    pub(crate) fn start_next(&self) -> Self {
        Self {
            output_idx: self.output_idx + 1,
            next_row_per_file: self.next_row_per_file.clone(),
            ..Self::new(
                self.sent_batches.len(),
                self.file_count,
                self.row_limit,
                self.merged_batch_rows,
            )
        }
    }

    /// How many rows the row group holds. Every merged batch but the last
    /// is full.
    fn count_rows(&self) -> usize {
        match self.merged_batches.split_last() {
            Some((last_batch, full_batches)) => {
                full_batches.len() * self.merged_batch_rows + last_batch.count_rows()
            }
            None => 0,
        }
    }

    /// Whether the row group holds as many rows as it can.
    pub(crate) fn is_full(&self) -> bool {
        self.count_rows() == self.row_limit
    }

    /// How many rows the next run may hold: the room left in the last
    /// merged batch, or in a new one if that is full, and no more than the
    /// room left in the row group.
    pub(crate) fn count_room_for_next_run(&self) -> usize {
        let rows_in_last_batch = self.merged_batches.last().map(MergedBatch::count_rows);
        let room_in_batch = match rows_in_last_batch {
            Some(rows) if rows < self.merged_batch_rows => self.merged_batch_rows - rows,
            _ => self.merged_batch_rows,
        };
        room_in_batch.min(self.row_limit - self.count_rows())
    }

    /// Record that the row group's next `rows` rows are the next rows of
    /// `file`: a file's rows are merged in file order. They go to the last
    /// merged batch, or to a new one if the last is full.
    pub(crate) fn append_run(&mut self, file: usize, rows: u32) {
        let is_last_batch_full = self
            .merged_batches
            .last()
            .is_none_or(|batch| batch.count_rows() == self.merged_batch_rows);
        if is_last_batch_full {
            let next_row_per_file = self.next_row_per_file.iter();
            self.merged_batches.push(MergedBatch {
                runs: Arc::new(Vec::new()),
                rows_per_file: next_row_per_file
                    .map(|&next_row| next_row..next_row)
                    .collect(),
            });
        }
        let batch = self.merged_batches.last_mut().unwrap();
        batch.rows_per_file[file].end += rows as u64;
        self.next_row_per_file[file] += rows as u64;
        let runs = Arc::get_mut(&mut batch.runs)
            .expect("no column of a merged batch is sent on before its row group is ordered");
        match runs.last_mut() {
            Some(last_run) if last_run.file == file => last_run.rows += rows,
            _ => runs.push(FileRun { file, rows }),
        }
    }

    /// The file row right after the last row the row group takes from
    /// `file`. For a file it takes no row from, the file's next row to
    /// merge.
    pub(crate) fn find_rows_end_of_file(&self, file: usize) -> u64 {
        self.next_row_per_file[file]
    }

    /// The first merged batch of a column whose rows' decoding was not
    /// started yet, or `None` when the decoding of every merged batch of
    /// every column was started.
    pub(crate) fn find_next_to_decode(&self) -> Option<ColumnBatch> {
        (self.next_to_decode.column < self.sent_batches.len()).then_some(self.next_to_decode)
    }

    /// Record that the decoding of the rows of the merged batch that
    /// [`find_next_to_decode`](Self::find_next_to_decode) gave was started.
    pub(crate) fn record_decoding_started(&mut self) {
        self.next_to_decode.batch += 1;
        if self.next_to_decode.batch == self.merged_batches.len() {
            self.next_to_decode = ColumnBatch {
                column: self.next_to_decode.column + 1,
                batch: 0,
            };
        }
    }

    /// The next merged batch to send on in `column`, with its place among
    /// the row group's merged batches, or `None` when the column was sent
    /// on in every merged batch.
    pub(crate) fn find_next_to_send(&self, column: usize) -> Option<(usize, &MergedBatch)> {
        let batch = self.sent_batches[column];
        self.merged_batches
            .get(batch)
            .map(|merged_batch| (batch, merged_batch))
    }

    /// Record that the merged batch that
    /// [`find_next_to_send`](Self::find_next_to_send) gave for `column` was
    /// sent on.
    pub(crate) fn record_sent(&mut self, column: usize) {
        self.sent_batches[column] += 1;
        while self.first_unsent_column < self.sent_batches.len()
            && self.sent_batches[self.first_unsent_column] == self.merged_batches.len()
        {
            self.first_unsent_column += 1;
        }
    }

    /// The first merged batch, of the first column, that is still to send
    /// on, or `None` when every column was sent on in every merged batch.
    pub(crate) fn find_first_unsent(&self) -> Option<ColumnBatch> {
        let column = self.first_unsent_column;
        (column < self.sent_batches.len()).then(|| ColumnBatch {
            column,
            batch: self.sent_batches[column],
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_rows_of_a_merged_batch_end_where_the_output_has_got_to_in_each_file() {
        let mut row_group = OutputRowGroup::new(1, 3, 8, 4);

        row_group.append_run(0, 3);
        row_group.append_run(1, 1);
        row_group.append_run(0, 2);

        assert_eq!(
            row_group.merged_batches[0].rows_per_file,
            [0..3, 0..1, 0..0]
        );
        assert_eq!(
            row_group.merged_batches[1].rows_per_file,
            [3..5, 1..1, 0..0]
        );
    }
}
