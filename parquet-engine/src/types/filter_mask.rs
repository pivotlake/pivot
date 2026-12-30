//! Which rows of a page a read keeps.
//!
//! A [`FilterMask`] belongs to one data page. It keeps either one stretch of
//! the page's rows, for a read of a range of the row group, or the rows of the
//! page that are among the rows a read selected one by one.
//!
//! [`RunningFilterMask`] walks a mask from the page's first row, handing out
//! one run of kept or dropped rows at a time.

use std::cmp::min;
use std::ops::Range;
use std::sync::Arc;

/// The rows of one page that a read keeps.
#[derive(Clone)]
pub struct FilterMask {
    /// The row group position of the page's first row.
    page_first_row: u32,
    /// The row group position just past the page's last row.
    page_end_row: u32,
    kept_rows: KeptRows,
}

#[derive(Clone)]
enum KeptRows {
    /// Every row in this range of row group positions, which lies inside
    /// the page.
    Stretch(Range<u32>),
    /// `selected_rows[in_page]`: the row group positions a read selected,
    /// ascending, and the part of them that falls inside the page. The list
    /// is the read's own, shared by every page.
    Selected {
        selected_rows: Arc<[u32]>,
        in_page: Range<usize>,
    },
}

impl FilterMask {
    /// A mask for the page spanning the row group positions
    /// `[page_first_row, page_end_row)` that keeps the rows of it that are
    /// in `selected_rows`, which must be ascending.
    pub fn new(page_first_row: u32, page_end_row: u32, selected_rows: &Arc<[u32]>) -> Self {
        let first = selected_rows.partition_point(|&row| row < page_first_row);
        let end = first + selected_rows[first..].partition_point(|&row| row < page_end_row);
        Self {
            page_first_row,
            page_end_row,
            kept_rows: KeptRows::Selected {
                selected_rows: selected_rows.clone(),
                in_page: first..end,
            },
        }
    }

    /// A mask for the page spanning the row group positions
    /// `[page_first_row, page_end_row)` that keeps the rows of it inside
    /// `row_range`.
    pub fn for_row_range(page_first_row: u32, page_end_row: u32, row_range: &Range<u32>) -> Self {
        let kept_start = row_range.start.clamp(page_first_row, page_end_row);
        let kept_end = row_range.end.clamp(kept_start, page_end_row);
        Self {
            page_first_row,
            page_end_row,
            kept_rows: KeptRows::Stretch(kept_start..kept_end),
        }
    }

    /// The mask without the rows it keeps outside `rows`, a range of row
    /// group positions.
    pub fn keeping_only_rows_in(&self, rows: &Range<u32>) -> Self {
        let kept_rows = match &self.kept_rows {
            KeptRows::Stretch(kept) => {
                let start = kept.start.max(rows.start);
                KeptRows::Stretch(start..kept.end.min(rows.end).max(start))
            }
            KeptRows::Selected {
                selected_rows,
                in_page,
            } => {
                let of_page = &selected_rows[in_page.clone()];
                let first = in_page.start + of_page.partition_point(|&row| row < rows.start);
                let end = in_page.start + of_page.partition_point(|&row| row < rows.end);
                KeptRows::Selected {
                    selected_rows: selected_rows.clone(),
                    in_page: first..end,
                }
            }
        };
        Self {
            page_first_row: self.page_first_row,
            page_end_row: self.page_end_row,
            kept_rows,
        }
    }

    /// Whether the mask keeps no row of the page.
    pub fn all_false(&self) -> bool {
        self.rows() == 0
    }

    /// Number of rows of the page the mask keeps.
    pub fn rows(&self) -> usize {
        match &self.kept_rows {
            KeptRows::Stretch(rows) => rows.len(),
            KeptRows::Selected { in_page, .. } => in_page.len(),
        }
    }
}

/// A walk over a [`FilterMask`] from the page's first row to its last.
pub struct RunningFilterMask {
    filter_mask: FilterMask,
    /// The row group position of the next row to walk.
    next_row: u32,
    /// For a mask of selected rows, how many of the page's selected rows
    /// have been walked.
    selected_rows_walked: usize,
}

impl RunningFilterMask {
    pub fn new(mask: FilterMask) -> Self {
        Self {
            next_row: mask.page_first_row,
            filter_mask: mask,
            selected_rows_walked: 0,
        }
    }

    /// Walks the next run of rows that are all kept or all dropped, and
    /// returns `(is_kept, row_count)`. A dropped run is always walked whole.
    /// A kept run is walked up to `max_kept_rows` rows of it, and the next
    /// call goes on with the rest.
    pub fn next_run(&mut self, max_kept_rows: usize) -> (bool, usize) {
        let (is_kept, run_end) = match &self.filter_mask.kept_rows {
            KeptRows::Stretch(kept) if self.next_row < kept.start => (false, kept.start),
            KeptRows::Stretch(kept) if self.next_row < kept.end => (true, kept.end),
            KeptRows::Stretch(_) => (false, self.filter_mask.page_end_row),
            KeptRows::Selected {
                selected_rows,
                in_page,
            } => {
                let unwalked =
                    &selected_rows[in_page.start + self.selected_rows_walked..in_page.end];
                match unwalked.first() {
                    None => (false, self.filter_mask.page_end_row),
                    Some(&next_selected) if self.next_row < next_selected => (false, next_selected),
                    Some(_) => {
                        let consecutive = unwalked
                            .iter()
                            .take(max_kept_rows)
                            .zip(self.next_row..)
                            .take_while(|&(&selected, row)| selected == row)
                            .count();
                        self.selected_rows_walked += consecutive;
                        (true, self.next_row + consecutive as u32)
                    }
                }
            }
        };
        let row_count = (run_end - self.next_row) as usize;
        let row_count = if is_kept {
            min(row_count, max_kept_rows)
        } else {
            row_count
        };
        self.next_row += row_count as u32;
        (is_kept, row_count)
    }

    /// For a mask of selected rows, walks up to the next `max_rows` of them
    /// and the dropped rows between them. Returns their row group positions
    /// and the row group position of the first row walked, so a decoder that
    /// can jump to a row reads them without stopping at every run. `None`
    /// for a mask that keeps one stretch, which is a single run already.
    pub fn take_selected_rows(&mut self, max_rows: usize) -> Option<(&[u32], u32)> {
        let KeptRows::Selected {
            selected_rows,
            in_page,
        } = &self.filter_mask.kept_rows
        else {
            return None;
        };
        let first = in_page.start + self.selected_rows_walked;
        let taken = &selected_rows[first..min(first + max_rows, in_page.end)];
        let first_row_walked = self.next_row;
        self.selected_rows_walked += taken.len();
        if let Some(&last) = taken.last() {
            self.next_row = last + 1;
        }
        Some((taken, first_row_walked))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── FilterMask::new ──

    #[test]
    fn test_new_first_index_at_start() {
        let mask = FilterMask::new(0, 5, &[0, 2, 4].into());

        assert_eq!(mask.rows(), 3);
    }

    #[test]
    fn test_new_consecutive_from_start() {
        let mask = FilterMask::new(0, 4, &[0, 1, 2, 3].into());

        assert_eq!(mask.rows(), 4);
    }

    #[test]
    fn test_new_single_kept_in_middle() {
        let mask = FilterMask::new(0, 5, &[2].into());

        assert_eq!(mask.rows(), 1);
        assert!(!mask.all_false());
    }

    #[test]
    fn test_new_no_relevant_indices() {
        let mask = FilterMask::new(0, 5, &[].into());

        assert_eq!(mask.rows(), 0);
        assert!(mask.all_false());
    }

    #[test]
    fn test_new_global_indices_outside_range_ignored() {
        let mask = FilterMask::new(10, 15, &[3, 7, 12, 20].into());

        assert_eq!(mask.rows(), 1);
    }

    // ── FilterMask::for_row_range ──

    /// A range strictly inside the page keeps one run between two skipped runs.
    #[test]
    fn row_range_inside_page_keeps_the_middle() {
        let mask = FilterMask::for_row_range(100, 110, &(103..107));

        let mut running = RunningFilterMask::new(mask.clone());

        assert_eq!(mask.rows(), 4);
        assert_eq!(running.next_run(100), (false, 3));
        assert_eq!(running.next_run(100), (true, 4));
        assert_eq!(running.next_run(100), (false, 3));
    }

    /// A range covering the whole page keeps everything in a single run.
    #[test]
    fn row_range_covering_page_keeps_all() {
        let mask = FilterMask::for_row_range(100, 110, &(50..200));

        let mut running = RunningFilterMask::new(mask.clone());

        assert_eq!(mask.rows(), 10);
        assert_eq!(running.next_run(100), (true, 10));
    }

    /// A range that ends before the page or starts after it keeps nothing.
    #[test]
    fn row_range_outside_page_keeps_nothing() {
        let before = FilterMask::for_row_range(100, 110, &(0..100));
        let after = FilterMask::for_row_range(100, 110, &(110..300));

        assert!(before.all_false());
        assert_eq!(before.rows(), 0);
        assert!(after.all_false());
        assert_eq!(after.rows(), 0);
    }

    /// A range starting inside the page and running past it skips only the head.
    #[test]
    fn row_range_past_page_end_skips_only_the_head() {
        let mask = FilterMask::for_row_range(100, 110, &(108..500));

        let mut running = RunningFilterMask::new(mask.clone());

        assert_eq!(mask.rows(), 2);
        assert_eq!(running.next_run(100), (false, 8));
        assert_eq!(running.next_run(100), (true, 2));
    }

    /// A range that reaches outside the page walks as a row group read of
    /// that range would: nothing kept before the page's first row.
    #[test]
    fn row_range_starting_before_page_keeps_the_head() {
        let mask = FilterMask::for_row_range(100, 110, &(50..104));

        let mut running = RunningFilterMask::new(mask);

        assert_eq!(running.next_run(100), (true, 4));
        assert_eq!(running.next_run(100), (false, 6));
    }

    // ── Selected rows ──

    /// A mask cut down to a range of the row group keeps only its selected
    /// rows inside the range.
    #[test]
    fn a_mask_cut_to_a_row_range_keeps_its_rows_in_the_range() {
        let mask = FilterMask::new(10, 20, &[11, 14, 15, 19].into());

        let mut running = RunningFilterMask::new(mask.keeping_only_rows_in(&(14..16)));

        assert_eq!(running.next_run(100), (false, 4));
        assert_eq!(running.next_run(100), (true, 2));
        assert_eq!(running.next_run(100), (false, 4));
    }

    /// Consecutive selected rows are one kept run.
    #[test]
    fn consecutive_selected_rows_are_one_run() {
        let mask = FilterMask::new(0, 5, &[1, 2, 3].into());

        let mut running = RunningFilterMask::new(mask);

        assert_eq!(running.next_run(100), (false, 1));
        assert_eq!(running.next_run(100), (true, 3));
        assert_eq!(running.next_run(100), (false, 1));
    }

    /// Selected rows of a page that does not start the row group are walked
    /// from the page's first row.
    #[test]
    fn selected_rows_are_walked_from_the_page_start() {
        let mask = FilterMask::new(10, 15, &[3, 12, 13, 20].into());

        let mut running = RunningFilterMask::new(mask);

        assert_eq!(running.next_run(100), (false, 2));
        assert_eq!(running.next_run(100), (true, 2));
        assert_eq!(running.next_run(100), (false, 1));
    }

    /// The selected rows are handed out as positions, a few at a time, each
    /// time with the position the walk had reached.
    #[test]
    fn selected_rows_are_taken_as_positions() {
        let mask = FilterMask::new(10, 20, &[3, 12, 13, 17, 25].into());
        let mut running = RunningFilterMask::new(mask);

        let first = running
            .take_selected_rows(2)
            .map(|(rows, from)| (rows.to_vec(), from));
        let second = running
            .take_selected_rows(2)
            .map(|(rows, from)| (rows.to_vec(), from));

        assert_eq!(first, Some((vec![12, 13], 10)));
        assert_eq!(second, Some((vec![17], 14)));
    }

    /// A mask of one stretch has no positions to hand out.
    #[test]
    fn a_stretch_has_no_selected_rows_to_take() {
        let mask = FilterMask::for_row_range(100, 110, &(103..107));
        let mut running = RunningFilterMask::new(mask);

        let taken = running.take_selected_rows(2).is_none();

        assert!(taken);
    }

    // ── RunningFilterMask ──

    /// Walk a mask with interleaved skip/keep runs and verify every run.
    #[test]
    fn test_running_walk_all_runs() {
        // [0,6) keeping [1, 4] → skip 1, keep 1, skip 2, keep 1, skip 1
        let mask = FilterMask::new(0, 6, &[1, 4].into());
        let mut running = RunningFilterMask::new(mask);

        assert_eq!(running.next_run(100), (false, 1));
        assert_eq!(running.next_run(100), (true, 1));
        assert_eq!(running.next_run(100), (false, 2));
        assert_eq!(running.next_run(100), (true, 1));
        assert_eq!(running.next_run(100), (false, 1));
    }

    /// True runs must be clamped to max_size; false runs are returned whole.
    #[test]
    fn test_running_true_run_clamped() {
        // [0,8) keeping [2,3,4,5] → skip 2, keep 4, skip 2
        let mask = FilterMask::new(0, 8, &[2, 3, 4, 5].into());
        let mut running = RunningFilterMask::new(mask);

        assert_eq!(running.next_run(100), (false, 2));
        assert_eq!(running.next_run(2), (true, 2)); // first 2 of the 4
        assert_eq!(running.next_run(2), (true, 2)); // remaining 2
        assert_eq!(running.next_run(100), (false, 2));
    }

    /// Mask that keeps nothing — only false runs.
    #[test]
    fn test_running_all_skipped() {
        let mask = FilterMask::new(0, 5, &[].into());
        let mut running = RunningFilterMask::new(mask);

        assert_eq!(running.next_run(100), (false, 5));
    }

    /// Mask that keeps everything from start — only true runs.
    #[test]
    fn test_running_all_kept() {
        let mask = FilterMask::new(0, 3, &[0, 1, 2].into());
        let mut running = RunningFilterMask::new(mask);

        assert_eq!(running.next_run(100), (true, 3));
    }
}
