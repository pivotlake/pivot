//! Translate the merge order once per column. Page jobs can then start at any
//! value without replaying earlier rows or copying strings into a new array.
use std::ops::Range;
use std::sync::Arc;

use super::super::leaves::{DefLevels, Leaf};
use super::ColumnValues;
use super::rle;
use arrow_array::ArrayRef;

pub(in crate::writing) struct MergedValues {
    /// Original fragments, grouped by source in input row order.
    fragments: Vec<ArrayRef>,
    /// Where each present output value is. Nulls only consume a definition level.
    order: FragmentOrder,
}

/// The order in which the output takes the rows of a column's fragments, or
/// the stored values of a leaf's fragments. The output takes many in a row
/// from one fragment before it turns to another, so the order is kept as
/// those runs and not as one entry per row.
#[derive(Clone, Default)]
pub(in crate::writing) struct FragmentOrder {
    runs: Arc<[FragmentRun]>,
    /// Rows or values in all runs together.
    len: usize,
}

/// Rows or stored values of one fragment that follow one another in the
/// output. A run ends where the next one starts.
#[derive(Clone, Copy)]
struct FragmentRun {
    fragment: u32,
    /// Index of the run's first entry within the fragment: among its rows,
    /// or among its present values.
    offset: u32,
    /// How many rows or values the output holds before this run.
    output_start: u32,
}

impl FragmentOrder {
    /// The entries from output position `first` on: a fragment number and
    /// the offsets taken from it, one item per run.
    fn runs_from(&self, first: usize) -> impl Iterator<Item = (usize, Range<usize>)> + Clone + '_ {
        let run_of_first = self
            .runs
            .partition_point(|run| run.output_start as usize <= first)
            .saturating_sub(1);
        self.runs[run_of_first..]
            .iter()
            .zip(run_of_first + 1..)
            .map(move |(run, next_run)| {
                let output_start = run.output_start as usize;
                let output_end = self
                    .runs
                    .get(next_run)
                    .map_or(self.len, |next| next.output_start as usize);
                let skipped = first.saturating_sub(output_start);
                let offset = run.offset as usize;
                (
                    run.fragment as usize,
                    offset + skipped..offset + (output_end - output_start),
                )
            })
    }
}

impl ColumnValues for MergedValues {
    fn fragments(&self) -> &[ArrayRef] {
        &self.fragments
    }
    fn value_count(&self) -> usize {
        self.order.len
    }
    fn stretches_from(
        &self,
        first_value: usize,
    ) -> impl Iterator<Item = (usize, Range<usize>)> + Clone + '_ {
        self.order.runs_from(first_value)
    }
}

/// Output rows that follow one another and come from one source.
#[derive(Clone, Copy)]
pub(in crate::writing) struct SourceRun {
    /// Index into the output group's source ranges.
    pub(in crate::writing) source: u32,
    /// Consecutive rows taken from this source.
    pub(in crate::writing) rows: u32,
}

/// Find the fragment rows that the output rows of a column take. Every leaf
/// of the column has the same fragments with the same rows, so all of them
/// share the result.
///
/// Each source advances through its fragments independently, starting at
/// `first_fragment_by_source`. No `source_runs` means a single source whose
/// fragments are already in output order.
pub(in crate::writing) fn order_fragment_rows(
    rows_by_fragment: &[usize],
    first_fragment_by_source: &[usize],
    source_runs: &[SourceRun],
) -> FragmentOrder {
    // The next row of each source: its fragment and the row within it.
    let mut cursors: Vec<(usize, usize)> = first_fragment_by_source
        .iter()
        .map(|&fragment| (fragment, 0))
        .collect();
    let rows: usize = rows_by_fragment.iter().sum();
    let mut runs = Vec::new();
    let mut output_rows = 0;
    let mut take_rows = |source: usize, mut count: usize| {
        let (fragment, offset) = &mut cursors[source];
        while count > 0 {
            if *offset == rows_by_fragment[*fragment] {
                *fragment += 1;
                *offset = 0;
                continue;
            }
            let taken = count.min(rows_by_fragment[*fragment] - *offset);
            runs.push(FragmentRun {
                fragment: *fragment as u32,
                offset: *offset as u32,
                output_start: output_rows as u32,
            });
            *offset += taken;
            output_rows += taken;
            count -= taken;
        }
    };
    match source_runs {
        [] => take_rows(0, rows),
        runs => {
            for run in runs {
                take_rows(run.source as usize, run.rows as usize);
            }
        }
    }
    FragmentOrder {
        runs: runs.into(),
        len: rows,
    }
}

/// Put one leaf's fragments in output order. `row_order` is where the
/// output takes each row from, as [`order_fragment_rows`] found it.
pub(in crate::writing) fn merge_leaf(
    fragments: Vec<Leaf>,
    row_order: &FragmentOrder,
) -> Leaf<MergedValues> {
    let first = &fragments[0];
    let path = first.path.clone();
    let max_def_level = first.max_def_level;
    let rows = row_order.len;

    let levels_by_fragment: Option<Vec<&DefLevels>> = fragments
        .iter()
        .map(|leaf| leaf.def_levels.as_ref())
        .collect();
    let (order, def_levels) = match levels_by_fragment {
        // Nothing on the path is nullable, so every row holds a value and
        // the values are placed exactly as the rows are.
        None => (row_order.clone(), None),
        Some(levels_by_fragment) => {
            let first_level = levels_by_fragment[0].level_at(0);
            let has_one_level = levels_by_fragment.iter().all(|levels| match levels {
                DefLevels::Same { level, rows } => *rows == 0 || *level == first_level,
                DefLevels::PerRow(levels) => {
                    levels.first().is_none_or(|&level| level == first_level)
                        && rle::count_leading_repeats(levels) == levels.len()
                }
            });
            if has_one_level {
                // Either every row holds a value or none does.
                let order = if first_level == max_def_level {
                    row_order.clone()
                } else {
                    FragmentOrder::default()
                };
                let levels = DefLevels::Same {
                    level: first_level,
                    rows,
                };
                (order, Some(levels))
            } else {
                // An absent row takes a definition level but no stored value,
                // so the values of a run of rows start at the count of
                // present rows the fragment has before it, and are as many
                // as the run has present rows.
                let mut next_value_by_fragment = vec![0u32; fragments.len()];
                let mut levels = Vec::with_capacity(rows);
                let mut runs = Vec::new();
                let mut values = 0;
                for (fragment, fragment_rows) in row_order.runs_from(0) {
                    let first_level_of_run = levels.len();
                    levels_by_fragment[fragment].append_to(fragment_rows, &mut levels);
                    let present = levels[first_level_of_run..]
                        .iter()
                        .filter(|&&level| level == max_def_level)
                        .count();
                    if present > 0 {
                        runs.push(FragmentRun {
                            fragment: fragment as u32,
                            offset: next_value_by_fragment[fragment],
                            output_start: values as u32,
                        });
                        next_value_by_fragment[fragment] += present as u32;
                        values += present;
                    }
                }
                let order = FragmentOrder {
                    runs: runs.into(),
                    len: values,
                };
                (order, Some(DefLevels::PerRow(levels.into())))
            }
        }
    };
    Leaf {
        path,
        max_def_level,
        values: MergedValues {
            fragments: fragments.into_iter().map(|leaf| leaf.values).collect(),
            order,
        },
        def_levels,
    }
}
