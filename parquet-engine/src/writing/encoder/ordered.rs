//! Translate the merge order once per column. Page jobs can then start at any
//! value without replaying earlier rows or copying strings into a new array.
use std::sync::Arc;

use super::super::leaves::Leaf;
use super::ColumnValues;
use arrow_array::ArrayRef;

pub(in crate::writing) struct MergedValues {
    /// Original fragments, grouped by source in input row order.
    fragments: Vec<ArrayRef>,
    /// One location per present output value. Nulls only consume a definition level.
    positions: Arc<[FragmentPosition]>,
}

/// A row of a column's fragment, or a stored value of a leaf's fragment.
#[derive(Clone, Copy)]
pub(in crate::writing) struct FragmentPosition {
    fragment: u32,
    /// Index within the fragment: among its rows, or among its present values.
    offset: u32,
}

impl ColumnValues for MergedValues {
    fn fragments(&self) -> &[ArrayRef] {
        &self.fragments
    }
    fn value_count(&self) -> usize {
        self.positions.len()
    }
    fn position(&self, index: usize) -> (usize, usize) {
        let position = &self.positions[index];
        (position.fragment as usize, position.offset as usize)
    }
    fn count_consecutive_values(&self, index: usize) -> usize {
        let first = self.positions[index];
        let followers = self.positions[index + 1..]
            .iter()
            .zip(1..)
            .take_while(|&(position, distance)| {
                position.fragment == first.fragment && position.offset == first.offset + distance
            })
            .count();
        1 + followers
    }
}

/// Find the fragment row that each output row of a column takes. Every leaf
/// of the column has the same fragments with the same rows, so all of them
/// share the result.
///
/// Each source advances through its fragments independently, starting at
/// `first_fragment_by_source`. An empty `source_index_by_output_row` means a
/// single source whose fragments are already in output order.
pub(in crate::writing) fn order_fragment_rows(
    rows_by_fragment: &[usize],
    first_fragment_by_source: &[usize],
    source_index_by_output_row: &[u32],
) -> Arc<[FragmentPosition]> {
    let mut cursors: Vec<_> = first_fragment_by_source
        .iter()
        .map(|&fragment| FragmentPosition {
            fragment: fragment as u32,
            offset: 0,
        })
        .collect();
    let rows: usize = rows_by_fragment.iter().sum();
    (0..rows)
        .map(|row| {
            let source = match source_index_by_output_row {
                [] => 0,
                sources => sources[row] as usize,
            };
            let cursor = &mut cursors[source];
            let position = *cursor;
            cursor.offset += 1;
            if cursor.offset as usize == rows_by_fragment[cursor.fragment as usize] {
                cursor.fragment += 1;
                cursor.offset = 0;
            }
            position
        })
        .collect()
}

/// Put one leaf's fragments in output order. `row_positions` is the fragment
/// row of each output row, from [`order_fragment_rows`].
pub(in crate::writing) fn merge_leaf(
    fragments: Vec<Leaf>,
    row_positions: &Arc<[FragmentPosition]>,
) -> Leaf<MergedValues> {
    let first = &fragments[0];
    let path = first.path.clone();
    let max_def_level = first.max_def_level;
    let rows = row_positions.len();
    let stored_values: usize = fragments.iter().map(|leaf| leaf.values.len()).sum();

    let levels_by_fragment: Option<Vec<&[i16]>> = fragments
        .iter()
        .map(|leaf| leaf.def_levels.as_deref())
        .collect();
    let (positions, def_levels) = match levels_by_fragment {
        // Nothing on the path is nullable, so every row holds a value and
        // the values are placed exactly as the rows are.
        None => (row_positions.clone(), None),
        Some(levels_by_fragment) => {
            let first_level = levels_by_fragment[0][0];
            let has_one_level = levels_by_fragment
                .iter()
                .all(|levels| levels.iter().all(|&level| level == first_level));
            if has_one_level {
                // Either every row holds a value or none does.
                let positions = if first_level == max_def_level {
                    row_positions.clone()
                } else {
                    Arc::default()
                };
                let levels = std::iter::repeat_n(first_level, rows).collect();
                (positions, Some(levels))
            } else {
                // An absent row takes a definition level but no stored value,
                // so a row's value sits at the count of present rows before it.
                let mut next_value_by_fragment = vec![0u32; fragments.len()];
                let mut levels = Vec::with_capacity(rows);
                let mut positions = Vec::with_capacity(stored_values);
                for row in row_positions.iter() {
                    let fragment = row.fragment as usize;
                    let level = levels_by_fragment[fragment][row.offset as usize];
                    levels.push(level);
                    if level == max_def_level {
                        positions.push(FragmentPosition {
                            fragment: row.fragment,
                            offset: next_value_by_fragment[fragment],
                        });
                        next_value_by_fragment[fragment] += 1;
                    }
                }
                (positions.into(), Some(levels.into()))
            }
        }
    };
    Leaf {
        path,
        max_def_level,
        values: MergedValues {
            fragments: fragments.into_iter().map(|leaf| leaf.values).collect(),
            positions,
        },
        def_levels,
    }
}
