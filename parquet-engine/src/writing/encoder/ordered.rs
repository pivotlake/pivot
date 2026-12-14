//! Translate the merge order once per leaf. Page jobs can then start at any
//! value without replaying earlier rows or copying strings into a new array.
use super::super::leaves::Leaf;
use super::ColumnValues;
use arrow_array::ArrayRef;

pub(in crate::writing) struct MergedValues {
    /// Original fragments, grouped by source in input row order.
    fragments: Vec<ArrayRef>,
    /// One location per present output value. Nulls only consume a definition level.
    positions: Vec<ValuePosition>,
}

struct ValuePosition {
    fragment: u32,
    /// Index in the fragment's dense array of present values.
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
}

/// Each source advances through its fragments independently. An absent row
/// advances the row cursor but consumes no stored value.
struct Cursor {
    fragment: usize,
    row: usize,
    value: usize,
}

pub(in crate::writing) fn merge_leaf(
    fragments: Vec<Leaf>,
    first_fragment_by_source: &[usize],
    source_index_by_output_row: &[u32],
) -> Leaf<MergedValues> {
    let mut cursors: Vec<_> = first_fragment_by_source
        .iter()
        .map(|&fragment| Cursor {
            fragment,
            row: 0,
            value: 0,
        })
        .collect();

    let first = &fragments[0];
    let rows = fragments.iter().map(Leaf::rows).sum();
    let mut levels = first.def_levels.as_ref().map(|_| Vec::with_capacity(rows));
    let mut positions = Vec::with_capacity(fragments.iter().map(|leaf| leaf.values.len()).sum());
    for row in 0..rows {
        // Sort columns arrive in output order and have only one source.
        let source = if source_index_by_output_row.is_empty() {
            0
        } else {
            source_index_by_output_row[row] as usize
        };
        let cursor = &mut cursors[source];
        let leaf = &fragments[cursor.fragment];
        if let (Some(out), Some(input)) = (&mut levels, &leaf.def_levels) {
            out.push(input[cursor.row]);
        }
        if leaf.is_present(cursor.row) {
            positions.push(ValuePosition {
                fragment: cursor.fragment as u32,
                offset: cursor.value as u32,
            });
            cursor.value += 1;
        }
        cursor.row += 1;
        if cursor.row == leaf.rows() {
            cursor.fragment += 1;
            cursor.row = 0;
            cursor.value = 0;
        }
    }
    Leaf {
        path: first.path.clone(),
        max_def_level: first.max_def_level,
        values: MergedValues {
            fragments: fragments.into_iter().map(|leaf| leaf.values).collect(),
            positions,
        },
        def_levels: levels.map(Into::into),
    }
}
