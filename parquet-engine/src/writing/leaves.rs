//! Converts a column into the primitive leaves Parquet actually stores.
//!
//! Parquet has no nested storage: a column chunk holds one *leaf*, and a struct
//! exists only as a group in the footer schema. A flat column is its own single
//! leaf, so this is a no-op for every column the writer handled before variants;
//! a variant column shreds into `{metadata, value, typed_value{..}}` and yields
//! one leaf per primitive under it.
//!
//! Leaves come out depth-first, left to right — the order Parquet numbers column
//! chunks in, and the same order the reader's `leaf_fields` expands a schema
//! into. The two must agree, or every chunk after the first variant would line
//! up against the wrong decoder.
//!
//! The leaves a field has, their paths and their level depths are all fixed by
//! the field alone, so converting a column one slice of rows at a time yields
//! the same leaf list every time, and the [`shredder`](super::shredder) can
//! line the slices' leaves up index by index. [`count_leaves`] is that count
//! without any rows.
//!
//! ## Definition and repetition levels
//!
//! A nested leaf can be absent because it is null itself or because an ancestor
//! is, and Parquet stores only the values that are present. A definition level
//! per entry says how far down the path it got. `max_def_level` means the
//! leaf itself holds a value, anything less means it went missing at that depth.
//! Levels are what let a shredded `typed_value` be absent on exactly the rows
//! that fell back to the binary `value`.
//!
//! Lists add a repeated group at each depth. One row contributes an entry
//! per element, with a placeholder for each absent or empty list. The
//! repetition level says which list each new entry belongs to.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, BooleanArray, ListArray, UInt32Array};
use arrow_schema::{DataType, Field};

use super::error::{WriteError, WriteResult};

/// One repetition level per entry. Zero starts a row. A positive level
/// starts another element of the list at that depth (outermost is one).
pub(crate) struct RepetitionLevels {
    pub(super) levels: Vec<i16>,
    pub(super) max: i16,
}

/// One primitive leaf of a column, ready to encode.
pub(super) struct Leaf {
    /// The leaf's path from the top-level column down, e.g. `["attrs",
    /// "typed_value", "user", "typed_value"]` — the column chunk's
    /// `path_in_schema` in the footer.
    pub(super) path: Vec<String>,
    /// The present entries' values, in order and with missing entries dropped —
    /// exactly the values Parquet stores.
    pub(super) values: ArrayRef,
    /// A list contributes one entry per element, or one placeholder when
    /// null or empty. Other columns have one entry per row.
    pub(super) repetition: Option<RepetitionLevels>,
    /// One definition level per entry. A path with no optional or repeated
    /// fields needs no levels and uses `None`.
    pub(super) def_levels: Option<Arc<[i16]>>,
    /// The level meaning "this leaf holds a value" — the number of optional
    /// and repeated fields on the path. Zero exactly when `def_levels` is `None`.
    pub(super) max_def_level: i16,
}

impl Leaf {
    /// Parquet's num_values, including null and empty placeholders.
    pub(super) fn entries(&self) -> usize {
        match &self.def_levels {
            Some(levels) => levels.len(),
            None => self.values.len(),
        }
    }

    /// Whether this entry holds a stored value.
    pub(super) fn is_present(&self, entry: usize) -> bool {
        match &self.def_levels {
            Some(levels) => levels[entry] == self.max_def_level,
            None => true,
        }
    }
}

/// How many primitive Parquet leaves `field` contains: one for a flat column,
/// one per primitive under a struct.
pub(super) fn count_leaves(field: &Field) -> usize {
    match field.data_type() {
        DataType::Struct(fields) => fields.iter().map(|child| count_leaves(child)).sum(),
        _ => 1,
    }
}

/// Convert `field` and its values into Parquet leaves, depth-first.
pub(super) fn to_parquet_leaves(field: &Field, values: &ArrayRef) -> WriteResult<Vec<Leaf>> {
    if matches!(field.data_type(), DataType::List(_)) {
        return Ok(vec![build_list_leaf(field, values)?]);
    }
    let mut leaves = Vec::new();
    // A top-level column starts defined at level 0 on every row: it has no
    // ancestor that could be absent.
    append_leaves(
        field,
        values,
        &mut Vec::new(),
        &Defined::root(),
        &mut leaves,
    )?;
    Ok(leaves)
}

/// How far down each row is defined at the node being walked, and the level that
/// means "defined all the way to here". A row below `max` went missing at an
/// ancestor and stays missing for every leaf beneath it.
///
/// The levels are shared rather than copied: descending through a required field
/// leaves them untouched, and a variant shreds into many such fields.
struct Defined {
    levels: Option<Arc<[i16]>>,
    max: i16,
}

impl Defined {
    /// The root: every row defined, at level 0.
    fn root() -> Self {
        Self {
            levels: None,
            max: 0,
        }
    }

    /// Descend into `field`, whose values are `values`. A nullable field adds a
    /// level: its non-null rows reach the deeper one, its null rows stop at this
    /// one. A required field cannot be absent, so it passes the levels straight
    /// through.
    fn descend(&self, field: &Field, values: &ArrayRef) -> Self {
        if !field.is_nullable() {
            return Self {
                levels: self.levels.clone(),
                max: self.max,
            };
        }
        let max = self.max + 1;
        let levels = (0..values.len())
            .map(|row| match &self.levels {
                // Already absent higher up: that level is this row's final one.
                Some(levels) if levels[row] < self.max => levels[row],
                _ if values.is_null(row) => self.max,
                _ => max,
            })
            .collect();
        Self {
            levels: Some(levels),
            max,
        }
    }
}

/// Append the leaves at or under `field` to `leaves`, depth-first. `path` names
/// the fields from the top-level column down to and including `field`.
fn append_leaves(
    field: &Field,
    values: &ArrayRef,
    path: &mut Vec<String>,
    parent: &Defined,
    leaves: &mut Vec<Leaf>,
) -> WriteResult<()> {
    path.push(field.name().clone());
    let defined = parent.descend(field, values);

    match field.data_type() {
        DataType::Struct(fields) => {
            // A struct stores nothing itself — it is only a footer group. Its
            // children carry its absence in their own levels.
            for (child, child_values) in fields.iter().zip(values.as_struct().columns()) {
                append_leaves(child.as_ref(), child_values, path, &defined, leaves)?;
            }
        }
        DataType::List(_) => return Err(WriteError::UnsupportedType(field.data_type().clone())),
        _ => leaves.push(build_leaf(path.clone(), values, defined)?),
    }

    path.pop();
    Ok(())
}

/// Build a leaf from the rows defined down to it: keep the present values, and
/// hand on the levels that say which rows those were.
fn build_leaf(path: Vec<String>, values: &ArrayRef, defined: Defined) -> WriteResult<Leaf> {
    let values = match &defined.levels {
        // Nothing on the path is nullable: the values are already what Parquet
        // stores, and filtering would only copy them.
        None => values.clone(),
        Some(levels) => {
            let present: BooleanArray = levels.iter().map(|&l| l == defined.max).collect();
            if present.false_count() == 0 {
                values.clone()
            } else {
                arrow_select::filter::filter(values, &present)?
            }
        }
    };
    // A nullable leaf's nulls were just dropped with their levels; a null
    // still here sits under a field declared required, and writing it would
    // store a value the row never had.
    if values.null_count() > 0 {
        return Err(WriteError::NullsInRequiredColumn {
            nulls: values.null_count(),
        });
    }
    Ok(Leaf {
        path,
        values,
        repetition: None,
        def_levels: defined.levels,
        max_def_level: defined.max,
    })
}

/// The offsets of one list level and the definition level a present
/// list reaches, before its repeated group contributes a level.
struct ListLevel<'a> {
    array: &'a ListArray,
    nullable: bool,
    defined: i16,
}

#[derive(Default)]
struct ListEntries {
    repetition: Vec<i16>,
    definition: Vec<i16>,
    /// Positions of stored values in the innermost child array. Arrow
    /// permits a null list to cover a nonempty, invisible range of values.
    present: Vec<u32>,
}

impl ListEntries {
    fn push(&mut self, repetition: i16, definition: i16) {
        self.repetition.push(repetition);
        self.definition.push(definition);
    }

    /// The first child inherits its parent's repetition. Every later
    /// child starts a new element at this list's depth.
    fn append(
        &mut self,
        lists: &[ListLevel<'_>],
        depth: usize,
        index: usize,
        repetition: i16,
        values: &ArrayRef,
        max_definition: i16,
    ) -> WriteResult<()> {
        let Some(list) = lists.get(depth) else {
            if values.is_null(index) {
                if max_definition == lists[depth - 1].defined + 1 {
                    return Err(WriteError::NullsInRequiredColumn { nulls: 1 });
                }
                self.push(repetition, max_definition - 1);
            } else {
                self.push(repetition, max_definition);
                self.present.push(index as u32);
            }
            return Ok(());
        };
        if list.array.is_null(index) {
            if !list.nullable {
                return Err(WriteError::NullsInRequiredColumn { nulls: 1 });
            }
            self.push(repetition, list.defined - 1);
            return Ok(());
        }
        let offsets = list.array.value_offsets();
        let start = offsets[index] as usize;
        let end = offsets[index + 1] as usize;
        if start == end {
            self.push(repetition, list.defined);
        }
        for child in start..end {
            let level = if child == start {
                repetition
            } else {
                depth as i16 + 1
            };
            self.append(lists, depth + 1, child, level, values, max_definition)?;
        }
        Ok(())
    }
}

/// Walk the offsets of a (possibly nested) LIST down to its single
/// primitive leaf. Use absolute child indices so sliced lists and lists
/// with hidden children under nulls both work.
fn build_list_leaf(mut field: &Field, mut values: &ArrayRef) -> WriteResult<Leaf> {
    let rows = values.len();
    let mut path = vec![field.name().clone()];
    let mut lists = Vec::new();
    let mut definition = 0;
    while let DataType::List(element) = field.data_type() {
        if path.len() + 1 >= crate::types::table::MAX_SCHEMA_DEPTH {
            return Err(WriteError::Schema(
                "LIST exceeds maximum schema depth".into(),
            ));
        }
        let array = values.as_list::<i32>();
        definition += i16::from(field.is_nullable());
        lists.push(ListLevel {
            array,
            nullable: field.is_nullable(),
            defined: definition,
        });
        definition += 1;
        path.extend(["list".to_string(), "element".to_string()]);
        field = element;
        values = array.values();
    }
    if field.data_type().is_nested() {
        return Err(WriteError::UnsupportedType(field.data_type().clone()));
    }
    definition += i16::from(field.is_nullable());
    let mut entries = ListEntries::default();
    for row in 0..rows {
        entries.append(&lists, 0, row, 0, values, definition)?;
    }
    let positions = entries.present;
    let values = match (positions.first(), positions.last()) {
        (Some(&first), Some(&last)) if (last - first) as usize + 1 == positions.len() => {
            values.slice(first as usize, positions.len())
        }
        (None, _) => values.slice(0, 0),
        _ => arrow_select::take::take(values, &UInt32Array::from(positions), None)?,
    };
    Ok(Leaf {
        path,
        values,
        def_levels: Some(entries.definition.into()),
        max_def_level: definition,
        repetition: Some(RepetitionLevels {
            levels: entries.repetition,
            max: lists.len() as i16,
        }),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::types::Int64Type;
    use arrow_array::{Int64Array, StringArray, StructArray};
    use arrow_buffer::NullBuffer;
    use arrow_schema::{Field, Fields};

    fn field(name: &str, data_type: DataType, nullable: bool) -> Field {
        Field::new(name, data_type, nullable)
    }

    /// A flat required column is its own leaf with no levels at all.
    #[test]
    fn a_flat_required_column_is_one_leaf_without_levels() {
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));

        let leaves = to_parquet_leaves(&field("n", DataType::Int64, false), &values).unwrap();

        assert_eq!(leaves.len(), 1);
        assert_eq!(leaves[0].path, vec!["n"]);
        assert_eq!(leaves[0].max_def_level, 0);
        assert!(leaves[0].def_levels.is_none());
        assert_eq!(leaves[0].values.len(), 3);
    }

    /// A null under a field declared required has no level to record its
    /// absence, so it is refused rather than stored as some value.
    #[test]
    fn a_null_under_a_required_field_is_refused() {
        let values: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None]));

        let Err(error) = to_parquet_leaves(&field("n", DataType::Int64, false), &values) else {
            panic!("a null under a required field must be refused");
        };

        assert!(
            matches!(error, WriteError::NullsInRequiredColumn { nulls: 1 }),
            "{error}"
        );
    }

    /// A nullable leaf stores only its non-null values; the levels carry which
    /// rows those were.
    #[test]
    fn a_nullable_leaf_drops_its_null_values() {
        let values: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None, Some(3)]));

        let leaves = to_parquet_leaves(&field("n", DataType::Int64, true), &values).unwrap();

        assert_eq!(leaves[0].max_def_level, 1);
        assert_eq!(leaves[0].def_levels.as_deref(), Some([1, 0, 1].as_slice()));
        assert_eq!(
            leaves[0].values.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![1, 3])
        );
        assert_eq!(leaves[0].entries(), 3);
    }

    /// A struct contributes no leaf of its own; its children come out
    /// depth-first, with the struct's name leading their paths.
    #[test]
    fn a_struct_yields_its_children_depth_first() {
        let inner = Fields::from(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, false),
        ]);
        let values: ArrayRef = Arc::new(StructArray::new(
            inner.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["x", "y"])),
            ],
            None,
        ));

        let leaves =
            to_parquet_leaves(&field("s", DataType::Struct(inner), false), &values).unwrap();

        assert_eq!(leaves.len(), 2);
        assert_eq!(leaves[0].path, vec!["s", "a"]);
        assert_eq!(leaves[1].path, vec!["s", "b"]);
    }

    /// A row absent at a nullable struct stays absent for the leaf below it, and
    /// that leaf's level records the depth it went missing at rather than its
    /// own max — the shape a shredded variant's `typed_value` takes.
    #[test]
    fn an_absent_struct_row_stops_its_childs_level_short() {
        let inner = Fields::from(vec![Field::new("a", DataType::Int64, true)]);
        // Row 1's struct is null, so its child's value there is never stored.
        let values: ArrayRef = Arc::new(StructArray::new(
            inner.clone(),
            vec![Arc::new(Int64Array::from(vec![Some(1), None, Some(3)]))],
            Some(NullBuffer::from(vec![true, false, true])),
        ));

        let leaves =
            to_parquet_leaves(&field("s", DataType::Struct(inner), true), &values).unwrap();

        // max_def 2: 2 = value present, 1 = struct present but field null,
        // 0 = the struct itself absent.
        assert_eq!(leaves[0].max_def_level, 2);
        assert_eq!(leaves[0].def_levels.as_deref(), Some([2, 0, 2].as_slice()));
        assert_eq!(
            leaves[0].values.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![1, 3])
        );
    }

    /// A leaf under a nullable path that happens to be null nowhere still stores
    /// every row, so the encoder keeps its no-copy path.
    #[test]
    fn a_fully_present_nullable_leaf_stores_every_row() {
        let values: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), Some(2)]));

        let leaves = to_parquet_leaves(&field("n", DataType::Int64, true), &values).unwrap();

        assert_eq!(leaves[0].def_levels.as_deref(), Some([1, 1].as_slice()));
        assert_eq!(leaves[0].values.len(), 2);
        assert!(leaves[0].is_present(0));
    }
}
