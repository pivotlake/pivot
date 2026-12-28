//! Generic column projection, with no dependency on any particular file format.
//!
//! A [`Projection`] (which columns to read) is the one scan concept the engine
//! itself passes around. Row-group statistics and pruning predicates are a
//! storage concern and live in `catalog`, not here.

use arrow_schema::Schema;

/// Field name of the global row-group column a scan appends when emitting
/// row-group metadata for late materialization (a run-end-encoded group id).
pub const ROW_GROUP_IDX_FIELD: &str = "row_group_idx";
/// Field name of the per-row index column appended alongside [`ROW_GROUP_IDX_FIELD`].
pub const ROW_IDX_FIELD: &str = "row_idx";

/// Number of trailing row-group-metadata columns on a batch with this schema
/// (`2` if it ends with the [`ROW_GROUP_IDX_FIELD`]/[`ROW_IDX_FIELD`] pair a
/// metadata-emitting scan appends, else `0`).
///
/// Operators that drop or reorder columns between such a scan and the parquet
/// materializer (notably projections) consult this so they can carry the
/// metadata pair through untouched — the materializer reads it positionally
/// from the end of the batch.
pub fn trailing_metadata_columns(schema: &Schema) -> usize {
    let fields = schema.fields();
    let n = fields.len();
    if n >= 2
        && fields[n - 2].name() == ROW_GROUP_IDX_FIELD
        && fields[n - 1].name() == ROW_IDX_FIELD
    {
        2
    } else {
        0
    }
}

/// A pushed-down variant field extract on a projected column: read only the
/// leaves at `path` and emit them, instead of materializing the whole variant.
/// Produced when DuckDB's projection-pushdown pushes a `variant_extract` into
/// the scan; the reader resolves the path against each file's shredding.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VariantExtract {
    /// Object-field path from the variant root to the referenced field.
    pub path: Vec<String>,
    /// The physical Arrow output type of the SQL cast applied to the extracted
    /// variant value. `None` for a bare extraction, which yields a sub-variant
    /// rather than a scalar.
    pub as_type: Option<arrow_schema::DataType>,
}

/// An ordered set of column indices that a scan should read.
///
/// Can be built from explicit indices, from an Arrow [`Schema`], or by
/// resolving field names against a schema.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Projection {
    /// Column indices to read.
    pub column_indices: Vec<usize>,
    /// Per output column (parallel to `column_indices`), a pushed field extract
    /// to apply instead of reading the whole column. Empty means no extracts:
    /// every output is a whole-column read (the common case).
    pub extracts: Vec<Option<VariantExtract>>,
}

impl Projection {
    /// The pushed extract for output column `output_idx`, if any. Safe whether
    /// or not `extracts` was populated.
    pub fn extract_at(&self, output_idx: usize) -> Option<&VariantExtract> {
        self.extracts.get(output_idx).and_then(|e| e.as_ref())
    }

    /// A projection of columns, some of which carry a pushed field extract
    /// (parallel to `indices`).
    pub fn columns_with_extracts(
        indices: impl IntoIterator<Item = usize>,
        extracts: Vec<Option<VariantExtract>>,
    ) -> Self {
        Self {
            column_indices: indices.into_iter().collect(),
            extracts,
        }
    }

    /// Returns a projection that reads only some of this projection's output
    /// columns. `output_indices` are the positions of those columns in this
    /// projection. Each column keeps its pushed extract, if it has one.
    pub fn select_outputs(&self, output_indices: &[usize]) -> Self {
        Self {
            column_indices: output_indices
                .iter()
                .map(|&output_idx| self.column_indices[output_idx])
                .collect(),
            // `extracts` is either empty or as long as `column_indices`. `get`
            // finds nothing in an empty `extracts`, so the result stays empty
            // too.
            extracts: output_indices
                .iter()
                .filter_map(|&output_idx| self.extracts.get(output_idx).cloned())
                .collect(),
        }
    }

    /// Create a projection for specific column indices.
    pub fn columns(indices: impl IntoIterator<Item = usize>) -> Self {
        Self {
            column_indices: indices.into_iter().collect(),
            extracts: Vec::new(),
        }
    }

    /// Create a projection that includes all `num_columns` columns (`0..num_columns`).
    pub fn all(num_columns: usize) -> Self {
        Self {
            extracts: Vec::new(),
            column_indices: (0..num_columns).collect(),
        }
    }

    /// Create a projection that includes every field in `schema`.
    pub fn all_from_schema(schema: &Schema) -> Self {
        Self::all(schema.fields().len())
    }

    /// Returns the projected column indices as a slice.
    pub fn indices(&self) -> &[usize] {
        &self.column_indices
    }
}
