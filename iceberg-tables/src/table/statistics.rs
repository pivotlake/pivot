//! What a table version's manifests record of the files a scan selects,
//! read with no footer: whether each declared column may hold a NULL in
//! them, and what bounds the values of each declared column stored as an
//! integer. The files are those a scan over the same filters reads
//! ([`selection`](super::selection)), found through the same parts of the
//! manifests.
//!
//! The bounds a manifest records hold every value of a column in a file
//! but need not be among them, so the bounds folded over the files hold
//! every value of the column a scan reads. They are folded only where the
//! spec makes a bound a value of the column's type: an integer, a date, a
//! microsecond timestamp or a decimal, read in the type the manifest's
//! schema gives the column
//! ([`ComparedColumn::reads_bounds_as_integers`](crate::files::pruning::ComparedColumn::reads_bounds_as_integers)).

use arrow_array::{ArrayRef, Scalar};
use arrow_buffer::BooleanBuffer;
use iceberg::spec::{NestedField, PrimitiveLiteral, PrimitiveType};
use parquet_engine::ScanStatistics;
use planner::expression::Expression;
use planner::types::Type;

use super::Table;
use super::manifest_reader::PartitionSlice;
use super::selection::{ColumnsPerSchema, FileSelector};
use crate::files::manifest_parts::{CachedPartitionFiles, IntegerRange};
use crate::types::datum::literal_to_scalar;
use crate::{Error, Result};

impl Table {
    /// What the manifests record of the files a scan over `filters` reads,
    /// those [`select_scan`](Self::select_scan) reads, with no footer read:
    /// whether each declared column may hold a NULL in one of them, and the
    /// least lower and the greatest upper bound their entries record of
    /// each declared integer, date, timestamp or decimal column.
    pub fn read_scan_statistics(&self, filters: &[Expression]) -> Result<ScanStatistics> {
        let selector =
            FileSelector::new(&self.metadata_file.metadata, filters).map_err(|source| {
                Error::InvalidPartitionMetadata {
                    table: self.name.to_string(),
                    source: Box::new(source),
                }
            })?;
        let mut nulls = SelectedNulls::new(self);
        let mut bounds = SelectedBounds::new(self);
        let bounded_field_ids: Vec<i32> = bounds.columns_per_schema.list_field_ids().collect();
        self.visit_selected_files(&selector, &bounded_field_ids, |slice, is_selected| {
            nulls.observe(&slice.files, is_selected);
            bounds.observe(slice, is_selected);
            Ok(())
        })?;
        Ok(ScanStatistics {
            nullability: nulls.into_nullability(),
            column_bounds: bounds.into_column_bounds(),
        })
    }
}

/// Which declared columns may hold a NULL in the files a scan selected.
struct SelectedNulls {
    /// The field id of each declared column; `None` for a column the
    /// table's schema gives none.
    field_ids: Vec<Option<i32>>,
    /// Whether the table's schema lets a file hold a NULL in each declared
    /// column.
    declared_nullability: Vec<bool>,
    /// Whether some selected file may hold a NULL in each declared column.
    may_hold_nulls: Vec<bool>,
    is_any_file_selected: bool,
}

impl SelectedNulls {
    fn new(table: &Table) -> Self {
        let schema = table.metadata().current_schema();
        Self {
            field_ids: table
                .columns()
                .iter()
                .map(|column| schema.field_id_by_name(&column.name))
                .collect(),
            declared_nullability: table.declared_nullability(),
            may_hold_nulls: vec![false; table.columns().len()],
            is_any_file_selected: false,
        }
    }

    /// Count the files of `files` whose bit `is_selected` has set among
    /// the selected: a column may hold a NULL in one unless its manifest
    /// entry counts none, which an entry of a file written without the
    /// column does not. A column the table's schema lets no file hold a
    /// NULL in is not looked at.
    fn observe(&mut self, files: &CachedPartitionFiles, is_selected: &BooleanBuffer) {
        if is_selected.count_set_bits() == 0 {
            return;
        }
        self.is_any_file_selected = true;
        let columns = self.field_ids.iter().zip(&self.declared_nullability);
        for ((field_id, is_declared_nullable), may_hold_nulls) in
            columns.zip(&mut self.may_hold_nulls)
        {
            if *may_hold_nulls || !is_declared_nullable {
                continue;
            }
            *may_hold_nulls = match field_id.and_then(|field_id| files.find_stats_field(field_id)) {
                None => true,
                Some(field_position) => files.may_hold_nulls(is_selected, field_position),
            };
        }
    }

    /// Whether each declared column may hold a NULL in a selected file.
    fn into_nullability(self) -> Vec<bool> {
        self.declared_nullability
            .iter()
            .zip(self.may_hold_nulls)
            .map(|(is_declared_nullable, may_hold_nulls)| {
                *is_declared_nullable && (may_hold_nulls || !self.is_any_file_selected)
            })
            .collect()
    }
}

/// What bounds the values of each declared column stored as an integer in
/// the files a scan selected.
struct SelectedBounds {
    /// The columns, each with what bounds its values in the files observed.
    columns: Vec<BoundedColumn>,
    /// How the files of each schema the table lists record `columns`, in
    /// their order.
    columns_per_schema: ColumnsPerSchema,
    /// How many columns the table declares.
    declared_column_count: usize,
}

/// A declared column stored as an integer, with what bounds its values in
/// the files observed.
struct BoundedColumn {
    /// Where the column stands among the declared columns.
    position: usize,
    /// The column's type in the table's current schema.
    iceberg_type: PrimitiveType,
    /// The type the column reads as.
    pivot_type: Type,
    range: IntegerRange,
}

impl SelectedBounds {
    fn new(table: &Table) -> Self {
        let metadata = table.metadata();
        let schema = metadata.current_schema();
        let mut fields: Vec<&NestedField> = Vec::new();
        let mut columns = Vec::new();
        for (position, column) in table.columns().iter().enumerate() {
            let Some(field) = schema.field_by_name(&column.name) else {
                continue;
            };
            let Some(iceberg_type) = field.field_type.as_primitive_type() else {
                continue;
            };
            if !is_stored_as_integer(iceberg_type) {
                continue;
            }
            fields.push(field.as_ref());
            columns.push(BoundedColumn {
                position,
                iceberg_type: iceberg_type.clone(),
                pivot_type: column.col_type.clone(),
                range: IntegerRange::Empty,
            });
        }
        Self {
            columns,
            columns_per_schema: ColumnsPerSchema::resolve(metadata, &fields),
            declared_column_count: table.columns().len(),
        }
    }

    /// Fold in the bounds the manifest of `slice` records of the files whose
    /// bit `is_selected` has set. A file written without a column holds no
    /// value of it, and one the manifest records nothing of the column in
    /// holds values nothing bounds.
    fn observe(&mut self, slice: &PartitionSlice, is_selected: &BooleanBuffer) {
        if is_selected.count_set_bits() == 0 {
            return;
        }
        let recorded_columns = self.columns_per_schema.find(slice.files.schema_id());
        for (column, recorded) in self.columns.iter_mut().zip(recorded_columns) {
            if column.range == IntegerRange::Unbounded || !recorded.is_written() {
                continue;
            }
            let range = match slice.find_bounds(recorded.field_id()) {
                Some(bounds) => bounds.fold_integer_bounds(recorded, is_selected),
                None => IntegerRange::Unbounded,
            };
            column.range = column.range.merge(range);
        }
    }

    /// The bounds of each declared column, as Arrow scalars of the type it
    /// reads as; `None` for one no observed file holds a value of, and for
    /// one an observed file holds values of that nothing bounds.
    fn into_column_bounds(self) -> Vec<Option<(Scalar<ArrayRef>, Scalar<ArrayRef>)>> {
        let mut column_bounds = vec![None; self.declared_column_count];
        for column in self.columns {
            if let IntegerRange::Within { lower, upper } = column.range {
                column_bounds[column.position] = column.build_bounds(lower, upper);
            }
        }
        column_bounds
    }
}

impl BoundedColumn {
    /// `lower` and `upper`, values of the column read as integers, as Arrow
    /// scalars of the type the column reads as; `None` when that type
    /// holds one of them as no value, as a negative bound of an unsigned
    /// column another writer recorded.
    fn build_bounds(
        &self,
        lower: i128,
        upper: i128,
    ) -> Option<(Scalar<ArrayRef>, Scalar<ArrayRef>)> {
        let build_scalar = |value: i128| -> Option<Scalar<ArrayRef>> {
            let literal = match self.iceberg_type {
                PrimitiveType::Int | PrimitiveType::Date => {
                    PrimitiveLiteral::Int(i32::try_from(value).ok()?)
                }
                PrimitiveType::Decimal { .. } => PrimitiveLiteral::Int128(value),
                _ => PrimitiveLiteral::Long(i64::try_from(value).ok()?),
            };
            literal_to_scalar(&literal, &self.pivot_type)
        };
        Some((build_scalar(lower)?, build_scalar(upper)?))
    }
}

/// Whether a column of `iceberg_type` holds values read as integers: an
/// integer, a date, a microsecond timestamp or a decimal.
fn is_stored_as_integer(iceberg_type: &PrimitiveType) -> bool {
    matches!(
        iceberg_type,
        PrimitiveType::Int
            | PrimitiveType::Long
            | PrimitiveType::Date
            | PrimitiveType::Timestamp
            | PrimitiveType::Timestamptz
            | PrimitiveType::Decimal { .. }
    )
}
