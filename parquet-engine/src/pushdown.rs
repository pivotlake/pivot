//! Static filter pushdown for Parquet-backed table bindings.
//!
//! Planner filters are translated into [`PushedPredicate`]s once, then reused
//! for partition, file, row-group, and decoder pruning. The row-group decision
//! itself remains in [`super::row_group_stats`] so static and dynamic pruning
//! share the same min/max semantics.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Datum, Scalar, TimestampMicrosecondArray};
use arrow_schema::{DataType, SchemaRef, TimeUnit};

use planner::expression::{CompareType, Expression, Function, JsonPath};
use planner::types::{Type, UTC_TIMEZONE, physical_arrow_type};

use super::row_group_stats::{is_float_nan, row_group_eliminated};
use super::types::leaves::{
    first_leaf, leaf_fields, variant_shredded_leaves, variant_value_leaf_is_semantically_null,
};
use super::types::metadata::RowGroupMetadata;
use super::types::table::ParquetTable;
use crate::ScanEqualityPredicate;
use crate::scan_live_stats::ROW_GROUP_PRUNED_BY_STATISTICS;
use dispatch::{DataFlowDispatcher, VariantExtract};

/// A single-column constant comparison offered by DuckDB during filter
/// pushdown. Parquet-backed bindings record it and apply it when they compile,
/// while retaining the upstream SQL filter for correctness.
#[derive(Clone, Debug)]
pub struct PushedPredicate {
    /// The top-level column the comparison reads. For a variant path this is
    /// the variant column; the predicate prunes against the path's shredded
    /// leaf.
    pub column_idx: usize,
    /// The path inside the variant column, empty for a plain column comparison.
    pub path: JsonPath,
    /// The SQL cast's physical output type for a variant path. Pruning against
    /// the raw typed leaf is sound only when this is a semantic identity.
    as_type: Option<arrow_schema::DataType>,
    pub compare_type: CompareType,
    pub value: Scalar<ArrayRef>,
}

impl PushedPredicate {
    /// Recognize the predicate shapes whose Parquet statistics can safely
    /// eliminate row groups. Unsupported shapes are left entirely upstream and
    /// yield no predicates.
    pub fn from_filter(filter: &Expression) -> Vec<Self> {
        match filter {
            Expression::Compare(compare) => {
                // DuckDB normally canonicalizes the column to the left. Keep
                // constant-left comparisons upstream instead of risking an
                // incorrect direction during metadata pruning.
                let Expression::Constant(constant) = compare.right.as_ref() else {
                    return Vec::new();
                };
                Self::from_bound(&compare.left, compare.compare_type, constant)
                    .into_iter()
                    .collect()
            }
            // DuckDB's filter combiner folds a lower and an upper bound on one
            // column into a single BETWEEN before offering it for pushdown, so
            // a two-sided range always arrives as one expression. Each bound
            // prunes on its own.
            Expression::Between(between) => {
                let (Expression::Constant(lower), Expression::Constant(upper)) =
                    (between.lower.as_ref(), between.upper.as_ref())
                else {
                    return Vec::new();
                };
                let lower_compare = if between.lower_inclusive {
                    CompareType::GreaterEqual
                } else {
                    CompareType::Greater
                };
                let upper_compare = if between.upper_inclusive {
                    CompareType::LessEqual
                } else {
                    CompareType::Less
                };
                [
                    Self::from_bound(&between.input, lower_compare, lower),
                    Self::from_bound(&between.input, upper_compare, upper),
                ]
                .into_iter()
                .flatten()
                .collect()
            }
            _ => Vec::new(),
        }
    }

    /// `column <compare_type> value`, where `value` has the type of the column.
    pub fn on_column(
        column_idx: usize,
        compare_type: CompareType,
        value: Scalar<ArrayRef>,
    ) -> Self {
        Self {
            column_idx,
            path: JsonPath::default(),
            as_type: None,
            compare_type,
            value,
        }
    }

    /// The value that `extract` reads out of the variant in a column, compared with `value`. That
    /// has the type which the extract casts to.
    pub fn on_extract(
        column_idx: usize,
        extract: &VariantExtract,
        compare_type: CompareType,
        value: Scalar<ArrayRef>,
    ) -> Self {
        let as_type = extract.as_type.clone();
        Self {
            column_idx,
            path: extract.path.clone(),
            as_type: Some(as_type.expect("a variant that is not cast cannot be compared")),
            compare_type,
            value,
        }
    }

    /// A single `column <compare_type> constant` bound, when the column side
    /// is one whose statistics can prune.
    fn from_bound(
        column_expr: &Expression,
        compare_type: CompareType,
        constant: &Scalar<ArrayRef>,
    ) -> Option<Self> {
        // DuckDB casts a TIMESTAMP column to TIMESTAMPTZ for a mixed-type
        // comparison. In UTC the cast preserves the microsecond value, so
        // retag the constant as TIMESTAMP for statistics pruning.
        let (column, value) = match column_expr {
            Expression::Cast(cast)
                if cast.target == Type::TimestampTz
                    && matches!(
                        cast.source(),
                        Expression::Ref(reference) if reference.return_type == Type::Timestamp
                    ) =>
            {
                (
                    prunable_column_and_json_path(cast.source())?,
                    as_timestamp_constant(constant)?,
                )
            }
            column => (prunable_column_and_json_path(column)?, constant.clone()),
        };
        Some(Self {
            column_idx: column.column_idx,
            path: column.path,
            as_type: column.as_type,
            compare_type,
            value,
        })
    }

    /// The column-chunk index this predicate's statistics live on in `rg`: the
    /// column's own leaf for a plain predicate, or the shredded typed leaf for
    /// a variant path. `None` means pruning is not sound for this row group.
    /// `first_leaves` holds the first leaf of each column of `rg`'s schema.
    fn leaf_for_row_group(&self, rg: &RowGroupMetadata, first_leaves: &[usize]) -> Option<usize> {
        let fields = rg.schema.fields();
        if self.path.is_empty() {
            return Some(first_leaves[self.column_idx]);
        }
        let leaves = variant_shredded_leaves(fields, self.column_idx, &self.path)?;
        let target = self
            .as_type
            .as_ref()
            .expect("a variant path predicate has a cast target");
        if leaf_fields(fields)[leaves.typed_leaf].data_type() != target {
            return None;
        }
        let terminal = leaves.value_leaves.len().saturating_sub(1);
        leaves
            .value_leaves
            .iter()
            .enumerate()
            .all(|(level, &leaf)| {
                variant_value_leaf_is_semantically_null(rg, leaf, target, level == terminal)
            })
            .then_some(leaves.typed_leaf)
    }
}

/// The equality predicates among `predicates`, in the shape a scan applies
/// per row group (dictionary pruning and batch pre-filtering). An equality
/// with a NaN is left out: both compare with `==`, which is never true of a
/// NaN, while SQL takes a NaN to equal itself.
pub fn equality_predicates(predicates: &[PushedPredicate]) -> Vec<ScanEqualityPredicate> {
    predicates
        .iter()
        .filter(|predicate| matches!(predicate.compare_type, CompareType::Equal))
        .filter(|predicate| is_float_nan(predicate.value.get().0) != Some(true))
        .map(|predicate| ScanEqualityPredicate {
            column_idx: predicate.column_idx,
            path: predicate.path.clone(),
            value: predicate.value.clone(),
        })
        .collect()
}

impl ParquetTable {
    /// Clone this table and retain only the row groups which `predicates` do
    /// not eliminate. The clone preserves the table's captured schema even
    /// when every row group is removed.
    pub fn prune_row_groups(&self, predicates: &[PushedPredicate]) -> ParquetTable {
        let mut pruned = self.clone();
        let nan_free_columns = self.nan_free_columns();
        let mut pruner = StatisticsPruner::new(predicates, &nan_free_columns);
        pruned.row_groups_mut().retain(|rg| !pruner.eliminates(rg));
        pruned
    }

    /// Report each row group that [`prune_row_groups`](Self::prune_row_groups)
    /// removes for `predicates` to the live stats of the query `dispatcher`
    /// runs, as a planning stat named
    /// [`ROW_GROUP_PRUNED_BY_STATISTICS`].
    /// It tests every row group again, so the compile of a scan calls it
    /// only when the query has live stats.
    pub fn report_row_groups_pruned_by_statistics(
        &self,
        predicates: &[PushedPredicate],
        dispatcher: &DataFlowDispatcher,
    ) {
        let nan_free_columns = self.nan_free_columns();
        let mut pruner = StatisticsPruner::new(predicates, &nan_free_columns);
        for row_group in self.row_groups() {
            if pruner.eliminates(row_group) {
                dispatcher.report_planning_stat(ROW_GROUP_PRUNED_BY_STATISTICS, || {
                    row_group.describe_for_live_stats()
                });
            }
        }
    }
}

/// Tests row groups against the statistics of pushed predicates.
struct StatisticsPruner<'predicates> {
    predicates: &'predicates [PushedPredicate],
    /// The table's [`ParquetTable::nan_free_columns`].
    nan_free_columns: &'predicates [bool],
    /// The first leaf of each column of the schema of the row group tested
    /// last. Row groups that share a schema share these, so they are counted
    /// once per schema.
    first_leaves_of_schema: Option<(SchemaRef, Vec<usize>)>,
}

impl<'predicates> StatisticsPruner<'predicates> {
    fn new(
        predicates: &'predicates [PushedPredicate],
        nan_free_columns: &'predicates [bool],
    ) -> Self {
        Self {
            predicates,
            nan_free_columns,
            first_leaves_of_schema: None,
        }
    }

    /// Whether the statistics of `row_group` prove that none of its rows can
    /// match one of the predicates. A statistics comparison that fails proves
    /// nothing.
    fn eliminates(&mut self, row_group: &RowGroupMetadata) -> bool {
        let shares_schema = matches!(
            &self.first_leaves_of_schema,
            Some((schema, _)) if Arc::ptr_eq(schema, &row_group.schema)
        );
        if !shares_schema {
            let first_leaves = (0..row_group.schema.fields().len())
                .map(|column| first_leaf(row_group.schema.fields(), column))
                .collect();
            self.first_leaves_of_schema = Some((Arc::clone(&row_group.schema), first_leaves));
        }
        let (_, first_leaves) = self
            .first_leaves_of_schema
            .as_ref()
            .expect("the schema's first leaves were just counted");
        self.predicates.iter().any(|predicate| {
            predicate
                .leaf_for_row_group(row_group, first_leaves)
                .is_some_and(|leaf| {
                    row_group_eliminated(
                        row_group,
                        leaf,
                        self.nan_free_columns[predicate.column_idx],
                        predicate.compare_type,
                        &predicate.value,
                    )
                    .unwrap_or(false)
                })
        })
    }
}

/// A top-level column and the optional variant path whose statistics can prune.
struct PrunableColumn {
    column_idx: usize,
    path: JsonPath,
    as_type: Option<DataType>,
}

/// Returns the column and optional variant path that can use row-group stats.
fn prunable_column_and_json_path(expr: &Expression) -> Option<PrunableColumn> {
    match expr {
        Expression::Ref(reference) => Some(PrunableColumn {
            column_idx: reference.column_idx,
            path: Vec::new(),
            as_type: None,
        }),
        Expression::Function(Function::VariantGet(read)) if read.as_type.is_some() => {
            match read.input.as_ref() {
                Expression::Ref(reference) => Some(PrunableColumn {
                    column_idx: reference.column_idx,
                    path: read.path.clone(),
                    as_type: read.as_type.as_ref().map(physical_arrow_type),
                }),
                _ => None,
            }
        }
        _ => None,
    }
}

/// Remove the UTC timezone annotation from a one-value TIMESTAMPTZ constant
/// without touching its value buffer. This mirrors DuckDB's UTC
/// TIMESTAMP-to-TIMESTAMPTZ cast in the other direction for statistics only.
fn as_timestamp_constant(value: &Scalar<ArrayRef>) -> Option<Scalar<ArrayRef>> {
    let array = value.clone().into_inner();
    let DataType::Timestamp(TimeUnit::Microsecond, Some(timezone)) = array.data_type() else {
        return None;
    };
    if timezone.as_ref() != UTC_TIMEZONE {
        return None;
    }
    let timestamp = array
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()?
        .clone()
        .with_timezone_opt(None::<Arc<str>>);
    Some(Scalar::new(Arc::new(timestamp) as ArrayRef))
}
