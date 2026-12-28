//! Stats-based row-group elimination.
//!
//! Given a single-column predicate `col <op> constant`, decide whether a row
//! group is guaranteed to contain no matching row from its min/max statistics.
//! Shared by static filter pushdown and dynamic-filter pruning at scan time, so
//! every path reasons about statistics identically.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type};
use arrow_array::{Array, ArrayRef, BooleanArray, Datum, Scalar};
use arrow_schema::{ArrowError, DataType};

use planner::catalog::DynamicScanPredicate;
use planner::expression::CompareType;

use crate::ParquetTable;
use crate::types::metadata::RowGroupMetadata;

impl ParquetTable {
    /// Turn the planner's logical [`DynamicScanPredicate`]s into a
    /// [`RowGroupFilter`] over this table's row groups: for each, read the
    /// Top-N's live boundary from its slot and eliminate any row group whose
    /// statistics prove it can't match. An empty list means no filter. This is
    /// the bridge a Parquet-backed `BoundTable` uses to honour dynamic filters.
    pub fn build_row_group_filter(
        &self,
        predicates: Vec<DynamicScanPredicate>,
    ) -> Option<RowGroupFilter> {
        if predicates.is_empty() {
            return None;
        }
        let nan_free_columns = self.nan_free_columns();
        Some(RowGroupFilter::new(move |row_group| {
            for pred in &predicates {
                let Some(constant) = pred.slot.boundary() else {
                    continue;
                };
                // Dynamic predicates only target top-level columns. DuckDB does
                // not push them down for JSON paths.
                let leaf =
                    crate::types::leaves::first_leaf(row_group.schema.fields(), pred.column_idx);
                let is_column_nan_free = nan_free_columns[pred.column_idx];
                let eliminated = row_group_eliminated(
                    row_group,
                    leaf,
                    is_column_nan_free,
                    pred.compare_type,
                    &constant,
                );
                if let Ok(true) = eliminated {
                    return false;
                }
            }
            true
        }))
    }
}

/// A predicate that prunes a row group from its statistics, consulted as each
/// row group is pulled (e.g. a Top-N or other producer above the scan pruning
/// against a live boundary). Returning `false` skips the row group; ignoring it
/// is always correct, just without the optimization.
#[derive(Clone)]
pub struct RowGroupFilter(Arc<dyn Fn(&RowGroupMetadata) -> bool + Send + Sync>);

impl RowGroupFilter {
    pub fn new<F: Fn(&RowGroupMetadata) -> bool + Send + Sync + 'static>(keeps: F) -> Self {
        Self(Arc::new(keeps))
    }

    /// Whether the row group may hold a row that is needed.
    pub fn keeps(&self, row_group: &RowGroupMetadata) -> bool {
        (self.0)(row_group)
    }
}

/// The order in which a scan should hand out row groups when a Top-N publishes a
/// dynamic boundary on `column_idx`. Stealing the most-promising row groups
/// first (smallest `min` for an ascending Top-N, largest `max` for a descending
/// one) makes the boundary tighten after the very first group, so the rest get
/// pruned instead of decoded — turning a scan-order race into near-ideal
/// pruning. Purely an optimization: any steal order is correct (the Top-N
/// re-sorts), this just minimizes how much gets read.
#[derive(Clone, Copy, Debug)]
pub struct ScanOrder {
    pub column_idx: usize,
    /// `true` for a descending Top-N (order by `max` desc); `false` ascending
    /// (order by `min` asc).
    pub descending: bool,
}

/// Derive a [`ScanOrder`] from dynamic predicates: a single predicate is a Top-N
/// boundary on one key, so order by it. The compare direction tells us which:
/// `col < / <= boundary` keeps the smallest (ascending), `col > / >=` the
/// largest (descending). With zero or multiple predicates there's no single key
/// to order by, so keep file order (`None`).
pub fn scan_order_from(predicates: &[DynamicScanPredicate]) -> Option<ScanOrder> {
    let [pred] = predicates else {
        return None;
    };
    let descending = matches!(
        pred.compare_type,
        CompareType::Greater | CompareType::GreaterEqual
    );
    Some(ScanOrder {
        column_idx: pred.column_idx,
        descending,
    })
}

/// Returns whether min/max statistics prove that the row group cannot match.
///
/// `leaf` is a column-chunk index in this row group's schema. Missing or
/// incompatible statistics cannot eliminate the row group. Bounds may leave NaNs
/// out, so they cannot eliminate a row group that may hold one for a comparison
/// a NaN may match. A row group holds none where its footer counts none; where
/// the footer has no count, it holds none only if `is_column_nan_free`: the
/// table format's metadata counts no NaN of the leaf's column in any file of
/// the scan.
pub fn row_group_eliminated(
    row_group: &RowGroupMetadata,
    leaf: usize,
    is_column_nan_free: bool,
    compare_type: CompareType,
    constant: &Scalar<ArrayRef>,
) -> Result<bool, ArrowError> {
    let Some(stats) = row_group.leaf_statistics(leaf) else {
        return Ok(false);
    };
    // Every ordinary comparison against SQL NULL is unknown and therefore
    // cannot pass a WHERE filter. This also handles shredded typed leaves whose
    // only fallbacks are absent values or JSON nulls.
    if stats.null_count == Some(row_group.num_rows) {
        return Ok(true);
    }
    let is_nan_free = stats
        .nan_count
        .map_or(is_column_nan_free, |nan_count| nan_count == 0);
    if !is_nan_free && may_match_nan(compare_type, constant.get().0) {
        return Ok(false);
    }
    // Fixed-width bounds are ordered against the constant where they are
    // stored. The cases are those of `bounds_eliminate`.
    if let Some((min, max)) = stats.order_bounds_against(constant.get().0) {
        return Ok(match compare_type {
            CompareType::NotEqual => min.is_eq() && max.is_eq(),
            CompareType::Equal => min.is_gt() || max.is_lt(),
            CompareType::Less => min.is_ge(),
            CompareType::Greater => max.is_le(),
            CompareType::LessEqual => min.is_gt(),
            CompareType::GreaterEqual => max.is_lt(),
        });
    }
    let (Some(min), Some(max)) = (stats.min(), stats.max()) else {
        return Ok(false);
    };
    bounds_eliminate(&min, &max, compare_type, constant)
}

/// Whether the one-value `constant` is a NaN; `None` for one that is not
/// floating-point.
pub(crate) fn is_float_nan(constant: &dyn Array) -> Option<bool> {
    match constant.data_type() {
        DataType::Float32 => Some(constant.as_primitive::<Float32Type>().value(0).is_nan()),
        DataType::Float64 => Some(constant.as_primitive::<Float64Type>().value(0).is_nan()),
        _ => None,
    }
}

/// May a row whose value is NaN match `<compare_type> constant`? SQL orders a
/// NaN above every number and equal to itself. False for a constant that is not
/// floating-point, which no NaN is compared with.
fn may_match_nan(compare_type: CompareType, constant: &dyn Array) -> bool {
    let Some(is_constant_nan) = is_float_nan(constant) else {
        return false;
    };
    match compare_type {
        CompareType::Less => false,
        CompareType::LessEqual | CompareType::Equal => is_constant_nan,
        CompareType::NotEqual | CompareType::Greater => !is_constant_nan,
        CompareType::GreaterEqual => true,
    }
}

/// Returns whether the inclusive range `[min, max]` proves that
/// `col <compare_type> constant` matches no value in it. Shared by row-group
/// elimination and file-level table-format
/// stats pruning, so both reason about bounds identically. `min`/`max` are
/// single-value scalars typed as the physical column.
pub fn bounds_eliminate(
    min: &Scalar<ArrayRef>,
    max: &Scalar<ArrayRef>,
    compare_type: CompareType,
    constant: &Scalar<ArrayRef>,
) -> Result<bool, ArrowError> {
    // Stats come back typed as the physical parquet column (e.g. a DATE stored
    // as UInt16), while the constant carries the logical type (e.g. Date32).
    // The comparison kernels need matching types, so when they differ we can't
    // prune — keep the range (always safe, just no pruning).
    if min.get().0.data_type() != constant.get().0.data_type() {
        return Ok(false);
    }

    Ok(match compare_type {
        // `col <> k` is true on every row unless every row equals `k` —
        // provable only when min == max == k.
        CompareType::NotEqual => {
            bool_kernel(min, constant, arrow_ord::cmp::eq)?
                && bool_kernel(max, constant, arrow_ord::cmp::eq)?
        }
        // `col = k` can never match when k is strictly outside [min, max].
        CompareType::Equal => {
            bool_kernel(constant, min, arrow_ord::cmp::lt)?
                || bool_kernel(constant, max, arrow_ord::cmp::gt)?
        }
        // `col < k` matches nothing when every value is >= k, i.e. min >= k.
        CompareType::Less => bool_kernel(min, constant, arrow_ord::cmp::gt_eq)?,
        // `col > k` matches nothing when every value is <= k, i.e. max <= k.
        CompareType::Greater => bool_kernel(max, constant, arrow_ord::cmp::lt_eq)?,
        // `col <= k` matches nothing when every value is > k, i.e. min > k.
        CompareType::LessEqual => bool_kernel(min, constant, arrow_ord::cmp::gt)?,
        // `col >= k` matches nothing when every value is < k, i.e. max < k.
        CompareType::GreaterEqual => bool_kernel(max, constant, arrow_ord::cmp::lt)?,
    })
}

/// Run an Arrow comparison kernel on two scalars and read its single boolean.
fn bool_kernel(
    a: &Scalar<ArrayRef>,
    b: &Scalar<ArrayRef>,
    kernel: fn(&dyn Datum, &dyn Datum) -> Result<BooleanArray, ArrowError>,
) -> Result<bool, ArrowError> {
    let result = kernel(a as &dyn Datum, b as &dyn Datum)?;
    Ok(result.len() == 1 && result.value(0))
}
