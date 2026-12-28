//! Leaving out row groups while the query runs.
//!
//! A scan asks a [`RowGroupFilter`] about each row group when it is its turn to be read. An
//! operator can ask it too, before it requests a row group.

#[cfg(verus_only)]
use crate::pipeline::column_type::has_order;
#[cfg(verus_only)]
use crate::pipeline::slots::ValueSlot;
#[cfg(verus_only)]
use crate::query::table_rows;
#[cfg(verus_only)]
use crate::scan::parquet_table::{Table, can_be_scanned};
#[cfg(verus_only)]
use crate::scan::table_reads::ReadRequest;
#[cfg(verus_only)]
use crate::sql::compare_type::CompareType;
#[cfg(verus_only)]
use crate::sql::expression::{Expression, evaluate};
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
#[cfg(verus_only)]
use parquet_engine::{ParquetTable, QueryRowGroupMetadata};
use parquet_engine::{RowGroupFilter, RowGroupMetadata};
use planner::catalog::DynamicScanPredicate;
#[cfg(verus_only)]
use std::sync::Arc;
use vstd::prelude::*;

verus! {

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExRowGroupMetadata(RowGroupMetadata);

pub trait RowGroup {
    spec fn rows(&self) -> Seq<Row>;
}

impl RowGroup for RowGroupMetadata {
    uninterp spec fn rows(&self) -> Seq<Row>;
}

/// Says which row groups to read.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExRowGroupFilter(RowGroupFilter);

pub trait LeavesOutRowGroups {
    /// Whether it can say that `row_group` does not have to be read. It does not have to say so
    /// each time.
    spec fn can_leave_out(&self, row_group: RowGroupMetadata) -> bool;
}

impl LeavesOutRowGroups for RowGroupFilter {
    uninterp spec fn can_leave_out(&self, row_group: RowGroupMetadata) -> bool;
}

/// The rows of the row groups that a scan with `filter` has to read.
pub open spec fn rows_to_read(table: &ParquetTable, filter: Option<RowGroupFilter>) -> Rows {
    match filter {
        None => table_rows(table.rows_by_row_group()),
        Some(filter) => table_rows(
            Seq::new(
                table.rows_by_row_group().len(),
                |i: int|
                    if filter.can_leave_out(table.row_group(i)) {
                        Seq::empty()
                    } else {
                        table.rows_by_row_group()[i]
                    },
            ),
        ),
    }
}

/// Reads the row groups for which `keeps` returns true.
pub assume_specification<
    F: Fn(&RowGroupMetadata) -> bool + Send + Sync + 'static,
>[ RowGroupFilter::new::<F> ](keeps: F) -> (filter: RowGroupFilter)
    requires
        forall|row_group: &RowGroupMetadata| #[trigger] keeps.requires((row_group,)),
    ensures
        forall|row_group: RowGroupMetadata| #[trigger]
            filter.can_leave_out(row_group) ==> keeps.ensures((&row_group,), false),
;

pub assume_specification[ RowGroupFilter::keeps ](
    filter: &RowGroupFilter,
    row_group: &RowGroupMetadata,
) -> (is_kept: bool)
    ensures
        !is_kept ==> filter.can_leave_out(*row_group),
;

/// The row group that a request reads.
pub assume_specification[ QueryRowGroupMetadata::get_metadata ](
    read: &QueryRowGroupMetadata,
) -> (row_group: &RowGroupMetadata)
    ensures
        ({
            let request = read.request();
            &&& *row_group == request.table.row_group(request.row_group)
            &&& row_group.rows() == request.row_group_rows()
        }),
;

/// Compares a column with the value in a slot.
#[verifier::external_type_specification]
pub struct ExDynamicScanPredicate(DynamicScanPredicate);

#[verifier::external_type_specification]
pub struct ExCompareType(planner::expression::CompareType);

/// Pivot's name of a comparison, and the one that definitions use.
pub open spec fn name_comparison(compare_type: planner::expression::CompareType) -> CompareType {
    match compare_type {
        planner::expression::CompareType::Equal => CompareType::Equal,
        planner::expression::CompareType::NotEqual => CompareType::NotEqual,
        planner::expression::CompareType::Less => CompareType::Less,
        planner::expression::CompareType::Greater => CompareType::Greater,
        planner::expression::CompareType::LessEqual => CompareType::LessEqual,
        planner::expression::CompareType::GreaterEqual => CompareType::GreaterEqual,
    }
}

/// The condition of `predicate` when its slot has `value`.
pub open spec fn condition_with(predicate: DynamicScanPredicate, value: Value) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(predicate.column_idx as int)),
        compare_type: name_comparison(predicate.compare_type),
        right: Box::new(Expression::Constant(value)),
    }
}

/// Whether the slot can have a value with which none of `rows` passes `predicate`.
pub open spec fn can_rule_out(predicate: DynamicScanPredicate, rows: Seq<Row>) -> bool {
    exists|value: Value|
        {
            &&& value != Value::Null
            &&& #[trigger] predicate.slot.allows(value)
            &&& forall|i: int|
                0 <= i < rows.len() ==> evaluate(condition_with(predicate, value), #[trigger] rows[i])
                    != Value::Boolean(true)
        }
}

/// Leaves out row groups of `table` in which no row passes all of `predicates`, where the smallest
/// and the largest value of a column are enough to tell. A predicate counts from when its slot has
/// a value. None if there are no predicates.
pub assume_specification[ ParquetTable::build_row_group_filter ](
    table: &ParquetTable,
    predicates: Vec<DynamicScanPredicate>,
) -> (filter: Option<RowGroupFilter>)
    requires
        forall|i: int|
            0 <= i < predicates.len() ==> {
                let DynamicScanPredicate { column_idx, slot, .. } = #[trigger] predicates[i];
                &&& column_idx < table.column_types().len()
                &&& slot.value_type() == table.column_types()[column_idx as int]
                &&& has_order(slot.value_type()) && can_be_scanned(slot.value_type())
            },
    ensures
        filter matches Some(filter) ==> forall|row_group: int|
            0 <= row_group < table.rows_by_row_group().len() && #[trigger] filter.can_leave_out(
                table.row_group(row_group),
            ) ==> exists|i: int|
                0 <= i < predicates.len() && can_rule_out(
                    #[trigger] predicates[i],
                    table.rows_by_row_group()[row_group],
                ),
;

} // verus!
