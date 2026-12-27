//! What pivot promises about a Parquet table and its own scan of one.
//!
//! A `ParquetTable` has the row groups that a query reads. Leaving out some of them gives
//! another table.

#[cfg(verus_only)]
use crate::pipeline::batch::{has_columns, pick_columns};
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, sends_types, worker_count};
#[cfg(verus_only)]
use crate::pipeline::column_type::is_null_or_value;
#[cfg(verus_only)]
use crate::query::{rows_of_workers, table_rows};
#[cfg(verus_only)]
use crate::scan::predicate::{ScanPredicate, conditions_of};
#[cfg(verus_only)]
use crate::sql::operator::{filter, project, read_columns};
#[cfg(verus_only)]
use crate::sql::value::Row;
#[cfg(verus_only)]
use arrow_array::RecordBatch;
#[cfg(verus_only)]
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec};
use dispatch::{Projection, VariantExtract};
use parquet_engine::{ParquetTable, RowGroupFilter, RowGroupMetadata, ScanOrder};
#[cfg(verus_only)]
use parquet_engine::{
    PushedPredicate, ScanEqualityPredicate, equality_predicates,
    table_input_with_filter_and_eq_predicates,
};
#[cfg(verus_only)]
use planner::types::Type;
#[cfg(verus_only)]
use std::sync::Arc;
use vstd::prelude::*;

verus! {

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExParquetTable(ParquetTable);

/// What proofs know about a table.
pub trait Table {
    /// The rows of each row group.
    spec fn rows_by_row_group(&self) -> Seq<Seq<Row>>;

    /// The type of each column, the same in all row groups.
    spec fn column_types(&self) -> Seq<Type>;
}

impl Table for ParquetTable {
    uninterp spec fn rows_by_row_group(&self) -> Seq<Seq<Row>>;

    uninterp spec fn column_types(&self) -> Seq<Type>;
}

/// Each row has a value of the right type, or NULL, for each column.
pub axiom fn rows_have_their_types(table: ParquetTable)
    ensures
        forall|row_group: int, i: int|
            0 <= row_group < table.rows_by_row_group().len() && 0 <= i
                < table.rows_by_row_group()[row_group].len() ==> has_types(
                #[trigger] table.rows_by_row_group()[row_group][i],
                table.column_types(),
            ),
;

/// Whether `row` has a value of each of `types`, or NULL.
pub open spec fn has_types(row: Row, types: Seq<Type>) -> bool {
    &&& row.len() == types.len()
    &&& forall|column: int|
        0 <= column < types.len() ==> is_null_or_value(row, column, #[trigger] types[column])
}

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExRowGroupMetadata(RowGroupMetadata);

pub assume_specification[ ParquetTable::row_groups ](table: &ParquetTable) -> (row_groups: &[Arc<
    RowGroupMetadata,
>])
    ensures
        row_groups.len() == table.rows_by_row_group().len(),
;

/// Leaves out row groups in which no row passes all of `predicates`, where the smallest and the
/// largest value of a column are enough to tell.
pub assume_specification[ ParquetTable::prune_row_groups ](
    table: &ParquetTable,
    predicates: &[PushedPredicate],
) -> (pruned: ParquetTable)
    ensures
        pruned.column_types() == table.column_types(),
        ({
            let all = table_rows(table.rows_by_row_group());
            let left = table_rows(pruned.rows_by_row_group());
            &&& left.subset_of(all)
            &&& filter(all, conditions_of(predicates@)).subset_of(left)
        }),
;

/// The columns that a scan reads. An extract is the value at a path of a variant.
#[verifier::external_type_specification]
pub struct ExProjection(Projection);

#[verifier::external_type_specification]
pub struct ExVariantExtract(VariantExtract);

/// Whether a scan of `table` can read the columns.
pub open spec fn can_be_projected(table: ParquetTable, projection: Projection) -> bool {
    &&& has_columns(table.column_types(), projection.column_indices@)
    &&& projection.extracts.len() == 0
}

/// Looks at the statistics of a row group when it is its turn to be read, and can leave it out.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExRowGroupFilter(RowGroupFilter);

/// Reads the row groups with the smallest values of a column first, or those with the largest.
#[verifier::external_type_specification]
pub struct ExScanOrder(ScanOrder);

/// Pivot's own scan. It leaves out row groups in which no row passes all of `eq_predicates`,
/// where the dictionary of a column is enough to tell.
pub assume_specification[ table_input_with_filter_and_eq_predicates ](
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    projection: Projection,
    add_row_group_metadata: bool,
    filter: Option<RowGroupFilter>,
    scan_order: Option<ScanOrder>,
    eq_predicates: Arc<Vec<ScanEqualityPredicate>>,
) -> (batches: RecordBatchOperatorSpec)
    requires
        can_be_projected(**table, projection),
        // It would add two columns.
        !add_row_group_metadata,
        filter is None,
        scan_order matches Some(order) ==> order.column_idx < table.column_types().len(),
    ensures
        batches.worker_count() == worker_count(*dispatcher),
        sends_types(batches, pick_columns(table.column_types(), projection.column_indices@)),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            batches.can_send(sent, is_finished) ==> {
                let columns = read_columns(projection.column_indices@);
                let all = table_rows(table.rows_by_row_group());
                let needed = crate::sql::operator::filter(all, conditions_of(eq_predicates@));
                &&& sent.len() == batches.worker_count()
                &&& rows_of_workers(sent).subset_of(project(all, columns))
                &&& is_finished ==> project(needed, columns).subset_of(rows_of_workers(sent))
            },
;

} // verus!
