//! What pivot promises about a Parquet table and its own scan of one.
//!
//! A `ParquetTable` has the row groups that a query reads. Leaving out some of them gives
//! another table.

#[cfg(verus_only)]
use crate::pipeline::batch::has_columns;
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, sends_types, worker_count};
#[cfg(verus_only)]
use crate::pipeline::column_type::is_null_or_value;
#[cfg(verus_only)]
use crate::pipeline::extract::{cast_of, read_extract};
#[cfg(verus_only)]
use crate::query::{rows_of_workers, table_rows};
#[cfg(verus_only)]
use crate::scan::predicate::{ScanPredicate, conditions_of};
#[cfg(verus_only)]
use crate::scan::row_group_filter::{RowGroup, rows_to_read};
#[cfg(verus_only)]
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use crate::sql::operator::{filter, project, read_columns};
#[cfg(verus_only)]
use crate::sql::value::Row;
#[cfg(verus_only)]
use arrow_array::RecordBatch;
use dispatch::Projection;
#[cfg(verus_only)]
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec, VariantExtract};
use parquet_engine::{ParquetTable, ScanOrder};
#[cfg(verus_only)]
use parquet_engine::{
    PushedPredicate, RowGroupFilter, RowGroupMetadata, ScanEqualityPredicate, equality_predicates,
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

    /// What pivot knows about the row group at `i`.
    spec fn row_group(&self, i: int) -> RowGroupMetadata;

    /// The type of each column, the same in all row groups.
    spec fn column_types(&self) -> Seq<Type>;
}

impl Table for ParquetTable {
    uninterp spec fn rows_by_row_group(&self) -> Seq<Seq<Row>>;

    uninterp spec fn row_group(&self, i: int) -> RowGroupMetadata;

    uninterp spec fn column_types(&self) -> Seq<Type>;
}

/// Each row has a value of the right type, or NULL, for each column.
pub axiom fn rows_have_their_types(table: &ParquetTable)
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

pub assume_specification[ ParquetTable::row_groups ](table: &ParquetTable) -> (row_groups: &[Arc<
    RowGroupMetadata,
>])
    ensures
        row_groups.len() == table.rows_by_row_group().len(),
        forall|i: int|
            0 <= i < row_groups.len() ==> {
                &&& *(#[trigger] row_groups[i]) == table.row_group(i)
                &&& row_groups[i].rows() == table.rows_by_row_group()[i]
            },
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

/// The columns that a scan reads. Where there is an extract, it is what that reads of the column.
#[verifier::external_type_specification]
pub struct ExProjection(Projection);

/// What a scan with `projection` reads of each row: a column, or the value at a path of one.
pub open spec fn projected_columns(projection: Projection) -> Seq<Expression> {
    Seq::new(
        projection.column_indices.len() as nat,
        |i: int|
            {
                let column = Expression::Column(projection.column_indices[i] as int);
                if projection.extracts.len() == 0 {
                    column
                } else {
                    match projection.extracts[i] {
                        Some(extract) => read_extract(column, extract),
                        None => column,
                    }
                }
            },
    )
}

/// The types of what a scan reads of a table whose columns have `types`.
pub open spec fn read_types(columns: Seq<Expression>, types: Seq<Type>) -> Seq<Type> {
    columns.map_values(
        |column: Expression|
            match column {
                Expression::Column(column) => types[column],
                Expression::ValueAtPath { as_type: Some(as_type), .. } => as_type,
                Expression::ValueAtPath { as_type: None, .. } => Type::Variant,
                _ => arbitrary(),
            },
    )
}

/// Whether pivot can read stored values of the type. A table can have columns of other types, but
/// what a file has for those can be of any type.
pub open spec fn can_be_scanned(column_type: Type) -> bool {
    match column_type {
        Type::Struct(_)
        | Type::Binary
        | Type::Time
        | Type::TimestampNs
        | Type::TimestampTzNs
        | Type::Uuid
        | Type::List(_)
        | Type::Map { .. } => false,
        _ => true,
    }
}

/// Whether a table whose columns have `types` has `columns`, and pivot can read them.
pub open spec fn has_readable_columns(types: Seq<Type>, columns: Seq<usize>) -> bool {
    &&& has_columns(types, columns)
    &&& forall|i: int|
        0 <= i < columns.len() ==> can_be_scanned(types[#[trigger] columns[i] as int])
}

/// Whether a scan of `table` can read the columns.
pub open spec fn can_be_projected(table: ParquetTable, projection: Projection) -> bool {
    let columns = projection.column_indices@;
    let extracts = projection.extracts@;
    &&& has_readable_columns(table.column_types(), columns)
    &&& extracts.len() == 0 || extracts.len() == columns.len()
    &&& forall|i: int|
        0 <= i < extracts.len() ==> (#[trigger] extracts[i] matches Some(extract) ==> {
            &&& table.column_types()[columns[i] as int] is Variant
            &&& cast_of(extract) != Some(Type::Variant)
        })
}

/// Reads the row groups with the smallest values of a column first, or those with the largest.
#[verifier::external_type_specification]
pub struct ExScanOrder(ScanOrder);

/// Pivot's own scan. It leaves out row groups that `filter` says it does not have to read, and
/// those in which no row passes all of `eq_predicates`, where the dictionary of a column is enough
/// to tell.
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
        scan_order matches Some(order) ==> order.column_idx < table.column_types().len()
            && can_be_scanned(table.column_types()[order.column_idx as int]),
    ensures
        batches.worker_count() == worker_count(*dispatcher),
        sends_types(batches, read_types(projected_columns(projection), table.column_types())),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            batches.can_send(sent, is_finished) ==> {
                let columns = projected_columns(projection);
                let all = table_rows(table.rows_by_row_group());
                let needed = crate::sql::operator::filter(
                    rows_to_read(&**table, filter),
                    conditions_of(eq_predicates@),
                );
                &&& sent.len() == batches.worker_count()
                &&& rows_of_workers(sent).subset_of(project(all, columns))
                &&& is_finished ==> project(needed, columns).subset_of(rows_of_workers(sent))
            },
;

} // verus!
