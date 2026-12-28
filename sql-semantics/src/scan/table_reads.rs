//! What it means to read rows of a table.
//!
//! A request says which rows and columns of a row group to read. Its rows come back
//! in batches, in any order, and a batch can have the rows of only a part of it.

#[cfg(verus_only)]
use crate::scan::parquet_table::{Table, can_be_projected, projected_columns};
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use crate::sql::operator::{evaluate_each, passes_all};
use crate::sql::value::Row;
#[cfg(verus_only)]
use dispatch::Projection;
use parquet_engine::{ParquetTable, QueryRowGroupMetadata, RowSelection};
#[cfg(verus_only)]
use std::sync::Arc;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The rows of a row group to read. Those of `Indices` are in ascending order.
#[verifier::external_type_specification]
pub struct ExRowSelection(RowSelection);

/// The positions in a row group of `row_count` rows that `selection` selects.
pub open spec fn selected_positions(selection: RowSelection, row_count: nat) -> Seq<int> {
    match selection {
        RowSelection::All => Seq::new(row_count, |position: int| position),
        RowSelection::Range(rows) => Seq::new(
            if rows.start < rows.end {
                (rows.end - rows.start) as nat
            } else {
                0
            },
            |i: int| rows.start + i,
        ),
        RowSelection::Indices(positions) => positions@.map_values(
            |position: u32| position as int,
        ),
    }
}

/// A request as proofs see it.
pub ghost struct Request {
    pub table: ParquetTable,
    pub row_group: int,
    /// What it reads of each row: columns, or values at paths of them.
    pub columns: Seq<Expression>,
    /// The row at `positions[i]` of the row group is the `i`th requested row.
    pub positions: Seq<int>,
}

impl Request {
    /// All rows of its row group.
    pub open spec fn row_group_rows(self) -> Seq<Row> {
        self.table.rows_by_row_group()[self.row_group]
    }
}

/// Pivot's request for rows of a row group. Pages and rows that come back have a clone of it.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExQueryRowGroupMetadata(QueryRowGroupMetadata);

pub trait ReadRequest {
    spec fn request(&self) -> Request;
}

impl ReadRequest for QueryRowGroupMetadata {
    uninterp spec fn request(&self) -> Request;
}

pub assume_specification[ QueryRowGroupMetadata::new ](
    table: &ParquetTable,
    index: usize,
    selection: RowSelection,
    projection: Arc<Projection>,
) -> (read: QueryRowGroupMetadata)
    requires
        index < table.rows_by_row_group().len(),
        can_be_projected(*table, *projection),
    ensures
        read.request() == (Request {
            table: *table,
            row_group: index as int,
            columns: projected_columns(*projection),
            positions: selected_positions(
                selection,
                table.rows_by_row_group()[index as int].len(),
            ),
        }),
;

/// Which row group it reads.
pub assume_specification[ QueryRowGroupMetadata::index ](read: &QueryRowGroupMetadata) -> (index:
    usize)
    ensures
        index == read.request().row_group,
;

/// How many rows the row group has. Pivot counts them with 32 bits.
pub assume_specification[ QueryRowGroupMetadata::num_rows ](read: &QueryRowGroupMetadata) -> (count:
    i64)
    ensures
        count == read.request().row_group_rows().len(),
        count <= u32::MAX,
;

pub assume_specification[ QueryRowGroupMetadata::selection ](read: &QueryRowGroupMetadata) -> (selection:
    &RowSelection)
    ensures
        selected_positions(*selection, read.request().row_group_rows().len())
            == read.request().positions,
;

pub assume_specification[ QueryRowGroupMetadata::projection ](
    read: &QueryRowGroupMetadata,
) -> (projection: &Arc<Projection>)
    ensures
        projected_columns(**projection) == read.request().columns,
;

pub assume_specification[ <QueryRowGroupMetadata as Clone>::clone ](
    read: &QueryRowGroupMetadata,
) -> (copy: QueryRowGroupMetadata)
    ensures
        copy.request() == read.request(),
;

pub open spec fn requests_of(reads: Seq<QueryRowGroupMetadata>) -> Seq<Request> {
    reads.map_values(|read: QueryRowGroupMetadata| read.request())
}

/// Whether `request` is for rows that the table has, and for at least one column.
pub open spec fn can_be_read(request: Request) -> bool {
    let positions = request.positions;
    &&& 0 <= request.row_group < request.table.rows_by_row_group().len()
    &&& request.columns.len() > 0
    &&& positions.len() > 0
    &&& forall|i: int|
        0 <= i < positions.len() ==> 0 <= #[trigger] positions[i] < request.row_group_rows().len()
    &&& forall|i: int, j: int| 0 <= i < j < positions.len() ==> positions[i] < positions[j]
}

/// A row that came back, and which one it is.
pub ghost struct RequestedRow {
    pub request: Request,
    pub index: int,
    pub row: Row,
}

/// Whether `requested.row` is what the table holds there.
pub open spec fn is_from_table(requested: RequestedRow) -> bool {
    let RequestedRow { request, index, row } = requested;
    &&& 0 <= index < request.positions.len()
    &&& row == evaluate_each(request.columns, request.row_group_rows()[request.positions[index]])
}

/// Whether `rows` are rows of `requests`, each at most once: all of them when
/// `is_finished`.
pub open spec fn arrive_once(
    rows: Multiset<RequestedRow>,
    requests: Seq<Request>,
    is_finished: bool,
) -> bool {
    passing_rows_arrive_once(rows, requests, seq![], is_finished)
}

/// The same, but rows that do not pass `conditions` can be missing.
pub open spec fn passing_rows_arrive_once(
    rows: Multiset<RequestedRow>,
    requests: Seq<Request>,
    conditions: Seq<Expression>,
    is_finished: bool,
) -> bool {
    forall|row: RequestedRow|
        {
            let is_requested = requests.contains(row.request) && is_from_table(row);
            &&& #[trigger] rows.count(row) <= if is_requested { 1nat } else { 0 }
            &&& is_finished && is_requested && passes_all(conditions, row_in_table(row))
                ==> rows.count(row) == 1
        }
}

/// The whole row of the table that `requested` was read from.
pub open spec fn row_in_table(requested: RequestedRow) -> Row {
    let RequestedRow { request, index, .. } = requested;
    request.row_group_rows()[request.positions[index]]
}

/// `rows` as the rows `first_row`, `first_row + 1`, and so on of a request.
pub open spec fn number_rows(
    request: Request,
    first_row: int,
    rows: Seq<Row>,
) -> Seq<RequestedRow> {
    Seq::new(rows.len(), |i: int| RequestedRow { request, index: first_row + i, row: rows[i] })
}

} // verus!
