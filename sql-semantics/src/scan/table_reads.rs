//! What it means to read rows of a table.
//!
//! A request says which rows and columns of a row group to read. Its rows come back
//! in batches, in any order, and a batch can have the rows of only a part of it.

#[cfg(verus_only)]
use crate::pipeline::batch::{has_columns, pick_columns};
use crate::sql::value::Row;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The rows of a row group to read.
pub enum RowSelection {
    All,
    /// The rows at these positions, in ascending order.
    Positions(Vec<u32>),
}

pub struct ReadRequest {
    pub row_group: usize,
    pub columns: Vec<usize>,
    pub selection: RowSelection,
}

/// A request as proofs see it.
pub ghost struct Request {
    /// The rows of each row group of the table to read.
    pub table: Seq<Seq<Row>>,
    pub row_group: int,
    pub columns: Seq<usize>,
    /// The row at `positions[i]` of the row group is the `i`th requested row.
    pub positions: Seq<int>,
}

impl ReadRequest {
    pub open spec fn view_in(&self, table: Seq<Seq<Row>>) -> Request {
        Request {
            table,
            row_group: self.row_group as int,
            columns: self.columns@,
            positions: match self.selection {
                RowSelection::All => Seq::new(
                    table[self.row_group as int].len(),
                    |position: int| position,
                ),
                RowSelection::Positions(positions) => positions@.map_values(
                    |position: u32| position as int,
                ),
            },
        }
    }
}

pub open spec fn view_requests(requests: Seq<ReadRequest>, table: Seq<Seq<Row>>) -> Seq<Request> {
    requests.map_values(|request: ReadRequest| request.view_in(table))
}

/// Whether `request` is for rows and columns the table has.
pub open spec fn can_be_read(request: Request) -> bool {
    let rows = request.table[request.row_group];
    let positions = request.positions;
    &&& 0 <= request.row_group < request.table.len()
    &&& request.columns.len() > 0
    &&& positions.len() > 0
    &&& forall|i: int| 0 <= i < positions.len() ==> 0 <= #[trigger] positions[i] < rows.len()
    &&& forall|i: int, j: int| 0 <= i < j < positions.len() ==> positions[i] < positions[j]
    &&& forall|row: int|
        0 <= row < rows.len() ==> has_columns(#[trigger] rows[row], request.columns)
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
    &&& row == pick_columns(
        request.table[request.row_group][request.positions[index]],
        request.columns,
    )
}

/// Whether `rows` are rows of `requests`, each at most once: all of them when
/// `is_finished`.
pub open spec fn arrive_once(
    rows: Multiset<RequestedRow>,
    requests: Seq<Request>,
    is_finished: bool,
) -> bool {
    forall|row: RequestedRow|
        {
            let is_requested = requests.contains(row.request) && is_from_table(row);
            &&& #[trigger] rows.count(row) <= if is_requested { 1nat } else { 0 }
            &&& is_finished && is_requested ==> rows.count(row) == 1
        }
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
