//! What pivot promises about reading a table through an injector.
//!
//! A request sent into the injector says which rows and columns of a row group to
//! read. It comes back exactly once, in one or more batches and in any order, with
//! what the table holds. Each batch carries the info the request was sent with.

use crate::batch::Batch;
#[cfg(verus_only)]
use crate::batch::{has_columns, pick_columns};
use crate::step::WithInfo;
use crate::value::Row;
use crate::verified_operator::Arrivals;
use vstd::prelude::*;

verus! {

pub trait Table: Sized {
    /// The rows of each row group. Only proofs use it.
    spec fn row_groups(&self) -> Seq<Seq<Row>>;

    fn count_row_groups(&self) -> (count: usize)
        ensures
            count == self.row_groups().len(),
    ;

    fn count_rows(&self, row_group: usize) -> (count: u32)
        requires
            row_group < self.row_groups().len(),
        ensures
            count == self.row_groups()[row_group as int].len(),
    ;
}

/// The rows of a row group to read.
pub enum RowSelection {
    All,
    /// The rows at these positions, in ascending order.
    Positions(Vec<u32>),
}

impl RowSelection {
    /// The positions selected in a row group of `row_count` rows.
    pub open spec fn positions(&self, row_count: nat) -> Seq<int> {
        match self {
            RowSelection::All => Seq::new(row_count, |position: int| position),
            RowSelection::Positions(positions) => positions@.map_values(
                |position: u32| position as int,
            ),
        }
    }
}

pub struct ReadRequest {
    pub row_group: usize,
    pub columns: Vec<usize>,
    pub selection: RowSelection,
}

/// Some of the rows a request is for.
pub struct ReadRows<B> {
    /// `batch` holds the requested rows `first_row`, `first_row + 1`, and so on.
    pub first_row: u32,
    /// Whether all other rows of the request arrived before.
    pub is_last: bool,
    pub batch: B,
}

/// A request that has not arrived in full.
pub ghost struct PendingRead {
    pub row_group: int,
    pub columns: Seq<usize>,
    /// The positions asked for. The `i`th requested row is the one at
    /// `positions[i]` of the row group.
    pub positions: Seq<int>,
    /// Which of the requested rows have not arrived, by their index `i`.
    pub missing: Set<int>,
}

/// The requests whose answers are still on their way.
pub ghost struct TableReads<Info> {
    /// The rows of each row group of the table. This never changes.
    pub table: Seq<Seq<Row>>,
    /// By the info the request was sent with. A batch says only that much about
    /// where it is from, so no two pending requests can have the same.
    pub pending: Map<Info, PendingRead>,
}

impl<Info> TableReads<Info> {
    pub open spec fn none(table: Seq<Seq<Row>>) -> Self {
        TableReads { table, pending: Map::empty() }
    }

    pub open spec fn can_read(self, request: WithInfo<Info, ReadRequest>) -> bool {
        let ReadRequest { row_group, columns, selection } = request.item;
        let rows = self.table[row_group as int];
        let positions = selection.positions(rows.len());
        &&& !self.pending.contains_key(request.info)
        &&& row_group < self.table.len()
        &&& columns.len() > 0
        &&& positions.len() > 0
        &&& forall|i: int|
            0 <= i < positions.len() ==> 0 <= #[trigger] positions[i] < rows.len()
        &&& forall|i: int, j: int| 0 <= i < j < positions.len() ==> positions[i] < positions[j]
        &&& forall|row: int|
            0 <= row < rows.len() ==> has_columns(#[trigger] rows[row], columns@)
    }

    pub open spec fn after_read_requested(self, request: WithInfo<Info, ReadRequest>) -> Self {
        let ReadRequest { row_group, columns, selection } = request.item;
        let positions = selection.positions(self.table[row_group as int].len());
        let pending = PendingRead {
            row_group: row_group as int,
            columns: columns@,
            positions,
            missing: Set::range(0, positions.len() as int),
        };
        TableReads { pending: self.pending.insert(request.info, pending), ..self }
    }

    /// Whether each request can be sent after those before it.
    pub open spec fn can_read_all(self, requests: Seq<WithInfo<Info, ReadRequest>>) -> bool
        decreases requests.len(),
    {
        requests.len() == 0 || {
            let earlier = requests.drop_last();
            &&& self.can_read_all(earlier)
            &&& self.after_all_requested(earlier).can_read(requests.last())
        }
    }

    pub open spec fn after_all_requested(
        self,
        requests: Seq<WithInfo<Info, ReadRequest>>,
    ) -> Self
        decreases requests.len(),
    {
        if requests.len() == 0 {
            self
        } else {
            self.after_all_requested(requests.drop_last()).after_read_requested(requests.last())
        }
    }

    /// The requested rows still missing once `row_count` rows arrived.
    pub open spec fn missing_after(self, info: Info, first_row: int, row_count: nat) -> Set<int> {
        self.pending[info].missing.filter(|i: int| !(first_row <= i < first_row + row_count))
    }
}

impl<Info, B: Batch> Arrivals<
    WithInfo<Info, ReadRequest>,
    WithInfo<Info, ReadRows<B>>,
> for TableReads<Info> {
    open spec fn can_request(self, requests: Seq<WithInfo<Info, ReadRequest>>) -> bool {
        self.can_read_all(requests)
    }

    open spec fn after_requests(self, requests: Seq<WithInfo<Info, ReadRequest>>) -> Self {
        self.after_all_requested(requests)
    }

    /// There is at least one row, none of them arrived before, and they hold what
    /// the table does.
    open spec fn can_arrive(self, item: WithInfo<Info, ReadRows<B>>) -> bool {
        let WithInfo { info, item: ReadRows { first_row, is_last, batch } } = item;
        let pending = self.pending[info];
        let rows = batch.rows();
        &&& self.pending.contains_key(info)
        &&& rows.len() > 0
        &&& forall|i: int|
            0 <= i < rows.len() ==> {
                &&& #[trigger] pending.missing.contains(first_row + i)
                &&& rows[i] == pick_columns(
                    self.table[pending.row_group][pending.positions[first_row + i]],
                    pending.columns,
                )
            }
        &&& is_last == self.missing_after(info, first_row as int, rows.len()).is_empty()
    }

    /// A request nothing is missing of is no longer pending.
    open spec fn after_arrival(self, item: WithInfo<Info, ReadRows<B>>) -> Self {
        let WithInfo { info, item: ReadRows { first_row, is_last, batch } } = item;
        let missing = self.missing_after(info, first_row as int, batch.rows().len());
        let pending = if missing.is_empty() {
            self.pending.remove(info)
        } else {
            self.pending.insert(info, PendingRead { missing, ..self.pending[info] })
        };
        TableReads { pending, ..self }
    }

    open spec fn is_over(self) -> bool {
        self.pending.is_empty()
    }
}

} // verus!
