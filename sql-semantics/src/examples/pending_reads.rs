//! What an operator still waits for: bookkeeping for proofs only.

#[cfg(verus_only)]
use super::carry_info::WithInfo;
#[cfg(verus_only)]
use crate::pipeline::batch::{has_columns, pick_columns};
#[cfg(verus_only)]
use crate::scan::table_reads::{ReadRequest, Request};
use crate::sql::value::Row;
use vstd::prelude::*;

verus! {

broadcast use {vstd::map::group_map_lemmas, vstd::set::group_set_lemmas};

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
        let positions = request.item.view_in(self.table).positions;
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
        let positions = request.item.view_in(self.table).positions;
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

    /// Whether the requested rows `first_row`, `first_row + 1`, and so on can arrive,
    /// and are `rows`.
    pub open spec fn can_arrive(self, info: Info, first_row: int, rows: Seq<Row>) -> bool {
        let pending = self.pending[info];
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
    }

    /// A request nothing is missing of is no longer pending.
    pub open spec fn after_arrival(self, info: Info, first_row: int, row_count: nat) -> Self {
        let missing = self.missing_after(info, first_row, row_count);
        let pending = if missing.is_empty() {
            self.pending.remove(info)
        } else {
            self.pending.insert(info, PendingRead { missing, ..self.pending[info] })
        };
        TableReads { pending, ..self }
    }

    /// The pending request `info` is for.
    pub open spec fn request(self, info: Info) -> Request {
        let PendingRead { row_group, columns, positions, missing } = self.pending[info];
        Request { table: self.table, row_group, columns, positions }
    }
}

/// The rows that arrive are as many as are no longer missing.
pub proof fn count_missing<Info>(
    reads: TableReads<Info>,
    info: Info,
    first_row: int,
    row_count: nat,
)
    requires
        forall|i: int|
            0 <= i < row_count ==> #[trigger] reads.pending[info].missing.contains(first_row + i),
    ensures
        reads.missing_after(info, first_row, row_count).len() + row_count
            == reads.pending[info].missing.len(),
    decreases row_count,
{
    let missing = reads.pending[info].missing;
    if row_count == 0 {
        assert(reads.missing_after(info, first_row, 0) =~= missing);
    } else {
        let others = (row_count - 1) as nat;
        count_missing(reads, info, first_row, others);
        let last = first_row + others;
        assert(missing.contains(first_row + others));
        assert(reads.missing_after(info, first_row, row_count) =~= reads.missing_after(
            info,
            first_row,
            others,
        ).remove(last));
    }
}

} // verus!
