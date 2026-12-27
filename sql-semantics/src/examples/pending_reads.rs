//! What an operator still waits for: bookkeeping for proofs only.

#[cfg(verus_only)]
use super::carry_info::WithInfo;
#[cfg(verus_only)]
use crate::scan::parquet_table::Table;
#[cfg(verus_only)]
use crate::scan::table_reads::{ReadRequest, Request, can_be_read};
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use crate::sql::operator::evaluate_each;
#[cfg(verus_only)]
use crate::sql::value::Row;
use parquet_engine::ParquetTable;
#[cfg(verus_only)]
use parquet_engine::QueryRowGroupMetadata;
use vstd::prelude::*;

verus! {

broadcast use {vstd::map::group_map_lemmas, vstd::set::group_set_lemmas};

/// A request that has not arrived in full.
pub ghost struct PendingRead {
    pub row_group: int,
    /// What is read of each row.
    pub columns: Seq<Expression>,
    /// The positions asked for. The `i`th requested row is the one at
    /// `positions[i]` of the row group.
    pub positions: Seq<int>,
    /// Which of the requested rows have not arrived, by their index `i`.
    pub missing: Set<int>,
}

/// The requests whose answers are still on their way.
pub ghost struct TableReads<Info> {
    /// The table that is read. This never changes.
    pub table: ParquetTable,
    /// By the info the request was sent with. A batch says only that much about
    /// where it is from, so no two pending requests can have the same.
    pub pending: Map<Info, PendingRead>,
}

impl<Info> TableReads<Info> {
    pub open spec fn none(table: ParquetTable) -> Self {
        TableReads { table, pending: Map::empty() }
    }

    /// The rows of each row group.
    pub open spec fn rows(self) -> Seq<Seq<Row>> {
        self.table.rows_by_row_group()
    }

    pub open spec fn can_read(self, read: WithInfo<Info, QueryRowGroupMetadata>) -> bool {
        &&& !self.pending.contains_key(read.info)
        &&& read.item.request().table == self.table
        &&& can_be_read(read.item.request())
    }

    pub open spec fn after_read_requested(
        self,
        read: WithInfo<Info, QueryRowGroupMetadata>,
    ) -> Self {
        let Request { row_group, columns, positions, .. } = read.item.request();
        let missing = Set::range(0, positions.len() as int);
        let pending = PendingRead { row_group, columns, positions, missing };
        TableReads { pending: self.pending.insert(read.info, pending), ..self }
    }

    /// Whether each request can be sent after those before it.
    pub open spec fn can_read_all(self, requests: Seq<WithInfo<Info, QueryRowGroupMetadata>>) -> bool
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
        requests: Seq<WithInfo<Info, QueryRowGroupMetadata>>,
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
                &&& rows[i] == evaluate_each(
                    pending.columns,
                    self.rows()[pending.row_group][pending.positions[first_row + i]],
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
