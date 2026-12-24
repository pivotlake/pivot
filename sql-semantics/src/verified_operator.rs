//! The interface of an operator whose result is proved.
//!
//! Three parties meet here:
//!
//! - [`OperatorDefinition`] says what the right result is. We write it, or
//!   generate it from the query's plan.
//! - [`Output`] is what pivot does for an operator: it takes its rows and reads
//!   the parts of the table it asks for. What it `ensures` is trusted.
//! - [`VerifiedOperator`] is written by anyone. Verus accepts it only with a
//!   proof that it returns what the definition says.
//!
//! Pivot runs one instance of an operator per worker. It calls one method of an
//! instance at a time, so an operator is ordinary single-threaded code.

use crate::batch::{Batch, has_columns, pick_columns};
use crate::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

/// What an operator has to return.
pub trait OperatorDefinition: Sized {
    /// What pivot has to know about every input row before it may use the
    /// operator, for example that a column holds integers.
    spec fn accepts(&self, row: Row) -> bool;

    /// The rows to return for `input`.
    spec fn expected_output(&self, input: Rows) -> Rows;

    /// Each worker's instance sees only a part of the input. This is the proof
    /// that their outputs together are the output for the whole input.
    proof fn output_of_parts_adds_up(&self, first: Rows, second: Rows)
        ensures
            self.expected_output(first.add(second)) == self.expected_output(first).add(
                self.expected_output(second),
            ),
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

/// Rows read from the table for an operator: those of a first read, or of a
/// request it made. They can arrive in several batches.
pub struct RequestedRows<B: Batch> {
    /// The id [`Output::request`] returned, or the one pivot gave a first read.
    pub request: u64,
    pub row_group: usize,
    /// `batch` holds the requested rows `first_row`, `first_row + 1`, and so on.
    pub first_row: u32,
    pub batch: B,
    /// Whether nothing of the request is missing any more.
    pub is_last: bool,
}

/// A first read or a request that has not arrived in full.
pub ghost struct PendingRequest {
    pub row_group: int,
    pub columns: Seq<usize>,
    /// The positions asked for. The `i`th requested row is the one at
    /// `positions[i]` of the row group.
    pub positions: Seq<int>,
    /// Which of the requested rows have not arrived, by their index `i`.
    pub missing: Set<int>,
}

/// Everything that has happened to one operator instance.
pub ghost struct Progress {
    /// The rows of each row group of the table. This never changes.
    pub table: Seq<Seq<Row>>,
    /// The instance's input: the rows it consumed and those of the row groups
    /// whose first read came to it.
    pub input: Rows,
    /// The rows it sent on.
    pub sent: Rows,
    /// The reads that have not arrived in full, by id.
    pub requests: Map<u64, PendingRequest>,
}

impl Progress {
    pub open spec fn start(table: Seq<Seq<Row>>) -> Self {
        Progress { table, input: Multiset::empty(), sent: Multiset::empty(), requests: Map::empty() }
    }

    /// After `rows` arrived from the operator below.
    pub open spec fn after_input(self, rows: Seq<Row>) -> Self {
        Progress { input: self.input.add(rows.to_multiset()), ..self }
    }

    /// After pivot started the first read of a row group for this instance: the
    /// read is pending, and the row group is part of the input.
    pub open spec fn after_first_read_started(
        self,
        request: u64,
        row_group: int,
        columns: Seq<usize>,
    ) -> Self {
        let rows = self.table[row_group];
        let pending = PendingRequest {
            row_group,
            columns,
            positions: RowSelection::All.positions(rows.len()),
            missing: Set::range(0, rows.len() as int),
        };
        Progress { requests: self.requests.insert(request, pending), ..self.after_input(rows) }
    }

    /// Whether `rows` can be the requested rows `first_row`,
    /// `first_row + 1`, ... of a pending request: there is at least one, none of
    /// them arrived before, and they hold what the table does.
    pub open spec fn can_arrive(self, request: u64, first_row: int, rows: Seq<Row>) -> bool {
        let pending = self.requests[request];
        &&& self.requests.contains_key(request)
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

    /// The requested rows still missing once `row_count` rows arrived.
    pub open spec fn missing_after_arrival(
        self,
        request: u64,
        first_row: int,
        row_count: nat,
    ) -> Set<int> {
        self.requests[request].missing.filter(
            |i: int| !(first_row <= i < first_row + row_count),
        )
    }

    /// After `row_count` rows of a request arrived. A request nothing is missing
    /// of is no longer pending.
    pub open spec fn after_arrival(self, request: u64, first_row: int, row_count: nat) -> Self {
        let missing = self.missing_after_arrival(request, first_row, row_count);
        let requests = if missing.is_empty() {
            self.requests.remove(request)
        } else {
            self.requests.insert(request, PendingRequest { missing, ..self.requests[request] })
        };
        Progress { requests, ..self }
    }
}

/// What an operator can do. Pivot implements this.
pub trait Output<B: Batch>: Sized {
    /// What happened to the instance so far. Only proofs use it.
    spec fn progress(&self) -> Progress;

    /// Sends rows on to the next operator.
    fn send(&mut self, batch: B)
        ensures
            final(self).progress() == (Progress {
                sent: old(self).progress().sent.add(batch.rows().to_multiset()),
                ..old(self).progress()
            }),
    ;

    /// Asks for some columns of some rows of a row group. They arrive at the same
    /// instance, through [`VerifiedOperator::consume_requested`], in one or more
    /// batches and in any order.
    fn request(&mut self, row_group: usize, columns: Vec<usize>, selection: RowSelection) -> (id:
        u64)
        requires
            row_group < old(self).progress().table.len(),
            columns.len() > 0,
            ({
                let rows = old(self).progress().table[row_group as int];
                let positions = selection.positions(rows.len());
                &&& positions.len() > 0
                &&& forall|i: int|
                    0 <= i < positions.len() ==> 0 <= #[trigger] positions[i] < rows.len()
                &&& forall|i: int, j: int|
                    0 <= i < j < positions.len() ==> positions[i] < positions[j]
                &&& forall|row: int|
                    0 <= row < rows.len() ==> has_columns(#[trigger] rows[row], columns@)
            }),
        ensures
            !old(self).progress().requests.contains_key(id),
            ({
                let positions = selection.positions(
                    old(self).progress().table[row_group as int].len(),
                );
                let pending = PendingRequest {
                    row_group: row_group as int,
                    columns: columns@,
                    positions,
                    missing: Set::range(0, positions.len() as int),
                };
                final(self).progress() == (Progress {
                    requests: old(self).progress().requests.insert(id, pending),
                    ..old(self).progress()
                })
            }),
    ;
}

/// Whether `arrived` can come next, and leads from `before` to `after`.
pub open spec fn is_arrival<B: Batch>(
    before: Progress,
    arrived: RequestedRows<B>,
    after: Progress,
) -> bool {
    let first_row = arrived.first_row as int;
    let rows = arrived.batch.rows();
    &&& before.can_arrive(arrived.request, first_row, rows)
    &&& arrived.row_group == before.requests[arrived.request].row_group
    &&& arrived.is_last == before.missing_after_arrival(
        arrived.request,
        first_row,
        rows.len(),
    ).is_empty()
    &&& after == before.after_arrival(arrived.request, first_row, rows.len())
}

/// Whether the definition accepts every row an instance can meet.
pub open spec fn accepts_table<D: OperatorDefinition>(definition: D, progress: Progress) -> bool {
    forall|row_group: int, row: int|
        0 <= row_group < progress.table.len() && 0 <= row < progress.table[row_group].len()
            ==> definition.accepts(#[trigger] progress.table[row_group][row])
}

/// An operator proved to return what `D` defines.
///
/// `requires` is what pivot guarantees when it calls a method, and `ensures`
/// what the operator has to prove.
pub trait VerifiedOperator<D: OperatorDefinition, B: Batch, O: Output<B>>: Sized {
    spec fn definition(&self) -> D;

    /// What is always true between two calls. The operator's author picks it. It
    /// has to hold at the start, survive every call, and be enough to prove
    /// [`finish`](Self::finish).
    spec fn invariant(&self, progress: Progress) -> bool;

    /// The columns pivot reads first of every row group. `None` for an operator
    /// that gets its rows from the operator below.
    spec fn columns_read_first(definition: D) -> Option<Seq<usize>>;

    fn list_columns_read_first(definition: &D) -> (columns: Option<Vec<usize>>)
        ensures
            match columns {
                Some(columns) => {
                    &&& Self::columns_read_first(*definition) == Some(columns@)
                    &&& columns.len() > 0
                    &&& forall|row: Row| #[trigger]
                        definition.accepts(row) ==> has_columns(row, columns@)
                },
                None => Self::columns_read_first(*definition) is None,
            },
    ;

    fn create(definition: D) -> (operator: Self)
        ensures
            operator.definition() == definition,
            forall|table: Seq<Seq<Row>>| operator.invariant(#[trigger] Progress::start(table)),
    ;

    /// Called with each batch the operator below sends. Not called for an operator
    /// whose rows pivot reads first.
    fn consume(&mut self, batch: B, output: &mut O, before: Ghost<Progress>)
        requires
            Self::columns_read_first(old(self).definition()) is None,
            old(self).invariant(before@),
            accepts_table(old(self).definition(), before@),
            forall|i: int|
                0 <= i < batch.rows().len() ==> old(self).definition().accepts(
                    #[trigger] batch.rows()[i],
                ),
            old(output).progress() == before@.after_input(batch.rows()),
        ensures
            final(self).definition() == old(self).definition(),
            final(self).invariant(final(output).progress()),
    ;

    /// Pivot starts the first read of each row group that has rows, for one
    /// instance, and once. No method is called at that point, so the operator only
    /// proves that its invariant survives.
    proof fn first_read_starts(
        &self,
        before: Progress,
        request: u64,
        row_group: int,
        columns: Seq<usize>,
    )
        requires
            self.invariant(before),
            accepts_table(self.definition(), before),
            Self::columns_read_first(self.definition()) == Some(columns),
            !before.requests.contains_key(request),
            0 <= row_group < before.table.len(),
            0 < before.table[row_group].len() <= u32::MAX,
        ensures
            self.invariant(before.after_first_read_started(request, row_group, columns)),
    ;

    /// Called with the rows of a first read or of a request as they arrive.
    fn consume_requested(
        &mut self,
        arrived: RequestedRows<B>,
        output: &mut O,
        before: Ghost<Progress>,
    )
        requires
            old(self).invariant(before@),
            accepts_table(old(self).definition(), before@),
            is_arrival(before@, arrived, old(output).progress()),
        ensures
            final(self).definition() == old(self).definition(),
            final(self).invariant(final(output).progress()),
    ;

    /// Called once, when all input was consumed, the first read of every row group
    /// was started and no read is pending. Everything has to be sent when it
    /// returns.
    fn finish(&mut self, output: &mut O)
        requires
            old(self).invariant(old(output).progress()),
            old(output).progress().requests.is_empty(),
        ensures
            final(output).progress().requests.is_empty(),
            final(output).progress().sent == old(self).definition().expected_output(
                final(output).progress().input,
            ),
    ;
}

} // verus!
