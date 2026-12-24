//! What it takes to prove that a whole query returns the right rows.
//!
//! The query first sends requests into the injector. Pivot hands each of them to
//! one worker, whose instance of the operator gets the answer. Requests an
//! instance sends itself come back to that same instance. The answer is what all
//! instances send.

use crate::batch::Batch;
#[cfg(verus_only)]
use crate::step::all_rows;
use crate::step::{Sender, StepError, WithInfo};
use crate::table_reads::{ReadRequest, ReadRows, Table, TableReads};
#[cfg(verus_only)]
use crate::value::{Row, Rows};
use crate::verified_operator::{OperatorDefinition, VerifiedOperator};
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

/// What a query over one table returns.
pub trait QueryDefinition: Sized {
    /// What pivot has to know about every row of the table before it may run the
    /// query, for example that a column holds integers.
    spec fn accepts(&self, row: Row) -> bool;

    /// The rows to return for a table with the rows `table`.
    spec fn expected_output(&self, table: Rows) -> Rows;
}

pub open spec fn accepts_table<Q: QueryDefinition>(query: Q, table: Seq<Seq<Row>>) -> bool {
    forall|row_group: int, row: int|
        0 <= row_group < table.len() && 0 <= row < table[row_group].len() ==> query.accepts(
            #[trigger] table[row_group][row],
        )
}

/// The rows of all row groups.
pub open spec fn table_rows(table: Seq<Seq<Row>>) -> Rows
    decreases table.len(),
{
    if table.len() == 0 {
        Multiset::empty()
    } else {
        table_rows(table.drop_last()).add(table.last().to_multiset())
    }
}

/// The rows all workers sent.
pub open spec fn rows_of_workers<B: Batch>(sent: Seq<Seq<B>>) -> Rows
    decreases sent.len(),
{
    if sent.len() == 0 {
        Multiset::empty()
    } else {
        rows_of_workers(sent.drop_last()).add(all_rows(sent.last()).to_multiset())
    }
}

/// The part of the first requests that is handed to `worker`.
pub open spec fn requests_of_worker<Info>(
    all: TableReads<Info>,
    worker_of: spec_fn(Info) -> int,
    worker: int,
) -> TableReads<Info> {
    TableReads {
        pending: all.pending.restrict(
            all.pending.dom().filter(|info: Info| worker_of(info) == worker),
        ),
        ..all
    }
}

/// A query proved to return what `Q` defines.
pub trait VerifiedQuery<Q: QueryDefinition, Info, B: Batch>: Sized {
    type Definition: OperatorDefinition<TableReads<Info>, B>;

    type Operator: VerifiedOperator<
        WithInfo<Info, ReadRequest>,
        WithInfo<Info, ReadRows<B>>,
        B,
        TableReads<Info>,
        Self::Definition,
    >;

    spec fn query(&self) -> Q;

    /// What each instance of the operator has to do.
    spec fn operator_definition(&self) -> Self::Definition;

    /// Whether `all` are the first requests of the query.
    spec fn are_first_requests(&self, all: TableReads<Info>) -> bool;

    fn create_operator(&self) -> (operator: Self::Operator)
        ensures
            operator.definition() == self.operator_definition(),
            forall|start: TableReads<Info>| #[trigger]
                self.operator_definition().can_start(start) ==> operator.invariant(
                    start,
                    start,
                    Seq::empty(),
                ),
    ;

    fn send_first_requests<T: Table, I: Sender<WithInfo<Info, ReadRequest>>>(
        &self,
        table: &T,
        injector: &mut I,
    ) -> (result: Result<(), StepError>)
        requires
            accepts_table(self.query(), table.row_groups()),
            old(injector).sent().len() == 0,
        ensures
            result is Ok ==> {
                &&& ({
                        let none = TableReads::<Info>::none(table.row_groups());
                        let requests = final(injector).sent();
                        &&& none.can_read_all(requests)
                        &&& self.are_first_requests(none.after_all_requested(requests))
                })
            },
    ;

    /// However the first requests are handed out, each worker can start.
    proof fn every_worker_can_start(
        &self,
        all: TableReads<Info>,
        worker_of: spec_fn(Info) -> int,
        worker: int,
    )
        requires
            accepts_table(self.query(), all.table),
            self.are_first_requests(all),
        ensures
            self.operator_definition().can_start(requests_of_worker(all, worker_of, worker)),
    ;

    /// However the first requests are handed out, what the workers send is the
    /// right answer.
    proof fn workers_send_the_answer(
        &self,
        all: TableReads<Info>,
        worker_of: spec_fn(Info) -> int,
        sent: Seq<Seq<B>>,
    )
        requires
            accepts_table(self.query(), all.table),
            self.are_first_requests(all),
            forall|info: Info| #[trigger]
                all.pending.contains_key(info) ==> 0 <= worker_of(info) < sent.len(),
            forall|worker: int|
                0 <= worker < sent.len() ==> self.operator_definition().is_result(
                    requests_of_worker(all, worker_of, worker),
                    #[trigger] sent[worker],
                ),
        ensures
            rows_of_workers(sent) == self.query().expected_output(table_rows(all.table)),
    ;
}

} // verus!
