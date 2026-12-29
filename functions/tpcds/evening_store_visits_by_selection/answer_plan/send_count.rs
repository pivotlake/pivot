//! The operator that adds up the counts of all workers and sends the one row of the answer.

use super::count_visits::{PartialCount, rows_counted};
use super::totals::{total, totals_add_up};
use super::visits::{JoinedRows, row_of_count, weight_of_sale};
use arrow_array::RecordBatch;
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryError, UnaryFactory, UnaryResult,
    WorkStatus,
};
use sql_semantics::facts::arrivals::{rows_of_one, sending_goes_on, taking_in_goes_on};
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::{Batch, ColumnValues};
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::new_column::ColumnBuilder;
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, all_rows, continue_history, create_error,
    is_proved, items_sent, items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::sql::order::take_rows;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// `LIMIT row_count OFFSET skipped`
#[derive(Clone, Copy)]
pub struct Page {
    pub row_count: i64,
    pub skipped: i64,
}

impl Page {
    pub open spec fn is_valid(self) -> bool {
        self.row_count >= 0 && self.skipped >= 0
    }
}

/// The row with what all sales count for together, if it is on the page.
pub open spec fn page_of_sales(sales: Rows, joined: JoinedRows, page: Page) -> Seq<Row> {
    take_rows(
        seq![row_of_count(total(sales, weight_of_sale(joined)))],
        page.row_count as int,
        page.skipped as int,
    )
}

/// Once all counts are there, it sends the page of their sum.
pub open spec fn sends_count(joined: JoinedRows, page: Page) -> OperatorDefinition<
    PartialCount,
    RecordBatch,
> {
    OperatorDefinition {
        accepts: |earlier: Seq<PartialCount>, partial: PartialCount| partial.is_right(joined),
        allows: |history: Seq<Taken<PartialCount, RecordBatch>>, is_finished: bool|
            is_finished ==> all_rows(items_sent(history)) == page_of_sales(
                rows_of_items(items_taken(history), rows_counted()),
                joined,
                page,
            ),
    }
}

pub struct SendCount {
    allocator: SlabAllocator,
    page: Page,
    count: u64,
    has_taken_in: bool,
    is_sent: bool,
    joined: Ghost<JoinedRows>,
    /// The sales that `count` is for.
    rows: Ghost<Rows>,
    history: Ghost<Seq<Taken<PartialCount, RecordBatch>>>,
}

impl SendCount {
    fn create(joined: Ghost<JoinedRows>, page: Page) -> (operator: Self)
        requires
            page.is_valid(),
        ensures
            operator.invariant(),
            operator.definition() == sends_count(joined@, page),
            operator.history() == Seq::<Taken<PartialCount, RecordBatch>>::empty(),
    {
        let operator = SendCount {
            allocator: SlabAllocator::new(false),
            page,
            count: 0,
            has_taken_in: false,
            is_sent: false,
            joined,
            rows: Ghost(Multiset::empty()),
            history: Ghost(Seq::empty()),
        };
        proof {
            assert(items_sent(operator.history@) =~= Seq::empty());
            assert(items_taken(operator.history@) =~= Seq::empty());
        }
        operator
    }
}

impl operator::UnarySpecImpl<PartialCount, RecordBatch> for SendCount {
    closed spec fn definition(&self) -> OperatorDefinition<PartialCount, RecordBatch> {
        sends_count(self.joined@, self.page)
    }

    closed spec fn invariant(&self) -> bool {
        &&& self.page.is_valid()
        &&& if self.is_sent {
            (sends_count(self.joined@, self.page).allows)(self.history@, true)
        } else {
            &&& items_sent(self.history@) == Seq::<RecordBatch>::empty()
            &&& self.count == total(self.rows@, weight_of_sale(self.joined@))
            &&& self.rows@ == rows_of_items(items_taken(self.history@), rows_counted())
            &&& self.has_taken_in == (self.history@.len() > 0)
        }
    }

    closed spec fn history(&self) -> Seq<Taken<PartialCount, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        !self.is_sent
    }
}

impl Unary<PartialCount, RecordBatch> for SendCount {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready ==> final(self).is_ready(),
    {
        !self.is_sent
    }

    fn consume(
        &mut self,
        partial: PartialCount,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        if partial.count > u64::MAX - self.count {
            return Err(create_error("there are more visits than a count has room for"));
        }
        self.count = self.count + partial.count;
        self.has_taken_in = true;
        self.rows = Ghost(before.rows@.add(partial.rows@));
        self.history = Ghost(before.history@.push(Taken { item: partial, sent: Seq::empty() }));
        proof {
            totals_add_up(before.rows@, partial.rows@, weight_of_sale(self.joined@));
            taking_in_goes_on(before.history@, partial);
            let taken = items_taken(before.history@);
            assert(taken.push(partial).drop_last() =~= taken);
            assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
        }
        Ok(())
    }

    fn run(
        &mut self,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(WorkStatus::Pending)
    }

    /// Sends the row with the count, if the page has it. Without any count from a worker there
    /// is nothing that it could send the row for, and it fails.
    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==> (final(self).definition().allows)(
                final(self).history(),
                true,
            ),
    {
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        if self.is_sent {
            return Ok(true);
        }
        if !self.has_taken_in {
            return Err(create_error("no worker sent a count"));
        }
        let ghost row = row_of_count(self.count as nat);
        let ghost rows = seq![row];
        proof {
            assert(all_rows(Seq::<RecordBatch>::empty()) =~= Seq::empty());
        }
        if self.page.skipped > 0 || self.page.row_count < 1 {
            self.is_sent = true;
            proof {
                let page = take_rows(rows, self.page.row_count as int, self.page.skipped as int);
                assert(rows.len() == 1);
                if self.page.skipped > 0 {
                    assert(rows.skip(1) =~= Seq::empty());
                }
                assert(page =~= Seq::empty());
            }
            return Ok(true);
        }
        if self.count > i64::MAX as u64 {
            return Err(create_error("there are more visits than a count has room for"));
        }
        let mut counts = ColumnBuilder::<i64>::new(&mut self.allocator, 1);
        counts.push(&mut self.allocator, Some(self.count as i64))?;
        let columns = vec![counts.finish()];
        let ghost created = columns@;
        let answer = RecordBatch::create(columns);
        sender.send(answer)?;
        self.is_sent = true;
        self.history = Ghost(continue_history(before.history@, seq![answer]));
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= seq![answer]);
            sending_goes_on(before.history@, seq![answer]);
            assert(Seq::<RecordBatch>::empty() + seq![answer] =~= seq![answer]);
            rows_of_one(answer);
            assert(answer.rows()[0] =~= row);
            assert(answer.rows() =~= rows);
            let page = take_rows(rows, self.page.row_count as int, self.page.skipped as int);
            assert(rows.len() == 1);
            assert(rows.skip(0) =~= rows);
            assert(rows.take(1) =~= rows);
            assert(page =~= rows);
        }
        Ok(true)
    }
}

pub proof fn send_count_is_proved()
    ensures
        is_proved::<PartialCount, RecordBatch, SendCount>(),
{
}

/// Creates the operator that sends the count, on the worker that runs it.
pub struct SendCountFactory {
    pub joined: Ghost<JoinedRows>,
    pub page: Page,
}

impl operator::UnaryFactorySpecImpl<PartialCount, RecordBatch> for SendCountFactory {
    open spec fn definition(&self) -> OperatorDefinition<PartialCount, RecordBatch> {
        sends_count(self.joined@, self.page)
    }

    open spec fn can_build(&self) -> bool {
        self.page.is_valid()
    }
}

impl UnaryFactory<PartialCount, RecordBatch> for SendCountFactory {
    type Unary = SendCount;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<SendCount> {
        Built::new(SendCount::create(self.joined, self.page))
    }
}

} // verus!
