//! The operator that adds up the counts of all workers and returns the first services.

#[cfg(verus_only)]
use super::super::log_counts::log_rows::{by_service, count_star};
use super::count_services::PartialCounts;
#[cfg(verus_only)]
use super::count_services::rows_counted;
use super::count_table::CountTable;
#[cfg(verus_only)]
use super::count_table::{are_counts_of, counts_are_the_aggregate, row_of_count};
use super::service_counts::ServiceCounts;
#[cfg(verus_only)]
use super::service_counts::text_value;
use super::sort_counts::sort_positions;
#[cfg(verus_only)]
use super::sort_counts::{largest_count_first, positions_between, sorted_counts_give_sorted_rows};
#[cfg(verus_only)]
use crate::facts::arrivals::{rows_of_one, sending_goes_on, taking_in_goes_on};
#[cfg(verus_only)]
use crate::facts::group_bags::no_rows_have_no_groups;
#[cfg(verus_only)]
use crate::facts::row_bags::{rows_of_items, values_of_the_same_items};
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
#[cfg(verus_only)]
use crate::pipeline::column_value::{ColumnValue, value_or_null};
use crate::pipeline::new_column::{ColumnBuilder, MAX_NEW_ROWS};
#[cfg(verus_only)]
use crate::pipeline::operator;
#[cfg(verus_only)]
use crate::pipeline::operator::{
    OperatorDefinition, SenderSpec, UnarySpec, all_rows, continue_history, is_proved, items_sent,
    items_taken, nothing_was_sent, sent_between,
};
use crate::pipeline::operator::{Taken, create_error};
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::sql::aggregate::aggregate;
#[cfg(verus_only)]
use crate::sql::order::{Answers, limit, sort, take_rows};
use crate::sql::value::Rows;
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
use arrow_array::RecordBatch;
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryError, UnaryFactory, UnaryResult,
};
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// `LIMIT row_count OFFSET skipped`
#[derive(Clone, Copy)]
pub struct Page {
    pub row_count: u64,
    pub skipped: u64,
}

/// The services on the page, for the log rows `rows`.
pub open spec fn top_services(rows: Rows, page: Page) -> Answers {
    limit(
        sort(aggregate(rows, by_service(), count_star()), largest_count_first()),
        Value::Integer(page.row_count as int),
        Value::Integer(page.skipped as int),
    )
}

/// Returns the services on the page, for all rows that were counted.
pub open spec fn shows_top_services(page: Page) -> OperatorDefinition<PartialCounts, RecordBatch> {
    OperatorDefinition {
        // All counts have to be for the first worker.
        accepts: |earlier: Seq<PartialCounts>, item: PartialCounts| item.is_right(1),
        allows: |history: Seq<Taken<PartialCounts, RecordBatch>>, is_finished: bool|
            is_finished ==> top_services(
                rows_of_items(items_taken(history), rows_counted()),
                page,
            )(all_rows(items_sent(history))),
    }
}

pub struct ShowTopServices {
    table_allocator: SlabAllocator,
    answer_allocator: SlabAllocator,
    page: Page,
    /// `None` until the first counts, and after the answer was sent.
    table: Option<CountTable>,
    is_sent: bool,
    history: Ghost<Seq<Taken<PartialCounts, RecordBatch>>>,
}

impl ShowTopServices {
    pub fn create(page: Page) -> (operator: Self)
        ensures
            operator.invariant(),
            operator.definition() == shows_top_services(page),
            operator.history() == Seq::<Taken<PartialCounts, RecordBatch>>::empty(),
    {
        ShowTopServices { table_allocator: SlabAllocator::new(false), answer_allocator: SlabAllocator::new(false), page, table: None, is_sent: false, history: Ghost(Seq::empty()) }
    }
}

pub proof fn no_rows_have_no_top_services(page: Page)
    ensures
        top_services(Multiset::empty(), page)(all_rows(Seq::<RecordBatch>::empty())),
{
    let nothing = Seq::<Row>::empty();
    no_rows_have_no_groups(by_service(), count_star());
    assert(all_rows(Seq::<RecordBatch>::empty()) =~= nothing);
    let sorted = sort(
        aggregate(Multiset::empty(), by_service(), count_star()),
        largest_count_first(),
    );
    assert(sorted(nothing));
    assert(nothing =~= take_rows(nothing, page.row_count as int, page.skipped as int));
}

/// Creates a batch with the counts on the page.
fn create_answer(
    allocator: &mut SlabAllocator,
    counts: ServiceCounts,
    page: Page,
    rows: Ghost<Rows>,
) -> (answer: Result<RecordBatch, UnaryError>)
    requires
        counts.is_consistent(),
        are_counts_of(counts@, rows@),
    ensures
        answer matches Ok(answer) ==> top_services(rows@, page)(answer.rows()),
{
    let positions = sort_positions(&counts, 0, counts.len());
    let ghost all = positions@.map_values(|position: usize| row_of_count()(counts@[position as int]));
    proof {
        vstd::seq_lib::to_multiset_len(positions@);
        vstd::seq_lib::to_multiset_len(positions_between(0, counts@.len() as int));
        let value_of = |position: usize| row_of_count()(counts@[position as int]);
        let in_order = positions_between(0, counts@.len() as int);
        values_of_the_same_items(positions@, in_order, value_of);
        assert(in_order.map_values(value_of) =~= counts@.map_values(row_of_count()));
        counts_are_the_aggregate(counts@, rows@);
        sorted_counts_give_sorted_rows(counts@, positions@);
        assert(sort(aggregate(rows@, by_service(), count_star()), largest_count_first())(all));
    }
    let from = if page.skipped <= positions.len() as u64 {
        page.skipped as usize
    } else {
        positions.len()
    };
    let shown = if page.row_count <= (positions.len() - from) as u64 {
        page.row_count as usize
    } else {
        positions.len() - from
    };
    if shown > MAX_NEW_ROWS {
        return Err(create_error("more services than a batch has rows"));
    }
    let mut services = ColumnBuilder::<&[u8]>::new(allocator, shown);
    let mut numbers = ColumnBuilder::<i64>::new(allocator, shown);
    for i in 0..shown
        invariant
            counts.is_consistent(),
            from + shown <= positions.len(),
            forall|j: int| 0 <= j < positions.len() ==> #[trigger] positions[j] < counts@.len(),
            services.capacity() == shown,
            numbers.capacity() == shown,
            services@.len() == i,
            numbers@.len() == i,
            forall|j: int|
                0 <= j < i ==> #[trigger] services@[j] == text_value(
                    counts@[positions[from + j] as int].service,
                ),
            forall|j: int|
                0 <= j < i ==> #[trigger] numbers@[j] == Value::Integer(
                    counts@[positions[from + j] as int].count as int,
                ),
    {
        let position = positions[from + i];
        services.push(allocator, counts.service(position))?;
        numbers.push(allocator, Some(counts.count(position)))?;
    }
    let columns = vec![services.finish(), numbers.finish()];
    let ghost created = columns@;
    let answer = RecordBatch::create(columns);
    proof {
        let page_rows = take_rows(all, page.row_count as int, page.skipped as int);
        assert forall|i: int| 0 <= i < shown implies #[trigger] answer.rows()[i] == page_rows[i] by {
            assert(answer.rows()[i] =~= seq![created[0].values()[i], created[1].values()[i]]);
            assert(page_rows[i] == all[from + i]);
        }
        assert(answer.rows() =~= page_rows);
    }
    Ok(answer)
}

impl ShowTopServices {
    proof fn sends_what_is_defined(&self)
        requires
            self.invariant(),
        ensures
            (self.definition().allows)(self.history(), false),
            self.history().len() == 0 ==> (self.definition().allows)(self.history(), true),
    {
        if self.history@.len() == 0 {
            assert(items_sent(self.history@) =~= Seq::empty());
            assert(items_taken(self.history@) =~= Seq::empty());
            no_rows_have_no_top_services(self.page);
        }
    }
}

#[cfg(verus_only)]
impl operator::UnarySpecImpl<PartialCounts, RecordBatch> for ShowTopServices {
    closed spec fn definition(&self) -> OperatorDefinition<PartialCounts, RecordBatch> {
        shows_top_services(self.page)
    }

    closed spec fn invariant(&self) -> bool {
        match self.table {
            Some(table) => {
                &&& self.history@.len() > 0
                &&& !self.is_sent
                &&& table.is_right()
                &&& table.rows() == rows_of_items(items_taken(self.history@), rows_counted())
                &&& items_sent(self.history@) == Seq::<RecordBatch>::empty()
            },
            None => {
                &&& self.is_sent == (self.history@.len() > 0)
                &&& self.is_sent ==> (shows_top_services(self.page).allows)(self.history@, true)
            },
        }
    }

    closed spec fn history(&self) -> Seq<Taken<PartialCounts, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        !self.is_sent
    }
}

impl Unary<PartialCounts, RecordBatch> for ShowTopServices {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready ==> final(self).is_ready(),
    {
        !self.is_sent
    }

    fn consume(
        &mut self,
        partial: PartialCounts,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        let ghost taken = items_taken(before.history@);
        proof {
            taking_in_goes_on(before.history@, partial);
            assert(taken.push(partial).drop_last() =~= taken);
            if self.history@.len() == 0 {
                assert(taken =~= Seq::empty());
                assert(items_sent(self.history@) =~= Seq::empty());
            }
        }
        let mut table = match self.table.take() {
            Some(table) => table,
            None => CountTable::new(&mut self.table_allocator),
        };
        assert(table.rows() =~= rows_of_items(taken, rows_counted()));
        table.add_all(&mut self.table_allocator, &partial.counts, Ghost(partial.rows@))?;
        assert(table.rows() == rows_of_items(taken.push(partial), rows_counted()));
        self.table = Some(table);
        self.history = Ghost(before.history@.push(Taken { item: partial, sent: Seq::empty() }));
        assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
        Ok(())
    }

    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==>
                (final(self).definition().allows)(final(self).history(), true),
    {
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        proof {
            nothing_was_sent(self.history@, sender.sent());
            self.sends_what_is_defined();
        }
        let Some(table) = self.table.take() else {
            return Ok(true);
        };
        let ghost rows = table.rows();
        let answer = create_answer(
            &mut self.answer_allocator,
            table.into_counts(),
            self.page,
            Ghost(rows),
        )?;
        sender.send(answer)?;
        self.is_sent = true;
        self.history = Ghost(continue_history(before.history@, seq![answer]));
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= seq![answer]);
            sending_goes_on(before.history@, seq![answer]);
            assert(Seq::<RecordBatch>::empty() + seq![answer] =~= seq![answer]);
            rows_of_one(answer);
        }
        Ok(true)
    }
}

/// Creates the operator that merges, on the worker that runs it.
pub struct ShowTopServicesFactory {
    pub page: Page,
}

#[cfg(verus_only)]
impl operator::UnaryFactorySpecImpl<PartialCounts, RecordBatch> for ShowTopServicesFactory {
    open spec fn definition(&self) -> OperatorDefinition<PartialCounts, RecordBatch> {
        shows_top_services(self.page)
    }

    open spec fn can_build(&self) -> bool {
        true
    }
}

impl UnaryFactory<PartialCounts, RecordBatch> for ShowTopServicesFactory {
    type Unary = ShowTopServices;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<ShowTopServices> {
        Built::new(ShowTopServices::create(self.page))
    }
}

pub proof fn show_top_services_is_proved()
    ensures
        is_proved::<PartialCounts, RecordBatch, ShowTopServices>(),
{
    assert forall|operator: ShowTopServices| #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(
        operator.history(),
        false,
    ) by {
        operator.sends_what_is_defined();
    }
}

} // verus!
