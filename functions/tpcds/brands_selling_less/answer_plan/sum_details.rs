//! The operator of the worker that has the ids of a brand: it keeps the sales and returns it
//! gets by the slot of their item, and at the end, slot by slot, joins each sale with its
//! returns and adds up the details that differ for each year. It then sends a row for the ids
//! that sold less in the later year.

use super::answer_columns::answer_types;
use super::answers::{details_of_group, has_answer, is_answer};
use super::chunk_rows::{
    are_right, chunk_rows_are_typed, kind_rows, sources_of, tables_are_typed,
};
use super::entries::EntryChunk;
use super::kind_details::{are_typed_dates, are_typed_items};
use super::plan_values::{PlanValues, query_of, steps_are_one};
use super::slot_lists::SlotLists;
use super::slot_table::SlotTable;
use super::sources::{
    Query, all_details_have_year_and_ids, details_of, find_sale_of_any_detail,
    group_has_its_details_once, is_sale_of_detail,
};
use super::sum_sales::{are_two_years, are_values_for_nothing, sum_sales};
use super::tables::{are_tables_of, category_value, list_category_items};
use super::write_answers::{slot_answers_are_the_answers, write_answers};
use arrow_array::RecordBatch;
use dispatch::{OperatorIO, Sender, Unary, UnaryError, UnaryResult};
use sql_semantics::facts::arrivals::{rows_of_one, sending_goes_on, taking_in_goes_on};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain_after::{AllSent, creates_after};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, all_rows, continue_history, create_error,
    is_proved, items_sent, items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether `rows` are the rows that the plan makes of the sales and returns in `chunks`.
pub open spec fn is_answer_of_chunks(rows: Rows, query: Query, chunks: Seq<EntryChunk>) -> bool {
    forall|row: Row| #[trigger]
        rows.count(row) == if is_answer(
            details_of(query, sources_of(chunks)),
            query.wanted.years[0],
            query.wanted.years[1],
            query.bound,
            row,
        ) {
            1nat
        } else {
            0
        }
}

/// Takes in sales and returns, and at the end sends the rows that the plan makes of them. It
/// only comes to an end if the plan is one that it has the rows of.
pub open spec fn sums_details(query: Query, is_answerable: bool) -> OperatorDefinition<
    EntryChunk,
    RecordBatch,
> {
    OperatorDefinition {
        accepts: |earlier: Seq<EntryChunk>, chunk: EntryChunk| chunk.is_right(query.wanted),
        allows: |history: Seq<Taken<EntryChunk, RecordBatch>>, is_finished: bool|
            {
                let sent = items_sent(history);
                &&& forall|i: int|
                    0 <= i < sent.len() ==> (#[trigger] sent[i]).column_types() == answer_types()
                &&& is_finished ==> is_answerable && is_answer_of_chunks(
                    all_rows(sent).to_multiset(),
                    query,
                    items_taken(history),
                )
            },
    }
}

/// Without sales, the plan makes no row.
proof fn no_sales_have_no_answer(query: Query, row: Row)
    requires
        are_typed_items(query.wanted.items),
        are_typed_dates(query.wanted.dates),
    ensures
        !is_answer(
            details_of(query, sources_of(Seq::empty())),
            query.wanted.years[0],
            query.wanted.years[1],
            query.bound,
            row,
        ),
{
    let chunks = Seq::<EntryChunk>::empty();
    let sources = sources_of(chunks);
    let details = details_of(query, sources);
    let later = query.wanted.years[0];
    let ids = row.subrange(2, 6);
    if has_answer(details, later, query.wanted.years[1], query.bound, ids) {
        chunk_rows_are_typed(query, chunks);
        all_details_have_year_and_ids(query, sources);
        let group = details_of_group(details, later, ids);
        let detail = group.choose();
        group_has_its_details_once(details, later, ids, detail);
        let (kind, sale) = find_sale_of_any_detail(query, sources, detail);
        assert(is_sale_of_detail(query, sources, kind, sale, detail));
        assert(kind_rows(chunks, kind).count(sale) > 0);
    }
}

/// Finds the rows that the plan makes of the sales and returns in `chunks`, which the lists
/// have by slot, or `None` if there is no such row. Fails if a number is too large (see
/// `sum_sales` and `write_answers`), or if pivot has no memory left.
fn find_answers(
    lists: &SlotLists,
    slots: &SlotTable,
    no_quantities: &Vec<i32>,
    no_amounts: &Vec<i64>,
    later: i32,
    earlier: i32,
    bound: f64,
    allocator: &mut SlabAllocator,
    Ghost(query): Ghost<Query>,
    Ghost(chunks): Ghost<Seq<EntryChunk>>,
    Ghost(batches): Ghost<Seq<RecordBatch>>,
) -> (result: Result<Option<RecordBatch>, UnaryError>)
    requires
        are_tables_of(batches, query.wanted.items, query.wanted.dates),
        slots.is_right(query.wanted),
        lists.is_well_formed(*slots, query.wanted, chunks),
        lists.has_rows_of(chunks, *slots),
        are_right(chunks, query.wanted),
        are_values_for_nothing(no_quantities@, no_amounts@, query),
        query.wanted.years.len() == 2,
        query.wanted.years[0] == Value::Integer(later as int),
        query.wanted.years[1] == Value::Integer(earlier as int),
        later != earlier,
        query.bound == Value::Float(bound),
    ensures
        result matches Ok(found) ==> match found {
            Some(batch) => batch.column_types() == answer_types() && is_answer_of_chunks(
                batch.rows().to_multiset(),
                query,
                chunks,
            ),
            None => is_answer_of_chunks(Multiset::empty(), query, chunks),
        },
{
    let ghost wanted = query.wanted;
    proof {
        tables_are_typed(wanted.items, wanted.dates);
        chunk_rows_are_typed(query, chunks);
        assert(are_two_years(wanted.years));
    }
    let sums = sum_sales(
        lists,
        slots,
        allocator,
        no_quantities,
        no_amounts,
        Ghost(query),
        Ghost(chunks),
    )?;
    let columns = write_answers(
        &sums,
        slots,
        later,
        earlier,
        bound,
        allocator,
        Ghost(query),
        Ghost(chunks),
    )?;
    proof {
        assert forall|row: Row| #[trigger]
            columns.rows().to_multiset().count(row) == if is_answer(
                details_of(query, sources_of(chunks)),
                query.wanted.years[0],
                query.wanted.years[1],
                query.bound,
                row,
            ) {
                1nat
            } else {
                0
            } by {
            slot_answers_are_the_answers(sums, query, chunks, slots.ids(), row);
        }
    }
    if columns.count_rows() == 0 {
        assert(columns.rows().to_multiset() =~= Multiset::<Row>::empty());
        Ok(None)
    } else {
        Ok(Some(columns.finish()))
    }
}

/// The rows that a worker got, by slot.
struct Regrouped {
    slots: SlotTable,
    lists: SlotLists,
}

pub struct SumDetails {
    /// The batches with all items and all dates.
    batches: AllSent<RecordBatch>,
    values: PlanValues,
    /// What stands for the quantity of a return without one, for each kind of sale.
    no_quantities: Vec<i32>,
    /// The same for the amount, in hundredths.
    no_amounts: Vec<i64>,
    allocator: SlabAllocator,
    /// `None` until the first chunk comes.
    regrouped: Option<Regrouped>,
    /// The chunks that came.
    chunks: Ghost<Seq<EntryChunk>>,
    is_sent: bool,
    query: Ghost<Query>,
    constants: Ghost<Row>,
    history: Ghost<Seq<Taken<EntryChunk, RecordBatch>>>,
}

impl SumDetails {
    pub fn create(
        batches: AllSent<RecordBatch>,
        values: PlanValues,
        query: Ghost<Query>,
        constants: Ghost<Row>,
    ) -> (operator: Self)
        requires
            are_tables_of(batches@, query@.wanted.items, query@.wanted.dates),
            values.is_right(constants@),
            query@ == query_of(
                constants@,
                query@.wanted.items,
                query@.wanted.dates,
                query@.wanted.worker_count,
            ),
        ensures
            operator.invariant(),
            operator.definition() == sums_details(query@, steps_are_one(constants@)),
            operator.history() == Seq::<Taken<EntryChunk, RecordBatch>>::empty(),
    {
        let no_quantities = vec![
            values.no_quantities.0,
            values.no_quantities.1,
            values.no_quantities.2,
        ];
        let no_amounts = vec![values.no_amounts.0, values.no_amounts.1, values.no_amounts.2];
        let operator = SumDetails {
            batches,
            values,
            no_quantities,
            no_amounts,
            allocator: SlabAllocator::new(false),
            regrouped: None,
            chunks: Ghost(Seq::empty()),
            is_sent: false,
            query,
            constants,
            history: Ghost(Seq::empty()),
        };
        proof {
            assert(items_sent(operator.history@) =~= Seq::empty());
            assert(items_taken(operator.history@) =~= Seq::empty());
        }
        operator
    }

    spec fn is_set_up(&self) -> bool {
        let query = self.query@;
        &&& are_tables_of(self.batches@, query.wanted.items, query.wanted.dates)
        &&& self.values.is_right(self.constants@)
        &&& query == query_of(
            self.constants@,
            query.wanted.items,
            query.wanted.dates,
            query.wanted.worker_count,
        )
        &&& self.no_quantities@ == seq![
            self.values.no_quantities.0,
            self.values.no_quantities.1,
            self.values.no_quantities.2,
        ]
        &&& self.no_amounts@ == seq![
            self.values.no_amounts.0,
            self.values.no_amounts.1,
            self.values.no_amounts.2,
        ]
    }

    proof fn sends_what_is_defined(&self)
        requires
            self.invariant(),
        ensures
            (sums_details(self.query@, steps_are_one(self.constants@)).allows)(self.history@, false),
    {
    }
}

impl operator::UnarySpecImpl<EntryChunk, RecordBatch> for SumDetails {
    closed spec fn definition(&self) -> OperatorDefinition<EntryChunk, RecordBatch> {
        sums_details(self.query@, steps_are_one(self.constants@))
    }

    closed spec fn invariant(&self) -> bool {
        let sent = items_sent(self.history@);
        &&& self.is_set_up()
        &&& self.chunks@ == items_taken(self.history@)
        &&& are_right(self.chunks@, self.query@.wanted)
        &&& match self.regrouped {
            Some(regrouped) => {
                &&& regrouped.slots.is_right(self.query@.wanted)
                &&& regrouped.lists.is_well_formed(regrouped.slots, self.query@.wanted, self.chunks@)
                &&& regrouped.lists.has_rows_of(self.chunks@, regrouped.slots)
                &&& self.chunks@.len() > 0
            },
            None => self.chunks@.len() == 0,
        }
        &&& forall|i: int|
            0 <= i < sent.len() ==> (#[trigger] sent[i]).column_types() == answer_types()
        &&& if self.is_sent {
            (sums_details(self.query@, steps_are_one(self.constants@)).allows)(self.history@, true)
        } else {
            sent == Seq::<RecordBatch>::empty()
        }
    }

    closed spec fn history(&self) -> Seq<Taken<EntryChunk, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        !self.is_sent
    }
}

impl Unary<EntryChunk, RecordBatch> for SumDetails {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready ==> final(self).is_ready(),
    {
        !self.is_sent
    }

    fn consume(
        &mut self,
        chunk: EntryChunk,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        let ghost taken = chunk;
        proof {
            taking_in_goes_on(before.history@, taken);
        }
        let ghost wanted = self.query@.wanted;
        let mut regrouped = match self.regrouped.take() {
            Some(regrouped) => regrouped,
            None => {
                let list = list_category_items(
                    self.batches.as_slice(),
                    &self.values.category,
                    Ghost(wanted.items),
                    Ghost(wanted.dates),
                )?;
                let slots = SlotTable::create(&list, &mut self.allocator, Ghost(wanted))?;
                let lists = SlotLists::new(&slots, Ghost(wanted));
                assert(before.chunks@ =~= Seq::empty());
                Regrouped { slots, lists }
            },
        };
        regrouped.lists.add_chunk(&chunk, &regrouped.slots, Ghost(wanted), Ghost(before.chunks@))?;
        self.regrouped = Some(regrouped);
        self.chunks = Ghost(before.chunks@.push(taken));
        self.history = Ghost(before.history@.push(Taken { item: taken, sent: Seq::empty() }));
        proof {
            assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
            assert forall|c: int| 0 <= c < self.chunks@.len() implies (#[trigger] self.chunks@[c]).is_right(
                self.query@.wanted,
            ) by {
                if c < before.chunks@.len() {
                    assert(self.chunks@[c] == before.chunks@[c]);
                }
            }
        }
        Ok(())
    }

    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==> (final(self).definition().allows)(
                final(self).history(),
                true,
            ),
    {
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        let ghost query = self.query@;
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        if self.is_sent {
            return Ok(true);
        }
        if !self.values.can_be_answered {
            return Err(
                create_error(
                    "a constant of the plan cannot be read, or the plan does not take one from the later year",
                ),
            );
        }
        proof {
            assert(all_rows(Seq::<RecordBatch>::empty()) =~= Seq::<Row>::empty());
            assert(Seq::<Row>::empty().to_multiset() =~= Multiset::<Row>::empty());
            assert(are_values_for_nothing(self.no_quantities@, self.no_amounts@, query));
        }
        let Some((later, earlier)) = self.values.years else {
            self.is_sent = true;
            return Ok(true);
        };
        let Some(regrouped) = &self.regrouped else {
            self.is_sent = true;
            proof {
                assert(self.chunks@ =~= Seq::empty());
                tables_are_typed(query.wanted.items, query.wanted.dates);
                assert forall|row: Row|
                    !is_answer(
                        details_of(query, sources_of(self.chunks@)),
                        query.wanted.years[0],
                        query.wanted.years[1],
                        query.bound,
                        row,
                    ) by {
                    no_sales_have_no_answer(query, row);
                }
            }
            return Ok(true);
        };
        let found = find_answers(
            &regrouped.lists,
            &regrouped.slots,
            &self.no_quantities,
            &self.no_amounts,
            later,
            earlier,
            self.values.bound,
            &mut self.allocator,
            Ghost(query),
            Ghost(self.chunks@),
            Ghost(self.batches@),
        )?;
        match found {
            None => {
                self.is_sent = true;
            },
            Some(batch) => {
                let ghost sent_batch = batch;
                sender.send(batch)?;
                self.is_sent = true;
                self.history = Ghost(continue_history(before.history@, seq![sent_batch]));
                proof {
                    assert(before.history@.len() > 0);
                    assert(sent_between(sent_before, sender.sent()) =~= seq![sent_batch]);
                    sending_goes_on(before.history@, seq![sent_batch]);
                    assert(Seq::<RecordBatch>::empty() + seq![sent_batch] =~= seq![sent_batch]);
                    rows_of_one(sent_batch);
                }
            },
        }
        Ok(true)
    }
}

/// Creates the operator that adds up, once the items and the dates are there.
pub fn sum_details_with_tables(values: PlanValues, query: Ghost<Query>, constants: Ghost<Row>) -> (create:
    impl FnOnce(AllSent<RecordBatch>) -> SumDetails)
    requires
        values.is_right(constants@),
        query@ == query_of(
            constants@,
            query@.wanted.items,
            query@.wanted.dates,
            query@.wanted.worker_count,
        ),
    ensures
        forall|batches: AllSent<RecordBatch>|
            are_tables_of(batches@, query@.wanted.items, query@.wanted.dates)
                ==> #[trigger] creates_after(
                create,
                batches,
                sums_details(query@, steps_are_one(constants@)),
            ),
{
    move |batches: AllSent<RecordBatch>| -> (operator: SumDetails)
        requires
            are_tables_of(batches@, query@.wanted.items, query@.wanted.dates),
            values.is_right(constants@),
            query@ == query_of(
                constants@,
                query@.wanted.items,
                query@.wanted.dates,
                query@.wanted.worker_count,
            ),
        ensures
            operator.invariant(),
            operator.definition() == sums_details(query@, steps_are_one(constants@)),
            operator.history() == Seq::<Taken<EntryChunk, RecordBatch>>::empty(),
        { SumDetails::create(batches, values, query, constants) }
}

pub proof fn sum_details_is_proved()
    ensures
        is_proved::<EntryChunk, RecordBatch, SumDetails>(),
{
    assert forall|operator: SumDetails| #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(
        operator.history(),
        false,
    ) by {
        operator.sends_what_is_defined();
    }
}

} // verus!
