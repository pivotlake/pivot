//! Has a chain wait for another one. Pivot does not run the operators of a chain that waits, so
//! a scan at its start does not read anything before the other chain has finished, and by then
//! what that chain published can be used to leave out row groups.

use arrow_array::RecordBatch;
use dispatch::{
    OperatorIO, RecordBatchOperatorSpec, Sender, Unary, UnaryError, UnaryResult, stealable_fifo,
};
use planner::types::Type;
use sql_semantics::facts::arrivals::{
    a_list_is_part_of_all, received_batches_have_types, rows_in,
    rows_of_workers_are_rows_of_batches, taking_in_and_sending_goes_on,
};
use sql_semantics::facts::row_bags::fewer_items_have_fewer_rows;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain::{
    Chain, have_types, operator_can_send, operators_can_send, sends_types,
};
use sql_semantics::pipeline::chain_after::{
    AllSent, can_be_all_sent, chain_after, creates_after, is_before_start,
};
use sql_semantics::pipeline::channels::{Channels, arrives_at_any_worker};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, is_proved, items_sent, items_taken,
    nothing_was_sent, sent_between,
};
use sql_semantics::query::rows_of_workers;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// Sends every batch that it takes in, in the same order.
pub open spec fn passes_on() -> OperatorDefinition<RecordBatch, RecordBatch> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, batch: RecordBatch| true,
        allows: |history: Seq<Taken<RecordBatch, RecordBatch>>, is_finished: bool|
            items_sent(history) == items_taken(history),
    }
}

/// The operator of one worker.
pub struct PassOn {
    history: Ghost<Seq<Taken<RecordBatch, RecordBatch>>>,
}

impl PassOn {
    pub fn create() -> (operator: Self)
        ensures
            operator.invariant(),
            operator.definition() == passes_on(),
            operator.history() == Seq::<Taken<RecordBatch, RecordBatch>>::empty(),
    {
        let operator = PassOn { history: Ghost(Seq::empty()) };
        proof {
            assert(items_sent(operator.history@) =~= Seq::<RecordBatch>::empty());
            assert(items_taken(operator.history@) =~= Seq::<RecordBatch>::empty());
        }
        operator
    }
}

impl operator::UnarySpecImpl<RecordBatch, RecordBatch> for PassOn {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, RecordBatch> {
        passes_on()
    }

    closed spec fn invariant(&self) -> bool {
        items_sent(self.history@) == items_taken(self.history@)
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

impl Unary<RecordBatch, RecordBatch> for PassOn {
    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost sent_before = sender.sent();
        let ghost taken = batch;
        sender.send(batch)?;
        self.history = Ghost(self.history@.push(Taken { item: taken, sent: seq![taken] }));
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= seq![taken]);
            taking_in_and_sending_goes_on(old(self).history@, taken, seq![taken]);
            assert(items_sent(self.history@) =~= items_taken(self.history@));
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
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(true)
    }
}

proof fn pass_on_is_proved()
    ensures
        is_proved::<RecordBatch, RecordBatch, PassOn>(),
{
    assert forall|operator: PassOn| #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(operator.history(), false) by {}
}

/// Workers that pass on what they receive send what was sent to them.
proof fn passed_on_rows_are_the_same(
    sent: Seq<Seq<RecordBatch>>,
    received: Seq<Seq<RecordBatch>>,
    passed_on: Seq<Seq<RecordBatch>>,
    is_finished: bool,
)
    requires
        arrives_at_any_worker(sent, received, is_finished),
        operators_can_send(
            Seq::new(received.len(), |w: int| passes_on()),
            received,
            passed_on,
            is_finished,
        ),
    ensures
        passed_on == received,
        is_finished ==> rows_of_workers(passed_on) == rows_of_workers(sent),
{
    let definitions = Seq::new(received.len(), |w: int| passes_on());
    assert forall|w: int| 0 <= w < passed_on.len() implies #[trigger] passed_on[w]
        == received[w] by {
        assert(operator_can_send(definitions[w], received[w], passed_on[w], is_finished));
    }
    assert(passed_on =~= received);
    if is_finished {
        rows_of_workers_are_rows_of_batches(sent);
        rows_of_workers_are_rows_of_batches(received);
        fewer_items_have_fewer_rows(received.flatten_alt(), sent.flatten_alt(), rows_in());
        fewer_items_have_fewer_rows(sent.flatten_alt(), received.flatten_alt(), rows_in());
        assert(rows_of_workers(received) =~= rows_of_workers(sent));
    }
}

/// The rows of `chain`, which starts when `first` has finished. What `first` sends is dropped.
pub fn wait_for_chain(chain: RecordBatchOperatorSpec, first: RecordBatchOperatorSpec) -> (waiting:
    RecordBatchOperatorSpec)
    requires
        first.worker_count() == chain.worker_count(),
    ensures
        waiting.worker_count() == chain.worker_count(),
        forall|types: Seq<Type>| #[trigger]
            sends_types(chain, types) ==> sends_types(waiting, types),
        forall|passed_on: Seq<Seq<RecordBatch>>| #[trigger]
            waiting.can_send(passed_on, true) ==> exists|sent: Seq<Seq<RecordBatch>>| #[trigger]
                chain.can_send(sent, true) && rows_of_workers(passed_on) == rows_of_workers(sent),
{
    let ghost given = chain;
    let chain = chain.into_spec();
    let first = first.into_spec();
    let ghost count = chain.worker_count();
    let worker_count = chain.dispatcher().worker_count();
    let channels = stealable_fifo::<RecordBatch>(chain.dispatcher().topology());
    let create_operator = |all_sent: AllSent<RecordBatch>| -> (operator: PassOn)
        ensures
            operator.invariant(),
            operator.definition() == passes_on(),
            operator.history() == Seq::<Taken<RecordBatch, RecordBatch>>::empty(),
        { PassOn::create() };
    let mut create = Vec::new();
    for worker in 0..worker_count
        invariant
            create.len() == worker,
            forall|all_sent: AllSent<RecordBatch>| #[trigger]
                create_operator.requires((all_sent,)),
            forall|all_sent: AllSent<RecordBatch>, operator: PassOn| #[trigger]
                create_operator.ensures((all_sent,), operator) ==> {
                    &&& operator.invariant()
                    &&& operator.definition() == passes_on()
                    &&& operator.history() == Seq::<Taken<RecordBatch, RecordBatch>>::empty()
                },
            forall|w: int| 0 <= w < worker ==> #[trigger] create[w] == create_operator,
    {
        create.push(create_operator);
    }
    let ghost definitions = Seq::new(count, |w: int| passes_on());
    let ghost definitions_after = |all: Seq<RecordBatch>| definitions;
    proof {
        pass_on_is_proved();
        assert forall|all_sent: AllSent<RecordBatch>, w: int|
            can_be_all_sent(first, all_sent@) && 0 <= w < create.len() implies
            #[trigger] creates_after(create[w], all_sent, definitions_after(all_sent@)[w]) by {
            assert(create[w] == create_operator);
        }
    }
    let waiting = chain_after(chain, first, channels, create, Ghost(definitions_after));
    proof {
        assert forall|types: Seq<Type>| #[trigger] sends_types(chain, types) implies sends_types(
            waiting,
            types,
        ) by {
            assert forall|passed_on: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
                waiting.can_send(passed_on, is_finished) implies have_types(passed_on, types) by {
                if is_before_start(passed_on, is_finished) {
                    assert forall|w: int, i: int|
                        0 <= w < passed_on.len() && 0 <= i < passed_on[w].len() implies (
                    #[trigger] passed_on[w][i]).column_types() == types by {
                        a_list_is_part_of_all(passed_on, w, i);
                    }
                } else {
                    let (all, sent, received) = choose|
                        all: Seq<RecordBatch>,
                        sent: Seq<Seq<RecordBatch>>,
                        received: Seq<Seq<RecordBatch>>,
                    |
                        {
                            &&& #[trigger] can_be_all_sent(first, all)
                            &&& sent.len() == count
                            &&& #[trigger] chain.can_send(sent, is_finished)
                            &&& #[trigger] channels.can_deliver(sent, received, is_finished)
                            &&& operators_can_send(
                                definitions_after(all),
                                received,
                                passed_on,
                                is_finished,
                            )
                        };
                    assert(arrives_at_any_worker(sent, received, is_finished));
                    assert(definitions =~= Seq::new(received.len(), |w: int| passes_on()));
                    passed_on_rows_are_the_same(sent, received, passed_on, is_finished);
                    assert(have_types(sent, types));
                    received_batches_have_types(sent, received, types);
                }
            }
        }
        assert forall|passed_on: Seq<Seq<RecordBatch>>| #[trigger]
            waiting.can_send(passed_on, true) implies exists|sent: Seq<Seq<RecordBatch>>|
            #[trigger] chain.can_send(sent, true) && rows_of_workers(passed_on)
                == rows_of_workers(sent) by {
            let (all, sent, received) = choose|
                all: Seq<RecordBatch>,
                sent: Seq<Seq<RecordBatch>>,
                received: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& #[trigger] can_be_all_sent(first, all)
                    &&& sent.len() == count
                    &&& #[trigger] chain.can_send(sent, true)
                    &&& #[trigger] channels.can_deliver(sent, received, true)
                    &&& operators_can_send(definitions_after(all), received, passed_on, true)
                };
            assert(arrives_at_any_worker(sent, received, true));
            assert(definitions =~= Seq::new(received.len(), |w: int| passes_on()));
            passed_on_rows_are_the_same(sent, received, passed_on, true);
        }
    }
    let batches = RecordBatchOperatorSpec::from_spec(waiting);
    proof {
        assert forall|types: Seq<Type>| #[trigger] sends_types(given, types) implies sends_types(
            batches,
            types,
        ) by {
            assert(sends_types(chain, types));
            assert(sends_types(waiting, types));
        }
    }
    batches
}

} // verus!
