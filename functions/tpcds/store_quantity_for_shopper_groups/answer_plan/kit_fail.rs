//! The chain of a plan that cannot be made, like one with a constant that cannot be read. The
//! query fails when it runs, so the chain never returns an answer.

use arrow_array::RecordBatch;
use dispatch::{
    Built, DataFlowDispatcher, OperatorBuildContext, OperatorIO, RecordBatchOperatorSpec, Sender,
    Unary, UnaryError, UnaryFactory, UnaryResult, stealable_fifo,
};
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, definitions_of, operator_can_send, operators_can_send,
};
use sql_semantics::pipeline::channels::Channels;
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnaryFactorySpec, UnarySpec, create_error, is_proved,
};
use vstd::prelude::*;

verus! {

/// Never finishes: the operator fails before it does.
pub open spec fn fails_always() -> OperatorDefinition<RecordBatch, RecordBatch> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, batch: RecordBatch| true,
        allows: |history: Seq<Taken<RecordBatch, RecordBatch>>, is_finished: bool| !is_finished,
    }
}

/// The operator of one worker, with what the error says.
pub struct FailAlways {
    message: &'static str,
}

impl operator::UnarySpecImpl<RecordBatch, RecordBatch> for FailAlways {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, RecordBatch> {
        fails_always()
    }

    closed spec fn invariant(&self) -> bool {
        true
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, RecordBatch>> {
        Seq::empty()
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

impl Unary<RecordBatch, RecordBatch> for FailAlways {
    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        Err(create_error(self.message))
    }

    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==> (final(self).definition().allows)(
                final(self).history(),
                true,
            ),
    {
        Err(create_error(self.message))
    }
}

/// Creates the operator on the worker that runs it.
pub struct FailAlwaysFactory {
    pub message: &'static str,
}

impl operator::UnaryFactorySpecImpl<RecordBatch, RecordBatch> for FailAlwaysFactory {
    open spec fn definition(&self) -> OperatorDefinition<RecordBatch, RecordBatch> {
        fails_always()
    }

    open spec fn can_build(&self) -> bool {
        true
    }
}

impl UnaryFactory<RecordBatch, RecordBatch> for FailAlwaysFactory {
    type Unary = FailAlways;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<FailAlways> {
        Built::new(FailAlways { message: self.message })
    }
}

proof fn fail_always_is_proved()
    ensures
        is_proved::<RecordBatch, RecordBatch, FailAlways>(),
{
    assert forall|operator: FailAlways| #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(operator.history(), false) by {}
}

/// A chain in place of a plan that cannot be made: the query fails with `message` when it
/// runs. Nothing has to be shown about its answer, because it never returns one.
pub fn fail_plan(dispatcher: &DataFlowDispatcher, message: &'static str) -> (answer: BoxedChain<
    RecordBatch,
>)
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| !#[trigger] answer.can_send(sent, true),
{
    let source = RecordBatchOperatorSpec::no_op(dispatcher);
    let worker_count = dispatcher.worker_count();
    let channels = stealable_fifo::<RecordBatch>(dispatcher.topology());
    let mut factories: Vec<FailAlwaysFactory> = Vec::new();
    for worker in 0..worker_count
        invariant
            factories.len() == worker,
    {
        factories.push(FailAlwaysFactory { message });
    }
    proof {
        fail_always_is_proved();
    }
    let ghost definitions = definitions_of(factories@);
    let failing = RecordBatchOperatorSpec::from_spec(source.into_spec().chain(channels, factories));
    proof {
        assert forall|next_sent: Seq<Seq<RecordBatch>>| !#[trigger] failing.can_send(
            next_sent,
            true,
        ) by {
            if failing.can_send(next_sent, true) {
                let (sent, received) = choose|
                    sent: Seq<Seq<RecordBatch>>,
                    received: Seq<Seq<RecordBatch>>,
                |
                    {
                        &&& #[trigger] channels.can_deliver(sent, received, true)
                        &&& operators_can_send(definitions, received, next_sent, true)
                    };
                assert(definitions[0] == fails_always());
                assert(operator_can_send(definitions[0], received[0], next_sent[0], true));
            }
        }
    }
    failing.into_spec()
}

} // verus!
