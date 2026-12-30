//! The operator that packs the states of each batch of addresses, so that all workers can look
//! them up in the same memory.

use super::address_states::{StatePart, read_state_part};
use super::address_table::{are_right_parts, states_in_part};
use super::chain_lists::{items_of_all_lists_are_alike, same_items_have_the_same_rows};
use super::kit_rows::sends_exactly;
use arrow_array::RecordBatch;
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, RecordBatchOperatorSpec, Sender, Unary, UnaryError,
    UnaryFactory, UnaryResult, stealable_fifo,
};
use planner::types::Type;
use sql_semantics::facts::arrivals::{
    received_batches_have_types, rows_in, rows_of_workers_are_rows_of_batches,
    taking_in_and_sending_goes_on,
};
use sql_semantics::facts::row_bags::{rows_of_items, rows_of_lists, same_rows_of_each};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, definitions_of, have_types, operator_can_send, operators_can_send,
};
use sql_semantics::pipeline::channels::{Channels, arrives_at_any_worker};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnaryFactorySpec, UnarySpec, is_proved, items_sent,
    items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The key and the state of an address.
pub open spec fn address_types() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8]
}

/// Sends the states of each batch.
pub open spec fn packs_states() -> OperatorDefinition<RecordBatch, StatePart> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, item: RecordBatch|
            item.column_types() == address_types(),
        allows: |history: Seq<Taken<RecordBatch, StatePart>>, is_finished: bool|
            {
                &&& are_right_parts(items_sent(history))
                &&& rows_of_items(items_sent(history), states_in_part()) == rows_of_items(
                    items_taken(history),
                    rows_in(),
                )
            },
    }
}

pub struct PackStates {
    history: Ghost<Seq<Taken<RecordBatch, StatePart>>>,
}

impl operator::UnarySpecImpl<RecordBatch, StatePart> for PackStates {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, StatePart> {
        packs_states()
    }

    closed spec fn invariant(&self) -> bool {
        (packs_states().allows)(self.history@, false)
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, StatePart>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

impl Unary<RecordBatch, StatePart> for PackStates {
    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<StatePart>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = self.history@;
        let ghost sent_before = sender.sent();
        let part = read_state_part(&batch)?;
        let ghost sent_part = part;
        sender.send(part)?;
        proof {
            let sent = sent_between(sent_before, sender.sent());
            assert(sent =~= seq![sent_part]);
            self.history = Ghost(before.push(Taken { item: batch, sent }));
            taking_in_and_sending_goes_on(before, batch, sent);
            let (parts, batches) = (items_sent(before), items_taken(before));
            assert(parts + sent =~= parts.push(sent_part));
            assert(parts.push(sent_part).drop_last() =~= parts);
            assert(batches.push(batch).drop_last() =~= batches);
            let more = parts.push(sent_part);
            assert forall|p: int| 0 <= p < more.len() implies (#[trigger] more[p]).is_right() by {
                if p < parts.len() {
                    assert(more[p] == parts[p]);
                }
            }
        }
        Ok(())
    }

    fn finish(&mut self, sender: &mut dyn Sender<StatePart>) -> (result: UnaryResult<bool>)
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

pub struct PackStatesFactory {}

impl operator::UnaryFactorySpecImpl<RecordBatch, StatePart> for PackStatesFactory {
    open spec fn definition(&self) -> OperatorDefinition<RecordBatch, StatePart> {
        packs_states()
    }

    open spec fn can_build(&self) -> bool {
        true
    }
}

impl UnaryFactory<RecordBatch, StatePart> for PackStatesFactory {
    type Unary = PackStates;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<PackStates> {
        proof {
            let nothing = Seq::<Taken<RecordBatch, StatePart>>::empty();
            assert(items_taken(nothing) =~= Seq::<RecordBatch>::empty());
            assert(items_sent(nothing) =~= Seq::<StatePart>::empty());
        }
        Built::new(PackStates { history: Ghost(Seq::empty()) })
    }
}

proof fn pack_states_is_proved()
    ensures
        is_proved::<RecordBatch, StatePart, PackStates>(),
{
    assert forall|operator: PackStates| #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(operator.history(), false) by {}
}

/// The states of the addresses that a chain sends, in parts.
pub fn pack_states(addresses: RecordBatchOperatorSpec, Ghost(states): Ghost<Rows>) -> (parts:
    BoxedChain<StatePart>)
    requires
        sends_exactly(addresses, states, address_types()),
    ensures
        parts.worker_count() == addresses.worker_count(),
        forall|sent: Seq<Seq<StatePart>>| #[trigger]
            parts.can_send(sent, true) ==> are_right_parts(sent.flatten_alt()) && rows_of_items(
                sent.flatten_alt(),
                states_in_part(),
            ) == states,
{
    let dispatcher = addresses.dispatcher();
    let worker_count = dispatcher.worker_count();
    let channels = stealable_fifo::<RecordBatch>(dispatcher.topology());
    let mut factories: Vec<PackStatesFactory> = Vec::new();
    for worker in 0..worker_count
        invariant
            factories.len() == worker,
    {
        factories.push(PackStatesFactory {  });
    }
    let ghost input = addresses;
    let ghost definitions = definitions_of(factories@);
    proof {
        pack_states_is_proved();
        assert forall|sent: Seq<Seq<RecordBatch>>, received: Seq<Seq<RecordBatch>>, w: int, i: int|
            sent.len() == input.worker_count() && input.can_send(sent, false)
                && #[trigger] channels.can_deliver(sent, received, false) && 0 <= w < received.len()
                && 0 <= i < received[w].len() implies (factories[w].definition().accepts)(
            received[w].take(i),
            #[trigger] received[w][i],
        ) by {
            assert(arrives_at_any_worker(sent, received, false));
            assert(have_types(sent, address_types()));
            received_batches_have_types(sent, received, address_types());
        }
    }
    let parts = addresses.into_spec().chain(channels, factories).boxed();
    proof {
        assert forall|sent: Seq<Seq<StatePart>>| #[trigger]
            parts.can_send(sent, true) implies are_right_parts(sent.flatten_alt()) && rows_of_items(
            sent.flatten_alt(),
            states_in_part(),
        ) == states by {
            let (scanned, received) = choose|
                scanned: Seq<Seq<RecordBatch>>,
                received: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& scanned.len() == input.worker_count()
                    &&& #[trigger] input.can_send(scanned, true)
                    &&& #[trigger] channels.can_deliver(scanned, received, true)
                    &&& operators_can_send(definitions, received, sent, true)
                };
            assert(arrives_at_any_worker(scanned, received, true));
            let is_right = |part: StatePart| part.is_right();
            assert forall|w: int| 0 <= w < sent.len() implies are_right_parts(#[trigger] sent[w])
                && rows_of_items(sent[w], states_in_part()) == rows_of_items(
                received[w],
                rows_in(),
            ) by {
                assert(definitions[w] == packs_states());
                assert(operator_can_send(definitions[w], received[w], sent[w], true));
            }
            assert forall|w: int, i: int| 0 <= w < sent.len() && 0 <= i < sent[w].len() implies
                is_right(#[trigger] sent[w][i]) by {
                assert(are_right_parts(sent[w]));
            }
            items_of_all_lists_are_alike(sent, is_right);
            assert forall|p: int| 0 <= p < sent.flatten_alt().len() implies (
            #[trigger] sent.flatten_alt()[p]).is_right() by {
                assert(is_right(sent.flatten_alt()[p]));
            }
            same_rows_of_each(
                sent,
                |items: Seq<StatePart>| rows_of_items(items, states_in_part()),
                received,
                |items: Seq<RecordBatch>| rows_of_items(items, rows_in()),
            );
            rows_of_lists(sent, states_in_part());
            rows_of_lists(received, rows_in());
            same_items_have_the_same_rows(
                scanned.flatten_alt(),
                received.flatten_alt(),
                rows_in(),
            );
            rows_of_workers_are_rows_of_batches(scanned);
        }
    }
    parts
}

} // verus!
