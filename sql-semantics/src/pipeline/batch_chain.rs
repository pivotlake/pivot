//! Chains of record batches, which pivot's own operators can be added to.

use crate::pipeline::chain::Chain;
#[cfg(verus_only)]
use crate::pipeline::chain::{
    BoxedChain, arrives_at_any_worker, arrives_at_one_worker, operators_can_send, worker_count,
};
#[cfg(verus_only)]
use crate::pipeline::operator::OperatorDefinition;
use arrow_array::RecordBatch;
use dispatch::RecordBatchOperatorSpec;
#[cfg(verus_only)]
use dispatch::{DataFlowDispatcher, OperatorFactory, OperatorSpec};
use vstd::prelude::*;

verus! {

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExRecordBatchOperatorSpec(RecordBatchOperatorSpec);

impl Chain<RecordBatch> for RecordBatchOperatorSpec {
    uninterp spec fn worker_count(&self) -> nat;

    uninterp spec fn can_send(&self, sent: Seq<Seq<RecordBatch>>, is_finished: bool) -> bool;
}

pub trait BatchOrder {
    /// Whether the batches are in an order that matters. The next operator that dispatch adds
    /// then runs on one worker, and takes them in that order.
    spec fn is_in_order(&self) -> bool;
}

impl BatchOrder for RecordBatchOperatorSpec {
    uninterp spec fn is_in_order(&self) -> bool;
}

/// Whether the workers can have received `received` for the next operator that dispatch adds to
/// `chain`.
pub open spec fn can_bring(
    chain: RecordBatchOperatorSpec,
    sent: Seq<Seq<RecordBatch>>,
    received: Seq<Seq<RecordBatch>>,
    is_finished: bool,
) -> bool {
    &&& arrives_at_any_worker(sent, received, is_finished)
    &&& chain.is_in_order() ==> exists|worker: int| #[trigger]
        arrives_at_one_worker(sent, received, worker, is_finished)
}

/// Whether `next` is `chain` with one more operator, which has to send what its definition for
/// each worker says.
pub open spec fn adds_operator<O, N: Chain<O>>(
    next: N,
    chain: RecordBatchOperatorSpec,
    definitions: Seq<OperatorDefinition<RecordBatch, O>>,
) -> bool {
    &&& next.worker_count() == chain.worker_count()
    &&& forall|next_sent: Seq<Seq<O>>, is_finished: bool| #[trigger]
        next.can_send(next_sent, is_finished) ==> exists|
            sent: Seq<Seq<RecordBatch>>,
            received: Seq<Seq<RecordBatch>>,
        |
            {
                &&& sent.len() == chain.worker_count()
                &&& #[trigger] chain.can_send(sent, is_finished)
                &&& #[trigger] can_bring(chain, sent, received, is_finished)
                &&& operators_can_send(definitions, received, next_sent, is_finished)
            }
}

/// Whether `batch` can be one of those that `chain` sends.
pub open spec fn can_send_batch(chain: RecordBatchOperatorSpec, batch: RecordBatch) -> bool {
    exists|sent: Seq<Seq<RecordBatch>>, is_finished: bool, w: int, i: int|
        {
            &&& sent.len() == chain.worker_count()
            &&& #[trigger] chain.can_send(sent, is_finished)
            &&& 0 <= w < sent.len()
            &&& 0 <= i < sent[w].len()
            &&& #[trigger] sent[w][i] == batch
        }
}

/// Whether `functions` has one closure of `builder` for each worker.
#[verifier::prophetic]
pub open spec fn are_built_by<F, FB: Fn() -> F>(
    functions: Seq<F>,
    builder: FB,
    worker_count: nat,
) -> bool {
    &&& functions.len() == worker_count
    &&& forall|w: int| 0 <= w < functions.len() ==> builder.ensures((), #[trigger] functions[w])
}

pub assume_specification[ RecordBatchOperatorSpec::dispatcher ](
    chain: &RecordBatchOperatorSpec,
) -> (dispatcher: &DataFlowDispatcher)
    ensures
        worker_count(*dispatcher) == chain.worker_count(),
;

pub assume_specification<
    OF: OperatorFactory<RecordBatch> + 'static,
>[ RecordBatchOperatorSpec::from_spec ](chain: OperatorSpec<RecordBatch, OF>) -> (batches:
    RecordBatchOperatorSpec)
    ensures
        batches.worker_count() == chain.worker_count(),
        !batches.is_in_order(),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            batches.can_send(sent, is_finished) == chain.can_send(sent, is_finished),
;

pub assume_specification[ RecordBatchOperatorSpec::into_spec ](
    batches: RecordBatchOperatorSpec,
) -> (chain: BoxedChain<RecordBatch>)
    ensures
        chain.worker_count() == batches.worker_count(),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            chain.can_send(sent, is_finished) == batches.can_send(sent, is_finished),
;

} // verus!
