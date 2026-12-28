//! Chains of record batches, which pivot's own operators can be added to.

use crate::pipeline::chain::Chain;
#[cfg(verus_only)]
use crate::pipeline::chain::{
    BoxedChain, can_send_each, chains_of, one_worker_can_send, operators_can_send, sends_types,
    worker_count,
};
#[cfg(verus_only)]
use crate::pipeline::channels::{arrives_at_any_worker, arrives_at_one_worker, is_merged_from};
#[cfg(verus_only)]
use crate::pipeline::operator::{OperatorDefinition, UnaryFactorySpec, is_proved};
#[cfg(verus_only)]
use crate::query::rows_of_workers;
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
use arrow_array::RecordBatch;
use dispatch::RecordBatchOperatorSpec;
#[cfg(verus_only)]
use dispatch::{
    DataFlowDispatcher, FanInChannelFactory, MergedInputsFactory, OperatorFactory, OperatorSpec,
    SingleWorkerUnaryFactory, UnaryFactory,
};
#[cfg(verus_only)]
use planner::types::Type;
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

/// Says that the batches are in an order, as they are after a sort. The next operators then keep
/// it. It is only of use if one worker sends all batches.
pub assume_specification[ RecordBatchOperatorSpec::keep_order ](
    chain: RecordBatchOperatorSpec,
) -> (ordered: RecordBatchOperatorSpec)
    ensures
        ordered.is_in_order(),
        ordered.worker_count() == chain.worker_count(),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            ordered.can_send(sent, is_finished) == chain.can_send(sent, is_finished),
;

/// Whether the batches of all `chains` can be one stream. Their columns have the same `types`, and
/// a column has no NULL if `nullable` says so.
pub open spec fn can_be_united(
    chains: Seq<RecordBatchOperatorSpec>,
    types: Seq<Type>,
    nullable: Seq<bool>,
) -> bool {
    &&& nullable.len() == types.len()
    &&& forall|c: int|
        0 <= c < chains.len() ==> {
            &&& #[trigger] chains[c].worker_count() == chains[0].worker_count()
            &&& sends_types(chains[c], types)
        }
    &&& forall|c: int, sent: Seq<Seq<RecordBatch>>, row: Row, column: int|
        #![trigger
            chains[c].can_send(sent, false),
            rows_of_workers(sent).count(row),
            nullable[column]
        ]
        {
            &&& 0 <= c < chains.len()
            &&& sent.len() == chains[c].worker_count()
            &&& chains[c].can_send(sent, false)
            &&& rows_of_workers(sent).count(row) > 0
            &&& 0 <= column < nullable.len()
            &&& !nullable[column]
        } ==> row[column] != Value::Null
}

/// The rows of all chains, which run at the same time. Any worker can send any batch.
pub assume_specification[ RecordBatchOperatorSpec::union_all ](
    first: RecordBatchOperatorSpec,
    others: Vec<RecordBatchOperatorSpec>,
    nullable: Vec<bool>,
) -> (all: RecordBatchOperatorSpec)
    requires
        exists|types: Seq<Type>| #[trigger]
            can_be_united(seq![first] + others@, types, nullable@),
    ensures
        all.worker_count() == first.worker_count(),
        !all.is_in_order(),
        forall|types: Seq<Type>| #[trigger]
            can_be_united(seq![first] + others@, types, nullable@) ==> sends_types(all, types),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            all.can_send(sent, is_finished) ==> exists|sent_by_chain: Seq<Seq<Seq<RecordBatch>>>|
                {
                    let from_chains = rows_of_workers(sent_by_chain.flatten_alt());
                    &&& #[trigger] can_send_each(
                        seq![first] + others@,
                        sent_by_chain,
                        is_finished,
                    )
                    &&& sent.len() == first.worker_count()
                    &&& rows_of_workers(sent).subset_of(from_chains)
                    &&& is_finished ==> rows_of_workers(sent) == from_chains
                },
;

/// Adds an operator that only runs on `worker`, and takes the batches of all chains. The columns of
/// the chains can have different types.
pub assume_specification<
    O: 'static,
    UF: UnaryFactory<RecordBatch, O>,
    I: IntoIterator<Item = RecordBatchOperatorSpec>,
>[ RecordBatchOperatorSpec::merge_on_single_worker::<O, UF, I> ](
    first: RecordBatchOperatorSpec,
    others: I,
    worker: usize,
    transform: UF,
) -> (merged: OperatorSpec<
    O,
    MergedInputsFactory<
        RecordBatch,
        FanInChannelFactory<RecordBatch>,
        SingleWorkerUnaryFactory<UF>,
    >,
>)
    requires
        is_proved::<RecordBatch, O, UF::Unary>(),
        worker < first.worker_count(),
        transform.can_build(),
        forall|c: int|
            0 <= c < chains_of(first, others).len() ==> #[trigger] chains_of(
                first,
                others,
            )[c].worker_count() == first.worker_count(),
        forall|
            sent_by_chain: Seq<Seq<Seq<RecordBatch>>>,
            received: Seq<RecordBatch>,
            sources: Seq<int>,
            i: int,
        |
            {
                &&& can_send_each(chains_of(first, others), sent_by_chain, false)
                &&& #[trigger] is_merged_from(
                    received,
                    sent_by_chain.flatten_alt(),
                    sources,
                    false,
                )
                &&& 0 <= i < received.len()
            } ==> (transform.definition().accepts)(received.take(i), #[trigger] received[i]),
    ensures
        merged.worker_count() == first.worker_count(),
        forall|sent: Seq<Seq<O>>, is_finished: bool| #[trigger]
            merged.can_send(sent, is_finished) ==> exists|
                sent_by_chain: Seq<Seq<Seq<RecordBatch>>>,
            |
                {
                    &&& #[trigger] can_send_each(
                        chains_of(first, others),
                        sent_by_chain,
                        is_finished,
                    )
                    &&& sent.len() == first.worker_count()
                    &&& one_worker_can_send(
                        transform.definition(),
                        worker as int,
                        sent_by_chain.flatten_alt(),
                        sent,
                        is_finished,
                    )
                },
;

} // verus!
