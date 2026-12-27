//! Chains of record batches, which pivot's own operators can be added to.

use crate::pipeline::chain::Chain;
#[cfg(verus_only)]
use crate::pipeline::chain::{BoxedChain, worker_count};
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
