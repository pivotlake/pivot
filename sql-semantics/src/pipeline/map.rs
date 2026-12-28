//! What dispatch promises about operators that call a closure once for each item, and send what
//! it returns.
//!
//! A proof says with a `can_return` what the closure can return, and calls `returned_result` to
//! use what the closure ensures.

#[cfg(verus_only)]
use crate::pipeline::batch_chain::{BatchOrder, adds_operator, are_built_by, can_send_batch};
#[cfg(verus_only)]
use crate::pipeline::chain::Chain;
#[cfg(verus_only)]
use crate::pipeline::operator::{self, OperatorDefinition, Taken, is_proved};
#[cfg(verus_only)]
use arrow_array::RecordBatch;
use dispatch::{Map, MapFactory};
#[cfg(verus_only)]
use dispatch::{
    OperatorFactory, OperatorSpec, RecordBatchOperatorSpec, StealableChannelFactory, UnaryFactory,
    UnaryOperatorFactory, UnaryResult,
};
use vstd::prelude::*;

verus! {

/// Whether `function` can return `result` for `item`.
pub uninterp spec fn can_return<I, O, F>(function: F, item: I, result: O) -> bool;

pub axiom fn returned_result<I, O, F: FnMut(I) -> UnaryResult<O>>(
    function: F,
    item: I,
    result: O,
)
    requires
        can_return(function, item, result),
    ensures
        function.ensures((item,), Ok(result)),
;

/// Sends what `function` returns for each item.
pub open spec fn sends_results<I, O, F>(function: F) -> OperatorDefinition<I, O> {
    OperatorDefinition {
        accepts: |earlier: Seq<I>, item: I| can_be_called(function, item),
        allows: |history: Seq<Taken<I, O>>, is_finished: bool|
            forall|i: int|
                0 <= i < history.len() ==> {
                    let Taken { item, sent } = #[trigger] history[i];
                    ||| sent.len() == 1 && can_return(function, item, sent[0])
                    ||| sent.len() == 0 && i == history.len() - 1 && !is_finished
                },
    }
}

/// Whether `function` can be called with `item`.
pub uninterp spec fn can_be_called<I, F>(function: F, item: I) -> bool;

pub axiom fn accepts_item<I, O, F: FnMut(I) -> UnaryResult<O>>(function: F, item: I)
    requires
        function.requires((item,)),
    ensures
        can_be_called(function, item),
;

/// The operator behind the functions here, for a chain of other items or with other channels. It
/// can do what `map_each` does, which needs a closure that can be cloned: Verus does not know what
/// the copy of a closure does.
#[verifier::external_type_specification]
#[verifier::reject_recursive_types(F)]
pub struct ExMapFactory<F>(MapFactory<F>);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(F)]
pub struct ExMap<F>(Map<F>);

#[cfg(verus_only)]
#[verifier::assume_external_impl]
impl<
    I: 'static,
    O: 'static,
    F: FnMut(I) -> UnaryResult<O> + Send + 'static,
> operator::UnaryFactorySpecImpl<I, O> for MapFactory<F> {
    open spec fn definition(&self) -> OperatorDefinition<I, O> {
        sends_results(self.0)
    }

    open spec fn can_build(&self) -> bool {
        true
    }
}

pub axiom fn map_is_proved<
    I: 'static,
    O: 'static,
    F: FnMut(I) -> UnaryResult<O> + Send + 'static,
>()
    ensures
        is_proved::<I, O, Map<F>>(),
;

/// Whether the closures of `builder` can be called for each batch of `chain`.
#[verifier::prophetic]
pub open spec fn can_map<O, F: FnMut(RecordBatch) -> UnaryResult<O>, FB: Fn() -> F>(
    chain: RecordBatchOperatorSpec,
    builder: FB,
) -> bool {
    &&& builder.requires(())
    &&& forall|function: F, batch: RecordBatch|
        #[trigger] builder.ensures((), function) && can_send_batch(chain, batch)
            ==> #[trigger] function.requires((batch,))
}

/// Sends what a closure returns for each batch. It calls `builder` once for each worker.
pub assume_specification<
    F: FnMut(RecordBatch) -> UnaryResult<RecordBatch> + Send + 'static,
    FB: Fn() -> F,
>[ RecordBatchOperatorSpec::project::<F, FB> ](
    chain: RecordBatchOperatorSpec,
    builder: FB,
) -> (projected: RecordBatchOperatorSpec)
    requires
        can_map(chain, builder),
    ensures
        projected.is_in_order() == chain.is_in_order(),
        exists|functions: Seq<F>|
            {
                &&& #[trigger] are_built_by(functions, builder, chain.worker_count())
                &&& adds_operator(
                    projected,
                    chain,
                    functions.map_values(|function: F| sends_results(function)),
                )
            },
;

/// The same for a closure that returns something else than a batch. It does not keep the order of
/// the batches.
pub assume_specification<
    T: Send + 'static,
    F: FnMut(RecordBatch) -> UnaryResult<T> + Send + 'static,
    FB: Fn() -> F,
>[ RecordBatchOperatorSpec::map::<T, F, FB> ](
    chain: RecordBatchOperatorSpec,
    builder: FB,
) -> (mapped: OperatorSpec<
    T,
    UnaryOperatorFactory<
        RecordBatch,
        T,
        MapFactory<F>,
        StealableChannelFactory<RecordBatch>,
        Box<dyn OperatorFactory<RecordBatch>>,
    >,
>)
    requires
        can_map(chain, builder),
    ensures
        exists|functions: Seq<F>|
            {
                &&& #[trigger] are_built_by(functions, builder, chain.worker_count())
                &&& adds_operator(
                    mapped,
                    chain,
                    functions.map_values(|function: F| sends_results(function)),
                )
            },
;

} // verus!
