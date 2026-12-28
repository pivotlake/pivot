//! What dispatch promises about running a chain of operators on several workers.
//!
//! Every worker runs its own instance of each operator. Items only change worker in the channels
//! between two operators. What the workers have done is one list per worker: `sent[w]` is all
//! that worker `w` sent, in order, and `received[w]` all that it received.
//!
//! None of this has a proof: it is what dispatch does. If an operator fails, so does the query,
//! and nothing it sent counts.

#[cfg(verus_only)]
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::channels::{Channels, is_merged_from, workers_in};
#[cfg(verus_only)]
use crate::pipeline::operator::{
    OperatorDefinition, Taken, UnaryFactorySpec, is_proved, items_sent, items_taken,
};
#[cfg(verus_only)]
use crate::pipeline::sources::items_in;
#[cfg(verus_only)]
use arrow_array::RecordBatch;
use dispatch::{
    ChannelFactory, DataFlowDispatcher, DefaultUnaryFactory, Forward, MergedInputsFactory,
    OperatorFactory, OperatorSpec, SingleWorkerUnaryFactory, UnaryFactory, UnaryOperatorFactory,
};
#[cfg(verus_only)]
use dispatch::{SingleWorkerMpscFactory, StealableChannelFactory, Topology};
#[cfg(verus_only)]
use planner::types::Type;
use vstd::prelude::*;

verus! {

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExDataFlowDispatcher(DataFlowDispatcher);

/// How many workers run a chain.
pub uninterp spec fn worker_count(dispatcher: DataFlowDispatcher) -> nat;

pub assume_specification[ DataFlowDispatcher::worker_count ](
    dispatcher: &DataFlowDispatcher,
) -> (count: usize)
    ensures
        count == worker_count(*dispatcher),
        count > 0,
;

pub assume_specification[ DataFlowDispatcher::topology ](
    dispatcher: &DataFlowDispatcher,
) -> (topology: Topology)
    ensures
        workers_in(topology) == worker_count(*dispatcher),
        topology.workers_per_node > 0,
;

/// Takes turns between the workers, for operators that have to run on one of them.
pub assume_specification[ DataFlowDispatcher::next_worker ](
    dispatcher: &DataFlowDispatcher,
) -> (worker: usize)
    ensures
        worker < worker_count(*dispatcher),
;

#[verifier::external_trait_specification]
pub trait ExOperatorFactory<O>: Send {
    type ExternalTraitSpecificationFor: OperatorFactory<O>;
}

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(O)]
#[verifier::reject_recursive_types(OF)]
pub struct ExOperatorSpec<O, OF: OperatorFactory<O>>(OperatorSpec<O, OF>);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(I)]
#[verifier::reject_recursive_types(O)]
#[verifier::reject_recursive_types(UF)]
#[verifier::reject_recursive_types(C)]
#[verifier::reject_recursive_types(OP)]
pub struct ExUnaryOperatorFactory<
    I,
    O,
    UF: UnaryFactory<I, O>,
    C: ChannelFactory<I>,
    OP: OperatorFactory<I>,
>(UnaryOperatorFactory<I, O, UF, C, OP>);

/// What proofs know about a chain of operators.
pub trait Chain<O> {
    /// How many workers run the chain.
    spec fn worker_count(&self) -> nat;

    /// Whether the workers can have sent `sent` at the end of the chain: by the end when
    /// `is_finished`, and otherwise at any moment.
    spec fn can_send(&self, sent: Seq<Seq<O>>, is_finished: bool) -> bool;
}

impl<O, OF: OperatorFactory<O>> Chain<O> for OperatorSpec<O, OF> {
    uninterp spec fn worker_count(&self) -> nat;

    uninterp spec fn can_send(&self, sent: Seq<Seq<O>>, is_finished: bool) -> bool;
}

/// A chain whose type does not list its operators.
pub type BoxedChain<O> = OperatorSpec<O, Box<dyn OperatorFactory<O>>>;

pub assume_specification<O, OF: OperatorFactory<O>>[ OperatorSpec::<O, OF>::dispatcher ](
    chain: &OperatorSpec<O, OF>,
) -> (dispatcher: &DataFlowDispatcher)
    ensures
        worker_count(*dispatcher) == chain.worker_count(),
;

pub assume_specification<O, OF: OperatorFactory<O> + 'static>[ OperatorSpec::<O, OF>::boxed ](
    chain: OperatorSpec<O, OF>,
) -> (boxed: BoxedChain<O>)
    ensures
        boxed.worker_count() == chain.worker_count(),
        forall|sent: Seq<Seq<O>>, is_finished: bool| #[trigger]
            boxed.can_send(sent, is_finished) == chain.can_send(sent, is_finished),
;

/// Whether the columns of all batches in `sent` have `types`.
pub open spec fn have_types(sent: Seq<Seq<RecordBatch>>, types: Seq<Type>) -> bool {
    forall|w: int, i: int|
        0 <= w < sent.len() && 0 <= i < sent[w].len() ==> (#[trigger] sent[w][i]).column_types()
            == types
}

/// Whether the columns of all batches that `chain` sends have `types`.
pub open spec fn sends_types<C: Chain<RecordBatch>>(chain: C, types: Seq<Type>) -> bool {
    forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
        chain.can_send(sent, is_finished) ==> have_types(sent, types)
}

/// Whether each of `chains` can have sent what `sent` has for it.
pub open spec fn can_send_each<O, C: Chain<O>>(
    chains: Seq<C>,
    sent: Seq<Seq<Seq<O>>>,
    is_finished: bool,
) -> bool {
    &&& sent.len() == chains.len()
    &&& forall|c: int|
        0 <= c < chains.len() ==> (#[trigger] sent[c]).len() == chains[c].worker_count()
            && chains[c].can_send(sent[c], is_finished)
}

/// The first chain, and then the others.
pub open spec fn chains_of<C, I>(first: C, others: I) -> Seq<C> {
    seq![first] + items_in::<C, I>(others)
}

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(I)]
#[verifier::reject_recursive_types(C)]
#[verifier::reject_recursive_types(UF)]
pub struct ExMergedInputsFactory<I, C, UF>(MergedInputsFactory<I, C, UF>);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(U)]
pub struct ExDefaultUnaryFactory<U>(DefaultUnaryFactory<U>);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExForward<T>(Forward<T>);

/// The items of all chains, which run at the same time. Any worker can send any item, and the
/// items of one chain can come before, between and after those of another.
pub assume_specification<O: Send + 'static, I: IntoIterator<Item = BoxedChain<O>>>[ BoxedChain::<
    O,
>::union_all::<I> ](first: BoxedChain<O>, others: I) -> (all: OperatorSpec<
    O,
    MergedInputsFactory<O, StealableChannelFactory<O>, DefaultUnaryFactory<Forward<O>>>,
>)
    requires
        forall|c: int|
            0 <= c < items_in::<BoxedChain<O>, I>(others).len() ==> (
            #[trigger] items_in::<BoxedChain<O>, I>(others)[c]).worker_count()
                == first.worker_count(),
    ensures
        all.worker_count() == first.worker_count(),
        forall|sent: Seq<Seq<O>>, is_finished: bool| #[trigger]
            all.can_send(sent, is_finished) ==> exists|sent_by_chain: Seq<Seq<Seq<O>>>|
                {
                    let from_chains = sent_by_chain.flatten_alt().flatten_alt().to_multiset();
                    let sent_on = sent.flatten_alt().to_multiset();
                    &&& #[trigger] can_send_each(
                        chains_of(first, others),
                        sent_by_chain,
                        is_finished,
                    )
                    &&& sent.len() == first.worker_count()
                    &&& sent_on.subset_of(from_chains)
                    &&& is_finished ==> sent_on == from_chains
                },
;

/// Whether one worker's operator can have sent `sent` once it received `received`.
pub open spec fn operator_can_send<I, O>(
    definition: OperatorDefinition<I, O>,
    received: Seq<I>,
    sent: Seq<O>,
    is_finished: bool,
) -> bool {
    exists|history: Seq<Taken<I, O>>|
        {
            &&& #[trigger] (definition.allows)(history, is_finished)
            &&& items_taken(history) == received
            &&& items_sent(history) == sent
        }
}

/// The same for every worker.
pub open spec fn operators_can_send<I, O>(
    definitions: Seq<OperatorDefinition<I, O>>,
    received: Seq<Seq<I>>,
    sent: Seq<Seq<O>>,
    is_finished: bool,
) -> bool {
    &&& received.len() == sent.len() == definitions.len()
    &&& forall|w: int|
        0 <= w < sent.len() ==> #[trigger] operator_can_send(
            definitions[w],
            received[w],
            sent[w],
            is_finished,
        )
}

/// What the operator of each worker has to send.
pub open spec fn definitions_of<I, O, UF: UnaryFactory<I, O>>(unaries: Seq<UF>) -> Seq<
    OperatorDefinition<I, O>,
> {
    unaries.map_values(|unary: UF| unary.definition())
}

/// Adds an operator. The one that `unaries[w]` builds runs on worker `w`, and takes what the
/// channels bring to that worker.
pub assume_specification<
    O: Send + 'static,
    OF: OperatorFactory<O> + Send + 'static,
    O2: Send + 'static,
    UF: UnaryFactory<O, O2>,
    C: ChannelFactory<O>,
>[ OperatorSpec::<O, OF>::chain::<O2, UF, C> ](
    chain: OperatorSpec<O, OF>,
    channels: Vec<C>,
    unaries: Vec<UF>,
) -> (next: OperatorSpec<O2, UnaryOperatorFactory<O, O2, UF, C, OF>>)
    requires
        is_proved::<O, O2, UF::Unary>(),
        channels.are_connected(),
        channels.len() == chain.worker_count(),
        unaries.len() == chain.worker_count(),
        forall|w: int| 0 <= w < unaries.len() ==> (#[trigger] unaries[w]).can_build(),
        forall|sent: Seq<Seq<O>>, w: int, i: int|
            sent.len() == chain.worker_count() && chain.can_send(sent, false) && 0 <= w < sent.len()
                && 0 <= i < sent[w].len() ==> channels.can_carry(#[trigger] sent[w][i]),
        forall|sent: Seq<Seq<O>>, received: Seq<Seq<O>>, w: int, i: int|
            sent.len() == chain.worker_count() && chain.can_send(sent, false)
                && #[trigger] channels.can_deliver(sent, received, false)
                && 0 <= w < received.len() && 0 <= i < received[w].len() ==> (
            unaries[w].definition().accepts)(received[w].take(i), #[trigger] received[w][i]),
    ensures
        next.worker_count() == chain.worker_count(),
        forall|next_sent: Seq<Seq<O2>>, is_finished: bool| #[trigger]
            next.can_send(next_sent, is_finished) ==> exists|
                sent: Seq<Seq<O>>,
                received: Seq<Seq<O>>,
            |
                {
                    &&& sent.len() == chain.worker_count()
                    &&& #[trigger] chain.can_send(sent, is_finished)
                    &&& #[trigger] channels.can_deliver(sent, received, is_finished)
                    &&& operators_can_send(
                        definitions_of(unaries@),
                        received,
                        next_sent,
                        is_finished,
                    )
                },
;

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(UF)]
pub struct ExSingleWorkerUnaryFactory<UF>(SingleWorkerUnaryFactory<UF>);

/// Whether an operator on `worker` can have sent `sent`, once the items of all `lists` came there.
/// The other workers send nothing.
pub open spec fn one_worker_can_send<I, O>(
    definition: OperatorDefinition<I, O>,
    worker: int,
    lists: Seq<Seq<I>>,
    sent: Seq<Seq<O>>,
    is_finished: bool,
) -> bool {
    &&& 0 <= worker < sent.len()
    &&& exists|received: Seq<I>, sources: Seq<int>|
        {
            &&& #[trigger] is_merged_from(received, lists, sources, is_finished)
            &&& operator_can_send(definition, received, sent[worker], is_finished)
        }
    &&& forall|other: int|
        0 <= other < sent.len() && other != worker ==> (#[trigger] sent[other]).len() == 0
}

/// Adds an operator that only runs on `worker`, and takes the items of all workers.
pub assume_specification<
    O: Send + 'static,
    OF: OperatorFactory<O> + Send + 'static,
    O2: Send + 'static,
    UF: UnaryFactory<O, O2>,
>[ OperatorSpec::<O, OF>::chain_on_single_worker::<O2, UF> ](
    chain: OperatorSpec<O, OF>,
    worker: usize,
    unary: UF,
) -> (next: OperatorSpec<
    O2,
    UnaryOperatorFactory<O, O2, SingleWorkerUnaryFactory<UF>, SingleWorkerMpscFactory<O>, OF>,
>)
    requires
        is_proved::<O, O2, UF::Unary>(),
        worker < chain.worker_count(),
        unary.can_build(),
        forall|sent: Seq<Seq<O>>, received: Seq<O>, sources: Seq<int>, i: int|
            {
                &&& sent.len() == chain.worker_count()
                &&& chain.can_send(sent, false)
                &&& #[trigger] is_merged_from(received, sent, sources, false)
                &&& 0 <= i < received.len()
            } ==> (unary.definition().accepts)(received.take(i), #[trigger] received[i]),
    ensures
        next.worker_count() == chain.worker_count(),
        forall|next_sent: Seq<Seq<O2>>, is_finished: bool| #[trigger]
            next.can_send(next_sent, is_finished) ==> exists|sent: Seq<Seq<O>>|
                {
                    &&& sent.len() == next_sent.len() == chain.worker_count()
                    &&& #[trigger] chain.can_send(sent, is_finished)
                    &&& one_worker_can_send(
                        unary.definition(),
                        worker as int,
                        sent,
                        next_sent,
                        is_finished,
                    )
                },
;

} // verus!
