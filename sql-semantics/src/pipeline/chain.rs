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
use crate::pipeline::operator::{
    OperatorDefinition, Taken, UnaryFactorySpec, is_proved, items_sent, items_taken,
};
#[cfg(verus_only)]
use arrow_array::RecordBatch;
use dispatch::{
    ChannelFactory, DataFlowDispatcher, OperatorFactory, OperatorSpec, Receiver,
    ReturnToWorkerMpscFactory, Sender, StealableChannelFactory, Topology, UnaryFactory,
    UnaryOperatorFactory, WorkerIdOutput,
};
#[cfg(verus_only)]
use dispatch::{return_to_worker_mpsc, stealable, stealable_fifo};
#[cfg(verus_only)]
use planner::types::Type;
use vstd::prelude::*;

verus! {

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExDataFlowDispatcher(DataFlowDispatcher);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExTopology(Topology);

/// How many workers run a chain.
pub uninterp spec fn worker_count(dispatcher: DataFlowDispatcher) -> nat;

pub uninterp spec fn workers_in(topology: Topology) -> nat;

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
;

/// Each item arrives once, at any worker.
pub open spec fn arrives_at_any_worker<T>(
    sent: Seq<Seq<T>>,
    received: Seq<Seq<T>>,
    is_finished: bool,
) -> bool {
    let all_sent = sent.flatten_alt().to_multiset();
    let all_received = received.flatten_alt().to_multiset();
    &&& received.len() == sent.len()
    &&& all_received.subset_of(all_sent)
    &&& is_finished ==> all_received == all_sent
}

/// Each item arrives once, at the worker it names.
pub open spec fn arrives_at_its_worker<T: WorkerIdOutput>(
    sent: Seq<Seq<T>>,
    received: Seq<Seq<T>>,
    is_finished: bool,
) -> bool {
    &&& received.len() == sent.len()
    &&& forall|w: int|
        0 <= w < received.len() ==> {
            let sent_to_it = sent.flatten_alt().to_multiset().filter(
                |item: T| item.worker() == w,
            );
            let received_by_it = (#[trigger] received[w]).to_multiset();
            &&& received_by_it.subset_of(sent_to_it)
            &&& is_finished ==> received_by_it == sent_to_it
        }
}

/// Each item arrives once, at `worker`. What one worker sent stays in its order.
pub open spec fn arrives_at_one_worker<T>(
    sent: Seq<Seq<T>>,
    received: Seq<Seq<T>>,
    worker: int,
    is_finished: bool,
) -> bool {
    &&& received.len() == sent.len()
    &&& 0 <= worker < received.len()
    &&& exists|senders: Seq<int>| #[trigger]
        is_merged_from(received[worker], sent, senders, is_finished)
    &&& forall|other: int|
        0 <= other < received.len() && other != worker ==> (#[trigger] received[other]).len() == 0
}

/// Whether `merged` starts with the first items of all `lists`, those of each list in their order,
/// and has all of them once it `is_finished`. Item `i` is from the list `sources[i]`.
pub open spec fn is_merged_from<T>(
    merged: Seq<T>,
    lists: Seq<Seq<T>>,
    sources: Seq<int>,
    is_finished: bool,
) -> bool {
    &&& sources.len() == merged.len()
    &&& forall|i: int| 0 <= i < sources.len() ==> 0 <= #[trigger] sources[i] < lists.len()
    &&& forall|l: int|
        0 <= l < lists.len() ==> {
            let own = items_from(merged, sources, l);
            &&& own.is_prefix_of(#[trigger] lists[l])
            &&& is_finished ==> own == lists[l]
        }
}

/// The items of `merged` that are from list `l`.
pub open spec fn items_from<T>(merged: Seq<T>, sources: Seq<int>, l: int) -> Seq<T>
    decreases merged.len(),
{
    if merged.len() == 0 {
        Seq::empty()
    } else {
        let earlier = items_from(merged.drop_last(), sources, l);
        if sources[merged.len() - 1] == l {
            earlier.push(merged.last())
        } else {
            earlier
        }
    }
}

/// An item that says which worker it has to go to.
#[verifier::external_trait_specification]
#[verifier::external_trait_extension(WorkerIdOutputSpec via WorkerIdOutputSpecImpl)]
pub trait ExWorkerIdOutput: 'static {
    type ExternalTraitSpecificationFor: WorkerIdOutput;

    spec fn worker(&self) -> int;

    fn worker_id(&self) -> (worker: usize)
        ensures
            worker == self.worker(),
    ;
}

#[verifier::external_trait_specification]
pub trait ExReceiver<I> {
    type ExternalTraitSpecificationFor: Receiver<I>;
}

/// One worker's end of the channels between two operators.
#[verifier::external_trait_specification]
pub trait ExChannelFactory<T>: Send {
    type ExternalTraitSpecificationFor: ChannelFactory<T>;

    type Sender: Sender<T> + 'static;

    type Receiver: Receiver<T> + 'static;
}

/// What proofs know about the channels between two operators. There is one end for each worker.
pub trait Channels<T> {
    /// Whether these are the ends of the same channels. Ends that were created apart are not.
    spec fn are_connected(&self) -> bool;

    /// Whether the channels can be given `item`.
    spec fn can_carry(&self, item: T) -> bool;

    /// Whether the workers can have received `received` once they sent `sent`.
    spec fn can_deliver(
        &self,
        sent: Seq<Seq<T>>,
        received: Seq<Seq<T>>,
        is_finished: bool,
    ) -> bool;
}

impl<T, C: ChannelFactory<T>> Channels<T> for Vec<C> {
    uninterp spec fn are_connected(&self) -> bool;

    uninterp spec fn can_carry(&self, item: T) -> bool;

    uninterp spec fn can_deliver(
        &self,
        sent: Seq<Seq<T>>,
        received: Seq<Seq<T>>,
        is_finished: bool,
    ) -> bool;
}

/// Whether `channels` bring each item to any worker, once.
pub open spec fn reach_any_worker<T, C: Channels<T>>(channels: C) -> bool {
    &&& channels.are_connected()
    &&& forall|item: T| #[trigger] channels.can_carry(item)
    &&& forall|sent: Seq<Seq<T>>, received: Seq<Seq<T>>, is_finished: bool| #[trigger]
        channels.can_deliver(sent, received, is_finished) ==> arrives_at_any_worker(
            sent,
            received,
            is_finished,
        )
}

/// Whether `channels` bring each item to the worker it names, once.
pub open spec fn reach_named_worker<T: WorkerIdOutput, C: Channels<T>>(
    channels: C,
    worker_count: int,
) -> bool {
    &&& channels.are_connected()
    &&& forall|item: T|
        0 <= item.worker() < worker_count ==> #[trigger] channels.can_carry(item)
    &&& forall|sent: Seq<Seq<T>>, received: Seq<Seq<T>>, is_finished: bool| #[trigger]
        channels.can_deliver(sent, received, is_finished) ==> arrives_at_its_worker(
            sent,
            received,
            is_finished,
        )
}

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExStealableChannelFactory<T: Send>(StealableChannelFactory<T>);

pub assume_specification<T: Send>[ stealable::<T> ](topology: Topology) -> (channels: Vec<
    StealableChannelFactory<T>,
>)
    ensures
        channels.len() == workers_in(topology),
        reach_any_worker::<T, _>(channels),
;

pub assume_specification<T: Send>[ stealable_fifo::<T> ](topology: Topology) -> (channels: Vec<
    StealableChannelFactory<T>,
>)
    ensures
        channels.len() == workers_in(topology),
        reach_any_worker::<T, _>(channels),
;

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExReturnToWorkerMpscFactory<T>(ReturnToWorkerMpscFactory<T>);

pub assume_specification<T: 'static + Send + WorkerIdOutput>[ return_to_worker_mpsc::<T> ](
    count: usize,
) -> (channels: Vec<ReturnToWorkerMpscFactory<T>>)
    ensures
        channels.len() == count,
        reach_named_worker::<T, _>(channels, count as int),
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

/// Each item of `first` and `second` is once in `sent`.
pub open spec fn are_items_of_both<T>(
    first: Seq<Seq<T>>,
    second: Seq<Seq<T>>,
    sent: Seq<Seq<T>>,
    is_finished: bool,
) -> bool {
    let both = (first.flatten_alt() + second.flatten_alt()).to_multiset();
    let all_sent = sent.flatten_alt().to_multiset();
    &&& all_sent.subset_of(both)
    &&& is_finished ==> all_sent == both
}

/// The items of both chains, which run at the same time. Any worker can send any item, and the
/// items of one chain can come before, between and after those of the other.
#[verifier::external_body]
pub fn union_all<O: Send + 'static>(first: BoxedChain<O>, second: BoxedChain<O>) -> (both:
    BoxedChain<O>)
    requires
        first.worker_count() == second.worker_count(),
    ensures
        both.worker_count() == first.worker_count(),
        forall|sent: Seq<Seq<O>>, is_finished: bool| #[trigger]
            both.can_send(sent, is_finished) ==> exists|
                first_sent: Seq<Seq<O>>,
                second_sent: Seq<Seq<O>>,
            |
                {
                    &&& first_sent.len() == second_sent.len() == first.worker_count()
                    &&& #[trigger] first.can_send(first_sent, is_finished)
                    &&& #[trigger] second.can_send(second_sent, is_finished)
                    &&& are_items_of_both(first_sent, second_sent, sent, is_finished)
                },
{
    first.union_all([second]).boxed()
}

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

} // verus!
