//! What dispatch promises about the channels between two operators.
//!
//! `sent[w]` is all that worker `w` sent, in order, and `received[w]` all that it received.

use dispatch::{
    ChannelFactory, FanInChannelFactory, NodeIdOutput, NodeWorkQueueChannelFactory, Receiver,
    ReturnToWorkerMpscFactory, RootChannelFactory, Sender, SharedWorkQueueChannelFactory,
    SingleWorkerMpscFactory, StealableChannelFactory, Topology, WorkerIdOutput,
};
#[cfg(verus_only)]
use dispatch::{
    fan_in, node_work_queue, return_to_worker_mpsc, shared_work_queue,
    shared_work_queue_waking_io_waiters, stealable, stealable_fifo, to_single_worker_mpsc,
};
use vstd::prelude::*;

verus! {

/// Which workers run on which memory node of the machine: the first `workers_per_node` on the
/// first node, and so on.
#[verifier::external_type_specification]
pub struct ExTopology(Topology);

pub open spec fn workers_in(topology: Topology) -> nat {
    (topology.workers_per_node * topology.node_count) as nat
}

pub open spec fn node_of_worker(topology: Topology, worker: int) -> int {
    worker / topology.workers_per_node as int
}

pub assume_specification[ Topology::node_of_worker ](topology: &Topology, worker: usize) -> (node:
    usize)
    requires
        topology.workers_per_node > 0,
    ensures
        node == node_of_worker(*topology, worker as int),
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

/// Each item arrives once, at any worker of the node it names.
pub open spec fn arrives_at_its_node<T: NodeIdOutput>(
    sent: Seq<Seq<T>>,
    received: Seq<Seq<T>>,
    topology: Topology,
    is_finished: bool,
) -> bool {
    &&& arrives_at_any_worker(sent, received, is_finished)
    &&& forall|w: int, i: int|
        0 <= w < received.len() && 0 <= i < received[w].len() ==> (
        #[trigger] received[w][i]).node() == node_of_worker(topology, w)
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

/// An item that says which memory node it is on.
#[verifier::external_trait_specification]
#[verifier::external_trait_extension(NodeIdOutputSpec via NodeIdOutputSpecImpl)]
pub trait ExNodeIdOutput {
    type ExternalTraitSpecificationFor: NodeIdOutput;

    spec fn node(&self) -> int;

    fn node_id(&self) -> (node: usize)
        ensures
            node == self.node(),
    ;
}

#[verifier::external_trait_specification]
pub trait ExReceiver<I> {
    type ExternalTraitSpecificationFor: Receiver<I>;
}

/// One worker's end of the channels between two operators.
/// Where the first operator of a chain gets its items.
#[verifier::external_trait_specification]
pub trait ExRootChannelFactory<T>: Send {
    type ExternalTraitSpecificationFor: RootChannelFactory<T>;

    type Receiver: Receiver<T> + 'static;
}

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

/// Whether `channels` bring each item to `worker`, once.
pub open spec fn reach_one_worker<T, C: Channels<T>>(channels: C, worker: int) -> bool {
    &&& channels.are_connected()
    &&& forall|item: T| #[trigger] channels.can_carry(item)
    &&& forall|sent: Seq<Seq<T>>, received: Seq<Seq<T>>, is_finished: bool| #[trigger]
        channels.can_deliver(sent, received, is_finished) ==> arrives_at_one_worker(
            sent,
            received,
            worker,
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

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExSingleWorkerMpscFactory<T>(SingleWorkerMpscFactory<T>);

pub assume_specification<T: 'static + Send>[ to_single_worker_mpsc::<T> ](
    count: usize,
    target: usize,
) -> (channels: Vec<SingleWorkerMpscFactory<T>>)
    requires
        target < count,
    ensures
        channels.len() == count,
        reach_one_worker::<T, _>(channels, target as int),
;

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExFanInChannelFactory<T>(FanInChannelFactory<T>);

pub assume_specification<T: Send + 'static>[ fan_in::<T> ](
    count: usize,
    target: usize,
) -> (channels: Vec<FanInChannelFactory<T>>)
    requires
        target < count,
    ensures
        channels.len() == count,
        reach_one_worker::<T, _>(channels, target as int),
;

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExSharedWorkQueueChannelFactory<T: Send>(SharedWorkQueueChannelFactory<T>);

/// One queue for all workers, for few items that each take long.
pub assume_specification<T: Send>[ shared_work_queue::<T> ](worker_count: usize) -> (channels: Vec<
    SharedWorkQueueChannelFactory<T>,
>)
    ensures
        channels.len() == worker_count,
        reach_any_worker::<T, _>(channels),
;

pub assume_specification<T: Send>[ shared_work_queue_waking_io_waiters::<T> ](
    worker_count: usize,
) -> (channels: Vec<SharedWorkQueueChannelFactory<T>>)
    ensures
        channels.len() == worker_count,
        reach_any_worker::<T, _>(channels),
;

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExNodeWorkQueueChannelFactory<T: NodeIdOutput + Send>(NodeWorkQueueChannelFactory<T>);

/// One queue for the workers of each memory node.
pub assume_specification<T: NodeIdOutput + Send>[ node_work_queue::<T> ](
    topology: Topology,
) -> (channels: Vec<NodeWorkQueueChannelFactory<T>>)
    ensures
        channels.len() == workers_in(topology),
        channels.are_connected(),
        forall|item: T|
            0 <= item.node() < topology.node_count ==> #[trigger] channels.can_carry(item),
        forall|sent: Seq<Seq<T>>, received: Seq<Seq<T>>, is_finished: bool| #[trigger]
            channels.can_deliver(sent, received, is_finished) ==> arrives_at_its_node(
                sent,
                received,
                topology,
                is_finished,
            ),
;

} // verus!
