//! A chain of operators that run on several workers, and what pivot promises about
//! running one.
//!
//! Every worker runs its own instance of each operator. Items only change worker in
//! the channels between two operators. What the workers have done is one list per
//! worker: `sent[w]` is all that worker `w` sent, in order, and `received[w]` all
//! that it received.
//!
//! None of the functions here has a proof: what they `ensure` is what dispatch
//! does. If an operator fails, so does the query, and nothing it sent counts.

#[cfg(verus_only)]
use crate::pipeline::batch::Batch;
#[cfg(not(verus_only))]
use crate::pipeline::run_on_dispatch::{CreateOperator, ReturningChannel, RunOperatorFactory};
use crate::pipeline::verified_operator::{OperatorDefinition, VerifiedOperator};
#[cfg(verus_only)]
use crate::pipeline::verified_operator::{Taken, items_sent, items_taken};
#[cfg(verus_only)]
use arrow_array::RecordBatch;
#[cfg(not(verus_only))]
use dispatch::{
    Built, ChannelFactory, OperatorFactory, OperatorSpec, StealableChannelFactory, stealable_fifo,
};
#[cfg(verus_only)]
use planner::types::Type;
#[cfg(verus_only)]
use std::marker::PhantomData;
use vstd::prelude::*;

verus! {

/// An item that says which worker it has to go to.
pub trait ReturnsToWorker: Sized {
    spec fn worker(&self) -> int;

    fn worker_id(&self) -> (worker: usize)
        ensures
            worker == self.worker(),
    ;
}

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
pub open spec fn arrives_at_its_worker<T: ReturnsToWorker>(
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

/// Which channels of dispatch are between two operators. It is part of the type of the
/// channels, so that receiving from them is a direct call.
pub trait ChannelKind<T> {
    #[cfg(not(verus_only))]
    type Factory: ChannelFactory<T> + 'static;
}

/// A worker with nothing to do takes items that wait on another one.
pub struct StealableFifo {}

impl<T: Send + 'static> ChannelKind<T> for StealableFifo {
    #[cfg(not(verus_only))]
    type Factory = StealableChannelFactory<T>;
}

/// Each item goes to the worker it names.
pub struct ReturnToWorker {}

impl<T: ReturnsToWorker + Send + 'static> ChannelKind<T> for ReturnToWorker {
    #[cfg(not(verus_only))]
    type Factory = ReturningChannel<T>;
}

/// The channels between two operators, one per worker.
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
#[verifier::reject_recursive_types(Kind)]
pub struct Channels<T, Kind: ChannelKind<T>> {
    #[cfg(verus_only)]
    phantom: PhantomData<(T, Kind)>,
    #[cfg(not(verus_only))]
    pub(crate) by_worker: Vec<Kind::Factory>,
}

impl<T, Kind: ChannelKind<T>> Channels<T, Kind> {
    pub uninterp spec fn worker_count(&self) -> nat;

    /// Whether the channels can be given `item`.
    pub uninterp spec fn can_carry(&self, item: T) -> bool;

    /// Whether the workers can have received `received` once they sent `sent`.
    pub uninterp spec fn can_deliver(
        &self,
        sent: Seq<Seq<T>>,
        received: Seq<Seq<T>>,
        is_finished: bool,
    ) -> bool;
}

/// Creates the instance of an operator one worker runs, on that worker.
#[verifier::external_body]
#[verifier::reject_recursive_types(U)]
pub struct VerifiedOperatorFactory<U> {
    #[cfg(verus_only)]
    phantom: PhantomData<U>,
    #[cfg(not(verus_only))]
    pub(crate) create: CreateOperator<U>,
}

impl<U: 'static> VerifiedOperatorFactory<U> {
    /// Whether `operator` can be what this creates.
    pub uninterp spec fn can_create(&self, operator: U) -> bool;

    /// Whether this creates an operator that does what `definition` says.
    pub open spec fn creates<I, O, D: OperatorDefinition<I, O>>(&self, definition: D) -> bool where
        U: VerifiedOperator<I, O, D>,
     {
        forall|operator: U| #[trigger]
            self.can_create(operator) ==> {
                &&& operator.invariant()
                &&& operator.definition() == definition
                &&& operator.history() == Seq::<Taken<I, O>>::empty()
            }
    }

    /// Moves `operator` to the worker that runs it.
    #[verifier::external_body]
    pub fn from_operator(operator: U) -> (factory: VerifiedOperatorFactory<U>) where U: Send
        ensures
            forall|created: U| #[trigger] factory.can_create(created) ==> created == operator,
    {
        trusted_body!(VerifiedOperatorFactory {
            create: Box::new(move |_| Built { inner: operator, evictor: None }),
        })
    }

    /// Creates an operator on its worker, where it can get memory of the ring.
    #[verifier::external_body]
    pub fn create_on_worker<F: FnOnce() -> U + Send + 'static>(create: F) -> (factory:
        VerifiedOperatorFactory<U>)
        requires
            create.requires(()),
        ensures
            forall|created: U| #[trigger]
                factory.can_create(created) ==> create.ensures((), created),
    {
        trusted_body!(VerifiedOperatorFactory {
            create: Box::new(move |_| Built {
                inner: create(),
                evictor: None,
            }),
        })
    }

    /// Creates what `wrap` returns for the operator this creates.
    #[verifier::external_body]
    pub fn wrap<Outer: 'static, F: FnOnce(U) -> Outer + Send + 'static>(self, wrap: F) -> (wrapped:
        VerifiedOperatorFactory<Outer>)
        requires
            forall|operator: U| #[trigger] self.can_create(operator) ==> wrap.requires((operator,)),
        ensures
            forall|outer: Outer| #[trigger]
                wrapped.can_create(outer) ==> exists|operator: U|
                    #[trigger] self.can_create(operator) && wrap.ensures((operator,), outer),
    {
        trusted_body!({
            let create = self.create;
            VerifiedOperatorFactory {
                create: Box::new(move |context| {
                    let Built { inner, evictor } = create(context);
                    Built { inner: wrap(inner), evictor }
                }),
            }
        })
    }
}

/// Whether one worker's operator can have sent `sent` once it received `received`.
pub open spec fn operator_can_send<I, O, D: OperatorDefinition<I, O>>(
    definition: D,
    received: Seq<I>,
    sent: Seq<O>,
    is_finished: bool,
) -> bool {
    exists|history: Seq<Taken<I, O>>|
        {
            &&& #[trigger] definition.allows(history, is_finished)
            &&& items_taken(history) == received
            &&& items_sent(history) == sent
        }
}

/// The same for every worker.
pub open spec fn operators_can_send<I, O, D: OperatorDefinition<I, O>>(
    definitions: Seq<D>,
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

/// The last operator of a chain, on every worker, with all operators before it.
#[verifier::external_body]
#[verifier::reject_recursive_types(O)]
pub struct Chain<O> {
    #[cfg(verus_only)]
    phantom: PhantomData<O>,
    #[cfg(not(verus_only))]
    pub(crate) spec: OperatorSpec<O, Box<dyn OperatorFactory<O>>>,
}

/// Whether the columns of all batches in `sent` have `types`.
pub open spec fn have_types(sent: Seq<Seq<RecordBatch>>, types: Seq<Type>) -> bool {
    forall|w: int, i: int|
        0 <= w < sent.len() && 0 <= i < sent[w].len() ==> (#[trigger] sent[w][i]).column_types()
            == types
}

/// Whether the columns of all batches that `chain` sends have `types`.
pub open spec fn sends_types(
    chain: Chain<RecordBatch>,
    types: Seq<Type>,
) -> bool {
    forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
        chain.can_send(sent, is_finished) ==> have_types(sent, types)
}

impl<O: Send + 'static> Chain<O> {
    pub uninterp spec fn worker_count(&self) -> nat;

    /// Whether the workers can have sent `sent`: by the end when `is_finished`, and
    /// otherwise at any moment.
    pub uninterp spec fn can_send(&self, sent: Seq<Seq<O>>, is_finished: bool) -> bool;

    #[verifier::external_body]
    pub fn count_workers(&self) -> (worker_count: usize)
        ensures
            worker_count == self.worker_count(),
    {
        trusted_body!(self.spec.dispatcher().worker_count())
    }

    /// Channels to the next operator, as [`StealableFifo`] says.
    #[verifier::external_body]
    pub fn stealable_fifo(&self) -> (channels: Channels<O, StealableFifo>)
        ensures
            channels.worker_count() == self.worker_count(),
            forall|item: O| channels.can_carry(item),
            forall|sent: Seq<Seq<O>>, received: Seq<Seq<O>>, is_finished: bool| #[trigger]
                channels.can_deliver(sent, received, is_finished) ==> arrives_at_any_worker(
                    sent,
                    received,
                    is_finished,
                ),
    {
        trusted_body!(Channels {
            by_worker: stealable_fifo(self.spec.dispatcher().topology()).into_iter().collect(),
        })
    }

    /// Channels to the next operator, as [`ReturnToWorker`] says.
    #[verifier::external_body]
    pub fn return_to_worker(&self) -> (channels: Channels<O, ReturnToWorker>) where O: ReturnsToWorker
        ensures
            channels.worker_count() == self.worker_count(),
            forall|item: O|
                0 <= item.worker() < self.worker_count() ==> #[trigger] channels.can_carry(item),
            forall|sent: Seq<Seq<O>>, received: Seq<Seq<O>>, is_finished: bool| #[trigger]
                channels.can_deliver(sent, received, is_finished) ==> arrives_at_its_worker(
                    sent,
                    received,
                    is_finished,
                ),
    {
        trusted_body!(Channels {
            by_worker: ReturningChannel::create_for_workers(self.spec.dispatcher().worker_count()),
        })
    }

    /// The items of both chains, which run at the same time. Any worker can send any item,
    /// and the items of one chain can come before, between and after those of the other.
    #[verifier::external_body]
    pub fn union_all(self, other: Chain<O>) -> (both: Chain<O>)
        requires
            self.worker_count() == other.worker_count(),
        ensures
            both.worker_count() == self.worker_count(),
            forall|sent: Seq<Seq<O>>, is_finished: bool| #[trigger]
                both.can_send(sent, is_finished) ==> exists|
                    first: Seq<Seq<O>>,
                    second: Seq<Seq<O>>,
                |
                    {
                        &&& first.len() == second.len() == self.worker_count()
                        &&& #[trigger] self.can_send(first, is_finished)
                        &&& #[trigger] other.can_send(second, is_finished)
                        &&& are_items_of_both(first, second, sent, is_finished)
                    },
    {
        trusted_body!(Chain::from_spec(self.spec.union_all([other.spec])))
    }

    /// Adds an operator. The one `factories[w]` creates runs on worker `w`, and takes
    /// what `channels` bring to that worker.
    #[verifier::external_body]
    pub fn chain<
        Next: Send + 'static,
        Kind: ChannelKind<O>,
        D: OperatorDefinition<O, Next> + 'static,
        U: VerifiedOperator<O, Next, D> + 'static,
    >(
        self,
        channels: Channels<O, Kind>,
        factories: Vec<VerifiedOperatorFactory<U>>,
        definitions: Ghost<Seq<D>>,
    ) -> (chain: Chain<Next>)
        requires
            channels.worker_count() == self.worker_count(),
            factories.len() == self.worker_count(),
            definitions@.len() == self.worker_count(),
            forall|w: int|
                0 <= w < factories.len() ==> (#[trigger] factories[w]).creates(definitions@[w]),
            forall|sent: Seq<Seq<O>>, w: int, i: int|
                sent.len() == self.worker_count() && self.can_send(sent, false) && 0 <= w < sent.len() && 0 <= i < sent[w].len()
                    ==> channels.can_carry(#[trigger] sent[w][i]),
            forall|sent: Seq<Seq<O>>, received: Seq<Seq<O>>, w: int, i: int|
                sent.len() == self.worker_count() && self.can_send(sent, false) && #[trigger] channels.can_deliver(sent, received, false)
                    && 0 <= w < received.len() && 0 <= i < received[w].len()
                    ==> definitions@[w].accepts(received[w].take(i), #[trigger] received[w][i]),
        ensures
            chain.worker_count() == self.worker_count(),
            forall|next: Seq<Seq<Next>>, is_finished: bool| #[trigger]
                chain.can_send(next, is_finished) ==> exists|
                    sent: Seq<Seq<O>>,
                    received: Seq<Seq<O>>,
                |
                    {
                        &&& sent.len() == self.worker_count()
                        &&& #[trigger] self.can_send(sent, is_finished)
                        &&& #[trigger] channels.can_deliver(sent, received, is_finished)
                        &&& operators_can_send(definitions@, received, next, is_finished)
                    },
    {
        trusted_body!({
            let operators = factories.into_iter().map(RunOperatorFactory::new).collect();
            Chain::from_spec(self.spec.chain(channels.by_worker, operators))
        })
    }
}

} // verus!
