//! A chain of steps that run on several workers, and what pivot promises about
//! running one.
//!
//! Every worker runs its own instance of each step. Items only change worker in
//! the channels between two steps. What the workers have done is one list per
//! worker: `sent[w]` is all that worker `w` sent, in order, and `received[w]` all
//! that it received.
//!
//! None of the functions here has a proof: what they `ensure` is what dispatch
//! does.

use crate::step::{Step, StepDefinition};
#[cfg(verus_only)]
use crate::step::{Taken, items_sent, items_taken};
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

/// The channels between two steps, one per worker.
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct Channels<T> {
    phantom: PhantomData<T>,
}

impl<T> Channels<T> {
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

/// A worker with nothing to do takes items that wait on another one.
#[verifier::external_body]
pub fn stealable<T>(worker_count: usize) -> (channels: Channels<T>)
    ensures
        channels.worker_count() == worker_count,
        forall|item: T| channels.can_carry(item),
        forall|sent: Seq<Seq<T>>, received: Seq<Seq<T>>, is_finished: bool|
            #[trigger] channels.can_deliver(sent, received, is_finished) ==> arrives_at_any_worker(
                sent,
                received,
                is_finished,
            ),
{
    unimplemented!()
}

/// Each item goes to the worker it names.
#[verifier::external_body]
pub fn return_to_worker<T: ReturnsToWorker>(worker_count: usize) -> (channels: Channels<T>)
    ensures
        channels.worker_count() == worker_count,
        forall|item: T|
            0 <= item.worker() < worker_count ==> #[trigger] channels.can_carry(item),
        forall|sent: Seq<Seq<T>>, received: Seq<Seq<T>>, is_finished: bool|
            #[trigger] channels.can_deliver(sent, received, is_finished) ==> arrives_at_its_worker(
                sent,
                received,
                is_finished,
            ),
{
    unimplemented!()
}

/// Creates the instance of a step one worker runs, on that worker.
#[verifier::external_body]
#[verifier::reject_recursive_types(U)]
pub struct StepFactory<U> {
    phantom: PhantomData<U>,
}

impl<U> StepFactory<U> {
    /// Whether `step` can be what this creates.
    pub uninterp spec fn can_create(&self, step: U) -> bool;

    /// Whether this creates a step that does what `definition` says.
    pub open spec fn creates<I, O, D: StepDefinition<I, O>>(&self, definition: D) -> bool where
        U: Step<I, O, D>,
     {
        forall|step: U| #[trigger]
            self.can_create(step) ==> {
                &&& step.invariant()
                &&& step.definition() == definition
                &&& step.history() == Seq::<Taken<I, O>>::empty()
            }
    }

    /// Creates what `wrap` returns for the step this creates.
    #[verifier::external_body]
    pub fn wrap<Outer, F: FnOnce(U) -> Outer>(self, wrap: F) -> (wrapped: StepFactory<Outer>)
        requires
            forall|step: U| #[trigger] self.can_create(step) ==> wrap.requires((step,)),
        ensures
            forall|outer: Outer| #[trigger]
                wrapped.can_create(outer) ==> exists|step: U|
                    #[trigger] self.can_create(step) && wrap.ensures((step,), outer),
    {
        unimplemented!()
    }
}

/// Whether one worker's step can have sent `sent` once it received `received`.
pub open spec fn step_can_send<I, O, D: StepDefinition<I, O>>(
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
pub open spec fn steps_can_send<I, O, D: StepDefinition<I, O>>(
    definitions: Seq<D>,
    received: Seq<Seq<I>>,
    sent: Seq<Seq<O>>,
    is_finished: bool,
) -> bool {
    &&& received.len() == sent.len() == definitions.len()
    &&& forall|w: int|
        0 <= w < sent.len() ==> #[trigger] step_can_send(
            definitions[w],
            received[w],
            sent[w],
            is_finished,
        )
}

/// The last step of a chain, on every worker, with all steps before it.
#[verifier::external_body]
#[verifier::reject_recursive_types(O)]
pub struct Chain<O> {
    phantom: PhantomData<O>,
}

impl<O> Chain<O> {
    pub uninterp spec fn worker_count(&self) -> nat;

    /// Whether the workers can have sent `sent`: by the end when `is_finished`, and
    /// otherwise at any moment.
    pub uninterp spec fn can_send(&self, sent: Seq<Seq<O>>, is_finished: bool) -> bool;

    #[verifier::external_body]
    pub fn count_workers(&self) -> (worker_count: usize)
        ensures
            worker_count == self.worker_count(),
    {
        unimplemented!()
    }

    /// Adds a step. The one `factories[w]` creates runs on worker `w`, and takes
    /// what `channels` bring to that worker.
    #[verifier::external_body]
    pub fn chain<Next, D: StepDefinition<O, Next>, U: Step<O, Next, D>>(
        self,
        channels: Channels<O>,
        factories: Vec<StepFactory<U>>,
        definitions: Ghost<Seq<D>>,
    ) -> (chain: Chain<Next>)
        requires
            channels.worker_count() == self.worker_count(),
            factories.len() == self.worker_count(),
            definitions@.len() == self.worker_count(),
            forall|w: int|
                0 <= w < factories.len() ==> (#[trigger] factories[w]).creates(definitions@[w]),
            forall|sent: Seq<Seq<O>>, w: int, i: int|
                self.can_send(sent, false) && 0 <= w < sent.len() && 0 <= i < sent[w].len()
                    ==> channels.can_carry(#[trigger] sent[w][i]),
            forall|sent: Seq<Seq<O>>, received: Seq<Seq<O>>, w: int, i: int|
                self.can_send(sent, false) && #[trigger] channels.can_deliver(sent, received, false)
                    && 0 <= w < received.len() && 0 <= i < received[w].len()
                    ==> definitions@[w].accepts(#[trigger] received[w][i]),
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
                        &&& steps_can_send(definitions@, received, next, is_finished)
                    },
    {
        unimplemented!()
    }
}

} // verus!
