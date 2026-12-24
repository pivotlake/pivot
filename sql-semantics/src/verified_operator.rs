//! The interface of an operator whose result is proved.
//!
//! An operator gets items one at a time and sends items on. It can also send
//! requests into an injector, whose answers come back to it as further items. It
//! does not say what a request or an item is: that, and what pivot promises about
//! the answers, is an [`Arrivals`].
//!
//! Pivot runs one instance of an operator per worker. It calls one method of an
//! instance at a time, so an operator is ordinary single-threaded code.

#[cfg(verus_only)]
use crate::step::sent_between;
use crate::step::{Sender, StepError};
use vstd::prelude::*;

verus! {

/// What can still reach an operator, and what pivot promises about it.
///
/// A value of this is the state at one moment. It changes with each request sent
/// into the injector and with each item that arrives.
pub trait Arrivals<Request, Item>: Sized {
    /// Whether the operator may send these requests, in this order.
    spec fn can_request(self, requests: Seq<Request>) -> bool;

    spec fn after_requests(self, requests: Seq<Request>) -> Self;

    /// Whether `item` can be the next to arrive.
    spec fn can_arrive(self, item: Item) -> bool;

    spec fn after_arrival(self, item: Item) -> Self;

    /// Whether nothing can arrive any more.
    spec fn is_over(self) -> bool;
}

/// What one instance of an operator has to do.
pub trait OperatorDefinition<A, O>: Sized {
    /// Whether an instance can be started when `start` is what can reach it.
    spec fn can_start(self, start: A) -> bool;

    /// Whether `sent` is all that an instance started with `start` has to send.
    spec fn is_result(self, start: A, sent: Seq<O>) -> bool;
}

/// An operator proved to do what `D` defines.
///
/// `requires` is what pivot guarantees when it calls a method, and `ensures`
/// what the operator has to prove. `start` and `before` are only for the proof:
/// what could arrive when the instance was started, and before this call.
pub trait VerifiedOperator<
    Request,
    Item,
    O,
    A: Arrivals<Request, Item>,
    D: OperatorDefinition<A, O>,
>: Sized {
    spec fn definition(&self) -> D;

    /// What is always true between two calls. The operator's author picks it. It
    /// has to hold at the start, survive every call, and be enough to prove
    /// [`finish`](Self::finish).
    spec fn invariant(&self, start: A, now: A, sent: Seq<O>) -> bool;

    fn create(definition: D) -> (operator: Self)
        ensures
            operator.definition() == definition,
            forall|start: A| #[trigger]
                definition.can_start(start) ==> operator.invariant(start, start, Seq::empty()),
    ;

    fn consume<I: Sender<Request>, S: Sender<O>>(
        &mut self,
        item: Item,
        injector: &mut I,
        sender: &mut S,
        start: Ghost<A>,
        before: Ghost<A>,
    ) -> (result: Result<(), StepError>)
        requires
            old(self).invariant(start@, before@, old(sender).sent()),
            before@.can_arrive(item),
        ensures
            result is Ok ==> {
                &&& final(self).definition() == old(self).definition()
                &&& final(injector).identity() == old(injector).identity()
                &&& final(sender).identity() == old(sender).identity()
                &&& old(injector).sent().is_prefix_of(final(injector).sent())
                &&& old(sender).sent().is_prefix_of(final(sender).sent())
                &&& ({
                        let arrived = before@.after_arrival(item);
                        let requests = sent_between(old(injector).sent(), final(injector).sent());
                        &&& arrived.can_request(requests)
                        &&& final(self).invariant(
                            start@,
                            arrived.after_requests(requests),
                            final(sender).sent(),
                        )
                })
            },
    ;

    /// Called once, when nothing can arrive any more. Everything has to be sent
    /// when it returns.
    fn finish<S: Sender<O>>(
        &mut self,
        sender: &mut S,
        start: Ghost<A>,
        before: Ghost<A>,
    ) -> (result: Result<(), StepError>)
        requires
            old(self).invariant(start@, before@, old(sender).sent()),
            before@.is_over(),
        ensures
            result is Ok ==> {
                &&& final(sender).identity() == old(sender).identity()
                &&& old(sender).sent().is_prefix_of(final(sender).sent())
                &&& old(self).definition().is_result(start@, final(sender).sent())
            },
    ;
}

} // verus!
