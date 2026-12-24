//! The interface of a step of a pipeline, and what a wrapper around one has to
//! prove.
//!
//! A step takes items in and sends items on, like the page decoder or a map. Its
//! [`StepDefinition`] is about its whole history: the items it took in, each with
//! what it sent from then until it took in the next. Nothing is sent before the
//! first item.
//!
//! A wrapper carries info past a step that does not know about it. It is a step
//! itself, proved against [`AddsInfo`] or [`KeepsInfo`] of the wrapped step's
//! definition, for any step.
//!
//! The proof is about what is sent, not about getting there: a wrapper that never
//! calls the step's `run` could wait forever, but not send anything wrong.

use crate::batch::Batch;
use crate::value::Row;
#[cfg(not(verus_only))]
pub use dispatch::{OperatorIO, UnaryError as StepError};
#[cfg(verus_only)]
use std::marker::PhantomData;
use vstd::prelude::*;

verus! {

/// Why a step failed. The query it is part of then fails and returns nothing.
#[cfg(verus_only)]
#[verifier::external_body]
pub struct StepError {
    phantom: PhantomData<()>,
}

/// What a step does its reads and writes through.
#[cfg(verus_only)]
#[verifier::external_body]
pub struct OperatorIO {
    phantom: PhantomData<()>,
}

/// Where a step sends its items.
pub trait Sender<O>: Sized {
    /// Says which sender this is.
    type Identity;

    /// Everything sent so far. Only proofs use it.
    spec fn sent(&self) -> Seq<O>;

    /// Sending never changes this, so a step returns the sender it was given.
    #[verifier::prophetic]
    spec fn identity(&self) -> Self::Identity;

    fn send(&mut self, item: O) -> (result: Result<(), StepError>)
        ensures
            result is Ok ==> {
                &&& final(self).sent() == old(self).sent().push(item)
                &&& final(self).identity() == old(self).identity()
            },
    ;
}

/// An item a step took in, and what it sent from then until it took the next.
pub ghost struct Taken<I, O> {
    pub item: I,
    pub sent: Seq<O>,
}

pub open spec fn items_taken<I, O>(history: Seq<Taken<I, O>>) -> Seq<I> {
    history.map_values(|taken: Taken<I, O>| taken.item)
}

pub open spec fn items_sent<I, O>(history: Seq<Taken<I, O>>) -> Seq<O> {
    history.map_values(|taken: Taken<I, O>| taken.sent).flatten_alt()
}

/// What a step has to send.
pub trait StepDefinition<I, O>: Sized {
    /// Which items the step can be given.
    spec fn accepts(&self, item: I) -> bool;

    /// Whether `history` is right: all of it when `is_finished`, and otherwise what
    /// happened so far.
    spec fn allows(&self, history: Seq<Taken<I, O>>, is_finished: bool) -> bool;
}

/// What was sent between two moments.
pub open spec fn sent_between<O>(before: Seq<O>, after: Seq<O>) -> Seq<O> {
    after.skip(before.len() as int)
}

/// The history after a step sent `sent` without taking a new item in.
pub open spec fn continue_history<I, O>(
    history: Seq<Taken<I, O>>,
    sent: Seq<O>,
) -> Seq<Taken<I, O>> {
    if history.len() == 0 {
        history
    } else {
        let last = history.last();
        history.drop_last().push(Taken { item: last.item, sent: last.sent + sent })
    }
}

/// Whether a step that did not take a new item in went from `before` to `after`.
pub open spec fn is_continued<I, O>(
    before: Seq<Taken<I, O>>,
    after: Seq<Taken<I, O>>,
    sent_before: Seq<O>,
    sent_after: Seq<O>,
) -> bool {
    &&& sent_before.is_prefix_of(sent_after)
    &&& after == continue_history(before, sent_between(sent_before, sent_after))
    &&& before.len() == 0 ==> sent_after == sent_before
}

pub trait Step<I, O, D: StepDefinition<I, O>>: Sized {
    spec fn definition(&self) -> D;

    /// What is always true between two calls.
    spec fn invariant(&self) -> bool;

    spec fn history(&self) -> Seq<Taken<I, O>>;

    /// Whether the step can take the next item.
    spec fn is_ready(&self) -> bool;

    proof fn sends_what_is_defined(&self)
        requires
            self.invariant(),
        ensures
            self.definition().allows(self.history(), false),
            self.history().len() == 0 ==> self.is_ready() && self.definition().allows(
                self.history(),
                true,
            ),
    ;

    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        requires
            old(self).invariant(),
        ensures
            final(self).invariant(),
            final(self).definition() == old(self).definition(),
            final(self).history() == old(self).history(),
            is_ready == final(self).is_ready(),
    ;

    fn consume<S: Sender<O>>(
        &mut self,
        item: I,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> (result: Result<(), StepError>)
        requires
            old(self).invariant(),
            old(self).is_ready(),
            old(self).definition().accepts(item),
        ensures
            result is Ok ==> {
                &&& final(self).invariant()
                &&& final(self).definition() == old(self).definition()
                &&& final(sender).identity() == old(sender).identity()
                &&& old(sender).sent().is_prefix_of(final(sender).sent())
                &&& final(self).history() == old(self).history().push(
                    Taken { item, sent: sent_between(old(sender).sent(), final(sender).sent()) },
                )
            },
    ;

    /// Called when the step gets no new item, to go on with those it has. Returns
    /// whether there was something to do.
    fn run<S: Sender<O>>(
        &mut self,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> (result: Result<bool, StepError>)
        requires
            old(self).invariant(),
        ensures
            result is Ok ==> {
                &&& final(self).invariant()
                &&& final(self).definition() == old(self).definition()
                &&& final(sender).identity() == old(sender).identity()
                &&& is_continued(
                    old(self).history(),
                    final(self).history(),
                    old(sender).sent(),
                    final(sender).sent(),
                )
            },
    ;

    /// Called when no item comes any more, until it returns true.
    fn finish<S: Sender<O>>(&mut self, sender: &mut S) -> (result: Result<bool, StepError>)
        requires
            old(self).invariant(),
        ensures
            result is Ok ==> {
                &&& final(self).invariant()
                &&& final(self).definition() == old(self).definition()
                &&& final(sender).identity() == old(sender).identity()
                &&& is_continued(
                    old(self).history(),
                    final(self).history(),
                    old(sender).sent(),
                    final(sender).sent(),
                )
                &&& result->Ok_0 ==> final(self).definition().allows(final(self).history(), true)
            },
    ;
}

/// Sends exactly one item for each: `function` of it.
#[verifier::reject_recursive_types(I)]
pub ghost struct MapsEach<I, O> {
    pub domain: spec_fn(I) -> bool,
    pub function: spec_fn(I) -> O,
}

impl<I, O> StepDefinition<I, O> for MapsEach<I, O> {
    open spec fn accepts(&self, item: I) -> bool {
        (self.domain)(item)
    }

    open spec fn allows(&self, history: Seq<Taken<I, O>>, is_finished: bool) -> bool {
        forall|i: int|
            0 <= i < history.len() ==> {
                let Taken { item, sent } = #[trigger] history[i];
                ||| sent == seq![(self.function)(item)]
                ||| sent.len() == 0 && i == history.len() - 1 && !is_finished
            }
    }
}

/// Sends the rows `rows_of` an item in order, in any number of batches.
#[verifier::reject_recursive_types(I)]
pub ghost struct SendsRows<I> {
    pub domain: spec_fn(I) -> bool,
    pub rows_of: spec_fn(I) -> Seq<Row>,
}

pub open spec fn all_rows<B: Batch>(batches: Seq<B>) -> Seq<Row> {
    batches.map_values(|batch: B| batch.rows()).flatten_alt()
}

impl<I, B: Batch> StepDefinition<I, B> for SendsRows<I> {
    open spec fn accepts(&self, item: I) -> bool {
        (self.domain)(item)
    }

    open spec fn allows(&self, history: Seq<Taken<I, B>>, is_finished: bool) -> bool {
        forall|i: int|
            0 <= i < history.len() ==> {
                let Taken { item, sent } = #[trigger] history[i];
                ||| all_rows(sent) == (self.rows_of)(item)
                ||| all_rows(sent).is_prefix_of((self.rows_of)(item)) && i == history.len() - 1
                    && !is_finished
            }
    }
}

/// An item with something the wrapped steps do not know about, such as the
/// worker that asked for it.
pub struct WithInfo<Info, T> {
    pub info: Info,
    pub item: T,
}

pub open spec fn with_info<Info, T>(info: Info, items: Seq<T>) -> Seq<WithInfo<Info, T>> {
    items.map_values(|item: T| WithInfo { info, item })
}

pub open spec fn without_info<Info, T>(items: Seq<WithInfo<Info, T>>) -> Seq<T> {
    items.map_values(|item: WithInfo<Info, T>| item.item)
}

pub open spec fn all_have_info<Info, T>(items: Seq<WithInfo<Info, T>>, info: Info) -> bool {
    forall|i: int| 0 <= i < items.len() ==> (#[trigger] items[i]).info == info
}

/// Sends what `definition` says, each with the info of the item it was sent after.
pub ghost struct KeepsInfo<D> {
    pub definition: D,
}

impl<Info, I, O, D: StepDefinition<I, O>> StepDefinition<
    WithInfo<Info, I>,
    WithInfo<Info, O>,
> for KeepsInfo<D> {
    open spec fn accepts(&self, item: WithInfo<Info, I>) -> bool {
        self.definition.accepts(item.item)
    }

    open spec fn allows(
        &self,
        history: Seq<Taken<WithInfo<Info, I>, WithInfo<Info, O>>>,
        is_finished: bool,
    ) -> bool {
        &&& self.definition.allows(
            history.map_values(
                |taken: Taken<WithInfo<Info, I>, WithInfo<Info, O>>|
                    Taken { item: taken.item.item, sent: without_info(taken.sent) },
            ),
            is_finished,
        )
        &&& forall|i: int|
            0 <= i < history.len() ==> all_have_info(
                (#[trigger] history[i]).sent,
                history[i].item.info,
            )
    }
}

/// Sends what `definition` says, each with `info`.
pub ghost struct AddsInfo<Info, D> {
    pub info: Info,
    pub definition: D,
}

impl<Info, I, O, D: StepDefinition<I, O>> StepDefinition<I, WithInfo<Info, O>> for AddsInfo<
    Info,
    D,
> {
    open spec fn accepts(&self, item: I) -> bool {
        self.definition.accepts(item)
    }

    open spec fn allows(
        &self,
        history: Seq<Taken<I, WithInfo<Info, O>>>,
        is_finished: bool,
    ) -> bool {
        &&& self.definition.allows(
            history.map_values(
                |taken: Taken<I, WithInfo<Info, O>>|
                    Taken { item: taken.item, sent: without_info(taken.sent) },
            ),
            is_finished,
        )
        &&& forall|i: int|
            0 <= i < history.len() ==> all_have_info((#[trigger] history[i]).sent, self.info)
    }
}

} // verus!
