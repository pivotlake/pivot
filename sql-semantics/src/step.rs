//! The interface of a pipeline step that finishes one item before the next, and
//! what a wrapper around such a step has to prove.
//!
//! A step takes items in and sends items on, like the page decoder or a map.
//! Pivot promises for each step that has a [`StepDefinition`] that all it sends
//! comes from the item it took in last. A step that combines items, such as a
//! filter that saves up rows until it has a full batch, does not do that and must
//! not be given one.
//!
//! A wrapper takes the info off each item, hands the item to the step, and puts
//! the info on whatever the step sends. The step never sees the info. The wrapper
//! is a step itself, proved against [`KeepsInfo`] or [`AddsInfo`] of the wrapped
//! step's definition, for any step.
//!
//! The proof is about what is sent, not about getting there: a wrapper that never
//! calls the step's `run` could wait forever, but not send anything wrong.

use crate::batch::Batch;
use crate::value::Row;
use vstd::prelude::*;

verus! {

/// Where a step sends its items.
pub trait Sender<O>: Sized {
    /// Says which sender this is.
    type Identity;

    /// Everything sent so far. Only proofs use it.
    spec fn sent(&self) -> Seq<O>;

    /// Sending never changes this, so a step returns the sender it was given.
    #[verifier::prophetic]
    spec fn identity(&self) -> Self::Identity;

    fn send(&mut self, item: O)
        ensures
            final(self).sent() == old(self).sent().push(item),
            final(self).identity() == old(self).identity(),
    ;
}

/// The item a step took in last, and what it has sent since.
pub ghost struct Taken<I, O> {
    pub item: I,
    pub sent: Seq<O>,
}

/// What a step has to send for each item.
pub trait StepDefinition<I, O>: Sized {
    /// Which items the step can be given.
    spec fn accepts(&self, item: I) -> bool;

    /// Whether `sent` is right for `item`: all of it when `is_complete`, and
    /// otherwise the part sent so far.
    spec fn allows(&self, item: I, sent: Seq<O>, is_complete: bool) -> bool;
}

/// What was sent between two moments.
pub open spec fn sent_between<O>(before: Seq<O>, after: Seq<O>) -> Seq<O> {
    after.skip(before.len() as int)
}

/// Whether a step that sent something without taking a new item in went from
/// `before` to `after`.
pub open spec fn is_continued<I, O>(
    before: Option<Taken<I, O>>,
    after: Option<Taken<I, O>>,
    sent_before: Seq<O>,
    sent_after: Seq<O>,
) -> bool {
    &&& sent_before.is_prefix_of(sent_after)
    &&& match before {
        Some(taken) => after == Some(
            Taken { item: taken.item, sent: taken.sent + sent_between(sent_before, sent_after) },
        ),
        None => after is None && sent_after == sent_before,
    }
}

/// A step that finishes one item before it takes the next.
pub trait Step<I, O, D: StepDefinition<I, O>>: Sized {
    spec fn definition(&self) -> D;

    /// What is always true between two calls.
    spec fn invariant(&self) -> bool;

    /// `None` before the first item.
    spec fn current(&self) -> Option<Taken<I, O>>;

    /// Whether the current item is done, so that the step can take the next.
    spec fn is_ready(&self) -> bool;

    proof fn sends_what_is_defined(&self)
        requires
            self.invariant(),
        ensures
            match self.current() {
                Some(taken) => self.definition().allows(taken.item, taken.sent, self.is_ready()),
                None => self.is_ready(),
            },
    ;

    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        requires
            old(self).invariant(),
        ensures
            final(self).invariant(),
            final(self).definition() == old(self).definition(),
            final(self).current() == old(self).current(),
            is_ready == final(self).is_ready(),
    ;

    fn consume<S: Sender<O>>(&mut self, item: I, sender: &mut S)
        requires
            old(self).invariant(),
            old(self).is_ready(),
            old(self).definition().accepts(item),
        ensures
            final(self).invariant(),
            final(self).definition() == old(self).definition(),
            final(sender).identity() == old(sender).identity(),
            old(sender).sent().is_prefix_of(final(sender).sent()),
            final(self).current() == Some(
                Taken { item, sent: sent_between(old(sender).sent(), final(sender).sent()) },
            ),
    ;

    /// Called when the step gets no new item, to go on with the current one.
    /// Returns whether there was something to do.
    fn run<S: Sender<O>>(&mut self, sender: &mut S) -> (did_work: bool)
        requires
            old(self).invariant(),
        ensures
            final(self).invariant(),
            final(self).definition() == old(self).definition(),
            final(sender).identity() == old(sender).identity(),
            is_continued(
                old(self).current(),
                final(self).current(),
                old(sender).sent(),
                final(sender).sent(),
            ),
    ;

    /// Called when no item comes any more, until it returns true.
    fn finish<S: Sender<O>>(&mut self, sender: &mut S) -> (is_done: bool)
        requires
            old(self).invariant(),
        ensures
            final(self).invariant(),
            final(self).definition() == old(self).definition(),
            final(sender).identity() == old(sender).identity(),
            is_continued(
                old(self).current(),
                final(self).current(),
                old(sender).sent(),
                final(sender).sent(),
            ),
            is_done ==> final(self).is_ready(),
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

    open spec fn allows(&self, item: I, sent: Seq<O>, is_complete: bool) -> bool {
        if is_complete {
            sent == seq![(self.function)(item)]
        } else {
            sent.len() == 0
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

    open spec fn allows(&self, item: I, sent: Seq<B>, is_complete: bool) -> bool {
        if is_complete {
            all_rows(sent) == (self.rows_of)(item)
        } else {
            all_rows(sent).is_prefix_of((self.rows_of)(item))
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

/// Sends what `definition` says, each with the info of the item it comes from.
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
        item: WithInfo<Info, I>,
        sent: Seq<WithInfo<Info, O>>,
        is_complete: bool,
    ) -> bool {
        exists|plain: Seq<O>| #[trigger]
            self.definition.allows(item.item, plain, is_complete) && sent == with_info(
                item.info,
                plain,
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

    open spec fn allows(&self, item: I, sent: Seq<WithInfo<Info, O>>, is_complete: bool) -> bool {
        exists|plain: Seq<O>| #[trigger]
            self.definition.allows(item, plain, is_complete) && sent == with_info(self.info, plain)
    }
}

} // verus!
