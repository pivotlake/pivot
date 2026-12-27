//! The interface of an operator of a pipeline.
//!
//! An operator takes items in and sends items on, like the page decoder or a map. Its
//! [`OperatorDefinition`] is about its whole history: the items it took in, each with
//! what it sent from then until it took in the next. Nothing is sent before the
//! first item.
//!
//! The proof is about what is sent, not about getting there: an operator could wait
//! forever or fail, but not send anything wrong.

use crate::pipeline::batch::Batch;
use crate::pipeline::column_type::ColumnType;
use crate::sql::value::Row;
#[cfg(not(verus_only))]
pub use dispatch::{OperatorIO, UnaryError as OperatorError};
#[cfg(verus_only)]
use std::marker::PhantomData;
use vstd::prelude::*;

verus! {

/// Why an operator failed. The query it is part of then fails and returns nothing.
#[cfg(verus_only)]
#[verifier::external_body]
pub struct OperatorError {
    phantom: PhantomData<()>,
}

/// What an operator does its reads and writes through.
#[cfg(verus_only)]
#[verifier::external_body]
pub struct OperatorIO {
    phantom: PhantomData<()>,
}

/// The error of an operator that got something it cannot go on with.
#[verifier::external_body]
pub fn create_error(message: &'static str) -> OperatorError {
    trusted_body!(OperatorError::Operator(message.into()))
}

/// Where an operator sends its items.
pub trait Sender<O>: Sized {
    /// Says which sender this is.
    type Identity;

    /// Everything sent so far. Only proofs use it.
    spec fn sent(&self) -> Seq<O>;

    /// Sending never changes this, so an operator returns the sender it was given.
    #[verifier::prophetic]
    spec fn identity(&self) -> Self::Identity;

    fn send(&mut self, item: O) -> (result: Result<(), OperatorError>)
        ensures
            result is Ok ==> {
                &&& final(self).sent() == old(self).sent().push(item)
                &&& final(self).identity() == old(self).identity()
            },
    ;
}

/// An item an operator took in, and what it sent from then until it took the next.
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

/// What an operator has to send.
pub trait OperatorDefinition<I, O>: Sized {
    /// Whether `item` can come after the items `earlier`.
    spec fn accepts(&self, earlier: Seq<I>, item: I) -> bool;

    /// Whether `history` is right: all of it when `is_finished`, and otherwise what
    /// happened so far.
    spec fn allows(&self, history: Seq<Taken<I, O>>, is_finished: bool) -> bool;
}

/// What was sent between two moments.
pub open spec fn sent_between<O>(before: Seq<O>, after: Seq<O>) -> Seq<O> {
    after.skip(before.len() as int)
}

/// The history after an operator sent `sent` without taking a new item in.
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

/// Whether an operator that did not take a new item in went from `before` to `after`.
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

/// An operator that sends nothing leaves the history as it is.
pub proof fn nothing_was_sent<I, O>(history: Seq<Taken<I, O>>, sent: Seq<O>)
    ensures
        continue_history(history, sent_between(sent, sent)) == history,
{
    if history.len() > 0 {
        assert(history.last().sent + sent_between(sent, sent) =~= history.last().sent);
        assert(continue_history(history, sent_between(sent, sent)) =~= history);
    }
}

pub trait VerifiedOperator<I, O, D: OperatorDefinition<I, O>>: Sized {
    spec fn definition(&self) -> D;

    /// What is always true between two calls.
    spec fn invariant(&self) -> bool;

    spec fn history(&self) -> Seq<Taken<I, O>>;

    /// Whether the operator can take the next item.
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
    ) -> (result: Result<(), OperatorError>)
        requires
            old(self).invariant(),
            old(self).is_ready(),
            old(self).definition().accepts(items_taken(old(self).history()), item),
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

    /// Called when the operator gets no new item, to go on with those it has. Returns
    /// whether there was something to do.
    fn run<S: Sender<O>>(
        &mut self,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> (result: Result<bool, OperatorError>)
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
    fn finish<S: Sender<O>>(&mut self, sender: &mut S) -> (result: Result<bool, OperatorError>)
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

impl<I, O> OperatorDefinition<I, O> for MapsEach<I, O> {
    open spec fn accepts(&self, earlier: Seq<I>, item: I) -> bool {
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

/// Sends the rows `rows_of` an item in order, in any number of batches. Their columns have the
/// types `types_of` it.
#[verifier::reject_recursive_types(I)]
pub ghost struct SendsRows<I> {
    pub domain: spec_fn(I) -> bool,
    pub rows_of: spec_fn(I) -> Seq<Row>,
    pub types_of: spec_fn(I) -> Seq<ColumnType>,
}

pub open spec fn all_rows<B: Batch>(batches: Seq<B>) -> Seq<Row> {
    batches.map_values(|batch: B| batch.rows()).flatten_alt()
}

impl<I, B: Batch> OperatorDefinition<I, B> for SendsRows<I> {
    open spec fn accepts(&self, earlier: Seq<I>, item: I) -> bool {
        (self.domain)(item)
    }

    open spec fn allows(&self, history: Seq<Taken<I, B>>, is_finished: bool) -> bool {
        forall|i: int|
            0 <= i < history.len() ==> {
                let Taken { item, sent } = #[trigger] history[i];
                &&& forall|j: int|
                    0 <= j < sent.len() ==> (#[trigger] sent[j]).column_types() == (self.types_of)(
                        item,
                    )
                &&& {
                    ||| all_rows(sent) == (self.rows_of)(item)
                    ||| all_rows(sent).is_prefix_of((self.rows_of)(item)) && i == history.len() - 1
                        && !is_finished
                }
            }
    }
}

} // verus!
