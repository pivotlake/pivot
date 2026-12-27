//! What dispatch's operators promise.
//!
//! An operator implements dispatch's own `Unary`. Its [`OperatorDefinition`] is about its whole
//! history: the items it took in, each with what it sent from then until it took in the next.
//! Nothing is sent before the first item.
//!
//! A method of `Unary` that is not here has no promise yet, and Verus refuses an operator that
//! writes its own.
//!
//! The proof is about what is sent, not about getting there: an operator could wait forever or
//! fail, but not send anything wrong.

#[cfg(verus_only)]
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::sql::value::Row;
#[cfg(verus_only)]
use arrow_array::RecordBatch;
use dispatch::memory::Evict;
use dispatch::{
    Built, ChannelError, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryError, UnaryFactory,
    UnaryResult, WorkStatus,
};
#[cfg(verus_only)]
use planner::types::Type;
use vstd::prelude::*;

verus! {

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExUnaryError(UnaryError);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExChannelError(ChannelError);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExOperatorIO<'a>(OperatorIO<'a>);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExOperatorBuildContext(OperatorBuildContext);

#[verifier::external_type_specification]
pub struct ExWorkStatus(WorkStatus);

#[verifier::external_trait_specification]
pub trait ExEvict {
    type ExternalTraitSpecificationFor: Evict;
}

#[verifier::external_type_specification]
#[verifier::reject_recursive_types(T)]
pub struct ExBuilt<T>(Built<T>);

pub assume_specification<T>[ Built::<T>::new ](operator: T) -> (built: Built<T>)
    ensures
        built.inner == operator,
;

/// The error of an operator that got something it cannot go on with.
#[verifier::external_body]
pub fn create_error(message: &'static str) -> UnaryError {
    UnaryError::Operator(message.into())
}

/// Where an operator sends its items.
#[verifier::external_trait_specification]
#[verifier::external_trait_extension(SenderSpec via SenderSpecImpl)]
pub trait ExSender<O> {
    type ExternalTraitSpecificationFor: Sender<O>;

    /// Everything sent so far. Only proofs use it.
    spec fn sent(&self) -> Seq<O>;

    fn send(&mut self, item: O) -> (result: Result<(), ChannelError>)
        ensures
            result is Ok ==> final(self).sent() == old(self).sent().push(item),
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
#[verifier::reject_recursive_types(I)]
#[verifier::reject_recursive_types(O)]
pub ghost struct OperatorDefinition<I, O> {
    /// Whether an item can come after those before it.
    pub accepts: spec_fn(Seq<I>, I) -> bool,
    /// Whether a history is right: all of it when the operator is finished, and otherwise what
    /// happened so far.
    pub allows: spec_fn(Seq<Taken<I, O>>, bool) -> bool,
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

/// What each method ensures here also has to be true for the one that dispatch writes for every
/// operator, because nobody proves that. `is_proved` has what is only true for some operators.
#[verifier::external_trait_specification]
#[verifier::external_trait_extension(UnarySpec via UnarySpecImpl)]
pub trait ExUnary<I, O> {
    type ExternalTraitSpecificationFor: Unary<I, O>;

    spec fn definition(&self) -> OperatorDefinition<I, O>;

    /// What is always true between two calls.
    spec fn invariant(&self) -> bool;

    spec fn history(&self) -> Seq<Taken<I, O>>;

    /// Whether the operator can take the next item.
    spec fn is_ready(&self) -> bool;

    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        requires
            old(self).invariant(),
        ensures
            final(self).invariant(),
            final(self).definition() == old(self).definition(),
            final(self).history() == old(self).history(),
        default_ensures
            is_ready,
            final(self).is_ready() == old(self).is_ready(),
    ;

    fn consume(
        &mut self,
        object: I,
        sender: &mut dyn Sender<O>,
        io: &mut OperatorIO,
    ) -> (result: UnaryResult<()>)
        requires
            old(self).invariant(),
            old(self).is_ready(),
            (old(self).definition().accepts)(items_taken(old(self).history()), object),
        ensures
            result is Ok ==> {
                &&& final(self).invariant()
                &&& final(self).definition() == old(self).definition()
                &&& old(sender).sent().is_prefix_of(final(sender).sent())
                &&& final(self).history() == old(self).history().push(
                    Taken {
                        item: object,
                        sent: sent_between(old(sender).sent(), final(sender).sent()),
                    },
                )
            },
    ;

    /// Called when the operator gets no new item, to go on with those it has.
    fn run(&mut self, sender: &mut dyn Sender<O>, io: &mut OperatorIO) -> (result: UnaryResult<
        WorkStatus,
    >)
        requires
            old(self).invariant(),
        ensures
            result is Ok ==> {
                &&& final(self).invariant()
                &&& final(self).definition() == old(self).definition()
                &&& is_continued(
                    old(self).history(),
                    final(self).history(),
                    old(sender).sent(),
                    final(sender).sent(),
                )
            },
    ;

    /// Called when no item comes any more, until it returns true.
    fn finish(&mut self, sender: &mut dyn Sender<O>) -> (result: UnaryResult<bool>)
        requires
            old(self).invariant(),
        ensures
            result is Ok ==> {
                &&& final(self).invariant()
                &&& final(self).definition() == old(self).definition()
                &&& is_continued(
                    old(self).history(),
                    final(self).history(),
                    old(sender).sent(),
                    final(sender).sent(),
                )
            },
        default_ensures
            final(self).history() == old(self).history(),
    ;
}

/// Whether operators of type `U` do what their definitions say.
#[verifier::prophetic]
pub open spec fn is_proved<I, O, U: Unary<I, O>>() -> bool {
    &&& forall|operator: U|
        #![trigger operator.definition()]
        operator.invariant() ==> (operator.definition().allows)(operator.history(), false)
    &&& forall|operator: &mut U, is_ready: bool|
        (*operator).invariant() && #[trigger] call_ensures(
            <U as Unary<I, O>>::ready_for_more_work,
            (operator,),
            is_ready,
        ) && is_ready ==> (*final(operator)).is_ready()
    &&& forall|operator: &mut U, sender: &mut dyn Sender<O>, result: UnaryResult<bool>|
        (*operator).invariant() && #[trigger] call_ensures(
            <U as Unary<I, O>>::finish,
            (operator, sender),
            result,
        ) && result == Ok::<bool, UnaryError>(true) ==> ((*final(operator)).definition().allows)(
            (*final(operator)).history(),
            true,
        )
}

/// Whether an operator can have gone from `before` to `after` when `ready_for_more_work` returned
/// `is_ready`. An operator that uses another one ensures this, so that its own proof can use that
/// the other one is proved.
#[verifier::prophetic]
pub open spec fn can_say_ready<I, O, U: Unary<I, O>>(before: U, is_ready: bool, after: U) -> bool {
    exists|operator: &mut U|
        *operator == before && *final(operator) == after && #[trigger] call_ensures(
            <U as Unary<I, O>>::ready_for_more_work,
            (operator,),
            is_ready,
        )
}

/// The same for `finish`.
#[verifier::prophetic]
pub open spec fn can_finish<I, O, U: Unary<I, O>>(
    before: U,
    result: UnaryResult<bool>,
    after: U,
) -> bool {
    exists|operator: &mut U, sender: &mut dyn Sender<O>|
        *operator == before && *final(operator) == after && #[trigger] call_ensures(
            <U as Unary<I, O>>::finish,
            (operator, sender),
            result,
        )
}

/// Creates the operator that one worker runs, on that worker.
#[verifier::external_trait_specification]
#[verifier::external_trait_extension(UnaryFactorySpec via UnaryFactorySpecImpl)]
pub trait ExUnaryFactory<I, O>: Send + 'static {
    type ExternalTraitSpecificationFor: UnaryFactory<I, O>;

    type Unary: Unary<I, O>;

    /// What the operator has to send.
    spec fn definition(&self) -> OperatorDefinition<I, O>;

    #[verifier::prophetic]
    spec fn can_build(&self) -> bool;

    fn build_unary(self, context: &OperatorBuildContext) -> (built: Built<Self::Unary>)
        requires
            self.can_build(),
        ensures
            built.inner.invariant(),
            built.inner.definition() == self.definition(),
            built.inner.history() == Seq::<Taken<I, O>>::empty(),
    ;
}

/// Whether `factory` can build its operator, and that has to send what `definition` says.
#[verifier::prophetic]
pub open spec fn builds<I, O, F: UnaryFactory<I, O>>(
    factory: F,
    definition: OperatorDefinition<I, O>,
) -> bool {
    &&& factory.can_build()
    &&& factory.definition() == definition
}

/// Sends exactly one item for each: `function` of it.
pub open spec fn maps_each<I, O>(
    domain: spec_fn(I) -> bool,
    function: spec_fn(I) -> O,
) -> OperatorDefinition<I, O> {
    OperatorDefinition {
        accepts: |earlier: Seq<I>, item: I| domain(item),
        allows: |history: Seq<Taken<I, O>>, is_finished: bool|
            forall|i: int|
                0 <= i < history.len() ==> {
                    let Taken { item, sent } = #[trigger] history[i];
                    ||| sent == seq![function(item)]
                    ||| sent.len() == 0 && i == history.len() - 1 && !is_finished
                },
    }
}

pub open spec fn all_rows(batches: Seq<RecordBatch>) -> Seq<Row> {
    batches.map_values(|batch: RecordBatch| batch.rows()).flatten_alt()
}

/// Sends the rows `rows_of` an item in order, in any number of batches. Their columns have the
/// types `types_of` it.
pub open spec fn sends_rows<I>(
    domain: spec_fn(I) -> bool,
    rows_of: spec_fn(I) -> Seq<Row>,
    types_of: spec_fn(I) -> Seq<Type>,
) -> OperatorDefinition<I, RecordBatch> {
    OperatorDefinition {
        accepts: |earlier: Seq<I>, item: I| domain(item),
        allows: |history: Seq<Taken<I, RecordBatch>>, is_finished: bool|
            forall|i: int|
                0 <= i < history.len() ==> {
                    let Taken { item, sent } = #[trigger] history[i];
                    &&& forall|j: int|
                        0 <= j < sent.len() ==> (#[trigger] sent[j]).column_types() == types_of(
                            item,
                        )
                    &&& {
                        ||| all_rows(sent) == rows_of(item)
                        ||| all_rows(sent).is_prefix_of(rows_of(item)) && i == history.len() - 1
                            && !is_finished
                    }
                },
    }
}

} // verus!
