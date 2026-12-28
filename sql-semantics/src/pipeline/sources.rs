//! What dispatch promises about chains that do not start with a scan: they send items that are
//! known when the chain is created, that an operator without an input makes, or that come from
//! elsewhere while the query runs.

#[cfg(verus_only)]
use crate::pipeline::batch_chain::BatchOrder;
use crate::pipeline::chain::BoxedChain;
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, worker_count};
#[cfg(verus_only)]
use crate::pipeline::operator::{SenderSpec, sent_between};
#[cfg(verus_only)]
use arrow_array::RecordBatch;
use dispatch::{
    Built, ChannelInputFull, ChannelInputSender, DataFlowDispatcher, InjectorSourceFactory,
    Nullary, NullaryError, NullaryFactory, NullaryResult, OperatorIO, RootUnaryOperatorFactory,
    Sender, UnaryError, WorkStatus,
};
#[cfg(verus_only)]
use dispatch::{DefaultUnaryFactory, Forward, OperatorSpec, RecordBatchOperatorSpec, values_input};
use vstd::prelude::*;

verus! {

/// What a loop over `items` gives.
pub uninterp spec fn items_in<T, I>(items: I) -> Seq<T>;

pub broadcast axiom fn an_array_has_its_items<T, const N: usize>(items: [T; N])
    ensures
        #[trigger] items_in::<T, [T; N]>(items) == items@,
;

pub broadcast axiom fn a_vec_has_its_items<T>(items: Vec<T>)
    ensures
        #[trigger] items_in::<T, Vec<T>>(items) == items@,
;

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExInjectorSourceFactory<T>(InjectorSourceFactory<T>);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(I)]
#[verifier::reject_recursive_types(O)]
#[verifier::reject_recursive_types(UF)]
#[verifier::reject_recursive_types(C)]
pub struct ExRootUnaryOperatorFactory<
    I,
    O,
    UF: dispatch::UnaryFactory<I, O>,
    C: dispatch::RootChannelFactory<I>,
>(RootUnaryOperatorFactory<I, O, UF, C>);

/// Sends each of `items` once, from any worker.
pub assume_specification<T: Send + 'static, I: IntoIterator<Item = T>>[ values_input::<T, I> ](
    dispatcher: &DataFlowDispatcher,
    items: I,
) -> (chain: OperatorSpec<
    T,
    RootUnaryOperatorFactory<T, T, DefaultUnaryFactory<Forward<T>>, InjectorSourceFactory<T>>,
>)
    ensures
        chain.worker_count() == worker_count(*dispatcher),
        forall|sent: Seq<Seq<T>>, is_finished: bool| #[trigger]
            chain.can_send(sent, is_finished) ==> {
                let all_sent = sent.flatten_alt().to_multiset();
                &&& sent.len() == worker_count(*dispatcher)
                &&& all_sent.subset_of(items_in::<T, I>(items).to_multiset())
                &&& is_finished ==> all_sent == items_in::<T, I>(items).to_multiset()
            },
;

/// Sends nothing.
pub assume_specification[ RecordBatchOperatorSpec::no_op ](
    dispatcher: &DataFlowDispatcher,
) -> (chain: RecordBatchOperatorSpec)
    ensures
        chain.worker_count() == worker_count(*dispatcher),
        !chain.is_in_order(),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            chain.can_send(sent, is_finished) ==> {
                &&& sent.len() == worker_count(*dispatcher)
                &&& forall|w: int| 0 <= w < sent.len() ==> (#[trigger] sent[w]).len() == 0
            },
;

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExNullaryError(NullaryError);

/// The error of an operator without an input that cannot go on.
#[verifier::external_body]
pub fn create_source_error(error: UnaryError) -> NullaryError {
    NullaryError::Other(Box::new(error))
}

/// What an operator without an input has to send: whether it can have sent some items, by the end
/// or at any moment.
pub type SourceDefinition<O> = spec_fn(Seq<O>, bool) -> bool;

/// Whether an operator that had sent `before` has now sent `after`, if its sender went from
/// `sender_before` to `sender_after`.
pub open spec fn has_sent_more<O>(
    before: Seq<O>,
    after: Seq<O>,
    sender_before: Seq<O>,
    sender_after: Seq<O>,
) -> bool {
    &&& sender_before.is_prefix_of(sender_after)
    &&& after == before + sent_between(sender_before, sender_after)
}

/// An operator that makes items by itself. What the methods ensure here also has to be true for
/// those that dispatch writes for every operator, because nobody proves that.
#[verifier::external_trait_specification]
#[verifier::external_trait_extension(NullarySpec via NullarySpecImpl)]
pub trait ExNullary<O> {
    type ExternalTraitSpecificationFor: Nullary<O>;

    spec fn definition(&self) -> SourceDefinition<O>;

    /// What is always true between two calls.
    spec fn invariant(&self) -> bool;

    /// Everything that it sent so far.
    spec fn sent(&self) -> Seq<O>;

    /// Called again and again, until it has nothing more to do.
    fn run(&mut self, sender: &mut dyn Sender<O>, io: &mut OperatorIO) -> (result: NullaryResult<
        WorkStatus,
    >)
        requires
            old(self).invariant(),
        ensures
            result is Ok ==> {
                &&& final(self).invariant()
                &&& final(self).definition() == old(self).definition()
                &&& has_sent_more(
                    old(self).sent(),
                    final(self).sent(),
                    old(sender).sent(),
                    final(sender).sent(),
                )
            },
    ;

    /// Called until it returns true.
    fn finish(&mut self, sender: &mut dyn Sender<O>) -> (result: NullaryResult<bool>)
        requires
            old(self).invariant(),
        ensures
            result is Ok ==> {
                &&& final(self).invariant()
                &&& final(self).definition() == old(self).definition()
                &&& has_sent_more(
                    old(self).sent(),
                    final(self).sent(),
                    old(sender).sent(),
                    final(sender).sent(),
                )
            },
        default_ensures
            final(self).sent() == old(self).sent(),
    ;
}

/// Whether operators of type `N` do what their definitions say.
#[verifier::prophetic]
pub open spec fn is_proved_source<O, N: Nullary<O>>() -> bool {
    &&& forall|operator: N|
        #![trigger operator.definition()]
        operator.invariant() ==> (operator.definition())(operator.sent(), false)
    &&& forall|operator: &mut N, sender: &mut dyn Sender<O>, result: NullaryResult<bool>|
        (*operator).invariant() && #[trigger] call_ensures(
            <N as Nullary<O>>::finish,
            (operator, sender),
            result,
        ) && result == Ok::<bool, NullaryError>(true) ==> ((*final(operator)).definition())(
            (*final(operator)).sent(),
            true,
        )
}

/// Creates the operator that one worker runs, on that worker.
#[verifier::external_trait_specification]
#[verifier::external_trait_extension(NullaryFactorySpec via NullaryFactorySpecImpl)]
pub trait ExNullaryFactory<O>: Send + 'static {
    type ExternalTraitSpecificationFor: NullaryFactory<O>;

    type Nullary: Nullary<O>;

    /// What the operator has to send.
    spec fn definition(&self) -> SourceDefinition<O>;

    spec fn can_build(&self) -> bool;

    fn build_nullary(self) -> (built: Built<Self::Nullary>)
        requires
            self.can_build(),
        ensures
            built.inner.invariant(),
            built.inner.definition() == self.definition(),
            built.inner.sent() == Seq::<O>::empty(),
    ;
}

/// Starts a chain with the operators that `factories` build, one on each worker.
pub assume_specification<
    NF: NullaryFactory<RecordBatch>,
    I: IntoIterator<Item = NF>,
>[ RecordBatchOperatorSpec::from_nullary::<NF, I> ](
    dispatcher: &DataFlowDispatcher,
    factories: I,
) -> (chain: RecordBatchOperatorSpec)
    requires
        is_proved_source::<RecordBatch, NF::Nullary>(),
        items_in::<NF, I>(factories).len() == worker_count(*dispatcher),
        forall|w: int|
            0 <= w < items_in::<NF, I>(factories).len() ==> (
            #[trigger] items_in::<NF, I>(factories)[w]).can_build(),
    ensures
        chain.worker_count() == worker_count(*dispatcher),
        !chain.is_in_order(),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            chain.can_send(sent, is_finished) ==> {
                &&& sent.len() == worker_count(*dispatcher)
                &&& forall|w: int|
                    0 <= w < sent.len() ==> (items_in::<NF, I>(factories)[w].definition())(
                        #[trigger] sent[w],
                        is_finished,
                    )
            },
;

/// The end of a queue where something outside the chain puts items in.
#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExChannelInputSender<T>(ChannelInputSender<T>);

/// An item that did not fit into the queue.
#[verifier::external_type_specification]
#[verifier::reject_recursive_types(T)]
pub struct ExChannelInputFull<T>(ChannelInputFull<T>);

pub trait ItemRule<T> {
    /// Whether `item` can be sent. The code that creates the queue chooses this.
    spec fn allows(&self, item: T) -> bool;
}

impl<T> ItemRule<T> for ChannelInputSender<T> {
    uninterp spec fn allows(&self, item: T) -> bool;
}

pub assume_specification<T: Send>[ ChannelInputSender::<T>::try_send ](
    sender: &ChannelInputSender<T>,
    item: T,
) -> (result: Result<(), ChannelInputFull<T>>)
    requires
        sender.allows(item),
    ensures
        result matches Err(full) ==> full.0 == item,
;

/// Says that no item comes any more. Dropping the sender does the same.
pub assume_specification<T>[ ChannelInputSender::<T>::close ](sender: &ChannelInputSender<T>);

/// Starts a chain with the items that are put into the returned sender, which has room for
/// `capacity` of them. It calls `on_claim` whenever a worker has taken one.
///
/// Whoever sends proves that the rule allows the item, and whoever gets it can rely on that. The
/// chain does not know how many items there will be. So an item has to say it, if that matters.
#[verifier::external_body]
pub fn create_channel_input<T: Send + 'static, F: Fn() + Send + Sync + 'static>(
    dispatcher: &DataFlowDispatcher,
    capacity: usize,
    on_claim: F,
    allows: Ghost<spec_fn(T) -> bool>,
) -> (result: (ChannelInputSender<T>, BoxedChain<T>))
    requires
        capacity > 0,
        on_claim.requires(()),
    ensures
        forall|item: T| #[trigger] result.0.allows(item) == allows@(item),
        result.1.worker_count() == worker_count(*dispatcher),
        forall|sent: Seq<Seq<T>>, is_finished: bool, w: int, i: int|
            #![trigger result.1.can_send(sent, is_finished), sent[w][i]]
            result.1.can_send(sent, is_finished) && 0 <= w < sent.len() && 0 <= i < sent[w].len()
                ==> allows@(sent[w][i]),
        forall|sent: Seq<Seq<T>>, is_finished: bool| #[trigger]
            result.1.can_send(sent, is_finished) ==> sent.len() == worker_count(*dispatcher),
{
    trusted_body!(
        {
            let (sender, chain) =
                dispatch::channel_input(dispatcher, capacity, Box::new(on_claim));
            (sender, chain.boxed())
        }
    )
}

} // verus!
