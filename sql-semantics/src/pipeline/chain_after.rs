//! An operator that needs everything another chain sends before it starts, like a join needs
//! the rows of one table before it can look up those of the other.
//!
//! As in `chain`, what the function here `ensures` is what dispatch does, and not proved.

#[cfg(verus_only)]
use crate::pipeline::chain::operators_can_send;
use crate::pipeline::chain::{Chain, ChannelKind, Channels};
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(not(verus_only))]
use crate::pipeline::start_after::{AllItems, start_after};
#[cfg(verus_only)]
use crate::pipeline::verified_operator::Taken;
use crate::pipeline::verified_operator::{OperatorDefinition, VerifiedOperator};
#[cfg(verus_only)]
use std::marker::PhantomData;
#[cfg(not(verus_only))]
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// Everything that the workers sent at the end of a chain, once it has finished. Every worker
/// can read all of it. The items are in no particular order.
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct AllSent<T> {
    #[cfg(verus_only)]
    phantom: PhantomData<T>,
    #[cfg(not(verus_only))]
    pub(crate) items: Arc<AllItems<T>>,
}

impl<T> View for AllSent<T> {
    type V = Seq<T>;

    uninterp spec fn view(&self) -> Seq<T>;
}

impl<T> AllSent<T> {
    #[verifier::external_body]
    pub fn as_slice(&self) -> (items: &[T])
        ensures
            items@ == self@,
    {
        trusted_body!(self.items.as_slice())
    }
}

/// Whether `items` can be everything that `chain` sent once it has finished.
pub open spec fn can_be_all_sent<T: Send + 'static>(chain: Chain<T>, items: Seq<T>) -> bool {
    exists|sent: Seq<Seq<T>>|
        {
            &&& sent.len() == chain.worker_count()
            &&& #[trigger] chain.can_send(sent, true)
            &&& items.to_multiset() == sent.flatten_alt().to_multiset()
        }
}

/// Whether `create` returns an operator that does what `definition` says, given `all_sent`.
#[verifier::prophetic]
pub open spec fn creates_after<
    T,
    I,
    O,
    D: OperatorDefinition<I, O>,
    U: VerifiedOperator<I, O, D>,
    F: FnOnce(AllSent<T>, SlabAllocator) -> U,
>(create: F, all_sent: AllSent<T>, definition: D) -> bool {
    &&& forall|allocator: SlabAllocator| #[trigger] create.requires((all_sent, allocator))
    &&& forall|allocator: SlabAllocator, operator: U| #[trigger]
        create.ensures((all_sent, allocator), operator) ==> {
            &&& operator.invariant()
            &&& operator.definition() == definition
            &&& operator.history() == Seq::<Taken<I, O>>::empty()
        }
}

impl<O: Send + 'static> Chain<O> {
    /// Adds an operator that starts when `first` has finished. Until then, this chain waits as
    /// well. The operator of worker `w` is the one that `create[w]` returns for everything that
    /// `first` sent, so what it has to do, `definitions`, can depend on that too. It gets some
    /// memory of the ring as well.
    #[verifier::external_body]
    pub fn chain_after<
        T: Send + Sync + 'static,
        Next: Send + 'static,
        Kind: ChannelKind<O>,
        D: OperatorDefinition<O, Next> + 'static,
        U: VerifiedOperator<O, Next, D> + 'static,
        F: FnOnce(AllSent<T>, SlabAllocator) -> U + Send + 'static,
    >(
        self,
        first: Chain<T>,
        channels: Channels<O, Kind>,
        create: Vec<F>,
        definitions: Ghost<spec_fn(Seq<T>) -> Seq<D>>,
    ) -> (chain: Chain<Next>)
        requires
            first.worker_count() == self.worker_count(),
            channels.worker_count() == self.worker_count(),
            create.len() == self.worker_count(),
            forall|items: Seq<T>| #[trigger]
                can_be_all_sent(first, items) ==> definitions@(items).len() == self.worker_count(),
            forall|all_sent: AllSent<T>, w: int|
                can_be_all_sent(first, all_sent@) && 0 <= w < create.len()
                    ==> #[trigger] creates_after(create[w], all_sent, definitions@(all_sent@)[w]),
            forall|sent: Seq<Seq<O>>, w: int, i: int|
                sent.len() == self.worker_count() && self.can_send(sent, false) && 0 <= w
                    < sent.len() && 0 <= i < sent[w].len() ==> channels.can_carry(
                    #[trigger] sent[w][i],
                ),
            forall|items: Seq<T>, sent: Seq<Seq<O>>, received: Seq<Seq<O>>, w: int, i: int|
                #[trigger] can_be_all_sent(first, items) && sent.len() == self.worker_count()
                    && self.can_send(sent, false) && #[trigger] channels.can_deliver(
                    sent,
                    received,
                    false,
                ) && 0 <= w < received.len() && 0 <= i < received[w].len()
                    ==> definitions@(items)[w].accepts(
                    received[w].take(i),
                    #[trigger] received[w][i],
                ),
        ensures
            chain.worker_count() == self.worker_count(),
            forall|next: Seq<Seq<Next>>, is_finished: bool| #[trigger]
                chain.can_send(next, is_finished) ==> {
                    ||| is_before_start(next, is_finished)
                    ||| exists|items: Seq<T>, sent: Seq<Seq<O>>, received: Seq<Seq<O>>|
                        {
                            &&& #[trigger] can_be_all_sent(first, items)
                            &&& sent.len() == self.worker_count()
                            &&& #[trigger] self.can_send(sent, is_finished)
                            &&& #[trigger] channels.can_deliver(sent, received, is_finished)
                            &&& operators_can_send(
                                definitions@(items),
                                received,
                                next,
                                is_finished,
                            )
                        }
                },
    {
        trusted_body!(start_after(self, first, channels, create))
    }
}

/// While an operator waits for another chain, it has sent nothing.
pub open spec fn is_before_start<O>(sent: Seq<Seq<O>>, is_finished: bool) -> bool {
    !is_finished && sent.flatten_alt().len() == 0
}

} // verus!
