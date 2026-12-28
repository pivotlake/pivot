//! An operator that needs everything another chain sends before it starts, like a join needs
//! the rows of one table before it can look up those of the other.
//!
//! As in `chain`, what the function here `ensures` is what dispatch does, and not proved.

use crate::pipeline::chain::BoxedChain;
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, operators_can_send};
#[cfg(verus_only)]
use crate::pipeline::channels::Channels;
use crate::pipeline::operator::OperatorDefinition;
#[cfg(verus_only)]
use crate::pipeline::operator::{Taken, UnarySpec, is_proved};
use crate::pipeline::start_after::{AllItems, start_after};
use dispatch::{ChannelFactory, Unary};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// Everything that the workers sent at the end of a chain, once it has finished. Every worker
/// can read all of it. The items are in no particular order.
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct AllSent<T> {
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
        self.items.as_slice()
    }
}

/// Whether `items` can be everything that `chain` sent once it has finished.
pub open spec fn can_be_all_sent<T, C: Chain<T>>(chain: C, items: Seq<T>) -> bool {
    exists|sent: Seq<Seq<T>>|
        {
            &&& sent.len() == chain.worker_count()
            &&& #[trigger] chain.can_send(sent, true)
            &&& items.to_multiset() == sent.flatten_alt().to_multiset()
        }
}

/// Whether `create` returns an operator that does what `definition` says, given `all_sent`.
#[verifier::prophetic]
pub open spec fn creates_after<T, I, O, U: Unary<I, O>, F: FnOnce(AllSent<T>) -> U>(
    create: F,
    all_sent: AllSent<T>,
    definition: OperatorDefinition<I, O>,
) -> bool {
    &&& create.requires((all_sent,))
    &&& forall|operator: U| #[trigger]
        create.ensures((all_sent,), operator) ==> {
            &&& operator.invariant()
            &&& operator.definition() == definition
            &&& operator.history() == Seq::<Taken<I, O>>::empty()
        }
}

/// What the operators have to do that take in items of type `O`, for each list of items of type
/// `T` that a chain can have sent before they start.
pub type DefinitionsAfter<T, O, Next> = Ghost<spec_fn(Seq<T>) -> Seq<OperatorDefinition<O, Next>>>;

/// Adds an operator to `chain` that starts when `first` has finished. Until then, `chain` waits as
/// well. The operator of worker `w` is the one that `create[w]` returns for everything that
/// `first` sent, so what it has to do, `definitions`, can depend on that too. It is created on
/// its worker, where it can get memory of the ring.
#[verifier::external_body]
pub fn chain_after<
    T: Send + Sync + 'static,
    O: Send + 'static,
    Next: Send + 'static,
    C: ChannelFactory<O> + 'static,
    U: Unary<O, Next> + 'static,
    F: FnOnce(AllSent<T>) -> U + Send + 'static,
>(
    chain: BoxedChain<O>,
    first: BoxedChain<T>,
    channels: Vec<C>,
    create: Vec<F>,
    definitions: DefinitionsAfter<T, O, Next>,
) -> (next: BoxedChain<Next>)
    requires
        is_proved::<O, Next, U>(),
        first.worker_count() == chain.worker_count(),
        channels.are_connected(),
        channels.len() == chain.worker_count(),
        create.len() == chain.worker_count(),
        forall|items: Seq<T>| #[trigger]
            can_be_all_sent(first, items) ==> definitions@(items).len() == chain.worker_count(),
        forall|all_sent: AllSent<T>, w: int|
            can_be_all_sent(first, all_sent@) && 0 <= w < create.len()
                ==> #[trigger] creates_after(create[w], all_sent, definitions@(all_sent@)[w]),
        forall|sent: Seq<Seq<O>>, w: int, i: int|
            sent.len() == chain.worker_count() && chain.can_send(sent, false) && 0 <= w
                < sent.len() && 0 <= i < sent[w].len() ==> channels.can_carry(
                #[trigger] sent[w][i],
            ),
        forall|items: Seq<T>, sent: Seq<Seq<O>>, received: Seq<Seq<O>>, w: int, i: int|
            #[trigger] can_be_all_sent(first, items) && sent.len() == chain.worker_count()
                && chain.can_send(sent, false) && #[trigger] channels.can_deliver(
                sent,
                received,
                false,
            ) && 0 <= w < received.len() && 0 <= i < received[w].len() ==> (
            definitions@(items)[w].accepts)(received[w].take(i), #[trigger] received[w][i]),
    ensures
        next.worker_count() == chain.worker_count(),
        forall|next_sent: Seq<Seq<Next>>, is_finished: bool| #[trigger]
            next.can_send(next_sent, is_finished) ==> {
                ||| is_before_start(next_sent, is_finished)
                ||| exists|items: Seq<T>, sent: Seq<Seq<O>>, received: Seq<Seq<O>>|
                    {
                        &&& #[trigger] can_be_all_sent(first, items)
                        &&& sent.len() == chain.worker_count()
                        &&& #[trigger] chain.can_send(sent, is_finished)
                        &&& #[trigger] channels.can_deliver(sent, received, is_finished)
                        &&& operators_can_send(
                            definitions@(items),
                            received,
                            next_sent,
                            is_finished,
                        )
                    }
            },
{
    start_after(chain, first, channels, create)
}

/// While an operator waits for another chain, it has sent nothing.
pub open spec fn is_before_start<O>(sent: Seq<Seq<O>>, is_finished: bool) -> bool {
    !is_finished && sent.flatten_alt().len() == 0
}

} // verus!
