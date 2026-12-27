//! Collects what an operator sends, for an operator that uses another one. All of this is proved.

#[cfg(verus_only)]
use crate::pipeline::operator;
#[cfg(verus_only)]
use crate::pipeline::operator::sent_between;
use dispatch::{ChannelError, Sender};
use vstd::prelude::*;

verus! {

/// A sender that keeps the items. The operator that uses another one gives it this in place of
/// its own sender, and then sends on what it finds here.
pub struct CollectedItems<O> {
    pub items: Vec<O>,
}

/// All that a sender has which starts without items was sent since.
pub proof fn all_was_collected<O>(items: Seq<O>)
    ensures
        sent_between(Seq::<O>::empty(), items) == items,
{
    assert(sent_between(Seq::<O>::empty(), items) =~= items);
}

#[cfg(verus_only)]
impl<O> operator::SenderSpecImpl<O> for CollectedItems<O> {
    open spec fn sent(&self) -> Seq<O> {
        self.items@
    }
}

impl<O> Sender<O> for CollectedItems<O> {
    fn send(&mut self, item: O) -> Result<(), ChannelError> {
        self.items.push(item);
        Ok(())
    }
}

} // verus!
