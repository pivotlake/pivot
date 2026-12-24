//! Two wrappers that carry info past a step that does not know about it, for any
//! step.
//!
//! [`AddInfo`] puts the same info on everything a step sends. [`KeepInfo`] takes
//! the info off each item and puts it on what the step sends for that item.

use crate::step::{AddsInfo, KeepsInfo, Sender, Step, StepDefinition, WithInfo};
#[cfg(verus_only)]
use crate::step::{Taken, is_continued, sent_between, with_info};
use vstd::prelude::*;

verus! {

/// Sends each item on through `sender`, with `info`.
struct InfoSender<'a, Info, O, S: Sender<WithInfo<Info, O>>> {
    info: Info,
    sender: &'a mut S,
    /// What `sender` had sent when this one was created.
    sent_before: Ghost<Seq<WithInfo<Info, O>>>,
    /// What was sent through this one.
    plain: Ghost<Seq<O>>,
}

#[verifier::reject_recursive_types(S)]
ghost struct InfoSenderIdentity<Info, O, S: Sender<WithInfo<Info, O>>> {
    info: Info,
    sent_before: Seq<WithInfo<Info, O>>,
    sender: S::Identity,
    sender_afterwards: S,
    /// Whether everything sent since has the info, and nothing sent before it was
    /// lost.
    all_have_info: bool,
}

impl<'a, Info: Copy, O, S: Sender<WithInfo<Info, O>>> Sender<O> for InfoSender<'a, Info, O, S> {
    type Identity = InfoSenderIdentity<Info, O, S>;

    closed spec fn sent(&self) -> Seq<O> {
        self.plain@
    }

    #[verifier::prophetic]
    closed spec fn identity(&self) -> InfoSenderIdentity<Info, O, S> {
        InfoSenderIdentity {
            info: self.info,
            sent_before: self.sent_before@,
            sender: self.sender.identity(),
            sender_afterwards: *final(self.sender),
            all_have_info: self.sender.sent() == self.sent_before@ + with_info(
                self.info,
                self.sent(),
            ),
        }
    }

    fn send(&mut self, item: O) {
        let info = self.info;
        let ghost before = self.sender.sent();
        let ghost plain = self.plain@;
        self.sender.send(WithInfo { info, item });
        self.plain = Ghost(plain.push(item));
        proof {
            let start = self.sent_before@;
            assert(start + with_info(info, plain.push(item)) =~= (start + with_info(
                info,
                plain,
            )).push(WithInfo { info, item }));
            assert(before == start + with_info(info, plain) || self.sender.sent() != start
                + with_info(info, plain.push(item))) by {
                assert(self.sender.sent().drop_last() =~= before);
                assert((start + with_info(info, plain.push(item))).drop_last() =~= start
                    + with_info(info, plain));
            }
        }
    }
}

impl<'a, Info: Copy, O, S: Sender<WithInfo<Info, O>>> InfoSender<'a, Info, O, S> {
    fn new(info: Info, sender: &'a mut S) -> (created: Self)
        ensures
            created.info == info,
            created.sent_before@ == old(sender).sent(),
            *created.sender == *old(sender),
            *final(created.sender) == *final(sender),
            created.sent() == Seq::<O>::empty(),
            created.identity().all_have_info,
    {
        let ghost sent_before = sender.sent();
        let created = InfoSender {
            info,
            sender,
            sent_before: Ghost(sent_before),
            plain: Ghost(Seq::empty()),
        };
        proof {
            assert(sent_before =~= sent_before + with_info(info, Seq::<O>::empty()));
        }
        created
    }
}

/// What a step sent through an [`InfoSender`] arrived with the info on it.
proof fn arrives_with_info<Info, O>(
    info: Info,
    sent_before: Seq<WithInfo<Info, O>>,
    plain: Seq<O>,
)
    ensures
        sent_between(sent_before, sent_before + with_info(info, plain)) == with_info(info, plain),
        sent_between(Seq::<O>::empty(), plain) == plain,
        sent_before.is_prefix_of(sent_before + with_info(info, plain)),
        plain.len() == 0 ==> sent_before + with_info(info, plain) == sent_before,
        forall|earlier: Seq<O>| #[trigger]
            with_info(info, earlier + plain) == with_info(info, earlier) + with_info(info, plain),
{
    let sent = sent_before + with_info(info, plain);
    assert(sent_between(sent_before, sent) =~= with_info(info, plain));
    assert(sent_between(Seq::<O>::empty(), plain) =~= plain);
    if plain.len() == 0 {
        assert(sent =~= sent_before);
    }
    assert forall|earlier: Seq<O>| #[trigger]
        with_info(info, earlier + plain) == with_info(info, earlier) + with_info(
            info,
            plain,
        ) by {
        assert(with_info(info, earlier + plain) =~= with_info(info, earlier) + with_info(
            info,
            plain,
        ));
    }
}

/// Puts `info` on everything `step` sends.
pub struct AddInfo<Info, U> {
    step: U,
    info: Info,
}

impl<Info: Copy, U> AddInfo<Info, U> {
    pub fn wrap<I, O, D: StepDefinition<I, O>>(step: U, info: Info) -> (wrapped: Self) where
        U: Step<I, O, D>,

        requires
            step.invariant(),
            step.current() is None,
        ensures
            Step::<I, WithInfo<Info, O>, AddsInfo<Info, D>>::invariant(&wrapped),
            Step::<I, WithInfo<Info, O>, AddsInfo<Info, D>>::definition(&wrapped) == (AddsInfo {
                info,
                definition: step.definition(),
            }),
            Step::<I, WithInfo<Info, O>, AddsInfo<Info, D>>::current(&wrapped) is None,
    {
        AddInfo { step, info }
    }
}

impl<Info: Copy, I, O, D: StepDefinition<I, O>, U: Step<I, O, D>> Step<
    I,
    WithInfo<Info, O>,
    AddsInfo<Info, D>,
> for AddInfo<Info, U> {
    closed spec fn definition(&self) -> AddsInfo<Info, D> {
        AddsInfo { info: self.info, definition: self.step.definition() }
    }

    closed spec fn invariant(&self) -> bool {
        self.step.invariant()
    }

    closed spec fn current(&self) -> Option<Taken<I, WithInfo<Info, O>>> {
        match self.step.current() {
            Some(taken) => Some(
                Taken { item: taken.item, sent: with_info(self.info, taken.sent) },
            ),
            None => None,
        }
    }

    closed spec fn is_ready(&self) -> bool {
        self.step.is_ready()
    }

    proof fn sends_what_is_defined(&self) {
        self.step.sends_what_is_defined();
        if let Some(taken) = self.step.current() {
            let definition = AddsInfo { info: self.info, definition: self.step.definition() };
            assert(definition.definition.allows(taken.item, taken.sent, self.step.is_ready()));
            assert(StepDefinition::<I, WithInfo<Info, O>>::allows(
                &definition,
                taken.item,
                with_info(self.info, taken.sent),
                self.step.is_ready(),
            ));
        }
    }

    fn ready_for_more_work(&mut self) -> bool {
        self.step.ready_for_more_work()
    }

    fn consume<S: Sender<WithInfo<Info, O>>>(&mut self, item: I, sender: &mut S) {
        let mut info_sender = InfoSender::new(self.info, sender);
        self.step.consume(item, &mut info_sender);
        proof {
            arrives_with_info(self.info, info_sender.sent_before@, info_sender.sent());
        }
    }

    fn run<S: Sender<WithInfo<Info, O>>>(&mut self, sender: &mut S) -> bool {
        let mut info_sender = InfoSender::new(self.info, sender);
        let did_work = self.step.run(&mut info_sender);
        proof {
            arrives_with_info(self.info, info_sender.sent_before@, info_sender.sent());
        }
        did_work
    }

    fn finish<S: Sender<WithInfo<Info, O>>>(&mut self, sender: &mut S) -> bool {
        let mut info_sender = InfoSender::new(self.info, sender);
        let is_done = self.step.finish(&mut info_sender);
        proof {
            arrives_with_info(self.info, info_sender.sent_before@, info_sender.sent());
        }
        is_done
    }
}

/// What a wrapped step has done, with `info` on it.
spec fn put_info<Info, I, O>(info: Info, taken: Taken<I, O>) -> Taken<
    WithInfo<Info, I>,
    WithInfo<Info, O>,
> {
    Taken { item: WithInfo { info, item: taken.item }, sent: with_info(info, taken.sent) }
}

/// Takes the info off each item and puts it on what `step` sends for it.
pub struct KeepInfo<Info, U> {
    step: U,
    /// The info of the item the step works on.
    info: Option<Info>,
}

impl<Info, U> KeepInfo<Info, U> {
    pub fn wrap<I, O, D: StepDefinition<I, O>>(step: U) -> (wrapped: Self) where
        U: Step<I, O, D>,
        Info: Copy,

        requires
            step.invariant(),
            step.current() is None,
        ensures
            Step::<WithInfo<Info, I>, WithInfo<Info, O>, KeepsInfo<D>>::invariant(&wrapped),
            Step::<WithInfo<Info, I>, WithInfo<Info, O>, KeepsInfo<D>>::definition(&wrapped)
                == (KeepsInfo { definition: step.definition() }),
            Step::<WithInfo<Info, I>, WithInfo<Info, O>, KeepsInfo<D>>::current(&wrapped) is None,
    {
        KeepInfo { step, info: None }
    }
}

impl<Info: Copy, I, O, D: StepDefinition<I, O>, U: Step<I, O, D>> Step<
    WithInfo<Info, I>,
    WithInfo<Info, O>,
    KeepsInfo<D>,
> for KeepInfo<Info, U> {
    closed spec fn definition(&self) -> KeepsInfo<D> {
        KeepsInfo { definition: self.step.definition() }
    }

    closed spec fn invariant(&self) -> bool {
        &&& self.step.invariant()
        &&& self.step.current() is Some ==> self.info is Some
    }

    closed spec fn current(&self) -> Option<Taken<WithInfo<Info, I>, WithInfo<Info, O>>> {
        match self.step.current() {
            Some(taken) => Some(put_info(self.info.unwrap(), taken)),
            None => None,
        }
    }

    closed spec fn is_ready(&self) -> bool {
        self.step.is_ready()
    }

    proof fn sends_what_is_defined(&self) {
        self.step.sends_what_is_defined();
        if let Some(taken) = self.step.current() {
            let wrapped = put_info(self.info.unwrap(), taken);
            let definition = KeepsInfo { definition: self.step.definition() };
            assert(definition.definition.allows(
                wrapped.item.item,
                taken.sent,
                self.step.is_ready(),
            ));
            assert(StepDefinition::<WithInfo<Info, I>, WithInfo<Info, O>>::allows(
                &definition,
                wrapped.item,
                wrapped.sent,
                self.step.is_ready(),
            ));
        }
    }

    fn ready_for_more_work(&mut self) -> bool {
        self.step.ready_for_more_work()
    }

    fn consume<S: Sender<WithInfo<Info, O>>>(
        &mut self,
        item: WithInfo<Info, I>,
        sender: &mut S,
    ) {
        let WithInfo { info, item } = item;
        self.info = Some(info);
        let mut info_sender = InfoSender::new(info, sender);
        self.step.consume(item, &mut info_sender);
        proof {
            arrives_with_info(info, info_sender.sent_before@, info_sender.sent());
        }
    }

    fn run<S: Sender<WithInfo<Info, O>>>(&mut self, sender: &mut S) -> bool {
        // Before the first item there is nothing to go on with.
        let Some(info) = self.info else {
            return false;
        };
        let mut info_sender = InfoSender::new(info, sender);
        let did_work = self.step.run(&mut info_sender);
        proof {
            arrives_with_info(info, info_sender.sent_before@, info_sender.sent());
        }
        did_work
    }

    fn finish<S: Sender<WithInfo<Info, O>>>(&mut self, sender: &mut S) -> bool {
        let Some(info) = self.info else {
            proof {
                self.step.sends_what_is_defined();
            }
            return true;
        };
        let mut info_sender = InfoSender::new(info, sender);
        let is_done = self.step.finish(&mut info_sender);
        proof {
            arrives_with_info(info, info_sender.sent_before@, info_sender.sent());
        }
        is_done
    }
}

} // verus!
