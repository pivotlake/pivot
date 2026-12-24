//! Two wrappers that carry info past a step that does not know about it, for any
//! step.
//!
//! [`AddInfo`] puts the same info on everything a step sends. [`KeepInfo`] takes
//! the info off each item and puts it on what the step sends for that item.

use crate::step::{
    AddsInfo, KeepsInfo, OperatorIO, Sender, Step, StepDefinition, StepError, Taken, WithInfo,
};
#[cfg(verus_only)]
use crate::step::{
    all_have_info, continue_history, is_continued, sent_between, with_info, without_info,
};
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

    fn send(&mut self, item: O) -> Result<(), StepError> {
        let info = self.info;
        let ghost before = self.sender.sent();
        let ghost plain = self.plain@;
        self.sender.send(WithInfo { info, item })?;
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
        Ok(())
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

/// What a step has done, with `info` on everything it sent.
spec fn put_info<Info, I, O>(info: Info, history: Seq<Taken<I, O>>) -> Seq<
    Taken<I, WithInfo<Info, O>>,
> {
    history.map_values(
        |taken: Taken<I, O>| Taken { item: taken.item, sent: with_info(info, taken.sent) },
    )
}

proof fn putting_info_can_be_undone<Info, I, O>(info: Info, history: Seq<Taken<I, O>>)
    ensures
        put_info(info, history).map_values(
            |taken: Taken<I, WithInfo<Info, O>>|
                Taken { item: taken.item, sent: without_info(taken.sent) },
        ) == history,
{
    let undone = put_info(info, history).map_values(
        |taken: Taken<I, WithInfo<Info, O>>|
            Taken { item: taken.item, sent: without_info(taken.sent) },
    );
    assert forall|i: int| 0 <= i < history.len() implies #[trigger] undone[i] == history[i] by {
        assert(without_info(with_info(info, history[i].sent)) =~= history[i].sent);
    }
    assert(undone =~= history);
}

proof fn info_is_put_on_what_is_sent_next<Info, I, O>(
    info: Info,
    history: Seq<Taken<I, O>>,
    sent: Seq<O>,
)
    ensures
        put_info(info, continue_history(history, sent)) == continue_history(
            put_info(info, history),
            with_info(info, sent),
        ),
{
    if history.len() > 0 {
        assert(with_info(info, history.last().sent + sent) =~= with_info(info, history.last().sent)
            + with_info(info, sent));
    }
    assert(put_info(info, continue_history(history, sent)) =~= continue_history(
        put_info(info, history),
        with_info(info, sent),
    ));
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
            step.history() == Seq::<Taken<I, O>>::empty(),
        ensures
            Step::<I, WithInfo<Info, O>, AddsInfo<Info, D>>::invariant(&wrapped),
            Step::<I, WithInfo<Info, O>, AddsInfo<Info, D>>::definition(&wrapped) == (AddsInfo {
                info,
                definition: step.definition(),
            }),
            Step::<I, WithInfo<Info, O>, AddsInfo<Info, D>>::history(&wrapped) == Seq::<
                Taken<I, WithInfo<Info, O>>,
            >::empty(),
    {
        let wrapped = AddInfo { step, info };
        proof {
            assert(put_info(info, step.history()) =~= Seq::empty());
        }
        wrapped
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

    closed spec fn history(&self) -> Seq<Taken<I, WithInfo<Info, O>>> {
        put_info(self.info, self.step.history())
    }

    closed spec fn is_ready(&self) -> bool {
        self.step.is_ready()
    }

    proof fn sends_what_is_defined(&self) {
        self.step.sends_what_is_defined();
        putting_info_can_be_undone(self.info, self.step.history());
    }

    fn ready_for_more_work(&mut self) -> bool {
        self.step.ready_for_more_work()
    }

    fn consume<S: Sender<WithInfo<Info, O>>>(
        &mut self,
        item: I,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<(), StepError> {
        let ghost history = self.step.history();
        let mut info_sender = InfoSender::new(self.info, sender);
        self.step.consume(item, &mut info_sender, io)?;
        proof {
            let plain = info_sender.sent();
            arrives_with_info(self.info, info_sender.sent_before@, plain);
            assert(put_info(self.info, history.push(Taken { item, sent: plain })) =~= put_info(
                self.info,
                history,
            ).push(Taken { item, sent: with_info(self.info, plain) }));
        }
        Ok(())
    }

    fn run<S: Sender<WithInfo<Info, O>>>(
        &mut self,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<bool, StepError> {
        let ghost history = self.step.history();
        let mut info_sender = InfoSender::new(self.info, sender);
        let did_work = self.step.run(&mut info_sender, io)?;
        proof {
            arrives_with_info(self.info, info_sender.sent_before@, info_sender.sent());
            info_is_put_on_what_is_sent_next(self.info, history, info_sender.sent());
        }
        Ok(did_work)
    }

    fn finish<S: Sender<WithInfo<Info, O>>>(&mut self, sender: &mut S) -> Result<bool, StepError> {
        let ghost history = self.step.history();
        let mut info_sender = InfoSender::new(self.info, sender);
        let is_done = self.step.finish(&mut info_sender)?;
        proof {
            arrives_with_info(self.info, info_sender.sent_before@, info_sender.sent());
            info_is_put_on_what_is_sent_next(self.info, history, info_sender.sent());
            putting_info_can_be_undone(self.info, self.step.history());
        }
        Ok(is_done)
    }
}

type HistoryWithInfo<Info, I, O> = Seq<Taken<WithInfo<Info, I>, WithInfo<Info, O>>>;

/// What a step that does not see the info of `history` has done.
spec fn hide_info<Info, I, O>(history: HistoryWithInfo<Info, I, O>) -> Seq<
    Taken<I, O>,
> {
    history.map_values(
        |taken: Taken<WithInfo<Info, I>, WithInfo<Info, O>>|
            Taken { item: taken.item.item, sent: without_info(taken.sent) },
    )
}

/// Takes the info off each item and puts it on what `step` sends until the next.
pub struct KeepInfo<Info, I, O, U> {
    step: U,
    /// The info of the item taken in last.
    info: Option<Info>,
    history: Ghost<HistoryWithInfo<Info, I, O>>,
}

impl<Info: Copy, I, O, U> KeepInfo<Info, I, O, U> {
    pub fn wrap<D: StepDefinition<I, O>>(step: U) -> (wrapped: Self) where U: Step<I, O, D>
        requires
            step.invariant(),
            step.history() == Seq::<Taken<I, O>>::empty(),
        ensures
            Step::<WithInfo<Info, I>, WithInfo<Info, O>, KeepsInfo<D>>::invariant(&wrapped),
            Step::<WithInfo<Info, I>, WithInfo<Info, O>, KeepsInfo<D>>::definition(&wrapped)
                == (KeepsInfo { definition: step.definition() }),
            Step::<WithInfo<Info, I>, WithInfo<Info, O>, KeepsInfo<D>>::history(&wrapped)
                == Seq::<Taken<WithInfo<Info, I>, WithInfo<Info, O>>>::empty(),
    {
        let wrapped = KeepInfo { step, info: None, history: Ghost(Seq::empty()) };
        proof {
            assert(hide_info(wrapped.history@) =~= step.history());
        }
        wrapped
    }

    /// Notes what the step sent since it took in the last item.
    proof fn continue_with_info(
        history: HistoryWithInfo<Info, I, O>,
        info: Info,
        sent: Seq<O>,
    )
        requires
            history.len() > 0,
            history.last().item.info == info,
            forall|i: int|
                0 <= i < history.len() ==> all_have_info(
                    (#[trigger] history[i]).sent,
                    history[i].item.info,
                ),
        ensures
            ({
                let after = continue_history(history, with_info(info, sent));
                &&& hide_info(after) == continue_history(hide_info(history), sent)
                &&& after.last().item.info == info
                &&& forall|i: int|
                    0 <= i < after.len() ==> all_have_info(
                        (#[trigger] after[i]).sent,
                        after[i].item.info,
                    )
            }),
    {
        let after = continue_history(history, with_info(info, sent));
        assert(without_info(history.last().sent + with_info(info, sent)) =~= without_info(
            history.last().sent,
        ) + sent);
        assert(hide_info(after) =~= continue_history(hide_info(history), sent));
        assert forall|i: int| 0 <= i < after.len() implies all_have_info(
            (#[trigger] after[i]).sent,
            after[i].item.info,
        ) by {
            if i < history.len() - 1 {
                assert(after[i] == history[i]);
            } else {
                assert(all_have_info(history[i].sent, info));
            }
        }
    }
}

impl<Info: Copy, I, O, D: StepDefinition<I, O>, U: Step<I, O, D>> Step<
    WithInfo<Info, I>,
    WithInfo<Info, O>,
    KeepsInfo<D>,
> for KeepInfo<Info, I, O, U> {
    closed spec fn definition(&self) -> KeepsInfo<D> {
        KeepsInfo { definition: self.step.definition() }
    }

    closed spec fn invariant(&self) -> bool {
        let history = self.history@;
        &&& self.step.invariant()
        &&& self.step.history() == hide_info(history)
        &&& forall|i: int|
            0 <= i < history.len() ==> all_have_info(
                (#[trigger] history[i]).sent,
                history[i].item.info,
            )
        &&& match self.info {
            Some(info) => history.len() > 0 && history.last().item.info == info,
            None => history.len() == 0,
        }
    }

    closed spec fn history(&self) -> HistoryWithInfo<Info, I, O> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        self.step.is_ready()
    }

    proof fn sends_what_is_defined(&self) {
        self.step.sends_what_is_defined();
    }

    fn ready_for_more_work(&mut self) -> bool {
        self.step.ready_for_more_work()
    }

    fn consume<S: Sender<WithInfo<Info, O>>>(
        &mut self,
        item: WithInfo<Info, I>,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<(), StepError> {
        let ghost earlier = self.history@;
        let ghost whole = item;
        let WithInfo { info, item } = item;
        self.info = Some(info);
        let mut info_sender = InfoSender::new(info, sender);
        self.step.consume(item, &mut info_sender, io)?;
        proof {
            let plain = info_sender.sent();
            arrives_with_info(info, info_sender.sent_before@, plain);
            let taken = Taken { item: whole, sent: with_info(info, plain) };
            self.history@ = earlier.push(taken);
            assert(without_info(taken.sent) =~= plain);
            assert(hide_info(self.history@) =~= hide_info(earlier).push(
                Taken { item, sent: plain },
            ));
            assert forall|i: int| 0 <= i < self.history@.len() implies all_have_info(
                (#[trigger] self.history@[i]).sent,
                self.history@[i].item.info,
            ) by {
                if i < earlier.len() {
                    assert(self.history@[i] == earlier[i]);
                }
            }
        }
        Ok(())
    }

    fn run<S: Sender<WithInfo<Info, O>>>(
        &mut self,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<bool, StepError> {
        // Before the first item there is nothing to go on with.
        let Some(info) = self.info else {
            proof {
                assert(self.history@ =~= Seq::empty());
            }
            return Ok(false);
        };
        let ghost earlier = self.history@;
        let mut info_sender = InfoSender::new(info, sender);
        let did_work = self.step.run(&mut info_sender, io)?;
        proof {
            let plain = info_sender.sent();
            arrives_with_info(info, info_sender.sent_before@, plain);
            Self::continue_with_info(earlier, info, plain);
            self.history@ = continue_history(earlier, with_info(info, plain));
        }
        Ok(did_work)
    }

    fn finish<S: Sender<WithInfo<Info, O>>>(&mut self, sender: &mut S) -> Result<bool, StepError> {
        let Some(info) = self.info else {
            proof {
                self.step.sends_what_is_defined();
                assert(self.history@ =~= Seq::empty());
            }
            return Ok(true);
        };
        let ghost earlier = self.history@;
        let mut info_sender = InfoSender::new(info, sender);
        let is_done = self.step.finish(&mut info_sender)?;
        proof {
            let plain = info_sender.sent();
            arrives_with_info(info, info_sender.sent_before@, plain);
            Self::continue_with_info(earlier, info, plain);
            self.history@ = continue_history(earlier, with_info(info, plain));
        }
        Ok(is_done)
    }
}

} // verus!
