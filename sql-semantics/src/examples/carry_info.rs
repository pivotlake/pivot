//! A wrapper that puts the same info on everything an operator sends, for any operator.

use crate::pipeline::verified_operator::{
    OperatorDefinition, OperatorError, OperatorIO, Sender, VerifiedOperator,
};
#[cfg(verus_only)]
use crate::pipeline::verified_operator::{
    Taken, continue_history, is_continued, items_taken, sent_between,
};
use vstd::prelude::*;

verus! {

/// An item with something the wrapped operators do not know about, such as the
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

/// Sends what `definition` says, each with `info`.
pub ghost struct AddInfoDefinition<Info, D> {
    pub info: Info,
    pub definition: D,
}

impl<Info, I, O, D: OperatorDefinition<I, O>> OperatorDefinition<I, WithInfo<Info, O>> for AddInfoDefinition<
    Info,
    D,
> {
    open spec fn accepts(&self, earlier: Seq<I>, item: I) -> bool {
        self.definition.accepts(earlier, item)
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

    fn send(&mut self, item: O) -> Result<(), OperatorError> {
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

/// What an operator sent through an [`InfoSender`] arrived with the info on it.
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

/// What an operator has done, with `info` on everything it sent.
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

/// Puts `info` on everything `operator` sends.
pub struct AddInfo<Info, U> {
    operator: U,
    info: Info,
}

impl<Info: Copy, U> AddInfo<Info, U> {
    pub fn wrap<I, O, D: OperatorDefinition<I, O>>(operator: U, info: Info) -> (wrapped: Self) where
        U: VerifiedOperator<I, O, D>,

        requires
            operator.invariant(),
            operator.history() == Seq::<Taken<I, O>>::empty(),
        ensures
            VerifiedOperator::<I, WithInfo<Info, O>, AddInfoDefinition<Info, D>>::invariant(&wrapped),
            VerifiedOperator::<I, WithInfo<Info, O>, AddInfoDefinition<Info, D>>::definition(&wrapped) == (AddInfoDefinition {
                info,
                definition: operator.definition(),
            }),
            VerifiedOperator::<I, WithInfo<Info, O>, AddInfoDefinition<Info, D>>::history(&wrapped) == Seq::<
                Taken<I, WithInfo<Info, O>>,
            >::empty(),
    {
        let wrapped = AddInfo { operator, info };
        proof {
            assert(put_info(info, operator.history()) =~= Seq::empty());
        }
        wrapped
    }
}

impl<Info: Copy, I, O, D: OperatorDefinition<I, O>, U: VerifiedOperator<I, O, D>> VerifiedOperator<
    I,
    WithInfo<Info, O>,
    AddInfoDefinition<Info, D>,
> for AddInfo<Info, U> {
    closed spec fn definition(&self) -> AddInfoDefinition<Info, D> {
        AddInfoDefinition { info: self.info, definition: self.operator.definition() }
    }

    closed spec fn invariant(&self) -> bool {
        self.operator.invariant()
    }

    closed spec fn history(&self) -> Seq<Taken<I, WithInfo<Info, O>>> {
        put_info(self.info, self.operator.history())
    }

    closed spec fn is_ready(&self) -> bool {
        self.operator.is_ready()
    }

    proof fn sends_what_is_defined(&self) {
        self.operator.sends_what_is_defined();
        putting_info_can_be_undone(self.info, self.operator.history());
    }

    fn ready_for_more_work(&mut self) -> bool {
        self.operator.ready_for_more_work()
    }

    fn consume<S: Sender<WithInfo<Info, O>>>(
        &mut self,
        item: I,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<(), OperatorError> {
        let ghost history = self.operator.history();
        proof {
            assert(items_taken(put_info(self.info, history)) =~= items_taken(history));
        }
        let mut info_sender = InfoSender::new(self.info, sender);
        self.operator.consume(item, &mut info_sender, io)?;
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
    ) -> Result<bool, OperatorError> {
        let ghost history = self.operator.history();
        let mut info_sender = InfoSender::new(self.info, sender);
        let did_work = self.operator.run(&mut info_sender, io)?;
        proof {
            arrives_with_info(self.info, info_sender.sent_before@, info_sender.sent());
            info_is_put_on_what_is_sent_next(self.info, history, info_sender.sent());
        }
        Ok(did_work)
    }

    fn finish<S: Sender<WithInfo<Info, O>>>(&mut self, sender: &mut S) -> Result<bool, OperatorError> {
        let ghost history = self.operator.history();
        let mut info_sender = InfoSender::new(self.info, sender);
        let is_done = self.operator.finish(&mut info_sender)?;
        proof {
            arrives_with_info(self.info, info_sender.sent_before@, info_sender.sent());
            info_is_put_on_what_is_sent_next(self.info, history, info_sender.sent());
            putting_info_can_be_undone(self.info, self.operator.history());
        }
        Ok(is_done)
    }
}

} // verus!
