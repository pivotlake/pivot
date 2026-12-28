//! A wrapper that puts the same info on everything an operator sends, for any operator.

use crate::pipeline::collected_items::CollectedItems;
#[cfg(verus_only)]
use crate::pipeline::collected_items::all_was_collected;
#[cfg(verus_only)]
use crate::pipeline::operator;
#[cfg(verus_only)]
use crate::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnaryFactorySpec, UnarySpec, can_finish, can_say_ready,
    continue_history, is_proved, items_taken, sent_between,
};
use dispatch::{
    Built, ChannelError, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryFactory,
    UnaryResult, WorkStatus,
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
pub open spec fn add_info<Info, I, O>(
    info: Info,
    definition: OperatorDefinition<I, O>,
) -> OperatorDefinition<I, WithInfo<Info, O>> {
    OperatorDefinition {
        accepts: definition.accepts,
        allows: |history: Seq<Taken<I, WithInfo<Info, O>>>, is_finished: bool|
            {
                &&& (definition.allows)(take_info_off(history), is_finished)
                &&& forall|i: int|
                    0 <= i < history.len() ==> all_have_info((#[trigger] history[i]).sent, info)
            },
    }
}

pub open spec fn take_info_off<Info, I, O>(history: Seq<Taken<I, WithInfo<Info, O>>>) -> Seq<
    Taken<I, O>,
> {
    history.map_values(
        |taken: Taken<I, WithInfo<Info, O>>|
            Taken { item: taken.item, sent: without_info(taken.sent) },
    )
}

/// Sends `items` on, each with `info`.
fn send_with_info<Info: Copy, O>(
    info: Info,
    items: Vec<O>,
    sender: &mut dyn Sender<WithInfo<Info, O>>,
) -> (result: Result<(), ChannelError>)
    ensures
        result is Ok ==> final(sender).sent() == old(sender).sent() + with_info(info, items@),
{
    let ghost sent_before = sender.sent();
    proof {
        assert(sent_before =~= sent_before + with_info(info, items@.take(0)));
    }
    for item in iter: items
        invariant
            iter.seq() == items@,
            sender.sent() == sent_before + with_info(info, items@.take(iter.index() as int)),
    {
        sender.send(WithInfo { info, item })?;
        proof {
            let count = iter.index() as int;
            assert(with_info(info, items@.take(count + 1)) =~= with_info(
                info,
                items@.take(count),
            ).push(WithInfo { info, item }));
            assert((sent_before + with_info(info, items@.take(count))).push(
                WithInfo { info, item },
            ) =~= sent_before + with_info(info, items@.take(count + 1)));
        }
    }
    proof {
        assert(items@.take(items@.len() as int) =~= items@);
    }
    Ok(())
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
        take_info_off(put_info(info, history)) == history,
{
    let undone = take_info_off(put_info(info, history));
    assert forall|i: int| 0 <= i < history.len() implies #[trigger] undone[i] == history[i] by {
        assert(without_info(with_info(info, history[i].sent)) =~= history[i].sent);
    }
    assert(undone =~= history);
}

/// Sending `sent` with the info on it continues the history with the info on it.
proof fn info_is_put_on_what_is_sent_next<Info, I, O>(
    info: Info,
    history: Seq<Taken<I, O>>,
    sent_before: Seq<WithInfo<Info, O>>,
    sent: Seq<O>,
)
    ensures
        sent_between(sent_before, sent_before + with_info(info, sent)) == with_info(info, sent),
        sent.len() == 0 ==> sent_before + with_info(info, sent) == sent_before,
        put_info(info, continue_history(history, sent)) == continue_history(
            put_info(info, history),
            with_info(info, sent),
        ),
{
    assert(sent_between(sent_before, sent_before + with_info(info, sent)) =~= with_info(
        info,
        sent,
    ));
    if sent.len() == 0 {
        assert(sent_before + with_info(info, sent) =~= sent_before);
    }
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
    pub operator: U,
    pub info: Info,
}

#[cfg(verus_only)]
impl<Info: Copy, I, O, U: Unary<I, O>> operator::UnarySpecImpl<I, WithInfo<Info, O>>
for AddInfo<Info, U> {
    closed spec fn definition(&self) -> OperatorDefinition<I, WithInfo<Info, O>> {
        add_info(self.info, self.operator.definition())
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
}

impl<Info: Copy, I, O, U: Unary<I, O>> Unary<I, WithInfo<Info, O>> for AddInfo<Info, U> {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            can_say_ready::<I, O, U>(old(self).operator, is_ready, final(self).operator),
    {
        self.operator.ready_for_more_work()
    }

    fn consume(
        &mut self,
        item: I,
        sender: &mut dyn Sender<WithInfo<Info, O>>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost history = self.operator.history();
        let ghost sent_before = sender.sent();
        proof {
            assert(items_taken(put_info(self.info, history)) =~= items_taken(history));
        }
        let mut collected = CollectedItems { items: Vec::new() };
        self.operator.consume(item, &mut collected, io)?;
        let ghost sent = collected.items@;
        send_with_info(self.info, collected.items, sender)?;
        proof {
            all_was_collected(sent);
            info_is_put_on_what_is_sent_next(self.info, history, sent_before, sent);
            assert(put_info(self.info, history.push(Taken { item, sent })) =~= put_info(
                self.info,
                history,
            ).push(Taken { item, sent: with_info(self.info, sent) }));
        }
        Ok(())
    }

    fn run(
        &mut self,
        sender: &mut dyn Sender<WithInfo<Info, O>>,
        io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        let ghost history = self.operator.history();
        let ghost sent_before = sender.sent();
        let mut collected = CollectedItems { items: Vec::new() };
        let status = self.operator.run(&mut collected, io)?;
        let ghost sent = collected.items@;
        send_with_info(self.info, collected.items, sender)?;
        proof {
            all_was_collected(sent);
            info_is_put_on_what_is_sent_next(self.info, history, sent_before, sent);
        }
        Ok(status)
    }

    fn finish(&mut self, sender: &mut dyn Sender<WithInfo<Info, O>>) -> (result: UnaryResult<bool>)
        ensures
            result is Ok ==> can_finish::<I, O, U>(
                old(self).operator,
                result,
                final(self).operator,
            ),
    {
        let ghost history = self.operator.history();
        let ghost sent_before = sender.sent();
        let mut collected = CollectedItems { items: Vec::new() };
        let is_done = self.operator.finish(&mut collected)?;
        let ghost sent = collected.items@;
        send_with_info(self.info, collected.items, sender)?;
        proof {
            all_was_collected(sent);
            info_is_put_on_what_is_sent_next(self.info, history, sent_before, sent);
        }
        Ok(is_done)
    }
}

pub proof fn add_info_is_proved<Info: Copy, I, O, U: Unary<I, O>>()
    requires
        is_proved::<I, O, U>(),
    ensures
        is_proved::<I, WithInfo<Info, O>, AddInfo<Info, U>>(),
{
    assert forall|operator: AddInfo<Info, U>| true implies take_info_off(
        #[trigger] put_info(operator.info, operator.operator.history()),
    ) == operator.operator.history() by {
        putting_info_can_be_undone(operator.info, operator.operator.history());
    }
}

/// Creates what `factory` creates, to put `info` on everything it sends.
pub struct AddInfoFactory<Info, F> {
    pub factory: F,
    pub info: Info,
}

#[cfg(verus_only)]
impl<
    Info: Copy + Send + 'static,
    I: 'static,
    O: 'static,
    F: UnaryFactory<I, O>,
> operator::UnaryFactorySpecImpl<I, WithInfo<Info, O>> for AddInfoFactory<Info, F> {
    open spec fn definition(&self) -> OperatorDefinition<I, WithInfo<Info, O>> {
        add_info(self.info, self.factory.definition())
    }

    #[verifier::prophetic]
    open spec fn can_build(&self) -> bool {
        self.factory.can_build()
    }
}

impl<
    Info: Copy + Send + 'static,
    I: 'static,
    O: 'static,
    F: UnaryFactory<I, O>,
> UnaryFactory<I, WithInfo<Info, O>> for AddInfoFactory<Info, F> {
    type Unary = AddInfo<Info, F::Unary>;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<Self::Unary> {
        let Built { inner, evictor } = self.factory.build_unary(context);
        proof {
            assert(put_info(self.info, inner.history()) =~= Seq::empty());
        }
        Built {
            inner: AddInfo { operator: inner, info: self.info },
            evictor,
        }
    }
}

} // verus!
