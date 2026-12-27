//! Has an operator wait until another chain has finished, on dispatch.
//!
//! Verus does not read this file. It has to do what `chain_after` says.

use crate::pipeline::chain::{Chain, ChannelKind, Channels};
use crate::pipeline::chain_after::AllSent;
use crate::pipeline::ring_memory::SlabAllocator;
use crate::pipeline::run_on_dispatch::RunOperator;
use crate::pipeline::verified_operator::{OperatorDefinition, OperatorIO, VerifiedOperator};
use dispatch::waker::waker_set;
use dispatch::{
    BuildContext, Built, BuiltUnary, ChannelError, OperatorBuildContext, OperatorFactory,
    OperatorGraphBuilder, Sender, Unary, UnaryFactory, UnaryResult, WorkStatus, stealable_fifo,
};
use std::marker::PhantomData;
use std::mem;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

/// The items that all workers sent at the end of a chain, there once the last worker is done.
pub(crate) struct AllItems<T> {
    all: OnceLock<Vec<T>>,
    collecting: Mutex<Collecting<T>>,
    /// Set after `all`. The chain that waits checks this before each step of its first operators.
    is_finished: Arc<AtomicBool>,
}

struct Collecting<T> {
    items: Vec<T>,
    unfinished_workers: usize,
}

impl<T> AllItems<T> {
    fn new(worker_count: usize) -> Self {
        Self {
            all: OnceLock::new(),
            collecting: Mutex::new(Collecting {
                items: Vec::new(),
                unfinished_workers: worker_count,
            }),
            is_finished: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Adds everything that arrived at one worker.
    fn finish_worker(&self, items: Vec<T>) {
        let mut collecting = self
            .collecting
            .lock()
            .expect("no worker panics while adding");
        collecting.items.extend(items);
        collecting.unfinished_workers -= 1;
        if collecting.unfinished_workers == 0 {
            let all = mem::take(&mut collecting.items);
            assert!(self.all.set(all).is_ok(), "a worker finishes once");
            self.is_finished.store(true, Ordering::Release);
            // A worker with nothing to do sleeps, and would not notice.
            waker_set().notify_all();
        }
    }

    pub(crate) fn as_slice(&self) -> &[T] {
        self.all
            .get()
            .expect("operators that read the items start after the last one")
    }
}

/// Collects what arrives at one worker.
struct CollectItems<T> {
    items: Vec<T>,
    all: Arc<AllItems<T>>,
}

impl<T> Unary<T, ()> for CollectItems<T> {
    fn consume(
        &mut self,
        item: T,
        _sender: &mut dyn Sender<()>,
        _io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        self.items.push(item);
        Ok(())
    }

    fn finish(&mut self, _sender: &mut dyn Sender<()>) -> UnaryResult<bool> {
        self.all.finish_worker(mem::take(&mut self.items));
        Ok(true)
    }
}

struct CollectItemsFactory<T>(Arc<AllItems<T>>);

impl<T: Send + Sync + 'static> UnaryFactory<T, ()> for CollectItemsFactory<T> {
    type Unary = CollectItems<T>;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        Built::new(CollectItems {
            items: Vec::new(),
            all: self.0,
        })
    }
}

/// One worker's part of a chain that waits, and of the one it waits for.
struct WaitingFactory<O> {
    waiting: Box<dyn OperatorFactory<O>>,
    first: Box<dyn OperatorFactory<()>>,
    is_first_finished: Arc<AtomicBool>,
}

impl<O> OperatorFactory<O> for WaitingFactory<O> {
    fn build(
        self: Box<Self>,
        sender: Box<dyn Sender<O>>,
        context: &mut BuildContext,
    ) -> OperatorGraphBuilder {
        let waiting = self.waiting.build(sender, context);
        let first = self.first.build(Box::new(NoSender), context);
        waiting
            .gated_by(self.is_first_finished)
            .with_side_graph(first)
    }
}

/// Collecting items sends nothing.
struct NoSender;

impl Sender<()> for NoSender {
    fn send(&mut self, _item: ()) -> Result<(), ChannelError> {
        unreachable!("the operator that collects items sends nothing")
    }
}

/// A proved operator that is created when the chain it needs has finished.
struct RunAfter<T, U, F, D> {
    all: Arc<AllItems<T>>,
    state: State<U, F, D>,
}

enum State<U, F, D> {
    Waiting(F),
    Running(RunOperator<U, D>),
    /// Only while the operator is being created.
    Starting,
}

impl<T, U, F: FnOnce(AllSent<T>, SlabAllocator) -> U, D> RunAfter<T, U, F, D> {
    /// The operator, or `None` while the other chain still runs.
    fn start_if_ready(&mut self) -> Option<&mut RunOperator<U, D>> {
        if matches!(self.state, State::Waiting(_)) && self.all.all.get().is_some() {
            let State::Waiting(create) = mem::replace(&mut self.state, State::Starting) else {
                unreachable!("the state was just checked")
            };
            let items = self.all.clone();
            self.state = State::Running(RunOperator::new(create(
                AllSent { items },
                SlabAllocator::new(false),
            )));
        }
        match &mut self.state {
            State::Running(operator) => Some(operator),
            State::Waiting(_) => None,
            State::Starting => unreachable!("creating the operator panicked"),
        }
    }
}

impl<T, I, O, D, U, F> Unary<I, O> for RunAfter<T, U, F, D>
where
    D: OperatorDefinition<I, O>,
    U: VerifiedOperator<I, O, D>,
    F: FnOnce(AllSent<T>, SlabAllocator) -> U,
{
    fn name(&self) -> &'static str {
        std::any::type_name::<U>()
    }

    fn consume(
        &mut self,
        item: I,
        sender: &mut dyn Sender<O>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        self.start_if_ready()
            .expect("an operator that is not ready gets no items")
            .consume(item, sender, io)
    }

    fn ready_for_more_work(&mut self) -> bool {
        self.start_if_ready()
            .is_some_and(|operator| operator.ready_for_more_work())
    }

    fn run(&mut self, sender: &mut dyn Sender<O>, io: &mut OperatorIO) -> UnaryResult<WorkStatus> {
        match self.start_if_ready() {
            Some(operator) => operator.run(sender, io),
            None => Ok(WorkStatus::Pending),
        }
    }

    fn finish(&mut self, sender: &mut dyn Sender<O>) -> UnaryResult<bool> {
        match self.start_if_ready() {
            Some(operator) => operator.finish(sender),
            None => Ok(false),
        }
    }
}

struct RunAfterFactory<T, F, D> {
    all: Arc<AllItems<T>>,
    create: F,
    definition: PhantomData<fn() -> D>,
}

impl<T, I, O, D, U, F> UnaryFactory<I, O> for RunAfterFactory<T, F, D>
where
    T: Send + Sync + 'static,
    D: OperatorDefinition<I, O> + 'static,
    U: VerifiedOperator<I, O, D> + 'static,
    F: FnOnce(AllSent<T>, SlabAllocator) -> U + Send + 'static,
{
    type Unary = RunAfter<T, U, F, D>;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        Built::new(RunAfter {
            all: self.all,
            state: State::Waiting(self.create),
        })
    }
}

pub(crate) fn start_after<T, O, Next, Kind, D, U, F>(
    waiting: Chain<O>,
    first: Chain<T>,
    channels: Channels<O, Kind>,
    create: Vec<F>,
) -> Chain<Next>
where
    T: Send + Sync + 'static,
    O: Send + 'static,
    Next: Send + 'static,
    Kind: ChannelKind<O>,
    D: OperatorDefinition<O, Next> + 'static,
    U: VerifiedOperator<O, Next, D> + 'static,
    F: FnOnce(AllSent<T>, SlabAllocator) -> U + Send + 'static,
{
    let worker_count = first.spec.dispatcher().worker_count();
    let all = Arc::new(AllItems::new(worker_count));
    let collectors = (0..worker_count).map(|_| CollectItemsFactory(all.clone()));
    let first_channels = stealable_fifo(first.spec.dispatcher().topology());
    let first = first
        .spec
        .chain(first_channels.into_iter().collect(), collectors.collect());

    let (dispatcher, waiting) = waiting.spec.into_parts();
    let (_, first) = first.into_parts();
    let factories = waiting.into_iter().zip(first);
    let factories = factories.map(|(waiting, first)| WaitingFactory {
        waiting,
        first: Box::new(first),
        is_first_finished: all.is_finished.clone(),
    });
    let waiting = dispatch::OperatorSpec::new(dispatcher, factories);

    let operators = create.into_iter().map(|create| RunAfterFactory {
        all: all.clone(),
        create,
        definition: PhantomData::<fn() -> D>,
    });
    Chain::from_spec(waiting.chain(channels.by_worker, operators.collect()))
}
