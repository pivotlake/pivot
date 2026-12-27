//! Runs a proved operator on dispatch, and lets proved code use an operator of dispatch.
//!
//! Verus does not read this file. It has to do what `chain` and `verified_operator` say.

use crate::pipeline::chain::{Chain, ReturnsToWorker, VerifiedOperatorFactory};
use crate::pipeline::verified_operator::{
    OperatorDefinition, OperatorError, OperatorIO, Sender, VerifiedOperator,
};
use arrow_array::RecordBatch;
use dispatch::{
    Built, BuiltUnary, ChannelError, ChannelFactory, MpscReceiver, OperatorBuildContext,
    OperatorFactory, OperatorSpec, Receiver, RecordBatchOperatorSpec, ReturnToWorkerMpscFactory,
    Unary, UnaryFactory, UnaryResult, WorkStatus, WorkerAwareSender, WorkerIdOutput,
    return_to_worker_mpsc,
};
use std::marker::PhantomData;

/// Creates an operator on the worker that runs it.
pub(crate) type CreateOperator<U> = Box<dyn FnOnce(&OperatorBuildContext) -> Built<U> + Send>;

/// An operator of dispatch, for proved code to wrap and chain. It takes in and sends
/// items, and does no reads or writes of its own.
///
/// That `unary` does what `D` says is not proved. Who creates one promises it.
pub struct TrustedOperator<U, D> {
    unary: U,
    definition: PhantomData<D>,
}

impl<I, O, U: Unary<I, O>, D: OperatorDefinition<I, O>> VerifiedOperator<I, O, D>
    for TrustedOperator<U, D>
{
    fn ready_for_more_work(&mut self) -> bool {
        self.unary.ready_for_more_work()
    }

    fn consume<S: Sender<O>>(
        &mut self,
        item: I,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<(), OperatorError> {
        self.unary.consume(item, &mut ForDispatch(sender), io)
    }

    fn run<S: Sender<O>>(
        &mut self,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<bool, OperatorError> {
        let status = self.unary.run(&mut ForDispatch(sender), io)?;
        Ok(matches!(status, WorkStatus::Ran))
    }

    fn finish<S: Sender<O>>(&mut self, sender: &mut S) -> Result<bool, OperatorError> {
        self.unary.finish(&mut ForDispatch(sender))
    }
}

impl<U: 'static, D: 'static> VerifiedOperatorFactory<TrustedOperator<U, D>> {
    /// The operator `factory` builds, with the promise that it does what `D` says.
    pub fn from_dispatch<I, O>(factory: impl UnaryFactory<I, O, Unary = U>) -> Self
    where
        U: Unary<I, O>,
        D: OperatorDefinition<I, O>,
    {
        VerifiedOperatorFactory {
            create: Box::new(move |context| {
                let Built { inner, evictor } = factory.build_unary(context);
                let operator = TrustedOperator {
                    unary: inner,
                    definition: PhantomData,
                };
                Built {
                    inner: operator,
                    evictor,
                }
            }),
        }
    }
}

impl<O: Send + 'static> Chain<O> {
    /// The operators of `spec`, for proved code to add operators to.
    pub fn from_spec(spec: OperatorSpec<O, impl OperatorFactory<O> + 'static>) -> Self {
        let (dispatcher, factories) = spec.into_parts();
        let factories = factories
            .into_iter()
            .map(|factory| Box::new(factory) as Box<dyn OperatorFactory<O>>);
        Chain {
            spec: OperatorSpec::new(dispatcher, factories),
        }
    }

    pub fn into_spec(self) -> OperatorSpec<O, Box<dyn OperatorFactory<O>>> {
        self.spec
    }
}

/// Lets an operator of dispatch send through the sender a proved operator was given.
struct ForDispatch<'a, S>(&'a mut S);

impl<O, S: Sender<O>> dispatch::Sender<O> for ForDispatch<'_, S> {
    fn send(&mut self, item: O) -> Result<(), ChannelError> {
        self.0.send(item).map_err(|error| match error {
            OperatorError::Channel(error) => error,
            other => unreachable!("sending failed with an error no channel has: {other}"),
        })
    }
}

/// Lets a proved operator send through a sender of dispatch.
struct FromDispatch<'a, O>(&'a mut dyn dispatch::Sender<O>);

impl<O> Sender<O> for FromDispatch<'_, O> {
    type Identity = ();

    fn send(&mut self, item: O) -> Result<(), OperatorError> {
        Ok(self.0.send(item)?)
    }
}

/// A proved operator as dispatch runs it.
pub struct RunOperator<U, D> {
    operator: U,
    definition: PhantomData<D>,
}

impl<U, D> RunOperator<U, D> {
    pub(crate) fn new(operator: U) -> Self {
        Self {
            operator,
            definition: PhantomData,
        }
    }
}

impl<I, O, D: OperatorDefinition<I, O>, U: VerifiedOperator<I, O, D>> Unary<I, O>
    for RunOperator<U, D>
{
    fn name(&self) -> &'static str {
        std::any::type_name::<U>()
    }

    fn consume(
        &mut self,
        item: I,
        sender: &mut dyn dispatch::Sender<O>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        self.operator.consume(item, &mut FromDispatch(sender), io)
    }

    fn ready_for_more_work(&mut self) -> bool {
        self.operator.ready_for_more_work()
    }

    fn run(
        &mut self,
        sender: &mut dyn dispatch::Sender<O>,
        io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        if self.operator.run(&mut FromDispatch(sender), io)? {
            Ok(WorkStatus::Ran)
        } else {
            Ok(WorkStatus::Pending)
        }
    }

    fn finish(&mut self, sender: &mut dyn dispatch::Sender<O>) -> UnaryResult<bool> {
        self.operator.finish(&mut FromDispatch(sender))
    }
}

pub(crate) struct RunOperatorFactory<U, D> {
    factory: VerifiedOperatorFactory<U>,
    definition: PhantomData<fn() -> D>,
}

impl<U, D> RunOperatorFactory<U, D> {
    pub(crate) fn new(factory: VerifiedOperatorFactory<U>) -> Self {
        Self {
            factory,
            definition: PhantomData,
        }
    }
}

impl<I, O, D, U> UnaryFactory<I, O> for RunOperatorFactory<U, D>
where
    D: OperatorDefinition<I, O> + 'static,
    U: VerifiedOperator<I, O, D> + 'static,
{
    type Unary = RunOperator<U, D>;

    fn build_unary(self, context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        let Built { inner, evictor } = (self.factory.create)(context);
        Built {
            inner: RunOperator::new(inner),
            evictor,
        }
    }
}

/// An item on its way to the worker it names, in the form dispatch asks for.
pub struct Returning<T>(T);

impl<T: ReturnsToWorker + 'static> WorkerIdOutput for Returning<T> {
    fn worker_id(&self) -> usize {
        self.0.worker_id()
    }
}

/// One worker's return-to-worker channel of dispatch, for items that say in our way
/// which worker they go to.
pub struct ReturningChannel<T>(ReturnToWorkerMpscFactory<Returning<T>>);

impl<T: ReturnsToWorker + Send + 'static> ReturningChannel<T> {
    pub(crate) fn create_for_workers(worker_count: usize) -> Vec<Self> {
        return_to_worker_mpsc(worker_count)
            .into_iter()
            .map(ReturningChannel)
            .collect()
    }
}

impl<T: ReturnsToWorker + Send + 'static> ChannelFactory<T> for ReturningChannel<T> {
    type Sender = ReturningSender<T>;
    type Receiver = ReturningReceiver<T>;

    fn build(self) -> (Self::Sender, Self::Receiver) {
        let (sender, receiver) = self.0.build();
        (ReturningSender(sender), ReturningReceiver(receiver))
    }
}

pub struct ReturningSender<T>(WorkerAwareSender<Returning<T>>);

impl<T: ReturnsToWorker + 'static> dispatch::Sender<T> for ReturningSender<T> {
    fn send(&mut self, item: T) -> Result<(), ChannelError> {
        self.0.send(Returning(item))
    }
}

pub struct ReturningReceiver<T>(MpscReceiver<Returning<T>>);

impl<T> Receiver<T> for ReturningReceiver<T> {
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn try_recv(&self) -> Option<T> {
        self.0.try_recv().map(|Returning(item)| item)
    }

    fn steal(&self) -> Option<T> {
        self.0.steal().map(|Returning(item)| item)
    }
}

impl Chain<RecordBatch> {
    pub(crate) fn into_batches(self) -> RecordBatchOperatorSpec {
        RecordBatchOperatorSpec::from_spec(self.into_spec())
    }

    pub(crate) fn from_batches(batches: RecordBatchOperatorSpec) -> Self {
        let (dispatcher, factories) = batches.into_parts();
        Chain::from_spec(OperatorSpec::new(dispatcher, factories))
    }
}
