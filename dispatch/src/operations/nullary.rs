//! Nullary operators: no input channel, one output sender.
//!
//! A nullary operator is a source-like stage that can generate output or perform
//! side effects without receiving upstream input. It is driven directly by the
//! worker event loop through [`Operator`].

use super::{FinishStatus, Operator};
use crate::api::{BuildContext, OperatorBuildContext, OperatorFactory, OperatorGraphBuilder};
use crate::data_flow::WorkStatus;
use crate::io::{FsWriteRequest, HttpUploadRequest, OperatorIO, ReadResponse};
use crate::memory::Spiller;
use crate::operations::Built;
use crate::operations::channels::Sender;
use std::marker::PhantomData;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    #[error("{0}")]
    Channel(#[from] super::channels::Error),
    #[error("{0}")]
    Other(#[from] Box<dyn std::error::Error + Send + Sync>),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// A built [`Nullary`] and its optional evictor; see [`Built`].
pub type BuiltNullary<N> = Built<N>;

/// Factory for constructing a [`Nullary`] during the build step on a worker thread.
pub trait NullaryFactory<O>: Send + 'static {
    type Nullary: Nullary<O>;

    /// Build the source, as [`Built::new`] or, when it keeps ring slots
    /// outside the caches, [`Built::with_evictor`]. `context` says which
    /// operator of which dataflow the source is, and hands out the sender of
    /// that operator's custom stats; most sources ignore it.
    fn build_nullary(self, context: &OperatorBuildContext) -> BuiltNullary<Self::Nullary>;
}

/// A source-like transform that receives no input and may emit items of type `O`.
pub trait Nullary<O> {
    /// Run one unit of work, possibly sending output.
    fn run(&mut self, sender: &mut dyn Sender<O>, io: &mut OperatorIO) -> Result<WorkStatus>;

    /// Whether this source issues reads when the worker saturates the
    /// available IO (see [`saturate_available_io`](Self::saturate_available_io)).
    /// Fixed for the source's lifetime: the dataflow asks once, when it is
    /// built, and from then on asks only the operators that said yes.
    fn saturates_available_io(&self) -> bool {
        false
    }

    /// Issue one more read. The worker calls this ahead of its CPU work,
    /// while it has asked for less than its read-ahead budgets (see
    /// [`crate::io::ReadAheadBudget`]), so the source's reads are on their
    /// way before the worker needs them. Returns [`WorkStatus::Ran`] if it
    /// issued something, and is then asked again.
    fn saturate_available_io(
        &mut self,
        _sender: &mut dyn Sender<O>,
        _io: &mut OperatorIO,
    ) -> Result<WorkStatus> {
        Ok(WorkStatus::Pending)
    }

    /// Handle a completed logical read. Dispatch has already resolved cache
    /// hits and committed any physical reads.
    fn process_read_response(
        &mut self,
        _sender: &mut dyn Sender<O>,
        _io: &mut OperatorIO,
        _response: ReadResponse,
    ) -> Result<()> {
        unreachable!()
    }

    /// Handle a completed filesystem write.
    fn process_fs_write_response(
        &mut self,
        _sender: &mut dyn Sender<O>,
        _request: FsWriteRequest,
    ) -> Result<()> {
        unreachable!()
    }

    /// Handle a completed HTTP upload.
    fn process_http_upload_response(
        &mut self,
        _sender: &mut dyn Sender<O>,
        _request: HttpUploadRequest,
    ) -> Result<()> {
        unreachable!()
    }

    /// Hand up to `count` of this source's sealed buffers to `spiller`, so
    /// their memory can be given up once the writes land. See
    /// [`Operator::spill`]. The default keeps nothing worth spilling and
    /// spills nothing.
    fn spill(&mut self, _spiller: &mut Spiller, _count: usize) -> Result<()> {
        Ok(())
    }

    /// Try to finish. Called until it returns `true`.
    fn finish(&mut self, _sender: &mut dyn Sender<O>) -> Result<bool> {
        Ok(true)
    }
}

/// Wraps a [`Nullary`] and its output sender as a concrete [`Operator`].
pub struct NullaryOperator<O, N: Nullary<O>> {
    nullary: N,
    sender: Box<dyn Sender<O>>,
    _phantom: PhantomData<O>,
}

impl<O, N: Nullary<O>> NullaryOperator<O, N> {
    pub fn new(nullary: N, sender: Box<dyn Sender<O>>) -> Self {
        Self {
            nullary,
            sender,
            _phantom: PhantomData,
        }
    }
}

impl<O, N: Nullary<O>> Operator for NullaryOperator<O, N> {
    fn name(&self) -> &'static str {
        std::any::type_name::<N>()
    }

    fn run_cpu_work(&mut self, io: &mut OperatorIO) -> super::Result<WorkStatus> {
        Ok(self.nullary.run(&mut *self.sender, io)?)
    }

    fn process_read_response(
        &mut self,
        io: &mut OperatorIO,
        response: ReadResponse,
    ) -> super::Result<()> {
        Ok(self
            .nullary
            .process_read_response(&mut *self.sender, io, response)?)
    }

    fn process_fs_write_response(&mut self, request: FsWriteRequest) -> super::Result<()> {
        Ok(self
            .nullary
            .process_fs_write_response(&mut *self.sender, request)?)
    }

    fn process_http_upload_response(&mut self, request: HttpUploadRequest) -> super::Result<()> {
        Ok(self
            .nullary
            .process_http_upload_response(&mut *self.sender, request)?)
    }

    fn spill(&mut self, spiller: &mut Spiller, count: usize) -> super::Result<()> {
        Ok(self.nullary.spill(spiller, count)?)
    }

    fn saturates_available_io(&self) -> bool {
        self.nullary.saturates_available_io()
    }

    fn saturate_available_io(&mut self, io: &mut OperatorIO) -> super::Result<WorkStatus> {
        Ok(self.nullary.saturate_available_io(&mut *self.sender, io)?)
    }

    fn try_finish(&mut self) -> super::Result<FinishStatus> {
        // A source has no outputter to drain: it's either done or still
        // producing (driven by `run_cpu_work`, which sets `did_work`), so it
        // never needs the `Working` re-drive.
        Ok(if self.nullary.finish(&mut *self.sender)? {
            FinishStatus::Done
        } else {
            FinishStatus::Pending
        })
    }
}

/// An [`OperatorFactory`] for root/source operators with no input channel.
pub struct NullaryOperatorFactory<O, NF: NullaryFactory<O>> {
    nullary_factory: NF,
    /// The plan node the operator is created for (see
    /// [`OperatorDescription::plan_node_id`](crate::OperatorDescription::plan_node_id)).
    plan_node_id: Option<crate::Identifier>,
    _phantom: PhantomData<fn() -> O>,
}

impl<O, NF: NullaryFactory<O>> NullaryOperatorFactory<O, NF> {
    pub fn new(nullary_factory: NF, plan_node_id: Option<crate::Identifier>) -> Self {
        Self {
            nullary_factory,
            plan_node_id,
            _phantom: PhantomData,
        }
    }
}

impl<O: 'static, NF: NullaryFactory<O>> OperatorFactory<O> for NullaryOperatorFactory<O, NF> {
    fn build(
        self: Box<Self>,
        sender: Box<dyn Sender<O>>,
        context: &mut BuildContext,
    ) -> OperatorGraphBuilder {
        let operator_context = context.create_next_operator_context(self.plan_node_id);
        let sender = context.count_rows_sent(operator_context.operator_idx, sender);
        let Built {
            inner: nullary,
            evictor,
        } = self.nullary_factory.build_nullary(&operator_context);
        OperatorGraphBuilder::root(
            operator_context.operator_idx,
            Box::new(NullaryOperator::new(nullary, sender)),
            evictor,
        )
    }
}

/// A source that emits nothing and finishes on its first finish pass. Backs
/// [`no_op`](crate::api::RecordBatchOperatorSpec::no_op) dataflows, the plan
/// for a statement that turns out to have nothing to do.
pub struct NoOpNullaryFactory;

impl<O: 'static> NullaryFactory<O> for NoOpNullaryFactory {
    type Nullary = NoOpNullary;

    fn build_nullary(self, _context: &OperatorBuildContext) -> BuiltNullary<NoOpNullary> {
        Built::new(NoOpNullary)
    }
}

pub struct NoOpNullary;

impl<O> Nullary<O> for NoOpNullary {
    fn run(&mut self, _sender: &mut dyn Sender<O>, _io: &mut OperatorIO) -> Result<WorkStatus> {
        Ok(WorkStatus::Pending)
    }
}

/// Runs a `FnOnce() -> Option<O>` exactly once on the worker it lands on,
/// sends the result downstream if there is one, and finishes.
///
/// Used to plumb one-shot work (e.g. building a `ParquetTable`, or a
/// side-effect-only DDL step) into a worker thread that has a `MemoryContext`,
/// so the caller doesn't have to have one. See
/// [`DataFlowDispatcher::run_on_worker`](crate::DataFlowDispatcher::run_on_worker).
pub struct OneShotNullaryFactory<O, F>
where
    F: FnOnce() -> Option<O> + Send + 'static,
{
    func: F,
    _phantom: PhantomData<fn() -> O>,
}

impl<O, F> OneShotNullaryFactory<O, F>
where
    F: FnOnce() -> Option<O> + Send + 'static,
{
    pub fn new(func: F) -> Self {
        Self {
            func,
            _phantom: PhantomData,
        }
    }
}

impl<O, F> NullaryFactory<O> for OneShotNullaryFactory<O, F>
where
    O: Send + 'static,
    F: FnOnce() -> Option<O> + Send + 'static,
{
    type Nullary = OneShotNullary<O, F>;

    fn build_nullary(self, _context: &OperatorBuildContext) -> BuiltNullary<Self::Nullary> {
        Built::new(OneShotNullary {
            func: Some(self.func),
            _phantom: PhantomData,
        })
    }
}

pub struct OneShotNullary<O, F: FnOnce() -> Option<O>> {
    func: Option<F>,
    _phantom: PhantomData<fn() -> O>,
}

impl<O, F: FnOnce() -> Option<O> + Send> Nullary<O> for OneShotNullary<O, F> {
    fn run(&mut self, sender: &mut dyn Sender<O>, _io: &mut OperatorIO) -> Result<WorkStatus> {
        match self.func.take() {
            Some(f) => {
                if let Some(output) = f() {
                    sender.send(output)?;
                }
                Ok(WorkStatus::Ran)
            }
            None => Ok(WorkStatus::Pending),
        }
    }

    fn finish(&mut self, _sender: &mut dyn Sender<O>) -> Result<bool> {
        // We're done once `run` has consumed the closure.
        Ok(self.func.is_none())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operations::Operator;
    use crate::operations::unary::test_utils::SharedCollectSender;

    #[derive(Default)]
    struct EmitOne {
        emitted: bool,
    }

    impl Nullary<i32> for EmitOne {
        fn run(
            &mut self,
            sender: &mut dyn Sender<i32>,
            _io: &mut OperatorIO,
        ) -> Result<WorkStatus> {
            if self.emitted {
                return Ok(WorkStatus::Pending);
            }
            self.emitted = true;
            sender.send(7)?;
            Ok(WorkStatus::Ran)
        }

        fn finish(&mut self, _sender: &mut dyn Sender<i32>) -> Result<bool> {
            Ok(self.emitted)
        }
    }

    #[test]
    fn nullary_operator_emits_once() {
        let items = std::rc::Rc::new(std::cell::RefCell::new(Vec::<i32>::new()));
        let mut operator = NullaryOperator::new(
            EmitOne::default(),
            Box::new(SharedCollectSender(items.clone())),
        );
        let mut test_io = crate::io::TestOperatorIO::default();
        let mut io = test_io.io();

        assert!(matches!(
            operator.run_cpu_work(&mut io).unwrap(),
            WorkStatus::Ran
        ));
        assert_eq!(*items.borrow(), vec![7]);
        assert!(matches!(
            operator.run_cpu_work(&mut io).unwrap(),
            WorkStatus::Pending
        ));
        assert_eq!(operator.try_finish().unwrap(), FinishStatus::Done);
    }

    #[test]
    fn no_op_nullary_finishes_without_emitting() {
        let items = std::rc::Rc::new(std::cell::RefCell::new(Vec::<i32>::new()));
        let mut operator =
            NullaryOperator::new(NoOpNullary, Box::new(SharedCollectSender(items.clone())));
        let mut test_io = crate::io::TestOperatorIO::default();
        let mut io = test_io.io();

        assert!(matches!(
            operator.run_cpu_work(&mut io).unwrap(),
            WorkStatus::Pending
        ));

        assert_eq!(operator.try_finish().unwrap(), FinishStatus::Done);
        assert!(items.borrow().is_empty());
    }

    /// Records how many buffers it was asked to spill.
    struct SpillRecorder {
        asked: Vec<usize>,
    }

    impl Nullary<i32> for SpillRecorder {
        fn run(&mut self, _: &mut dyn Sender<i32>, _: &mut OperatorIO) -> Result<WorkStatus> {
            Ok(WorkStatus::Pending)
        }

        fn finish(&mut self, _: &mut dyn Sender<i32>) -> Result<bool> {
            Ok(true)
        }

        fn spill(&mut self, _spiller: &mut Spiller, count: usize) -> Result<()> {
            self.asked.push(count);
            Ok(())
        }
    }

    #[test]
    fn a_spill_request_reaches_the_source() {
        let items = std::rc::Rc::new(std::cell::RefCell::new(Vec::<i32>::new()));
        let mut operator = NullaryOperator::new(
            SpillRecorder { asked: Vec::new() },
            Box::new(SharedCollectSender(items)),
        );
        let mut test_io = crate::io::TestOperatorIO::default();
        let spill_directory = crate::memory::TestSpillDirectory::new();
        let mut spiller = test_io.spiller(&spill_directory);

        Operator::spill(&mut operator, &mut spiller, 2).unwrap();

        assert_eq!(operator.nullary.asked, [2]);
    }
}
