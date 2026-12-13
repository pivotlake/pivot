//! A stage that runs on one worker.
//!
//! A dataflow builds every stage on every worker. Some stages have to see
//! all their input in one place: the one that plans a merge, or the one
//! that puts results back in order. Such a stage is given one worker. Every
//! worker sends its items to that worker, where the stage's transform runs.
//! The other workers still have a part of the stage, which is sent nothing
//! and does nothing.
//!
//! [`OperatorSpec::chain_on_single_worker`](crate::OperatorSpec::chain_on_single_worker)
//! builds such a stage.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use super::{BuiltUnary, Result, Unary, UnaryFactory};
use crate::data_flow::WorkStatus;
use crate::io::{FsWriteRequest, HttpUploadRequest, OperatorIO, ReadResponse};
use crate::memory::Spiller;
use crate::operations::channels::Sender;
use crate::{Built, OperatorBuildContext};

/// One worker's part of a stage that runs on a single worker.
pub enum SingleWorkerUnary<U> {
    /// The stage's worker: the transform itself.
    Operator(U),
    /// Any other worker: it is sent nothing and does nothing.
    Idle,
}

/// Builds one worker's [`SingleWorkerUnary`].
pub enum SingleWorkerUnaryFactory<UF> {
    /// The stage's worker: the factory of the transform.
    Operator(UF),
    /// Any other worker.
    Idle,
}

impl<UF> SingleWorkerUnaryFactory<UF> {
    /// One factory per worker. The factory of `worker` gets `unary`, and
    /// the others are idle.
    pub fn create_for_workers(unary: UF, worker_count: usize, worker: usize) -> Vec<Self> {
        assert!(worker < worker_count, "the stage's worker is a worker");
        let mut unary = Some(unary);
        (0..worker_count)
            .map(|current| match unary.take_if(|_| current == worker) {
                Some(unary) => Self::Operator(unary),
                None => Self::Idle,
            })
            .collect()
    }
}

impl<I, O, UF: UnaryFactory<I, O>> UnaryFactory<I, O> for SingleWorkerUnaryFactory<UF> {
    type Unary = SingleWorkerUnary<UF::Unary>;

    fn build_unary(self, context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        match self {
            Self::Operator(factory) => {
                let built = factory.build_unary(context);
                Built {
                    inner: SingleWorkerUnary::Operator(built.inner),
                    evictor: built.evictor,
                }
            }
            Self::Idle => Built::new(SingleWorkerUnary::Idle),
        }
    }
}

/// Every method goes to the transform on the stage's worker. On any other
/// worker there is nothing to run, nothing pending, and the stage is
/// finished as soon as it is asked. A method added to [`Unary`] has to be
/// passed on here as well, or the transform's own version of it is never
/// called.
impl<I, O, U: Unary<I, O>> Unary<I, O> for SingleWorkerUnary<U> {
    fn name(&self) -> &'static str {
        match self {
            Self::Operator(unary) => unary.name(),
            Self::Idle => std::any::type_name::<U>(),
        }
    }

    fn consume(
        &mut self,
        object: I,
        sender: &mut dyn Sender<O>,
        io: &mut OperatorIO,
    ) -> Result<()> {
        match self {
            Self::Operator(unary) => unary.consume(object, sender, io),
            Self::Idle => unreachable!("items are only sent to the stage's worker"),
        }
    }

    fn ready_for_more_work(&mut self) -> bool {
        match self {
            Self::Operator(unary) => unary.ready_for_more_work(),
            Self::Idle => true,
        }
    }

    fn saturates_available_io(&self) -> bool {
        match self {
            Self::Operator(unary) => unary.saturates_available_io(),
            Self::Idle => false,
        }
    }

    fn saturate_available_io(
        &mut self,
        sender: &mut dyn Sender<O>,
        io: &mut OperatorIO,
    ) -> Result<WorkStatus> {
        match self {
            Self::Operator(unary) => unary.saturate_available_io(sender, io),
            Self::Idle => Ok(WorkStatus::Pending),
        }
    }

    fn process_read_response(
        &mut self,
        sender: &mut dyn Sender<O>,
        io: &mut OperatorIO,
        response: ReadResponse,
    ) -> Result<()> {
        match self {
            Self::Operator(unary) => unary.process_read_response(sender, io, response),
            Self::Idle => unreachable!("an idle part of the stage asks for no reads"),
        }
    }

    fn process_fs_write_response(
        &mut self,
        sender: &mut dyn Sender<O>,
        request: FsWriteRequest,
    ) -> Result<()> {
        match self {
            Self::Operator(unary) => unary.process_fs_write_response(sender, request),
            Self::Idle => unreachable!("an idle part of the stage asks for no writes"),
        }
    }

    fn process_http_upload_response(
        &mut self,
        sender: &mut dyn Sender<O>,
        request: HttpUploadRequest,
    ) -> Result<()> {
        match self {
            Self::Operator(unary) => unary.process_http_upload_response(sender, request),
            Self::Idle => unreachable!("an idle part of the stage asks for no uploads"),
        }
    }

    fn run(&mut self, sender: &mut dyn Sender<O>, io: &mut OperatorIO) -> Result<WorkStatus> {
        match self {
            Self::Operator(unary) => unary.run(sender, io),
            Self::Idle => Ok(WorkStatus::Pending),
        }
    }

    fn finish(&mut self, sender: &mut dyn Sender<O>) -> Result<bool> {
        match self {
            Self::Operator(unary) => unary.finish(sender),
            Self::Idle => Ok(true),
        }
    }

    fn finished_consuming(&self) -> bool {
        match self {
            Self::Operator(unary) => unary.finished_consuming(),
            Self::Idle => false,
        }
    }

    fn has_pending_work(&self) -> bool {
        match self {
            Self::Operator(unary) => unary.has_pending_work(),
            Self::Idle => false,
        }
    }

    fn upstream_cancel_flag(&self) -> Option<Arc<AtomicBool>> {
        match self {
            Self::Operator(unary) => unary.upstream_cancel_flag(),
            Self::Idle => None,
        }
    }

    fn spill(&mut self, spiller: &mut Spiller, count: usize) -> Result<()> {
        match self {
            Self::Operator(unary) => unary.spill(spiller, count),
            Self::Idle => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DefaultUnaryFactory, Dispatch, values_input};

    /// Adds up the numbers it is given and sends the total when it finishes.
    #[derive(Default)]
    struct Sum {
        total: i64,
    }

    impl Unary<i64, i64> for Sum {
        fn consume(
            &mut self,
            number: i64,
            _sender: &mut dyn Sender<i64>,
            _io: &mut OperatorIO,
        ) -> Result<()> {
            self.total += number;
            Ok(())
        }

        fn finish(&mut self, sender: &mut dyn Sender<i64>) -> Result<bool> {
            sender.send(self.total)?;
            Ok(true)
        }
    }

    /// With a `Sum` on each of the four workers there would be four totals.
    #[test]
    fn a_stage_on_a_single_worker_runs_its_transform_once_over_every_item() {
        let dispatch = Dispatch::spin_up(4, 16, None);
        let numbers: Vec<i64> = (1..=100).collect();

        let totals = values_input(dispatch.dispatcher(), numbers)
            .chain_on_single_worker(2, DefaultUnaryFactory::<Sum>::new())
            .collect()
            .unwrap();
        dispatch.exit();

        assert_eq!(totals, [5050]);
    }
}
