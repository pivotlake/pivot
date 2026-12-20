//! An operator wrapper that times the work of the operator inside it, for a
//! query's live stats.

use crate::Identifier;
use crate::data_flow::WorkStatus;
use crate::io::{FsWriteRequest, HttpUploadRequest, OperatorIO, ReadResponse};
use crate::memory::Spiller;
use crate::operations::{FinishStatus, Operator, Result};
use crate::stats::OperatorCpuTimes;
use std::mem::ManuallyDrop;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

/// Runs `operator`, and each time `operator` did some work attributes the
/// time that took to it in `cpu_times`, which the worker's stats collector
/// reads.
///
/// The dataflow asks its operators in turn whether they have work, and most
/// calls find none. The wrapper reads the clock only after a call in which
/// the operator did work, and attributes to it the time since the previous
/// reading in the same dataflow step (see
/// [`OperatorCpuTimes::attribute_elapsed_time_to`]). So a call that finds no
/// work costs no clock read, and its time goes to the next operator that
/// does work, or stays unattributed when none does.
///
/// A dataflow's operators are wrapped only when the query has live stats (see
/// [`DataFlow::with_live_stats`](crate::data_flow::DataFlow)), so a query
/// without them runs its operators directly.
pub(crate) struct TimedOperator {
    /// Dropped by hand in [`Drop`], so the time that takes can be measured.
    operator: ManuallyDrop<Box<dyn Operator>>,
    operator_idx: Identifier,
    cpu_times: Rc<OperatorCpuTimes>,
}

impl TimedOperator {
    pub(crate) fn new(
        operator: Box<dyn Operator>,
        operator_idx: Identifier,
        cpu_times: Rc<OperatorCpuTimes>,
    ) -> Self {
        Self {
            operator: ManuallyDrop::new(operator),
            operator_idx,
            cpu_times,
        }
    }

    /// Attribute to the operator the time since the previous clock reading
    /// in the current dataflow step when `status` says it did work.
    fn attribute_work(&self, status: WorkStatus) {
        if status == WorkStatus::Ran {
            self.cpu_times.attribute_elapsed_time_to(self.operator_idx);
        }
    }
}

// Every method of `Operator` has to reach the operator inside, including the
// ones the trait provides a default for: a default taken here would silently
// turn off the stealing, spilling, read-ahead or upstream cancellation of
// every operator of a query with live stats.
#[deny(clippy::missing_trait_methods)]
impl Operator for TimedOperator {
    fn name(&self) -> &'static str {
        self.operator.name()
    }

    fn run_cpu_work(&mut self, io: &mut OperatorIO) -> Result<WorkStatus> {
        let status = self.operator.run_cpu_work(io)?;
        self.attribute_work(status);
        Ok(status)
    }

    fn can_resume_waiting_work(&self) -> bool {
        self.operator.can_resume_waiting_work()
    }

    fn process_read_response(&mut self, io: &mut OperatorIO, response: ReadResponse) -> Result<()> {
        self.operator.process_read_response(io, response)?;
        self.cpu_times.attribute_elapsed_time_to(self.operator_idx);
        Ok(())
    }

    fn process_fs_write_response(&mut self, request: FsWriteRequest) -> Result<()> {
        self.operator.process_fs_write_response(request)?;
        self.cpu_times.attribute_elapsed_time_to(self.operator_idx);
        Ok(())
    }

    fn process_http_upload_response(&mut self, request: HttpUploadRequest) -> Result<()> {
        self.operator.process_http_upload_response(request)?;
        self.cpu_times.attribute_elapsed_time_to(self.operator_idx);
        Ok(())
    }

    /// An operator that finished, or is still emitting its final output, did
    /// work in this call.
    fn try_finish(&mut self) -> Result<FinishStatus> {
        let status = self.operator.try_finish()?;
        if status != FinishStatus::Pending {
            self.cpu_times.attribute_elapsed_time_to(self.operator_idx);
        }
        Ok(status)
    }

    fn saturates_available_io(&self) -> bool {
        self.operator.saturates_available_io()
    }

    fn saturate_available_io(&mut self, io: &mut OperatorIO) -> Result<WorkStatus> {
        let status = self.operator.saturate_available_io(io)?;
        self.attribute_work(status);
        Ok(status)
    }

    fn try_steal_work(&mut self, io: &mut OperatorIO) -> Result<WorkStatus> {
        let status = self.operator.try_steal_work(io)?;
        self.attribute_work(status);
        Ok(status)
    }

    fn upstream_cancel_flag(&self) -> Option<Arc<AtomicBool>> {
        self.operator.upstream_cancel_flag()
    }

    /// An operator that spilled a buffer did work in this call; most
    /// operators have nothing to spill.
    fn spill(&mut self, spiller: &mut Spiller, count: usize) -> Result<()> {
        let buffers_spilled_before = spiller.buffers_spilled();
        self.operator.spill(spiller, count)?;
        if spiller.buffers_spilled() > buffers_spilled_before {
            self.cpu_times.attribute_elapsed_time_to(self.operator_idx);
        }
        Ok(())
    }

    /// Abandon the operator inside, attribute to it the time releasing what
    /// it held took, and wrap the operator it leaves behind, so the work of
    /// discarding what still arrives is attributed to the same operator.
    fn abandon(self: Box<Self>) -> Option<Box<dyn Operator>> {
        // The wrapper's own drop must not run: the operator inside is
        // consumed here, not dropped.
        let mut wrapper = ManuallyDrop::new(*self);
        // SAFETY: `wrapper` is never dropped or used again, so each of the
        // two fields is moved out of it exactly once.
        let (operator, cpu_times) = unsafe {
            (
                ManuallyDrop::take(&mut wrapper.operator),
                std::ptr::read(&wrapper.cpu_times),
            )
        };
        let operator_idx = wrapper.operator_idx;
        let left_behind = operator.abandon();
        cpu_times.attribute_elapsed_time_to(operator_idx);
        left_behind.map(|operator| {
            Box::new(TimedOperator::new(operator, operator_idx, cpu_times)) as Box<dyn Operator>
        })
    }
}

impl Drop for TimedOperator {
    /// Drop the operator, and attribute to it the time that took: an operator
    /// that finished is dropped in the middle of a dataflow step, and freeing
    /// what it held (a hash table, sorted runs) can take long.
    fn drop(&mut self) {
        // SAFETY: `operator` is dropped here and nowhere else, and is not
        // used again: this is the wrapper's own drop.
        unsafe { ManuallyDrop::drop(&mut self.operator) };
        self.cpu_times.attribute_elapsed_time_to(self.operator_idx);
    }
}
