//! The [`FetchedRowGroupGate`] operator.

use super::state::FetchingFilterState;
use crate::RowGroupBuffer;
use dispatch::{
    Built, BuiltUnary, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryFactory, UnaryResult,
};
use std::sync::{Arc, Mutex};

/// Stands between the fetchers and the indexers. A fetcher sends it a row
/// group with the bytes of every column. The gate lets only the columns
/// of the row group's first read through, and leaves the row group in the
/// worker's state, where the `FetchingFilter` takes each later read from.
///
/// The worker whose gate takes a row group does the rest of the work on
/// it: its `FetchingFilter` checks the row group's conditions and holds
/// the rows that pass. Any worker's gate may take a row group a fetcher
/// sent, so an idle worker takes over row groups from a busy one.
///
/// It builds itself on its worker: it is its own factory.
pub(super) struct FetchedRowGroupGate {
    /// The state this operator shares with this worker's `FetchingFilter`.
    /// The two run on the same worker and never at the same time, so
    /// neither ever waits for the lock.
    pub(super) state: Arc<Mutex<FetchingFilterState>>,
}

impl UnaryFactory<RowGroupBuffer, RowGroupBuffer> for FetchedRowGroupGate {
    type Unary = Self;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        Built::new(self)
    }
}

impl Unary<RowGroupBuffer, RowGroupBuffer> for FetchedRowGroupGate {
    /// Takes one fetched row group and sends on its first read.
    fn consume(
        &mut self,
        mut fetched: RowGroupBuffer,
        sender: &mut dyn Sender<RowGroupBuffer>,
        _io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        // Every read of the row group is decoded for this worker from here
        // on, whichever worker fetched it.
        fetched.worker_id = dispatch::worker::WORKER_IDX.get();
        // The first read gives the fetching worker's read-ahead budget
        // back when a worker starts on it, as a row group of an ordinary
        // scan does.
        let read_ahead_charge = fetched.read_ahead_charge.take();
        let mut state = self.state.lock().expect("no holder of the state panics");
        let mut first_read = state.start_first_read(fetched);
        first_read.read_ahead_charge = read_ahead_charge;
        sender.send(first_read)?;
        Ok(())
    }
}
