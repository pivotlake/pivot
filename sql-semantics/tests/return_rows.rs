//! Runs the proved setup of a scan on the workers of dispatch, over pages and rows
//! in memory.

use dispatch::{
    Dispatch, MapFactory, OperatorBuildContext, OperatorIO, Unary, UnaryFactory, UnaryResult,
    WorkStatus, return_to_worker_mpsc, values_input,
};
use sql_semantics::batch::Batch;
use sql_semantics::chain::{Chain, ReturnsToWorker, StepFactory};
use sql_semantics::examples::return_rows::{Reader, turn_pages_into_rows};
use sql_semantics::scan_steps::{DecodeRange, Page};
use sql_semantics::step::WithInfo;
use std::collections::HashMap;

const WORKERS: usize = 4;
const READS: usize = 200;

/// One of the two pages of a read. Read `read` is of the rows `10 * read` to
/// `10 * read + 5`, and of worker `read % WORKERS`.
struct MemoryPage {
    read: usize,
}

impl ReturnsToWorker for MemoryPage {
    fn worker_id(&self) -> usize {
        self.read % WORKERS
    }
}

impl Page for MemoryPage {}

struct MemoryRange(Vec<usize>);

impl DecodeRange for MemoryRange {}

#[derive(Debug, PartialEq)]
struct MemoryBatch(Vec<usize>);

impl Batch for MemoryBatch {
    fn count_rows(&self) -> u32 {
        self.0.len() as u32
    }

    fn read_integer(&self, _column: usize, _row: u32) -> Option<i64> {
        unimplemented!()
    }

    fn select_rows(&self, _positions: &[u32]) -> Self {
        unimplemented!()
    }

    fn select_columns(&self, _columns: &[usize]) -> Self {
        unimplemented!()
    }

    fn join_columns(&self, _other: &Self) -> Self {
        unimplemented!()
    }

    fn concat(_batches: Vec<Self>) -> Self {
        unimplemented!()
    }
}

/// Sends the rows of a read in two ranges once both of its pages arrived.
struct CutRanges {
    waiting: HashMap<usize, MemoryPage>,
}

impl Unary<MemoryPage, MemoryRange> for CutRanges {
    fn consume(
        &mut self,
        page: MemoryPage,
        sender: &mut dyn dispatch::Sender<MemoryRange>,
        _io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let first_row = 10 * page.read;
        if self.waiting.remove(&page.read).is_none() {
            self.waiting.insert(page.read, page);
            return Ok(());
        }
        sender.send(MemoryRange((first_row..first_row + 3).collect()))?;
        sender.send(MemoryRange((first_row + 3..first_row + 5).collect()))?;
        Ok(())
    }
}

/// Sends the rows of a range one at a time, each in a turn of its own.
struct Decode {
    left: Vec<usize>,
}

impl Unary<MemoryRange, MemoryBatch> for Decode {
    fn consume(
        &mut self,
        range: MemoryRange,
        _sender: &mut dyn dispatch::Sender<MemoryBatch>,
        _io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        self.left = range.0;
        Ok(())
    }

    fn ready_for_more_work(&mut self) -> bool {
        self.left.is_empty()
    }

    fn run(
        &mut self,
        sender: &mut dyn dispatch::Sender<MemoryBatch>,
        _io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        if self.left.is_empty() {
            return Ok(WorkStatus::Pending);
        }
        sender.send(MemoryBatch(vec![self.left.remove(0)]))?;
        Ok(WorkStatus::Ran)
    }

    fn finish(&mut self, _sender: &mut dyn dispatch::Sender<MemoryBatch>) -> UnaryResult<bool> {
        Ok(self.left.is_empty())
    }
}

struct CreateWith<F>(F);

impl<I, O, U: Unary<I, O>, F: FnOnce() -> U + Send + 'static> UnaryFactory<I, O> for CreateWith<F> {
    type Unary = U;

    fn build_unary(self, _context: &OperatorBuildContext) -> dispatch::BuiltUnary<U> {
        dispatch::Built::new((self.0)())
    }
}

struct ToReader(WithInfo<Reader, MemoryBatch>);

impl dispatch::WorkerIdOutput for ToReader {
    fn worker_id(&self) -> usize {
        self.0.worker_id()
    }
}

#[test]
fn every_row_reaches_the_worker_that_read_it() {
    let dispatch = Dispatch::spin_up(WORKERS, 64, None);
    let pages = (0..2 * READS).map(|i| MemoryPage { read: i % READS });
    let pages = Chain::from_spec(values_input(dispatch.dispatcher(), pages));
    let range_cutters = (0..WORKERS).map(|_| {
        StepFactory::from_dispatch(CreateWith(|| CutRanges {
            waiting: HashMap::new(),
        }))
    });
    let decoders = (0..WORKERS)
        .map(|_| StepFactory::from_dispatch(CreateWith(|| Decode { left: Vec::new() })));

    let rows = turn_pages_into_rows(pages, range_cutters.collect(), decoders.collect());
    let mut received = rows
        .into_spec()
        .map_each(|batch| Ok(ToReader(batch)))
        .chain(
            return_to_worker_mpsc(WORKERS).into_iter().collect(),
            (0..WORKERS)
                .map(|worker| MapFactory(move |ToReader(batch)| Ok((batch.item.0[0], worker))))
                .collect(),
        )
        .collect()
        .unwrap();
    dispatch.exit();

    received.sort();
    let expected = (0..READS).flat_map(|read| (0..5).map(move |i| (10 * read + i, read % WORKERS)));
    assert_eq!(received, expected.collect::<Vec<_>>());
}
