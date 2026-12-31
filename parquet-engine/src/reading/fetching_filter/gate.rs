//! The [`FetchedRowGroupGate`] operator, the [`Read`] it plans, and the
//! [`ReadsUnderWay`] it shares with the `FetchingFilter`s.

use super::operator::ReadProgress;
use super::plan::FetchingFilterPlan;
use crate::RowGroupBuffer;
use crate::reading::record_batch_metadata::{row_index, row_position_column};
use crate::types::metadata::{QueryRowGroupMetadata, RowSelection};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::Schema;
use dispatch::arrays::take_chunked;
use dispatch::memory::SlabAllocator;
use dispatch::{
    Built, BuiltUnary, MpscReceiver, OperatorBuildContext, OperatorIO, Receiver, Sender, Unary,
    UnaryFactory, UnaryResult, WorkStatus,
};
use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Arc, RwLock};

/// A row group gets a later read only when fewer than this fraction of its
/// rows are expected to pass the conditions checked so far.
///
/// Below this fraction, a second read that brings the other columns for
/// the passing rows only is cheaper than reading every column at once.
/// Above it, the second read would decode nearly as much as the first one
/// could have, so the first read brings everything.
const MAX_PASS_FRACTION_FOR_A_LATER_READ: f64 = 0.25;

/// A [`PassCount`] halves its counters once it has counted this many rows.
/// Recent row groups then weigh more than old ones.
const ROWS_COUNTED_BEFORE_HALVING: u64 = 1 << 22;

/// Stands between the fetchers and the indexers, and decides how each row
/// group a fetcher sends is read (see the [module docs](super) for the
/// whole flow).
///
/// A fetcher sends a row group with the bytes of every column. The gate
/// keeps it and sends on only the columns of the row group's first read.
/// The `FetchingFilter`s tell the gate which rows of each decoded batch
/// passed. Once it has heard about every batch of a read, the gate sends
/// on the row group's next read: more columns, for the rows that passed.
///
/// The worker whose gate takes a row group plans every read of it. Any
/// worker's gate may take a row group a fetcher sent, so an idle worker
/// takes over row groups from a busy one.
///
/// It builds itself on its worker: it is its own factory.
pub(super) struct FetchedRowGroupGate {
    plan: Arc<FetchingFilterPlan>,
    /// One counter for each condition group: how many rows of this
    /// worker's row groups passed the group.
    ///
    /// The counters belong to the worker, not to a row group. A new row
    /// group is therefore read the way the previous ones turned out.
    pass_counts: Vec<PassCount>,
    /// The read under way for each row group this worker has started and
    /// not finished. The key is the row group's index in the table.
    reads: HashMap<usize, ReadInProgress>,
    /// The row groups as they were fetched: the bytes of every column, for
    /// every row. The key is the row group's index in the table.
    ///
    /// Each read of a row group takes its columns and pages from here, so
    /// only the fetch waits for storage. An entry is held from the row
    /// group's first read until its last read starts. A row group whose
    /// first read is its last has none.
    fetched_row_groups: HashMap<usize, RowGroupBuffer>,
    /// Where the `FetchingFilter`s find the reads this gate plans.
    reads_under_way: ReadsUnderWay,
    /// What the `FetchingFilter`s of all workers send this gate: how each
    /// decoded batch of this worker's row groups went.
    read_progress: MpscReceiver<ReadProgress>,
}

impl FetchedRowGroupGate {
    /// Creates the gate of one worker. `read_progress` receives what the
    /// `FetchingFilter`s send this worker.
    pub(super) fn new(
        plan: Arc<FetchingFilterPlan>,
        reads_under_way: ReadsUnderWay,
        read_progress: MpscReceiver<ReadProgress>,
    ) -> Self {
        Self {
            pass_counts: plan
                .columns_of_condition_groups
                .iter()
                .map(|_| PassCount::default())
                .collect(),
            plan,
            reads: HashMap::new(),
            fetched_row_groups: HashMap::new(),
            reads_under_way,
            read_progress,
        }
    }

    /// Plans one read of the row group at `row_group_index`: which columns
    /// it brings, for which rows, and which conditions the rows are
    /// checked against.
    ///
    /// `first_condition_group` is the first condition group the earlier
    /// reads did not check. `filter_columns_of_passing_rows` is what the
    /// earlier reads left (see [`Read`]): empty for a first read.
    ///
    /// The read takes condition groups in order. It stops once fewer than
    /// [`MAX_PASS_FRACTION_FOR_A_LATER_READ`] of the rows are expected to
    /// pass, going by this worker's `pass_counts`. It brings the columns
    /// those groups need, which are the next columns in the plan's read
    /// order.
    ///
    /// If the expected fraction never drops that low, the read brings
    /// every column that is left. That makes it the row group's last read.
    ///
    /// The first row group a worker takes is read in one read, as an
    /// ordinary scan reads it: the worker has nothing to go by yet. A scan
    /// of a few row groups, where every row group is some worker's first,
    /// then costs no more than an ordinary scan.
    fn plan_read(
        &self,
        row_group_index: usize,
        first_condition_group: usize,
        filter_columns_of_passing_rows: Vec<RecordBatch>,
    ) -> ReadInProgress {
        let groups = &self.plan.columns_of_condition_groups;
        let mut pass_counts = self.pass_counts.iter();
        let is_first_row_group_of_worker =
            self.reads.is_empty() && pass_counts.all(|count| count.rows_checked == 0);
        let mut end_group = first_condition_group;
        let mut expected_pass_fraction = 1.0;
        while end_group < groups.len()
            && (is_first_row_group_of_worker
                || expected_pass_fraction >= MAX_PASS_FRACTION_FOR_A_LATER_READ)
        {
            expected_pass_fraction *= self.pass_counts[end_group].estimate_pass_fraction();
            end_group += 1;
        }
        // The read is the last when a later read is not expected to pay
        // off, or when it leaves no column for a later read to bring.
        let column_count = self.plan.columns_in_read_order.column_indices.len();
        let end_column_of_groups = groups[end_group - 1].end;
        let is_last = is_first_row_group_of_worker
            || expected_pass_fraction >= MAX_PASS_FRACTION_FOR_A_LATER_READ
            || end_column_of_groups == column_count;
        let end_column = if is_last {
            column_count
        } else {
            end_column_of_groups
        };

        // A first read reads every row of the row group, starting from the
        // first column in read order. A later read reads the rows that
        // passed the earlier reads, starting from the column after the
        // filter columns those reads brought.
        let table = &self.plan.table;
        let first_filter_columns = filter_columns_of_passing_rows.first();
        let first_column = first_filter_columns.map_or(0, row_position_column);
        let (selection, row_count) = if filter_columns_of_passing_rows.is_empty() {
            let row_count = table.row_groups[row_group_index].num_rows;
            (RowSelection::All, row_count as usize)
        } else {
            let row_positions = filter_columns_of_passing_rows
                .iter()
                .flat_map(|batch| row_index(batch).values().iter().copied());
            let row_positions: Arc<[u32]> = row_positions.collect();
            let row_count = row_positions.len();
            (RowSelection::Indices(row_positions), row_count)
        };
        let columns: Vec<usize> = (first_column..end_column).collect();
        let projection = self.plan.columns_in_read_order.select_outputs(&columns);
        ReadInProgress {
            read: Arc::new(Read {
                condition_groups: first_condition_group..end_group,
                is_last,
                filter_columns_of_passing_rows,
            }),
            metadata: QueryRowGroupMetadata::new(
                table,
                row_group_index,
                selection,
                Arc::new(projection),
            ),
            rows_awaited: row_count,
            passing_rows: Vec::new(),
        }
    }

    /// Ends the read under way for the row group at `row_group_index`,
    /// once the gate has heard about every batch of it.
    ///
    /// Returns the row group's next read, if it needs one. It does when
    /// the read was not its last and some row passed. The next read
    /// brings more columns, for the rows that passed only. The caller
    /// sends it on to be decoded.
    ///
    /// Otherwise the row group is finished, and nothing is kept for it.
    fn end_read(&mut self, row_group_index: usize) -> Option<RowGroupBuffer> {
        let ended = self.reads.remove(&row_group_index);
        let ended = ended.expect("the read that ends is under way");
        if ended.read.is_last || ended.passing_rows.is_empty() {
            self.fetched_row_groups.remove(&row_group_index);
            self.reads_under_way.set(row_group_index, None);
            return None;
        }
        // The batches of a read arrive in any order. No batch is empty,
        // and no two batches hold the same row.
        let mut passing_rows = ended.passing_rows;
        passing_rows.sort_unstable_by_key(|batch| row_index(batch).value(0));
        let first_condition_group = ended.read.condition_groups.end;
        let planned = self.plan_read(row_group_index, first_condition_group, passing_rows);
        let fetched = &self.fetched_row_groups[&row_group_index];
        let next_read = fetched.select_read(planned.metadata.clone());
        if planned.read.is_last {
            self.fetched_row_groups.remove(&row_group_index);
        }
        self.reads_under_way
            .set(row_group_index, Some(planned.read.clone()));
        self.reads.insert(row_group_index, planned);
        Some(next_read)
    }
}

impl UnaryFactory<RowGroupBuffer, RowGroupBuffer> for FetchedRowGroupGate {
    type Unary = Self;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        Built::new(self)
    }
}

impl Unary<RowGroupBuffer, RowGroupBuffer> for FetchedRowGroupGate {
    /// Takes one fetched row group and sends on its first read: the
    /// columns the first condition groups need, for every row.
    fn consume(
        &mut self,
        mut fetched: RowGroupBuffer,
        sender: &mut dyn Sender<RowGroupBuffer>,
        _io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        // The `FetchingFilter`s find this gate by the worker recorded
        // here, whichever worker fetched the row group.
        fetched.worker_id = dispatch::worker::WORKER_IDX.get();
        // The first read gives the fetching worker's read-ahead budget
        // back when a worker starts on it, as a row group of an ordinary
        // scan does.
        let read_ahead_charge = fetched.read_ahead_charge.take();
        let row_group_index = fetched.metadata.index();
        let planned = self.plan_read(row_group_index, 0, Vec::new());
        let mut first_read = fetched.select_read(planned.metadata.clone());
        first_read.read_ahead_charge = read_ahead_charge;
        // The row group is kept for its later reads, unless the first
        // read is also the last.
        if !planned.read.is_last {
            self.fetched_row_groups.insert(row_group_index, fetched);
        }
        self.reads_under_way
            .set(row_group_index, Some(planned.read.clone()));
        self.reads.insert(row_group_index, planned);
        sender.send(first_read)?;
        Ok(())
    }

    /// The reads under way come before new row groups: a read that ends
    /// may free the row group the gate keeps for it.
    fn ready_for_more_work(&mut self) -> bool {
        self.read_progress.is_empty()
    }

    /// Takes in what a `FetchingFilter` sent about one decoded batch, or
    /// ends one read the gate has heard everything about and sends on the
    /// row group's next read.
    ///
    /// A read may get no batch at all: a dictionary can show that no row
    /// of the row group matches (the range cutter then marks the read's
    /// metadata pruned), and a row group can have no row. Such a read is
    /// ended here too.
    fn run(
        &mut self,
        sender: &mut dyn Sender<RowGroupBuffer>,
        _io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        if let Some(progress) = self.read_progress.try_recv() {
            let read = self.reads.get_mut(&progress.row_group_index);
            let read = read.expect("a batch belongs to a read this worker has under way");
            read.rows_awaited -= progress.rows_checked;
            read.passing_rows.extend(progress.passing_rows);
            // The rows count for the last condition group the read checks.
            if let Some(last_condition_group) = read.read.condition_groups.clone().last() {
                let pass_count = &mut self.pass_counts[last_condition_group];
                pass_count.record(progress.rows_checked, progress.rows_passed);
            }
            return Ok(WorkStatus::Ran);
        }
        let mut reads = self.reads.iter();
        let ended = reads.find(|(_, read)| read.rows_awaited == 0 || read.metadata.is_pruned());
        let Some((&row_group_index, _)) = ended else {
            return Ok(WorkStatus::Pending);
        };
        if let Some(next_read) = self.end_read(row_group_index) {
            sender.send(next_read)?;
        }
        Ok(WorkStatus::Ran)
    }

    /// The gate is not done while a row group has a read under way: it
    /// may still have to send on another read of it. The stages after the
    /// gate wait for it.
    fn has_pending_work(&self) -> bool {
        !self.reads.is_empty()
    }
}

/// How many rows were checked against the conditions of one condition
/// group, and how many of them passed.
///
/// The rows of a read are counted for the last group the read checks. For
/// a read that checks several groups, the count therefore says how many
/// rows passed all of them.
#[derive(Default)]
struct PassCount {
    rows_checked: u64,
    rows_passed: u64,
}

impl PassCount {
    /// Adds the rows of one batch: `rows_checked` rows were checked and
    /// `rows_passed` of them passed.
    fn record(&mut self, rows_checked: usize, rows_passed: usize) {
        self.rows_checked += rows_checked as u64;
        self.rows_passed += rows_passed as u64;
        if self.rows_checked > ROWS_COUNTED_BEFORE_HALVING {
            self.rows_checked /= 2;
            self.rows_passed /= 2;
        }
    }

    /// Returns the fraction of rows expected to pass the group.
    ///
    /// Returns 0 for a group no row was checked against yet. A read then
    /// stops at that group and brings its columns alone, which is how the
    /// worker learns the real fraction.
    fn estimate_pass_fraction(&self) -> f64 {
        match self.rows_checked {
            0 => 0.0,
            rows_checked => self.rows_passed as f64 / rows_checked as f64,
        }
    }
}

/// What the gate keeps about one read of a row group, from when it plans
/// the read until it has heard about every batch of it.
struct ReadInProgress {
    read: Arc<Read>,
    /// What the read is decoded through. It names the columns and the rows
    /// of this read.
    metadata: QueryRowGroupMetadata,
    /// How many rows of this read the gate has not heard about yet. The
    /// read ends when this reaches 0.
    rows_awaited: usize,
    /// The rows that passed this read's conditions so far, as the
    /// `FetchingFilter`s sent them: one entry for each decoded batch that
    /// had passing rows. They become the next read's
    /// `filter_columns_of_passing_rows`. A last read's rows are emitted
    /// instead, so it keeps this empty.
    passing_rows: Vec<RecordBatch>,
}

/// For each row group of the table, the read under way for it, if there
/// is one. Every worker of the scan shares it.
///
/// A gate puts a read here before it sends the read on. The
/// `FetchingFilter` that gets a decoded batch, on whichever worker, finds
/// the batch's read here.
#[derive(Clone)]
pub(super) struct ReadsUnderWay(Arc<[RwLock<Option<Arc<Read>>>]>);

impl ReadsUnderWay {
    /// Creates the reads under way of a scan of a table with
    /// `row_group_count` row groups: none yet.
    pub(super) fn new(row_group_count: usize) -> Self {
        Self((0..row_group_count).map(|_| RwLock::new(None)).collect())
    }

    /// Sets the read under way for the row group at `row_group_index`.
    /// `None` when its last read has ended.
    fn set(&self, row_group_index: usize, read: Option<Arc<Read>>) {
        let mut read_under_way = self.0[row_group_index].write();
        *read_under_way
            .as_deref_mut()
            .expect("no holder of the lock panics") = read;
    }

    /// Returns the read under way for the row group at `row_group_index`.
    pub(super) fn get(&self, row_group_index: usize) -> Arc<Read> {
        let read = self.0[row_group_index].read();
        let read = read.expect("no holder of the lock panics").clone();
        read.expect("a decoded batch belongs to a read under way")
    }
}

/// What a `FetchingFilter` needs to know about the read a decoded batch
/// belongs to.
pub(super) struct Read {
    /// The condition groups the rows of this read are checked against.
    pub(super) condition_groups: Range<usize>,
    /// Whether this is the row group's last read. A last read brings every
    /// column still missing, so the rows that pass it are complete and are
    /// emitted.
    pub(super) is_last: bool,
    /// The filter columns the earlier reads brought, for the rows this
    /// read decodes: the rows that passed every earlier read. Empty in a
    /// first read.
    ///
    /// The rows are held in several batches, one for each decoded batch of
    /// the read before that had passing rows. The batches are in ascending
    /// order of row position, and so are the rows in each.
    ///
    /// A batch holds the first columns in the plan's read order, as far as
    /// the earlier reads got. After them comes a last column with the
    /// position of each row in the row group ([`row_index`] reads it).
    ///
    /// Only columns that a condition reads are ever held here. The columns
    /// no condition reads come with a row group's last read, whose rows
    /// are emitted.
    filter_columns_of_passing_rows: Vec<RecordBatch>,
}

impl Read {
    /// Puts the columns of `passing_rows` after the filter columns the
    /// earlier reads brought for the same rows. `passing_rows` are the
    /// rows of one decoded batch of this read that passed its conditions.
    ///
    /// The result is laid out like `filter_columns_of_passing_rows`: the
    /// first columns in the plan's read order, up to the last one this
    /// read brings, and then the row position column.
    ///
    /// `passing_rows` holds the columns this read brings, then a last
    /// column that tells which rows it holds. In
    /// a first read, that is the position of each row in the row group. In
    /// a later read, it is the index of each row among the rows of
    /// `filter_columns_of_passing_rows`, counted over its batches in
    /// order, and the indices ascend.
    ///
    /// `rows_in_kept_batches` is scratch space the caller keeps between
    /// calls.
    pub(super) fn join_filter_columns(
        &self,
        passing_rows: &RecordBatch,
        rows_in_kept_batches: &mut Vec<(u32, u32)>,
        allocator: &mut SlabAllocator,
    ) -> RecordBatch {
        // The columns this read brings.
        let column_count = row_position_column(passing_rows);
        let fields_of_read = &passing_rows.schema_ref().fields()[..column_count];
        let columns_of_read = &passing_rows.columns()[..column_count];
        let kept = &self.filter_columns_of_passing_rows;
        if kept.is_empty() {
            // A first read. Nothing is kept yet, and the rows come with
            // their positions in the row group.
            return passing_rows.clone();
        }

        // Find each row in the kept batches: the batch, and the row in it.
        rows_in_kept_batches.clear();
        let mut kept_batch = 0;
        let mut first_row_of_kept_batch = 0;
        for &row in row_index(passing_rows).values() {
            while row as usize >= first_row_of_kept_batch + kept[kept_batch].num_rows() {
                first_row_of_kept_batch += kept[kept_batch].num_rows();
                kept_batch += 1;
            }
            let row_in_kept_batch = row - first_row_of_kept_batch as u32;
            rows_in_kept_batches.push((kept_batch as u32, row_in_kept_batch));
        }
        // Copy the kept columns of those rows. The last kept column is
        // the row position column. It stays last, after the columns of
        // this read.
        let mut fields = kept[0].schema_ref().fields().to_vec();
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(fields.len() + column_count);
        for column in 0..fields.len() {
            let chunks: Vec<&ArrayRef> = kept.iter().map(|batch| batch.column(column)).collect();
            let taken = take_chunked(allocator, &chunks, rows_in_kept_batches);
            columns.push(taken.expect("one read's batches share their types"));
        }
        let position_column = fields.len() - 1;
        fields.splice(
            position_column..position_column,
            fields_of_read.iter().cloned(),
        );
        columns.splice(
            position_column..position_column,
            columns_of_read.iter().cloned(),
        );
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .expect("each column comes with its own field")
    }
}
