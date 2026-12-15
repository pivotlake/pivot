//! Merges sorted runs into one sorted sequence, with every worker taking part.
//!
//! # The problem
//!
//! A *run* is a sequence of record batches whose rows are already in sort
//! key order. Sorting a large input first produces many runs: each worker
//! sorts the rows it receives a slice at a time, and each sorted slice is a
//! run. Every run is sorted, but every run holds keys from the whole range
//! of keys, so the runs still have to be merged into one sequence.
//!
//! [`KWayMergePlan`] plans one such merge. A merge of no runs has no output.
//! A merge of one run, or of runs that already follow one another in key
//! order, returns its input without copying it. Every other merge becomes a
//! list of [`KWayMergeTask`]s, which workers run at the same time and in any
//! order.
//!
//! # Merge tasks and boundaries
//!
//! The merged output is divided into consecutive ranges of keys, and each
//! range is one *merge task*. The first merge task produces the rows with
//! the lowest keys, the second the rows after those, and so on. A merge task
//! needs nothing from the other merge tasks, and the merged output is the
//! tasks' outputs one after another.
//!
//! The place where one merge task ends and the next begins is a *boundary*.
//! Every run is sorted, so a boundary is one position in each run:
//!
//! ```text
//!                  boundary     boundary
//!                     |            |
//!   run A:   2  9 14  |  21 30     |  41 55
//!   run B:   5 17 19  |  22 28     |  35 50
//!   run C:   3 11     |  26 33     |  47 60
//!
//!            task 1       task 2      task 3
//! ```
//!
//! A boundary is one particular row of one run. In every run, the rows that
//! sort before that row are on the earlier task's side, and a binary search
//! of the run finds how many those are. A row with the same key as the
//! boundary row is placed by its run: in a run before the boundary row's
//! run it goes to the earlier task, and in a run after it to the later
//! task. That gives every row one side of every boundary. So two merge
//! tasks that look for the same boundary separately find the same
//! positions, and no row is produced twice or left out. SQL promises no
//! order among rows with equal keys, and callers must not rely on this one.
//!
//! # How many merge tasks a merge gets
//!
//! ```text
//! smallest merge task  =  max(8,192 rows, 128 rows x number of runs)
//! merge tasks          =  min(total rows / smallest merge task, 4 x workers)
//! rows planned per merge task  =  total rows / merge tasks
//! ```
//!
//! Both divisions round up. The reason for each term:
//!
//! * **4 x workers** ([`TASKS_PER_WORKER`]). More merge tasks than workers
//!   are needed because the tasks do not come out the same size (see "How
//!   large a merge task can get"). A worker that got a small task must find
//!   another one to take, or it idles while the others finish. Four tasks to
//!   a worker even that out. More tasks than that would make each one
//!   smaller, and the smaller a task is planned, the further over it can
//!   come out.
//! * **8,192 rows** ([`MERGE_SLICE_ROWS`]). The output is written as record
//!   batches of that many rows. A merge task that produced less than one
//!   batch would add work without adding anything a worker could do in
//!   parallel, so a small merge gets fewer merge tasks than `4 x workers`.
//! * **128 rows x number of runs** ([`TASK_ROWS_PER_RUN`]). A merge task has
//!   to find its two boundaries in every run, whether it ends up taking many
//!   rows from a run or none. With very many runs, a small merge task would
//!   spend longer searching than merging. So a merge task is planned to
//!   merge at least 128 rows for every run it has to search. With runs of
//!   the usual length this term never decides anything; it does when a merge
//!   has many short runs (the last row of the table below).
//!
//! # Where the boundaries come from
//!
//! A boundary has to be found in every run whichever way it was chosen, so
//! every way costs the same searches: one in each run for each boundary.
//! The ways differ in who makes those searches and in what they need first.
//!
//! 1. **Cut exactly, while the plan is built.** The plan cuts the runs so
//!    that no merge task gets more rows than planned (see
//!    [`split_into_key_ranges`]). This needs no sample and gives exactly
//!    the planned sizes, so it does the least work of the three. Its one
//!    drawback is that every search is made by the one thread that builds
//!    the plan. That is `merge tasks x runs` searches, and it is quick in
//!    two cases, which are the ones that use it:
//!
//!    * a merge of at most [`MAX_ROWS_PLANNED_EXACTLY`] rows in at most
//!      [`MAX_RUNS_PLANNED_EXACTLY`] runs, where the runs are short enough
//!      for a search to stay in a core's cache;
//!    * a merge of at most [`MAX_RUNS_ALWAYS_PLANNED_EXACTLY`] runs,
//!      however many rows they hold.
//!
//!    A cut halves what is left, so the tasks get between half the planned
//!    rows and all of them, and there can be up to twice as many as planned.
//!
//!    The first kind of merge is also never planned with merge tasks larger
//!    than one sort chunk (see "Inside a merge task"), even where
//!    `4 x workers` asks for fewer and larger ones. The plan is making exact
//!    cuts anyway, and cutting all the way down means no merge task has to
//!    cut again.
//! 2. **From a sample the workers took.** For every other merge whose
//!    caller provides one (see [`KWayMergePlan::needs_sorted_sample`] and
//!    [`KWayMergePlan::try_new_from_sorted_sample`]). The workers set aside
//!    the first row of every run and every [`RUN_SAMPLE_STRIDE`]-th row
//!    after it (see [`RunSampler`]). They then sort all those sampled rows,
//!    as a merge of their own, before this merge is planned. The plan takes
//!    the sampled rows at even steps through that sorted sample as
//!    boundaries, and each merge task finds its two boundaries in the runs.
//!    No part of this is done by one thread alone.
//! 3. **From a sample the plan takes itself.** For a merge that is too
//!    large to cut exactly and whose caller provides no sample. The plan
//!    reads every so-many-th row of the runs, sorts those sampled rows, and
//!    takes the rows at even steps through the sorted sample as boundaries,
//!    [`SAMPLES_PER_TASK`] sampled rows to a merge task. Each merge task
//!    then finds its own two boundaries in the runs. This sample is small,
//!    because one thread takes and sorts it, and with many runs a small
//!    sample can leave a few merge tasks with most of the rows (see below).
//!
//! # How large a merge task can get
//!
//! A merge task whose boundaries come from a sample does not get exactly
//! the rows it was planned to get.
//!
//! Each sampled row stands for a stretch of its run: the rows from it up to
//! the run's next sampled row. Taking boundaries at even steps through the
//! sorted sample gives every merge task the same number of sampled rows.
//! But of every run, the rows between two of its sampled rows can lie on
//! either side of a boundary, and the sample cannot say on which. So a
//! merge task can get up to one such stretch more than planned from every
//! run:
//!
//! ```text
//! largest merge task  <  rows planned per merge task
//!                        + rows between two sampled rows of a run x number of runs
//! ```
//!
//! This is reached in practice, not only on paper. Runs made from the same
//! data resemble each other: their rows at the same row number have nearly
//! the same key. Their sampled rows therefore arrive in the sorted sample in
//! clusters, one row of every run to a cluster, and a boundary that falls in
//! the middle of a cluster puts the whole stretch after it, for every run,
//! on one side.
//!
//! A merge task can also get far fewer rows than planned, down to none.
//! That costs nothing: the task just finishes at once.
//!
//! With the workers' sample the stretch is [`RUN_SAMPLE_STRIDE`] rows, which
//! gives the last column of the table below. With the plan's own sample the
//! stretch is about the planned rows divided by [`SAMPLES_PER_TASK`], so a
//! merge task can come out `1 + runs / 64` times as large as planned. That
//! is why the plan's own sample is used only up to that many runs.
//!
//! # Inside a merge task
//!
//! A merge task does not merge its rows one at a time, and it does not sort
//! them all at once either, because their keys would not fit in a core's
//! cache. It cuts its key range into smaller key ranges, the *sort chunks*
//! (cut the same exact way as in 1 above). For each sort chunk it sorts the
//! positions of the chunk's rows by their keys and then copies every column
//! once, in that order, into output record batches. The number of runs adds
//! no copies of the row data.
//!
//! ```text
//! rows in a sort chunk  =  max(8,192, 128 x number of runs)
//! ```
//!
//! Every sort chunk has costs that depend on the number of runs and not on
//! its rows: a search in every run to cut it out, and binding the key
//! readers and the row copy to the batches of every run. A sort chunk
//! therefore holds at least [`SORT_CHUNK_ROWS_PER_RUN`] rows for every run,
//! which spreads those costs over enough rows. A sort of 67 million rows in
//! 512 runs on 16 workers took 353 ms with 16 rows for every run, 310 ms
//! with 64, and 302 ms with 128 or with 256.
//!
//! Sort chunks cannot be left out altogether. When each merge task sorted
//! all its rows in one call, about a million of them, that sort took 354 ms.
//! Cutting a key range out of sorted runs moves no rows: it is a search in
//! every run. A sort that is handed all the rows at once has to do the same
//! division by moving every key several times through memory that does not
//! fit in a core's cache.
//!
//! # Examples
//!
//! Runs are 131,072 rows each except in the last row. "Largest" is for
//! boundaries from the workers' sample, a sampled row every 512 rows.
//!
//! ```text
//! workers  total rows      runs    smallest     merge   rows planned   largest a merge
//!                                  merge task   tasks   per task       task can get
//! -------  --------------  ------  -----------  ------  -------------  --------------------
//!      16       1,048,576       8        8,192      64          8,192   8,192 (cut exactly)
//!      16      67,108,864     512       65,536      64      1,048,576   1,310,720  (1.25x)
//!      16   1,073,741,824   8,192    1,048,576      64     16,777,216  20,971,520  (1.25x)
//!     192      67,108,864     512       65,536     768         87,382     349,526  (4.0x)
//!     192   1,073,741,824   8,192    1,048,576     768      1,398,102   5,592,406  (4.0x)
//!     192      10,000,000  10,000    1,280,000       8      1,250,000   6,370,000  (5.1x)
//! ```
//!
//! The first row is small enough to be cut exactly, so its merge tasks are
//! cut down to one sort chunk of 8,192 rows, and there are 128 to 256 of
//! them where the rule alone would give 64. In the next four rows
//! `4 x workers` decides the number of merge tasks. The last row is 10,000
//! runs of 1,000 rows each, where the 128 rows for every run decide it:
//! without that term, 768 merge tasks would each search 10,000 runs to
//! merge about 13,000 rows.

use std::borrow::Borrow;
use std::cmp::Ordering;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, OnceLock};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::ArrowError;

use crate::arrays::take_chunked;
use crate::memory::SlabAllocator;
use crate::numa::dominant_node;
use crate::operations::channels::NodeIdOutput;
use crate::operations::unary::order_by_limit::OrderBy;

use super::ChunkedRowSorter;
use super::batch_sort::MERGE_SLICE_ROWS;
use super::keys::{KeyOrdering, RunRow};
use super::run_sample::RunSampler;

/// How many merge tasks a merge is divided into for every worker that runs
/// them, unless that would make the merge tasks too small (see "How many
/// merge tasks a merge gets" in the module docs).
const TASKS_PER_WORKER: usize = 4;

/// The fewest rows a merge task is planned to merge for every run of the
/// merge. Finding the task's boundaries takes a binary search in every run,
/// and with this many rows of every run to merge afterwards, the searches
/// are a small part of the task.
const TASK_ROWS_PER_RUN: usize = 128;

/// The fewest rows a sort chunk holds for every run of the merge (see "Inside
/// a merge task" in the module docs). Fewer make the work that every sort
/// chunk does once for every run a large part of the sort; more did not
/// measure faster.
const SORT_CHUNK_ROWS_PER_RUN: usize = 128;

/// The most rows a merge may have for its boundaries to be cut exactly while
/// the plan is built, which is 256 output record batches. Cutting exactly
/// takes a search in every run for every boundary on the thread that builds
/// the plan. For a merge this small that costs less than taking and sorting
/// a sample would.
const MAX_ROWS_PLANNED_EXACTLY: usize = 256 * MERGE_SLICE_ROWS;

/// The most runs a merge may have for its boundaries to be cut exactly while
/// the plan is built (see [`MAX_ROWS_PLANNED_EXACTLY`]).
const MAX_RUNS_PLANNED_EXACTLY: usize = 64;

/// With at most this many runs, a merge has its boundaries cut exactly while
/// the plan is built however many rows it has. The merge of the outputs of
/// the NUMA nodes is one: it has a run for every node. Cutting exactly takes
/// a search in every run for every boundary, which with so few runs is a few
/// thousand searches at most.
const MAX_RUNS_ALWAYS_PLANNED_EXACTLY: usize = 4;

/// How many sampled rows lie between two neighbouring boundaries that a plan
/// picks from a sample it takes itself.
///
/// For every run, the rows between two of its sampled rows can fall on
/// either side of a boundary. So a merge task can get more rows than it was
/// planned to get by one such stretch per run: with as many runs as this
/// constant, twice the planned rows, and with more runs more than that.
const SAMPLES_PER_TASK: usize = 64;

/// How many rows lie between two neighbouring rows of a run that the workers
/// sample while they make the run (see [`KWayMergePlan::needs_sorted_sample`]).
///
/// A merge task whose boundaries come from that sample can get up to this
/// many rows more than it was planned to get for every run of the merge (see
/// "How large a merge task can get" in the module docs). A smaller number
/// tightens that and makes the sample larger: one row in every 512 is
/// sampled.
pub(super) const RUN_SAMPLE_STRIDE: usize = 512;

/// How many of the workers' sampled rows a merge task reads, for every run of
/// the merge, to find where its boundary falls in each run (see
/// [`SortedRunSample::find_rows_to_search`]). Runs that hold the same range
/// of keys each have one sampled row in about as many sampled rows as there
/// are runs, so a few times that reaches nearly all of them.
const BOUNDARY_SCAN_SAMPLES_PER_RUN: usize = 4;

/// The sorted sample that the workers took of the runs of a merge, as the
/// batches a [`RunSampler`] returns, sorted by its sample sort key.
struct SortedRunSample {
    /// The number each run was sampled under, in the order of the runs.
    /// They ascend, so rows with equal keys are in the same order in the
    /// sample as the boundary searches put them in.
    run_numbers: Vec<u32>,
    batches: Vec<RecordBatch>,
    /// How many sampled rows the batches before each batch hold.
    first_rank_by_batch: Vec<usize>,
    sample_count: usize,
}

impl SortedRunSample {
    fn new(run_numbers: &[u32], batches: Vec<RecordBatch>) -> Self {
        let mut first_rank_by_batch = Vec::with_capacity(batches.len());
        let mut sample_count = 0;
        for batch in &batches {
            first_rank_by_batch.push(sample_count);
            sample_count += batch.num_rows();
        }
        Self {
            run_numbers: run_numbers.to_vec(),
            batches,
            first_rank_by_batch,
            sample_count,
        }
    }

    /// Which of the runs being merged was sampled under `run_number`.
    fn find_run(&self, run_number: u32) -> usize {
        self.run_numbers
            .binary_search(&run_number)
            .expect("a sampled row is of one of the runs being merged")
    }

    /// The run, and the row within it, of the sampled row at `rank` in the
    /// sorted sample.
    fn locate_sampled_row(&self, rank: usize) -> (usize, usize) {
        let batch_index = self
            .first_rank_by_batch
            .partition_point(|&first| first <= rank)
            - 1;
        let positions = RunSampler::read_sampled_row_positions(&self.batches[batch_index]);
        let (run_number, run_row) = RunSampler::decode_sampled_row_position(
            positions[rank - self.first_rank_by_batch[batch_index]],
        );
        (self.find_run(run_number), run_row)
    }

    /// For every run, the rows among which the sampled row at
    /// `boundary_rank` of the sorted sample falls.
    ///
    /// The sampled rows just before that rank say where. The last row of a
    /// run among them sorts before the boundary, and the run's next sampled
    /// row, [`RUN_SAMPLE_STRIDE`] rows later, sorts after it, so the
    /// boundary falls among the rows between those two. Only the
    /// [`BOUNDARY_SCAN_SAMPLES_PER_RUN`] sampled rows per run before the
    /// rank are read. A run with none of its rows among them keeps all its
    /// rows to search.
    fn find_rows_to_search(
        &self,
        boundary_rank: usize,
        run_indexes: &[RunIndex],
    ) -> Vec<Range<usize>> {
        let mut rows_to_search: Vec<Range<usize>> =
            run_indexes.iter().map(|run| 0..run.row_count).collect();
        let mut run_is_narrowed = vec![false; run_indexes.len()];
        let mut runs_to_narrow = run_indexes.len();
        let first_scanned_rank =
            boundary_rank.saturating_sub(BOUNDARY_SCAN_SAMPLES_PER_RUN * run_indexes.len());
        let end_batch = self
            .first_rank_by_batch
            .partition_point(|&first| first < boundary_rank);
        'batches: for batch_index in (0..end_batch).rev() {
            let first_rank = self.first_rank_by_batch[batch_index];
            let positions = RunSampler::read_sampled_row_positions(&self.batches[batch_index]);
            let scanned_rows = first_scanned_rank.saturating_sub(first_rank)
                ..(boundary_rank - first_rank).min(positions.len());
            for &position in positions[scanned_rows].iter().rev() {
                let (run_number, run_row) = RunSampler::decode_sampled_row_position(position);
                let run = self.find_run(run_number);
                if run_is_narrowed[run] {
                    continue;
                }
                run_is_narrowed[run] = true;
                let next_sampled_row =
                    (run_row + RUN_SAMPLE_STRIDE).min(run_indexes[run].row_count);
                rows_to_search[run] = run_row + 1..next_sampled_row;
                runs_to_narrow -= 1;
                if runs_to_narrow == 0 {
                    break 'batches;
                }
            }
            if first_rank <= first_scanned_rank {
                break;
            }
        }
        rows_to_search
    }
}

/// Where each merge task's key range ends and the next task's begins.
enum MergeTaskBoundaries {
    /// Found while the plan was built: for each boundary, how many rows of
    /// each run sort before it.
    Planned(Vec<Vec<usize>>),
    /// Picked from a sample, for the merge tasks to find in the runs.
    Sampled(SampledBoundaries),
}

/// Boundaries between merge tasks that are rows of a sorted sample of the
/// runs.
struct SampledBoundaries {
    boundaries: Vec<SampledBoundary>,
    sample: BoundarySample,
}

/// The sorted sample that boundaries were picked from, which says where in
/// each run to look for a boundary.
enum BoundarySample {
    /// The sample a plan takes itself, as the ranks its rows got.
    TakenByPlan {
        /// How many rows lie between two neighbouring sampled rows of a
        /// run.
        sample_gap: usize,
        /// Which row of each run is its first sampled row. A run shorter
        /// than this has no sampled row.
        first_sample_row_by_run: Vec<usize>,
        /// The ranks each run's sampled rows have in the sorted sample,
        /// lowest first, which is also the order of the rows in the run.
        sample_ranks_by_run: Vec<Vec<usize>>,
    },
    /// The sample the workers took of the runs.
    TakenByWorkers(SortedRunSample),
}

impl BoundarySample {
    /// For every run, the rows among which `boundary` falls.
    ///
    /// A run's sampled rows that rank below the boundary sort before it, and
    /// the rest sort after it. So the boundary falls between two
    /// neighbouring sampled rows of the run, and only the rows between those
    /// have to be searched.
    fn find_rows_to_search(
        &self,
        boundary: &SampledBoundary,
        run_indexes: &[RunIndex],
    ) -> Vec<Range<usize>> {
        let (sample_gap, first_sample_row_by_run, sample_ranks_by_run) = match self {
            Self::TakenByWorkers(sorted_sample) => {
                return sorted_sample.find_rows_to_search(boundary.sample_rank, run_indexes);
            }
            Self::TakenByPlan {
                sample_gap,
                first_sample_row_by_run,
                sample_ranks_by_run,
            } => (sample_gap, first_sample_row_by_run, sample_ranks_by_run),
        };
        run_indexes
            .iter()
            .enumerate()
            .map(|(run_index, run)| {
                let sample_ranks = &sample_ranks_by_run[run_index];
                let samples_before =
                    sample_ranks.partition_point(|&rank| rank < boundary.sample_rank);
                let first_sample_row = first_sample_row_by_run[run_index];
                Range {
                    start: match samples_before {
                        0 => 0,
                        _ => first_sample_row + (samples_before - 1) * sample_gap + 1,
                    },
                    end: if samples_before == sample_ranks.len() {
                        run.row_count
                    } else {
                        first_sample_row + samples_before * sample_gap
                    },
                }
            })
            .collect()
    }
}

/// A sampled row that is the boundary between two merge tasks. The rows that
/// sort before it belong to the earlier task.
struct SampledBoundary {
    /// The sampled row's rank in the sorted sample.
    sample_rank: usize,
    /// The run the sampled row is in, and which row of that run it is.
    run: usize,
    run_row: usize,
    /// The sampled row's position in the plan's batches.
    position: RunRow,
    /// How many rows of each run sort before the sampled row. The first of
    /// the two neighbouring merge tasks to need them finds them.
    run_rows_before: OnceLock<Vec<usize>>,
}

/// An immutable plan for merging sorted runs.
struct ParallelKWayMerge {
    order_by: Arc<[OrderBy]>,
    /// Compares rows of `batches` with each other. It points into the
    /// batches' buffers, and is declared before them so that it is dropped
    /// first.
    ordering: KeyOrdering<'static>,
    batches: Vec<RecordBatch>,
    run_indexes: Vec<RunIndex>,
    /// The NUMA node each merge task runs on. There is one entry per merge
    /// task, in key order.
    task_nodes: Vec<usize>,
    /// The boundary between each merge task and the next, so one fewer than
    /// there are merge tasks.
    boundaries: MergeTaskBoundaries,
    /// The most rows that are ordered and gathered in one go.
    sort_chunk_rows: usize,
    row_count: usize,
}

impl ParallelKWayMerge {
    /// Plans the merge of `runs` for 16 workers. Every run may contain several
    /// batches, but its rows must already be ordered by `order_by`.
    #[cfg(test)]
    fn try_new(order_by: Arc<[OrderBy]>, runs: Vec<Vec<RecordBatch>>) -> Result<Self, ArrowError> {
        let run_count = runs.len();
        Self::try_new_on_nodes(order_by, runs, vec![0; run_count], 1, 16, None)
    }

    /// Plans the merge of `runs`, run `i` of which is on NUMA node
    /// `run_nodes[i]`, for `worker_count` workers to run. With
    /// `sorted_sample`, the boundaries between the merge tasks are taken
    /// from it.
    fn try_new_on_nodes(
        order_by: Arc<[OrderBy]>,
        runs: Vec<Vec<RecordBatch>>,
        run_nodes: Vec<usize>,
        node_count: usize,
        worker_count: usize,
        sorted_sample: Option<SortedRunSample>,
    ) -> Result<Self, ArrowError> {
        assert!(node_count > 0, "a merge needs at least one NUMA node");
        assert!(worker_count > 0, "a merge needs at least one worker");
        assert_eq!(runs.len(), run_nodes.len());
        assert!(run_nodes.iter().all(|&node| node < node_count));
        let run_indexes = build_run_indexes(&runs);
        let run_count = run_indexes.len();
        let row_count: usize = run_indexes.iter().map(|index| index.row_count).sum();
        let batches = runs.into_iter().flatten().collect::<Vec<_>>();
        let ordering = KeyOrdering::try_new(&order_by, &batches, &batches)?;

        let sort_chunk_rows = MERGE_SLICE_ROWS.max(SORT_CHUNK_ROWS_PER_RUN * run_count);
        // Four merge tasks for every worker, or fewer when that would make
        // a merge task smaller than a record batch or smaller than 128 rows
        // for every run. The module docs give the reason for each term.
        let smallest_task_rows = MERGE_SLICE_ROWS.max(TASK_ROWS_PER_RUN * run_count);
        let task_count = row_count
            .div_ceil(smallest_task_rows)
            .min(TASKS_PER_WORKER * worker_count);
        // The rows planned per merge task.
        let task_rows = row_count.div_ceil(task_count.max(1)).max(1);
        let is_small_merge =
            row_count <= MAX_ROWS_PLANNED_EXACTLY && run_count <= MAX_RUNS_PLANNED_EXACTLY;
        let (task_nodes, boundaries) = if let Some(sorted_sample) = sorted_sample {
            Self::take_boundaries_from_sorted_sample(
                sorted_sample,
                &run_indexes,
                &run_nodes,
                node_count,
                task_rows,
            )
        } else if is_small_merge {
            // A merge task larger than a sort chunk cuts itself into sort
            // chunks when it runs. Before it can cut, it has to work out
            // where every run's batches are within its own stretch of the
            // runs and bind the key readers to them, which takes as long for
            // a few thousand rows as for a million. In a merge this small
            // that is a measurable part of the work: three window scenarios
            // that merge each bucket separately ran 0.8% to 1.3% slower with
            // it. So the plan, which is cutting exactly anyway, cuts all the
            // way down to sort chunks, and each merge task is a single sort.
            Self::plan_boundaries(
                &ordering,
                &run_indexes,
                &run_nodes,
                node_count,
                task_rows.min(sort_chunk_rows),
            )
        } else if run_count <= MAX_RUNS_ALWAYS_PLANNED_EXACTLY {
            Self::plan_boundaries(&ordering, &run_indexes, &run_nodes, node_count, task_rows)
        } else {
            Self::sample_boundaries(
                &order_by,
                &batches,
                &run_indexes,
                &run_nodes,
                node_count,
                task_rows,
            )?
        };

        // SAFETY: the ordering points into the buffers of the batches'
        // arrays. Those are reference counted and stay where they are when
        // `batches` moves into the plan, and the plan holds the batches,
        // unchanged, for as long as it holds the ordering.
        let ordering =
            unsafe { std::mem::transmute::<KeyOrdering<'_>, KeyOrdering<'static>>(ordering) };
        Ok(Self {
            order_by,
            ordering,
            batches,
            run_indexes,
            task_nodes,
            boundaries,
            sort_chunk_rows,
            row_count,
        })
    }

    /// Divides the merge of the runs into merge tasks of at most `task_rows`
    /// rows, and returns each task's node with the boundaries between the
    /// tasks.
    fn plan_boundaries(
        ordering: &KeyOrdering,
        run_indexes: &[RunIndex],
        run_nodes: &[usize],
        node_count: usize,
        task_rows: usize,
    ) -> (Vec<usize>, MergeTaskBoundaries) {
        let all_run_rows = run_indexes
            .iter()
            .map(|index| 0..index.row_count)
            .collect::<Vec<_>>();
        let mut run_rows_by_task = Vec::new();
        split_into_key_ranges(
            ordering,
            run_indexes,
            all_run_rows,
            task_rows,
            &mut run_rows_by_task,
        );
        // A merge task goes to the node that holds most of its rows.
        let task_nodes = run_rows_by_task
            .iter()
            .map(|run_rows| {
                let mut rows_by_node = vec![0usize; node_count];
                for (rows, &node) in run_rows.iter().zip(run_nodes) {
                    rows_by_node[node] += rows.len();
                }
                dominant_node(&rows_by_node)
            })
            .collect();
        // A merge task starts in every run where the task before it ends.
        let run_rows_before_boundaries = run_rows_by_task
            .iter()
            .skip(1)
            .map(|run_rows| run_rows.iter().map(|rows| rows.start).collect())
            .collect();
        (
            task_nodes,
            MergeTaskBoundaries::Planned(run_rows_before_boundaries),
        )
    }

    /// Picks the boundaries between merge tasks of about `task_rows` rows
    /// from a sample of the runs' rows, and returns each task's node with
    /// the boundaries.
    fn sample_boundaries(
        order_by: &[OrderBy],
        batches: &[RecordBatch],
        run_indexes: &[RunIndex],
        run_nodes: &[usize],
        node_count: usize,
        task_rows: usize,
    ) -> Result<(Vec<usize>, MergeTaskBoundaries), ArrowError> {
        let row_count: usize = run_indexes.iter().map(|index| index.row_count).sum();
        // The sample only estimates how many rows a merge task gets. Tasks
        // are aimed an eighth under `task_rows`, so that few come out over
        // it.
        let task_count = row_count.div_ceil(task_rows - task_rows / 8);

        // Every `sample_gap`-th row of the runs laid end to end, as a
        // `(batch, row)` position. Each run's samples are in key order.
        let sample_gap = (row_count / (task_count * SAMPLES_PER_TASK)).max(1);
        let mut samples = Vec::new();
        let mut first_sample_row_by_run = Vec::with_capacity(run_indexes.len());
        let mut sample_count_by_run = Vec::with_capacity(run_indexes.len());
        let mut next_sample_row = sample_gap / 2;
        for run in run_indexes {
            first_sample_row_by_run.push(next_sample_row);
            let sample_count_before_run = samples.len();
            while next_sample_row < run.row_count {
                let position = run.locate(next_sample_row);
                samples.push((position.chunk as u32, position.row as u32));
                next_sample_row += sample_gap;
            }
            next_sample_row -= run.row_count;
            sample_count_by_run.push(samples.len() - sample_count_before_run);
        }
        // Samples with equal keys stay in run order, which is the order the
        // boundary searches give rows with equal keys.
        ChunkedRowSorter::try_new(order_by, batches)?
            .merge_sorted_runs(&mut samples, &sample_count_by_run);

        // The run each sample is in, in sorted order, and for each run the
        // ranks its samples got.
        let sample_runs: Vec<usize> = samples
            .iter()
            .map(|&(batch, _)| {
                run_indexes.partition_point(|run| run.first_batch <= batch as usize) - 1
            })
            .collect();
        let mut sample_ranks_by_run = vec![Vec::new(); run_indexes.len()];
        for (rank, &run) in sample_runs.iter().enumerate() {
            sample_ranks_by_run[run].push(rank);
        }

        // The first sample of every merge task but the first is the boundary
        // before that task.
        let find_first_sample_of_task = |task_index: usize| task_index * samples.len() / task_count;
        let boundaries = (1..task_count)
            .map(|task_index| {
                let sample_rank = find_first_sample_of_task(task_index);
                let (batch, row) = samples[sample_rank];
                let run = sample_runs[sample_rank];
                let batch_in_run = batch as usize - run_indexes[run].first_batch;
                SampledBoundary {
                    sample_rank,
                    run,
                    run_row: run_indexes[run].first_row_by_batch[batch_in_run] + row as usize,
                    position: RunRow {
                        chunk: batch as usize,
                        row: row as usize,
                    },
                    run_rows_before: OnceLock::new(),
                }
            })
            .collect();
        // A merge task goes to the node that holds most of its rows, which
        // is the node of most of its samples.
        let task_nodes = (0..task_count)
            .map(|task_index| {
                let task_samples = find_first_sample_of_task(task_index)
                    ..find_first_sample_of_task(task_index + 1);
                let mut samples_by_node = vec![0usize; node_count];
                for &run in &sample_runs[task_samples] {
                    samples_by_node[run_nodes[run]] += 1;
                }
                dominant_node(&samples_by_node)
            })
            .collect();
        let boundaries = MergeTaskBoundaries::Sampled(SampledBoundaries {
            boundaries,
            sample: BoundarySample::TakenByPlan {
                sample_gap,
                first_sample_row_by_run,
                sample_ranks_by_run,
            },
        });
        Ok((task_nodes, boundaries))
    }

    /// Takes the boundaries between merge tasks of at most `task_rows` rows
    /// from the sample the workers took of the runs, and returns each task's
    /// node with the boundaries.
    ///
    /// The boundaries are the sampled rows at even steps through the sorted
    /// sample, so every merge task gets the same number of sampled rows. A
    /// sampled row stands for the [`RUN_SAMPLE_STRIDE`] rows of its run that
    /// follow it, and for every run fewer rows than that can be on the other
    /// side of a boundary than the run's sampled rows are. So a merge task
    /// gets fewer than `task_rows` plus [`RUN_SAMPLE_STRIDE`] rows for every
    /// run.
    fn take_boundaries_from_sorted_sample(
        sorted_sample: SortedRunSample,
        run_indexes: &[RunIndex],
        run_nodes: &[usize],
        node_count: usize,
        task_rows: usize,
    ) -> (Vec<usize>, MergeTaskBoundaries) {
        let row_count: usize = run_indexes.iter().map(|index| index.row_count).sum();
        let task_count = row_count.div_ceil(task_rows);
        let sample_count = sorted_sample.sample_count;
        assert!(
            sample_count >= task_count,
            "{sample_count} sampled rows cannot divide a merge into {task_count} tasks"
        );

        // The first sample of every merge task but the first is the boundary
        // before that task.
        let find_first_sample_of_task = |task_index: usize| task_index * sample_count / task_count;
        let boundaries = (1..task_count)
            .map(|task_index| {
                let sample_rank = find_first_sample_of_task(task_index);
                let (run, run_row) = sorted_sample.locate_sampled_row(sample_rank);
                SampledBoundary {
                    sample_rank,
                    run,
                    run_row,
                    position: run_indexes[run].locate(run_row),
                    run_rows_before: OnceLock::new(),
                }
            })
            .collect();
        // A merge task goes to the node that holds most of its rows. Which
        // node that is, is read off `SAMPLES_PER_TASK` of the task's sampled
        // rows, spread evenly over them.
        let task_nodes = (0..task_count)
            .map(|task_index| {
                let first_sample = find_first_sample_of_task(task_index);
                let end_sample = find_first_sample_of_task(task_index + 1);
                let step = ((end_sample - first_sample) / SAMPLES_PER_TASK).max(1);
                let mut samples_by_node = vec![0usize; node_count];
                for sample_rank in (first_sample..end_sample).step_by(step) {
                    samples_by_node[run_nodes[sorted_sample.locate_sampled_row(sample_rank).0]] +=
                        1;
                }
                dominant_node(&samples_by_node)
            })
            .collect();
        let boundaries = MergeTaskBoundaries::Sampled(SampledBoundaries {
            boundaries,
            sample: BoundarySample::TakenByWorkers(sorted_sample),
        });
        (task_nodes, boundaries)
    }

    /// Total rows across all input runs.
    fn row_count(&self) -> usize {
        self.row_count
    }

    /// How many rows of each run sort before the boundary between merge task
    /// `boundary_index` and the task after it.
    ///
    /// For a sampled boundary, the sample it was picked from says among
    /// which rows of each run it falls, and only those rows are searched.
    fn find_run_rows_before(&self, boundary_index: usize) -> &[usize] {
        let sampled = match &self.boundaries {
            MergeTaskBoundaries::Planned(run_rows_before_boundaries) => {
                return &run_rows_before_boundaries[boundary_index];
            }
            MergeTaskBoundaries::Sampled(sampled) => sampled,
        };
        let boundary = &sampled.boundaries[boundary_index];
        boundary.run_rows_before.get_or_init(|| {
            let rows_to_search = sampled
                .sample
                .find_rows_to_search(boundary, &self.run_indexes);
            self.run_indexes
                .iter()
                .zip(&rows_to_search)
                .enumerate()
                .map(|(run_index, (run, rows_to_search))| {
                    if run_index == boundary.run {
                        return boundary.run_row;
                    }
                    // Run number gives equal keys one consistent side of
                    // every boundary, the side their samples were sorted to.
                    search_cut(
                        &self.ordering,
                        run,
                        rows_to_search,
                        boundary.position,
                        run_index < boundary.run,
                    )
                })
                .collect()
        })
    }

    /// Merges the rows of merge task `task_index` and returns them in key
    /// order, as record batches of at most [`MERGE_SLICE_ROWS`] rows.
    ///
    /// The task's stretch of every run lies between the boundary before the
    /// task and the one after it. When that is more rows than a sort chunk
    /// holds, it is cut into sort chunks, which takes a search in every run
    /// for every cut. All of those searches are made here, by the worker
    /// that runs the task, so they are spread over the workers.
    fn merge_task_rows(
        &self,
        allocator: &mut SlabAllocator,
        task_index: usize,
    ) -> Result<Vec<RecordBatch>, ArrowError> {
        if task_index >= self.task_nodes.len() {
            return Err(ArrowError::ComputeError(format!(
                "k-way merge task {task_index} is outside a {}-task plan",
                self.task_nodes.len()
            )));
        }
        // The first merge task starts at the first row of every run, and the
        // last one ends at the last.
        let run_rows_before_task = task_index
            .checked_sub(1)
            .map(|boundary_index| self.find_run_rows_before(boundary_index));
        let run_rows_before_next_task =
            (task_index + 1 < self.task_nodes.len()).then(|| self.find_run_rows_before(task_index));
        let task_run_rows: Vec<Range<usize>> = self
            .run_indexes
            .iter()
            .enumerate()
            .map(|(run_index, run)| {
                let start = run_rows_before_task.map_or(0, |run_rows| run_rows[run_index]);
                let end =
                    run_rows_before_next_task.map_or(run.row_count, |run_rows| run_rows[run_index]);
                start..end
            })
            .collect();

        let task_stretches = RunStretches::narrow(&self.batches, &self.run_indexes, &task_run_rows);
        let task_rows: usize = task_stretches.run_rows.iter().map(Range::len).sum();
        if task_rows <= self.sort_chunk_rows {
            return task_stretches.merge_into_batches(&self.order_by, allocator);
        }
        let mut run_rows_by_sort_chunk = Vec::new();
        split_into_key_ranges(
            &KeyOrdering::try_new(
                &self.order_by,
                &task_stretches.batches,
                &task_stretches.batches,
            )?,
            &task_stretches.run_indexes,
            task_stretches.run_rows.clone(),
            self.sort_chunk_rows,
            &mut run_rows_by_sort_chunk,
        );
        let mut task_batches = Vec::with_capacity(run_rows_by_sort_chunk.len());
        for sort_chunk_run_rows in &run_rows_by_sort_chunk {
            let sort_chunk_stretches = RunStretches::narrow(
                &task_stretches.batches,
                &task_stretches.run_indexes,
                sort_chunk_run_rows,
            );
            task_batches
                .extend(sort_chunk_stretches.merge_into_batches(&self.order_by, allocator)?);
        }
        Ok(task_batches)
    }
}

/// A stretch of rows from each of several sorted runs, with only the batches
/// those stretches lie in.
///
/// A merge task reads a stretch of every run, and one of its sort chunks
/// only a few rows of every run. The key readers and the row copy are bound
/// to the batches of a `RunStretches`, so their cost does not grow with the
/// size of the whole merge.
///
/// The batches are borrowed from the plan. Cloning them would write to the
/// reference counts of every batch and column a sort chunk touches, and
/// those counts are shared with the workers on the plan's other merge tasks:
/// each write would take the count's cache line away from them.
struct RunStretches<'batches> {
    /// The batches the stretches lie in, one run's after another's.
    batches: Vec<&'batches RecordBatch>,
    /// Where each run's batches are in `batches`.
    run_indexes: Vec<RunIndex>,
    /// Each run's stretch, as rows of that run's batches in `batches`.
    run_rows: Vec<Range<usize>>,
}

impl<'batches> RunStretches<'batches> {
    /// The stretches `run_rows` of the runs that `run_indexes` locates in
    /// `batches`. A run whose stretch is empty stays in the result without
    /// batches, so that every run keeps its position among the runs.
    fn narrow<Batch: Borrow<RecordBatch>>(
        batches: &'batches [Batch],
        run_indexes: &[RunIndex],
        run_rows: &[Range<usize>],
    ) -> Self {
        let mut stretch_runs: Vec<&'batches [Batch]> = Vec::with_capacity(run_indexes.len());
        let mut stretch_rows = Vec::with_capacity(run_indexes.len());
        for (run, rows) in run_indexes.iter().zip(run_rows) {
            if rows.is_empty() {
                stretch_runs.push(&[]);
                stretch_rows.push(0..0);
                continue;
            }
            let first_batch = run
                .first_row_by_batch
                .partition_point(|&first_row| first_row <= rows.start)
                - 1;
            let end_batch = run
                .first_row_by_batch
                .partition_point(|&first_row| first_row < rows.end);
            let rows_before_first_batch = run.first_row_by_batch[first_batch];
            stretch_runs.push(&batches[run.first_batch + first_batch..run.first_batch + end_batch]);
            stretch_rows
                .push(rows.start - rows_before_first_batch..rows.end - rows_before_first_batch);
        }
        Self {
            run_indexes: build_run_indexes(&stretch_runs),
            batches: stretch_runs
                .into_iter()
                .flatten()
                .map(Borrow::borrow)
                .collect(),
            run_rows: stretch_rows,
        }
    }

    /// Merges the stretches into independently owned record batches of at
    /// most [`MERGE_SLICE_ROWS`] rows, in key order. The batches are of
    /// equal length, give or take a row.
    fn merge_into_batches(
        &self,
        order_by: &[OrderBy],
        allocator: &mut SlabAllocator,
    ) -> Result<Vec<RecordBatch>, ArrowError> {
        // The rows, one run's stretch after another. Each stretch is in key
        // order, so ordering all of them is a merge of the stretches.
        let mut mapping = Vec::with_capacity(self.run_rows.iter().map(Range::len).sum());
        let stretch_lengths: Vec<usize> = self.run_rows.iter().map(Range::len).collect();
        for (run, rows) in self.run_indexes.iter().zip(&self.run_rows) {
            if rows.is_empty() {
                continue;
            }
            let mut position = run.locate(rows.start);
            for _ in 0..rows.len() {
                mapping.push((position.chunk as u32, position.row as u32));
                position.row += 1;
                if position.row == run.rows_by_batch[position.chunk - run.first_batch] {
                    position.chunk += 1;
                    position.row = 0;
                }
            }
        }
        if mapping.is_empty() {
            return Ok(Vec::new());
        }
        ChunkedRowSorter::try_new(order_by, &self.batches)?
            .merge_sorted_runs(&mut mapping, &stretch_lengths);

        let schema = self.batches[0].schema();
        // The batches' columns regrouped per column, which is how a gather
        // across batches reads them.
        let batches_of_column: Vec<Vec<&ArrayRef>> = (0..schema.fields().len())
            .map(|column_index| {
                self.batches
                    .iter()
                    .map(|batch| batch.column(column_index))
                    .collect()
            })
            .collect();
        let output_batch_count = mapping.len().div_ceil(MERGE_SLICE_ROWS);
        mapping
            .chunks(mapping.len().div_ceil(output_batch_count))
            .map(|batch_mapping| {
                let output_columns = batches_of_column
                    .iter()
                    .map(|input_columns| take_chunked(allocator, input_columns, batch_mapping))
                    .collect::<Result<Vec<ArrayRef>, _>>()?;
                RecordBatch::try_new(schema.clone(), output_columns)
            })
            .collect()
    }
}

/// One input run and the NUMA node holding its batches.
pub struct MergeRun {
    batches: Vec<RecordBatch>,
    row_count: usize,
    node_id: usize,
}

impl MergeRun {
    pub fn new(mut batches: Vec<RecordBatch>, node_id: usize) -> Self {
        batches.retain(|batch| batch.num_rows() > 0);
        let row_count = batches.iter().map(RecordBatch::num_rows).sum();
        Self {
            batches,
            row_count,
            node_id,
        }
    }

    pub fn node_id(&self) -> usize {
        self.node_id
    }

    pub fn row_count(&self) -> usize {
        self.row_count
    }
}

/// A batch and the NUMA node on which its rows were materialized.
#[derive(Clone)]
pub struct LocatedBatch {
    batch: RecordBatch,
    node_id: usize,
}

impl LocatedBatch {
    pub fn new(batch: RecordBatch, node_id: usize) -> Self {
        Self { batch, node_id }
    }

    pub fn batch(&self) -> &RecordBatch {
        &self.batch
    }

    pub fn into_batch(self) -> RecordBatch {
        self.batch
    }

    pub fn node_id(&self) -> usize {
        self.node_id
    }
}

/// The ordered batches produced by one merge stage.
#[derive(Clone)]
pub struct MergedOutput {
    batches: Vec<LocatedBatch>,
    row_count: usize,
}

impl MergedOutput {
    pub fn empty() -> Self {
        Self {
            batches: Vec::new(),
            row_count: 0,
        }
    }

    fn from_runs(runs: Vec<MergeRun>) -> Self {
        let row_count = runs.iter().map(|run| run.row_count).sum();
        Self {
            batches: runs
                .into_iter()
                .flat_map(|run| {
                    let node_id = run.node_id;
                    run.batches
                        .into_iter()
                        .map(move |batch| LocatedBatch::new(batch, node_id))
                })
                .collect(),
            row_count,
        }
    }

    pub fn row_count(&self) -> usize {
        self.row_count
    }

    pub fn batches(&self) -> &[LocatedBatch] {
        &self.batches
    }

    pub fn into_batches(self) -> Vec<LocatedBatch> {
        self.batches
    }

    /// Turns node-local output into an input run for the next merge level.
    pub fn into_run(self, node_id: usize) -> MergeRun {
        debug_assert!(self.batches.iter().all(|batch| batch.node_id == node_id));
        MergeRun {
            batches: self
                .batches
                .into_iter()
                .map(LocatedBatch::into_batch)
                .collect(),
            row_count: self.row_count,
            node_id,
        }
    }
}

/// A merge level with explicit no-work cases.
///
/// Empty, one-run, and already concatenated levels return their inputs without
/// allocating or copying arrays. Other levels become independent tasks whose
/// outputs are assembled in key order by the final task.
pub enum KWayMergePlan {
    Empty,
    Identity(MergedOutput),
    Parallel(Vec<KWayMergeTask>),
}

impl KWayMergePlan {
    /// Plans one merge level over runs already sorted by `order_by`.
    /// `node_count` defines the valid node IDs and the available task targets.
    /// `worker_count` is how many workers will run the merge's tasks, which
    /// decides how many merge tasks the merge is divided into.
    pub fn try_new(
        order_by: Arc<[OrderBy]>,
        mut runs: Vec<MergeRun>,
        node_count: usize,
        worker_count: usize,
    ) -> Result<Self, ArrowError> {
        runs.retain(|run| run.row_count > 0);
        Self::try_new_with_sample(order_by, runs, node_count, worker_count, None)
    }

    /// Whether a merge of `run_count` runs that hold `row_count` rows
    /// together should take the boundaries between its merge tasks from a
    /// sample that the workers took of the runs (see
    /// [`try_new_from_sorted_sample`](Self::try_new_from_sorted_sample)).
    ///
    /// It should unless the plan can cut the merge exactly while it is
    /// built, which it does for a small merge and for a merge of very few
    /// runs (see "Where the boundaries come from" in the module docs). A
    /// merge that should have such a sample and is planned without one takes
    /// a small sample itself, and with many runs that can leave a few merge
    /// tasks with most of the rows.
    pub fn needs_sorted_sample(run_count: usize, row_count: usize) -> bool {
        let is_small_merge =
            row_count <= MAX_ROWS_PLANNED_EXACTLY && run_count <= MAX_RUNS_PLANNED_EXACTLY;
        !is_small_merge && run_count > MAX_RUNS_ALWAYS_PLANNED_EXACTLY
    }

    /// Plans one merge level like [`try_new`](Self::try_new), with the
    /// boundaries between the merge tasks taken from `sorted_sample`.
    /// Whatever the runs hold, no merge task then gets more than the rows it
    /// was planned to get plus [`RUN_SAMPLE_STRIDE`] rows for every run.
    ///
    /// `sorted_sample` is the sorted output of the batches a
    /// [`RunSampler`] returned for every run,
    /// and `run_numbers[i]` is the number run `i` was sampled under. The runs
    /// must be in ascending order of those numbers, and none may be empty.
    pub fn try_new_from_sorted_sample(
        order_by: Arc<[OrderBy]>,
        runs: Vec<MergeRun>,
        run_numbers: &[u32],
        sorted_sample: &MergedOutput,
        node_count: usize,
        worker_count: usize,
    ) -> Result<Self, ArrowError> {
        assert_eq!(runs.len(), run_numbers.len());
        assert!(runs.iter().all(|run| run.row_count > 0));
        assert!(run_numbers.windows(2).all(|pair| pair[0] < pair[1]));
        let sorted_sample = SortedRunSample::new(
            run_numbers,
            sorted_sample
                .batches
                .iter()
                .map(|batch| batch.batch().clone())
                .collect(),
        );
        Self::try_new_with_sample(
            order_by,
            runs,
            node_count,
            worker_count,
            Some(sorted_sample),
        )
    }

    fn try_new_with_sample(
        order_by: Arc<[OrderBy]>,
        runs: Vec<MergeRun>,
        node_count: usize,
        worker_count: usize,
        sorted_sample: Option<SortedRunSample>,
    ) -> Result<Self, ArrowError> {
        assert!(node_count > 0, "a merge needs at least one NUMA node");
        assert!(runs.iter().all(|run| run.node_id < node_count));
        if runs.is_empty() {
            return Ok(Self::Empty);
        }
        if order_by.is_empty() || runs_concatenate_in_order(&order_by, &runs)? {
            return Ok(Self::Identity(MergedOutput::from_runs(runs)));
        }
        let run_nodes = runs.iter().map(|run| run.node_id).collect();
        let batches = runs.into_iter().map(|run| run.batches).collect();
        let plan = ParallelKWayMerge::try_new_on_nodes(
            order_by,
            batches,
            run_nodes,
            node_count,
            worker_count,
            sorted_sample,
        )?;
        let task_count = plan.task_nodes.len();
        let stage = Arc::new(KWayMergeStage {
            output: (0..task_count).map(|_| OnceLock::new()).collect(),
            remaining: AtomicUsize::new(task_count),
            plan,
        });
        Ok(Self::Parallel(
            (0..task_count)
                .map(|task_index| KWayMergeTask {
                    stage: stage.clone(),
                    task_index,
                })
                .collect(),
        ))
    }
}

fn runs_concatenate_in_order(order_by: &[OrderBy], runs: &[MergeRun]) -> Result<bool, ArrowError> {
    for adjacent in runs.windows(2) {
        let left_batch = adjacent[0].batches.last().expect("empty runs were removed");
        let right_batch = adjacent[1]
            .batches
            .first()
            .expect("empty runs were removed");
        let left = std::slice::from_ref(left_batch);
        let right = std::slice::from_ref(right_batch);
        let left_row = RunRow {
            chunk: 0,
            row: left_batch.num_rows() - 1,
        };
        let right_row = RunRow { chunk: 0, row: 0 };
        let ordering = KeyOrdering::try_new(order_by, left, right)?;
        if ordering.compare(left_row, right_row) == Ordering::Greater {
            return Ok(false);
        }
    }
    Ok(true)
}

struct KWayMergeStage {
    plan: ParallelKWayMerge,
    /// The merged batches of each merge task, set when the task has run.
    output: Box<[OnceLock<Vec<LocatedBatch>>]>,
    /// How many merge tasks have not run yet.
    remaining: AtomicUsize,
}

/// The merge of one key range of a merge level's output, which runs
/// independently of the level's other merge tasks.
pub struct KWayMergeTask {
    stage: Arc<KWayMergeStage>,
    task_index: usize,
}

impl KWayMergeTask {
    pub fn execute(
        self,
        allocator: &mut SlabAllocator,
    ) -> Result<Option<MergedOutput>, ArrowError> {
        let node_id = self.node_id();
        let task_batches = self
            .stage
            .plan
            .merge_task_rows(allocator, self.task_index)?
            .into_iter()
            .map(|batch| LocatedBatch::new(batch, node_id))
            .collect();
        self.stage.output[self.task_index]
            .set(task_batches)
            .unwrap_or_else(|_| panic!("merge task {} executed twice", self.task_index));
        if self.stage.remaining.fetch_sub(1, AtomicOrdering::AcqRel) != 1 {
            return Ok(None);
        }

        let batches = self
            .stage
            .output
            .iter()
            .flat_map(|task_batches| {
                task_batches
                    .get()
                    .expect("the last merge task to finish sees the output of every task")
                    .iter()
                    .cloned()
            })
            .collect();
        Ok(Some(MergedOutput {
            batches,
            row_count: self.stage.plan.row_count(),
        }))
    }
}

impl NodeIdOutput for KWayMergeTask {
    fn node_id(&self) -> usize {
        self.stage.plan.task_nodes[self.task_index]
    }
}

/// Locates the rows of one run in the plan's flattened batch list.
struct RunIndex {
    first_batch: usize,
    first_row_by_batch: Vec<usize>,
    rows_by_batch: Vec<usize>,
    row_count: usize,
}

impl RunIndex {
    /// The combined-list position of the run's row `row`.
    fn locate(&self, row: usize) -> RunRow {
        let batch = self
            .first_row_by_batch
            .partition_point(|&first| first <= row)
            - 1;
        RunRow {
            chunk: self.first_batch + batch,
            row: row - self.first_row_by_batch[batch],
        }
    }
}

fn build_run_indexes<Batch: Borrow<RecordBatch>>(runs: &[impl AsRef<[Batch]>]) -> Vec<RunIndex> {
    let mut first_batch = 0;
    runs.iter()
        .map(|batches| {
            let batches = batches.as_ref();
            let rows_by_batch: Vec<usize> = batches
                .iter()
                .map(|batch| batch.borrow().num_rows())
                .collect();
            let mut first_row_by_batch = Vec::with_capacity(batches.len());
            let mut row_count = 0;
            for &batch_rows in &rows_by_batch {
                first_row_by_batch.push(row_count);
                row_count += batch_rows;
            }
            let index = RunIndex {
                first_batch,
                first_row_by_batch,
                rows_by_batch,
                row_count,
            };
            first_batch += batches.len();
            index
        })
        .collect()
}

/// Divides the stretches `run_rows` of the runs into key ranges of at most
/// `max_key_range_rows` rows of output, and appends each key range's
/// stretches to `run_rows_by_key_range`, in key order. The largest run is
/// halved on each step, so equal keys cannot prevent progress.
fn split_into_key_ranges(
    ordering: &KeyOrdering,
    run_indexes: &[RunIndex],
    mut run_rows: Vec<Range<usize>>,
    max_key_range_rows: usize,
    run_rows_by_key_range: &mut Vec<Vec<Range<usize>>>,
) {
    loop {
        let row_count: usize = run_rows.iter().map(Range::len).sum();
        if row_count == 0 {
            return;
        }
        if row_count <= max_key_range_rows {
            run_rows_by_key_range.push(run_rows);
            return;
        }

        let pivot_run = run_rows
            .iter()
            .enumerate()
            .max_by_key(|(_, rows)| rows.len())
            .expect("a nonempty merge has at least one run")
            .0;
        let pivot_row = run_rows[pivot_run].start + run_rows[pivot_run].len() / 2;
        let pivot = run_indexes[pivot_run].locate(pivot_row);

        let mut rows_before_pivot = Vec::with_capacity(run_rows.len());
        let mut rows_from_pivot = Vec::with_capacity(run_rows.len());
        for (run_index, rows) in run_rows.iter().enumerate() {
            // Run number gives equal keys one consistent side of every boundary.
            let cut = if run_index == pivot_run {
                pivot_row
            } else {
                search_cut(
                    ordering,
                    &run_indexes[run_index],
                    rows,
                    pivot,
                    run_index < pivot_run,
                )
            };
            rows_before_pivot.push(rows.start..cut);
            rows_from_pivot.push(cut..rows.end);
        }
        // A single-row pivot run puts nothing before its own pivot, and when
        // that pivot is also the smallest remaining key every other cut lands
        // at its window's start too. The split would then repeat with the
        // same input forever, so the pivot row itself becomes the left side:
        // it precedes every remaining row, and every equal key belongs to a
        // later run.
        if rows_before_pivot.iter().all(|rows| rows.is_empty()) {
            rows_before_pivot[pivot_run] = pivot_row..pivot_row + 1;
            rows_from_pivot[pivot_run] = pivot_row + 1..run_rows[pivot_run].end;
        }
        split_into_key_ranges(
            ordering,
            run_indexes,
            rows_before_pivot,
            max_key_range_rows,
            run_rows_by_key_range,
        );
        // Iterating on the second half keeps the stack bounded when a split
        // strips only a few rows.
        run_rows = rows_from_pivot;
    }
}

/// Finds the run-local boundary corresponding to `pivot`.
fn search_cut(
    ordering: &KeyOrdering,
    run: &RunIndex,
    rows: &Range<usize>,
    pivot: RunRow,
    equal_keys_stay_left: bool,
) -> usize {
    let mut low = rows.start;
    let mut high = rows.end;
    while low < high {
        let middle = low + (high - low) / 2;
        let row = run.locate(middle);
        let row_stays_left = if equal_keys_stay_left {
            ordering.compare(pivot, row) != Ordering::Less
        } else {
            ordering.compare(pivot, row) == Ordering::Greater
        };
        if row_stays_left {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    low
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::init_test_free_pool;
    use arrow_array::builder::StringViewBuilder;
    use arrow_array::{Int64Array, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};

    fn int_batch(values: &[i64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values.to_vec()))]).unwrap()
    }

    fn tagged_batch(keys: &[i64], tags: &[&str]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("tag", DataType::Utf8View, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(keys.to_vec())),
                Arc::new(StringViewArray::from(tags.to_vec())),
            ],
        )
        .unwrap()
    }

    fn ascending() -> Vec<OrderBy> {
        vec![OrderBy::new(0, false, true)]
    }

    fn merge_all(order_by: &[OrderBy], runs: &[Vec<RecordBatch>]) -> Vec<RecordBatch> {
        let plan = ParallelKWayMerge::try_new(order_by.to_vec().into(), runs.to_vec()).unwrap();
        let mut allocator = SlabAllocator::new(false);
        (0..plan.task_nodes.len())
            .flat_map(|task_index| plan.merge_task_rows(&mut allocator, task_index).unwrap())
            .collect()
    }

    /// The batches each merge task returns for `runs`, with the boundaries
    /// between the tasks taken from a sorted sample of the runs.
    fn merge_tasks_with_sorted_sample(
        order_by: &[OrderBy],
        runs: &[Vec<RecordBatch>],
    ) -> Vec<Vec<RecordBatch>> {
        let run_numbers: Vec<u32> = (0..runs.len() as u32).collect();
        let mut sample_allocator = SlabAllocator::new(false);
        let sample_runs: Vec<Vec<RecordBatch>> = runs
            .iter()
            .zip(&run_numbers)
            .map(|(run, &run_number)| {
                let sample = RunSampler::new(order_by, run_number)
                    .sample_next_chunks(&mut sample_allocator, run)
                    .unwrap();
                sample.into_iter().collect()
            })
            .collect();
        let sorted_sample = merge_all(&RunSampler::build_sample_order_by(order_by), &sample_runs);
        let plan = ParallelKWayMerge::try_new_on_nodes(
            order_by.to_vec().into(),
            runs.to_vec(),
            vec![0; runs.len()],
            1,
            16,
            Some(SortedRunSample::new(&run_numbers, sorted_sample)),
        )
        .unwrap();
        let mut allocator = SlabAllocator::new(false);
        (0..plan.task_nodes.len())
            .map(|task_index| plan.merge_task_rows(&mut allocator, task_index).unwrap())
            .collect()
    }

    fn int_column(batches: &[RecordBatch], column_index: usize) -> Vec<i64> {
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(column_index)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    #[test]
    fn three_runs_merge_into_one_sorted_sequence() {
        init_test_free_pool(16);
        let runs = vec![
            vec![int_batch(&[1, 4, 9]), int_batch(&[12, 30])],
            vec![int_batch(&[2, 2, 25])],
            vec![int_batch(&[-3, 7])],
        ];

        let merged_batches = merge_all(&ascending(), &runs);

        assert_eq!(
            int_column(&merged_batches, 0),
            vec![-3, 1, 2, 2, 4, 7, 9, 12, 25, 30]
        );
    }

    #[test]
    fn equal_keys_all_survive_the_merge() {
        init_test_free_pool(16);
        let runs = vec![
            vec![tagged_batch(&[5, 5], &["first run a", "first run b"])],
            vec![tagged_batch(&[5, 5], &["second run a", "second run b"])],
        ];

        let merged_batches = merge_all(&ascending(), &runs);

        let tags: Vec<String> = merged_batches
            .iter()
            .flat_map(|batch| {
                let tags = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap();
                (0..batch.num_rows())
                    .map(|row| tags.value(row).to_string())
                    .collect::<Vec<_>>()
            })
            .collect();
        let mut tags = tags;
        tags.sort();
        assert_eq!(
            tags,
            vec!["first run a", "first run b", "second run a", "second run b"]
        );
    }

    #[test]
    fn a_large_merge_comes_out_in_bounded_batches() {
        init_test_free_pool(64);
        let build_run = |offset: i64| {
            let values: Vec<i64> = (0..3)
                .map(|batch_index| batch_index * 4_000)
                .flat_map(|base| (0..4_000).map(move |row| offset + (base + row) * 3))
                .collect();
            values.chunks(4_000).map(int_batch).collect::<Vec<_>>()
        };
        let runs = vec![build_run(0), build_run(1), build_run(2)];

        let merged_batches = merge_all(&ascending(), &runs);

        assert!(merged_batches.len() > 1);
        assert!(
            merged_batches
                .iter()
                .all(|batch| batch.num_rows() <= MERGE_SLICE_ROWS)
        );
        let keys = int_column(&merged_batches, 0);
        assert!(keys.windows(2).all(|pair| pair[0] <= pair[1]));
        assert_eq!(keys.len(), 36_000);
    }

    #[test]
    fn a_merge_task_longer_than_a_record_batch_is_merged_into_bounded_batches() {
        init_test_free_pool(64);
        let rows_per_run: i64 = 800_000;
        let runs: Vec<Vec<RecordBatch>> = (0..3)
            .map(|run| {
                let keys: Vec<i64> = (0..rows_per_run).map(|row| row * 3 + run).collect();
                vec![int_batch(&keys)]
            })
            .collect();

        let merged_batches = merge_all(&ascending(), &runs);

        assert!(
            merged_batches
                .iter()
                .all(|batch| batch.num_rows() <= MERGE_SLICE_ROWS)
        );
        let keys = int_column(&merged_batches, 0);
        assert_eq!(keys.len(), 3 * rows_per_run as usize);
        assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
    }

    #[test]
    fn descending_single_row_runs_still_merge_into_key_order() {
        init_test_free_pool(64);
        let run_count = MERGE_SLICE_ROWS + 1;
        let runs: Vec<Vec<RecordBatch>> = (0..run_count)
            .map(|run_index| vec![int_batch(&[(run_count - run_index) as i64])])
            .collect();

        let merged_batches = merge_all(&ascending(), &runs);

        let keys = int_column(&merged_batches, 0);
        assert_eq!(keys.len(), run_count);
        assert!(keys.windows(2).all(|pair| pair[0] <= pair[1]));
    }

    #[test]
    fn one_key_flooding_every_run_still_yields_bounded_batches() {
        init_test_free_pool(64);
        let repeated_key_run = |row_count: usize| vec![int_batch(&vec![7; row_count])];
        let runs = vec![
            repeated_key_run(9_000),
            repeated_key_run(9_000),
            repeated_key_run(50),
        ];

        let merged_batches = merge_all(&ascending(), &runs);

        assert!(
            merged_batches
                .iter()
                .all(|batch| batch.num_rows() <= MERGE_SLICE_ROWS)
        );
        assert_eq!(int_column(&merged_batches, 0), vec![7; 18_050]);
    }

    #[test]
    fn many_short_runs_merge_into_bounded_batches_in_key_order() {
        init_test_free_pool(64);
        let run_count: i64 = 700;
        let rows_per_run: i64 = 40;
        let runs: Vec<Vec<RecordBatch>> = (0..run_count)
            .map(|run| {
                let keys: Vec<i64> = (0..rows_per_run)
                    .map(|row| row * run_count + (run * 37) % run_count)
                    .collect();
                vec![int_batch(&keys)]
            })
            .collect();

        let merged_batches = merge_all(&ascending(), &runs);

        assert!(
            merged_batches
                .iter()
                .all(|batch| batch.num_rows() <= MERGE_SLICE_ROWS)
        );
        let expected_keys: Vec<i64> = (0..run_count * rows_per_run).collect();
        assert_eq!(int_column(&merged_batches, 0), expected_keys);
    }

    #[test]
    fn no_merge_task_of_identical_runs_gets_more_than_a_sample_stride_per_run_over_the_average() {
        init_test_free_pool(64);
        let run_count = 100;
        let rows_per_run: i64 = 12_000;
        let keys: Vec<i64> = (0..rows_per_run).collect();
        let runs = vec![vec![int_batch(&keys)]; run_count];

        let batches_by_task = merge_tasks_with_sorted_sample(&ascending(), &runs);

        let row_count = run_count * rows_per_run as usize;
        let average_task_rows = row_count.div_ceil(batches_by_task.len());
        let most_rows_in_a_task = batches_by_task
            .iter()
            .map(|batches| batches.iter().map(RecordBatch::num_rows).sum::<usize>())
            .max()
            .unwrap();
        assert!(batches_by_task.len() > 1);
        assert!(most_rows_in_a_task <= average_task_rows + RUN_SAMPLE_STRIDE * run_count);
        let expected_keys: Vec<i64> = (0..rows_per_run)
            .flat_map(|key| std::iter::repeat_n(key, run_count))
            .collect();
        let merged_batches: Vec<RecordBatch> = batches_by_task.into_iter().flatten().collect();
        assert_eq!(int_column(&merged_batches, 0), expected_keys);
    }

    #[test]
    fn a_million_rows_in_a_hundred_runs_merge_into_bounded_batches_in_key_order() {
        init_test_free_pool(64);
        let run_count: i64 = 100;
        let rows_per_run: i64 = 12_000;
        let runs: Vec<Vec<RecordBatch>> = (0..run_count)
            .map(|run| {
                let keys: Vec<i64> = (0..rows_per_run)
                    .map(|row| row * run_count + (run * 37) % run_count)
                    .collect();
                vec![int_batch(&keys)]
            })
            .collect();

        let merged_batches = merge_all(&ascending(), &runs);

        assert!(
            merged_batches
                .iter()
                .all(|batch| batch.num_rows() <= MERGE_SLICE_ROWS)
        );
        let expected_keys: Vec<i64> = (0..run_count * rows_per_run).collect();
        assert_eq!(int_column(&merged_batches, 0), expected_keys);
    }

    #[test]
    fn two_keys_repeated_over_a_million_rows_in_a_hundred_runs_all_survive_the_merge() {
        init_test_free_pool(64);
        let rows_per_key = 6_000;
        let runs: Vec<Vec<RecordBatch>> = (0..100)
            .map(|_| {
                let keys: Vec<i64> = (0..2 * rows_per_key)
                    .map(|row| (row / rows_per_key) as i64)
                    .collect();
                vec![int_batch(&keys)]
            })
            .collect();

        let merged_batches = merge_all(&ascending(), &runs);

        let mut expected_keys = vec![0i64; 100 * rows_per_key];
        expected_keys.extend(vec![1i64; 100 * rows_per_key]);
        assert_eq!(int_column(&merged_batches, 0), expected_keys);
    }

    fn repeated_key_rows(run: usize) -> Vec<(String, String)> {
        (0..40)
            .flat_map(|key| {
                let repeats = 1 + (key * 7 + run * 13) % 60;
                (0..repeats).map(move |repeat| {
                    (
                        format!("a key too long to hold in a view {key:02}"),
                        format!("run {run} row {repeat:02}"),
                    )
                })
            })
            .collect()
    }

    // Odd runs hold separate copies of equal strings. Even runs share their bytes.
    fn repeated_key_run(run: usize) -> MergeRun {
        let mut keys = StringViewBuilder::new();
        if run.is_multiple_of(2) {
            keys = keys.with_deduplicate_strings();
        }
        let rows = repeated_key_rows(run);
        for (key, _) in &rows {
            keys.append_value(key);
        }
        let tags = StringViewArray::from_iter_values(rows.iter().map(|(_, tag)| tag));
        let columns = [
            ("key", Arc::new(keys.finish()) as ArrayRef),
            ("tag", Arc::new(tags) as ArrayRef),
        ];
        MergeRun::new(vec![RecordBatch::try_from_iter(columns).unwrap()], 0)
    }

    fn merge_overlapping_runs(runs: Vec<MergeRun>, order_by: Vec<OrderBy>) -> Vec<RecordBatch> {
        let KWayMergePlan::Parallel(tasks) =
            KWayMergePlan::try_new(order_by.into(), runs, 1, 4).unwrap()
        else {
            panic!("expected overlapping input")
        };
        let mut allocator = SlabAllocator::new(false);
        tasks
            .into_iter()
            .find_map(|task| task.execute(&mut allocator).unwrap())
            .unwrap()
            .into_batches()
            .into_iter()
            .map(LocatedBatch::into_batch)
            .collect()
    }

    #[test]
    fn equal_long_keys_merge_in_run_order() {
        init_test_free_pool(64);
        use arrow_array::cast::AsArray;
        let runs = (0..5).map(repeated_key_run).collect();
        let mut expected: Vec<_> = (0..5).flat_map(repeated_key_rows).collect();
        expected.sort_by(|left, right| left.0.cmp(&right.0));

        let batches = merge_overlapping_runs(runs, ascending());

        let actual = batches.iter().flat_map(|batch| {
            let keys = batch.column(0).as_string_view();
            let tags = batch.column(1).as_string_view();
            (0..batch.num_rows())
                .map(move |row| (keys.value(row).to_owned(), tags.value(row).to_owned()))
        });
        assert_eq!(actual.collect::<Vec<_>>(), expected);
    }

    fn run_with_nullable_tiebreaker(values: Vec<Option<i64>>, tags: Vec<i64>) -> MergeRun {
        let keys = StringViewArray::from(vec!["same long key in every row"; values.len()]);
        let columns = [
            ("key", Arc::new(keys) as ArrayRef),
            ("secondary", Arc::new(Int64Array::from(values)) as ArrayRef),
            ("tag", Arc::new(Int64Array::from(tags)) as ArrayRef),
        ];
        MergeRun::new(vec![RecordBatch::try_from_iter(columns).unwrap()], 0)
    }

    #[test]
    fn repeated_keys_respect_nullable_secondary_values() {
        init_test_free_pool(16);
        let left =
            run_with_nullable_tiebreaker(vec![None, None, Some(2), Some(2)], vec![0, 1, 5, 6]);
        let right =
            run_with_nullable_tiebreaker(vec![None, Some(1), Some(1), Some(2)], vec![2, 3, 4, 7]);
        let order = vec![OrderBy::new(0, false, true), OrderBy::new(1, false, true)];

        let batches = merge_overlapping_runs(vec![left, right], order);

        assert_eq!(int_column(&batches, 2), (0..8).collect::<Vec<_>>());
    }

    #[test]
    fn an_empty_run_contributes_nothing() {
        init_test_free_pool(16);
        let runs = vec![vec![int_batch(&[3, 8])], vec![], vec![int_batch(&[5])]];

        let merged_batches = merge_all(&ascending(), &runs);

        assert_eq!(int_column(&merged_batches, 0), vec![3, 5, 8]);
    }

    #[test]
    fn a_one_run_level_is_a_zero_copy_identity() {
        let batch = int_batch(&[1, 2, 3]);
        let original_column = batch.column(0).clone();

        let plan = KWayMergePlan::try_new(
            ascending().into(),
            vec![MergeRun::new(vec![batch], 0)],
            1,
            1,
        )
        .unwrap();

        let KWayMergePlan::Identity(output) = plan else {
            panic!("one run must not create merge work");
        };
        assert_eq!(output.batches().len(), 1);
        assert!(Arc::ptr_eq(
            output.batches()[0].batch().column(0),
            &original_column
        ));
    }

    #[test]
    fn concatenated_runs_are_also_a_zero_copy_identity() {
        let first = int_batch(&[1, 2]);
        let second = int_batch(&[2, 4]);
        let first_column = first.column(0).clone();
        let second_column = second.column(0).clone();

        let plan = KWayMergePlan::try_new(
            ascending().into(),
            vec![
                MergeRun::new(vec![first], 0),
                MergeRun::new(vec![second], 1),
            ],
            2,
            2,
        )
        .unwrap();

        let KWayMergePlan::Identity(output) = plan else {
            panic!("already concatenated runs must not create merge work");
        };
        assert!(Arc::ptr_eq(
            output.batches()[0].batch().column(0),
            &first_column
        ));
        assert!(Arc::ptr_eq(
            output.batches()[1].batch().column(0),
            &second_column
        ));
    }
}
