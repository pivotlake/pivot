//! Planning the merge of sorted runs into one sorted sequence.
//!
//! A caller hands over its runs and gets a [`KWayMergePlan`]: nothing to do
//! for no runs, the runs themselves when they are one sorted sequence
//! already, or tasks to run on its workers. The tasks merge the runs by
//! their packed keys (see [`KeyedMerge`]), and the task that finishes last
//! returns the merged rows.
//!
//! A run comes in one of two forms. A caller that sorted the rows itself
//! hands over a [`KeyedRun`], whose keys are packed already. A caller that
//! only has rows in key order hands over the batches, and their keys are
//! packed when the merge is planned.

use std::cmp::Ordering;
use std::sync::{Arc, OnceLock};

use arrow_array::RecordBatch;
use arrow_schema::ArrowError;

use super::keyed_merge::KeyedMerge;
use super::keyed_run::{KeyLayout, KeyedRun};
use super::keys::{KeyOrdering, RunRow};
use crate::arrays::TakerBatches;
use crate::memory::SlabAllocator;
use crate::operations::channels::NodeIdOutput;
use crate::operations::unary::order_by_limit::OrderBy;

/// One input run and the NUMA node holding its rows.
pub struct MergeRun {
    rows: RunRows,
    row_count: usize,
    node_id: usize,
}

enum RunRows {
    /// Batches whose rows are in key order from the first batch's first row
    /// to the last batch's last. No batch is empty.
    InKeyOrder(Vec<RecordBatch>),
    Keyed(KeyedRun),
}

impl MergeRun {
    /// A run of `batches`, whose rows are in key order from the first
    /// batch's first row to the last batch's last.
    pub fn new(mut batches: Vec<RecordBatch>, node_id: usize) -> Self {
        batches.retain(|batch| batch.num_rows() > 0);
        let row_count = batches.iter().map(RecordBatch::num_rows).sum();
        Self {
            rows: RunRows::InKeyOrder(batches),
            row_count,
            node_id,
        }
    }

    pub fn from_keyed_run(run: KeyedRun, node_id: usize) -> Self {
        Self {
            row_count: run.row_count(),
            rows: RunRows::Keyed(run),
            node_id,
        }
    }

    pub fn node_id(&self) -> usize {
        self.node_id
    }

    pub fn row_count(&self) -> usize {
        self.row_count
    }

    /// The batches that hold the run's rows and no others in key order,
    /// when the run has such batches. A keyed run whose rows stayed where
    /// they arrived has none.
    fn find_batches_in_key_order(&self) -> Option<&[RecordBatch]> {
        match &self.rows {
            RunRows::InKeyOrder(batches) => Some(batches),
            RunRows::Keyed(run) => run.find_batches_in_key_order(),
        }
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
    rows: MergedRows,
    row_count: usize,
}

#[derive(Clone)]
enum MergedRows {
    Located {
        batches: Vec<LocatedBatch>,
        /// How the keys of the rows are laid out when they are packed, when
        /// the stage that produced the rows knew. A later merge of these
        /// rows then plans its keys without reading the rows.
        key_layout: Option<KeyLayout>,
    },
    /// The output of a merge that was planned for a later merge (see
    /// [`KWayMergePlan::try_new_for_a_later_merge`]): its batches, all on
    /// one NUMA node, with what the later merge has to find in them.
    Prepared {
        batches: Arc<TakerBatches>,
        node_id: usize,
        key_layout: KeyLayout,
        /// The batches one by one, listed when a caller asks for them.
        located_batches: OnceLock<Vec<LocatedBatch>>,
    },
}

impl MergedOutput {
    pub fn empty() -> Self {
        Self::from_located_batches(Vec::new(), None)
    }

    pub(super) fn from_located_batches(
        batches: Vec<LocatedBatch>,
        key_layout: Option<KeyLayout>,
    ) -> Self {
        let row_count = batches.iter().map(|batch| batch.batch.num_rows()).sum();
        Self {
            rows: MergedRows::Located {
                batches,
                key_layout,
            },
            row_count,
        }
    }

    pub(super) fn from_prepared_batches(
        batches: TakerBatches,
        node_id: usize,
        key_layout: KeyLayout,
    ) -> Self {
        let row_count = batches.batches().iter().map(RecordBatch::num_rows).sum();
        Self {
            rows: MergedRows::Prepared {
                batches: Arc::new(batches),
                node_id,
                key_layout,
                located_batches: OnceLock::new(),
            },
            row_count,
        }
    }

    pub fn row_count(&self) -> usize {
        self.row_count
    }

    pub fn batches(&self) -> &[LocatedBatch] {
        match &self.rows {
            MergedRows::Located { batches, .. } => batches,
            MergedRows::Prepared {
                batches,
                node_id,
                located_batches,
                ..
            } => located_batches.get_or_init(|| {
                batches
                    .batches()
                    .iter()
                    .map(|batch| LocatedBatch::new(batch.clone(), *node_id))
                    .collect()
            }),
        }
    }

    pub fn into_batches(self) -> Vec<LocatedBatch> {
        match self.rows {
            MergedRows::Located { batches, .. } => batches,
            MergedRows::Prepared { .. } => self.batches().to_vec(),
        }
    }

    /// Turns node-local output into an input run for the next merge level.
    pub fn into_run(self, node_id: usize) -> MergeRun {
        match self.rows {
            MergedRows::Prepared {
                batches,
                node_id: node_of_batches,
                key_layout,
                ..
            } => {
                debug_assert_eq!(node_of_batches, node_id);
                MergeRun::from_keyed_run(
                    KeyedRun::from_prepared_sorted_batches(batches, key_layout),
                    node_id,
                )
            }
            MergedRows::Located {
                batches,
                key_layout,
            } => {
                debug_assert!(batches.iter().all(|batch| batch.node_id == node_id));
                let batches: Vec<RecordBatch> = batches
                    .into_iter()
                    .map(LocatedBatch::into_batch)
                    .filter(|batch| batch.num_rows() > 0)
                    .collect();
                match key_layout {
                    Some(key_layout) => MergeRun::from_keyed_run(
                        KeyedRun::from_sorted_batches(batches, key_layout),
                        node_id,
                    ),
                    None => MergeRun::new(batches, node_id),
                }
            }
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
    /// Plans one merge level over runs sorted by `order_by`.
    /// `node_count` defines the valid node IDs. `worker_count` is how many
    /// workers will run the merge's tasks, which decides how many merge
    /// tasks the merge is divided into.
    pub fn try_new(
        order_by: Arc<[OrderBy]>,
        runs: Vec<MergeRun>,
        node_count: usize,
        worker_count: usize,
    ) -> Result<Self, ArrowError> {
        Self::try_plan(order_by, runs, node_count, worker_count, false)
    }

    /// Like [`try_new`](Self::try_new), for a level whose output is merged
    /// again by a later level. The runs must all be on one NUMA node.
    ///
    /// Before a merge can copy a row out of a batch, it has to find where
    /// each column's values are in that batch (see [`TakerBatches`]). The
    /// tasks of a level planned here find that in the batches they produce,
    /// each task for its own batches while it runs. Otherwise the one worker
    /// that plans the later merge finds it for every batch of every level,
    /// while the other workers wait for the plan.
    pub fn try_new_for_a_later_merge(
        order_by: Arc<[OrderBy]>,
        runs: Vec<MergeRun>,
        node_count: usize,
        worker_count: usize,
    ) -> Result<Self, ArrowError> {
        Self::try_plan(order_by, runs, node_count, worker_count, true)
    }

    fn try_plan(
        order_by: Arc<[OrderBy]>,
        mut runs: Vec<MergeRun>,
        node_count: usize,
        worker_count: usize,
        output_is_merged_again: bool,
    ) -> Result<Self, ArrowError> {
        assert!(node_count > 0, "a merge needs at least one NUMA node");
        assert!(runs.iter().all(|run| run.node_id < node_count));
        runs.retain(|run| run.row_count > 0);
        if runs.is_empty() {
            return Ok(Self::Empty);
        }
        if let Some(batches_of_runs) = Self::find_runs_that_concatenate(&order_by, &runs)? {
            // One keyed run passes its layout on. The layout of several
            // runs together is planned by the merge that needs it.
            let key_layout = match runs.as_slice() {
                [
                    MergeRun {
                        rows: RunRows::Keyed(run),
                        ..
                    },
                ] => Some(run.layout.clone()),
                _ => None,
            };
            let batches = runs
                .iter()
                .zip(batches_of_runs)
                .flat_map(|(run, batches)| {
                    batches
                        .iter()
                        .map(|batch| LocatedBatch::new(batch.clone(), run.node_id))
                })
                .collect();
            return Ok(Self::Identity(MergedOutput::from_located_batches(
                batches, key_layout,
            )));
        }
        let keyed_runs = runs
            .into_iter()
            .map(|run| {
                let keyed_run = match run.rows {
                    RunRows::Keyed(keyed_run) => keyed_run,
                    RunRows::InKeyOrder(batches) => {
                        KeyedRun::try_from_sorted_batches(&order_by, batches)?
                    }
                };
                Ok((keyed_run, run.node_id))
            })
            .collect::<Result<Vec<_>, ArrowError>>()?;
        let merge = Arc::new(KeyedMerge::try_new(
            order_by,
            keyed_runs,
            worker_count,
            output_is_merged_again,
        )?);
        Ok(Self::Parallel(
            (0..merge.task_count())
                .map(|task_index| KWayMergeTask {
                    merge: merge.clone(),
                    task_index,
                })
                .collect(),
        ))
    }

    /// Each run's batches, when the runs are one sorted sequence as they
    /// stand: every run holds its rows in key order in batches of its own,
    /// and no run begins before the run ahead of it ends. Without a sort
    /// key any sequence is sorted.
    fn find_runs_that_concatenate<'runs>(
        order_by: &[OrderBy],
        runs: &'runs [MergeRun],
    ) -> Result<Option<Vec<&'runs [RecordBatch]>>, ArrowError> {
        let Some(batches_of_runs) = runs
            .iter()
            .map(MergeRun::find_batches_in_key_order)
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        if order_by.is_empty() {
            return Ok(Some(batches_of_runs));
        }
        for adjacent in batches_of_runs.windows(2) {
            let left_batch = adjacent[0].last().expect("empty runs were removed");
            let right_batch = adjacent[1].first().expect("empty runs were removed");
            let left = std::slice::from_ref(left_batch);
            let right = std::slice::from_ref(right_batch);
            let left_row = RunRow {
                chunk: 0,
                row: left_batch.num_rows() - 1,
            };
            let right_row = RunRow { chunk: 0, row: 0 };
            let ordering = KeyOrdering::try_new(order_by, left, right)?;
            if ordering.compare(left_row, right_row) == Ordering::Greater {
                return Ok(None);
            }
        }
        Ok(Some(batches_of_runs))
    }
}

/// The merge of one key range of a merge level's output, which runs
/// independently of the level's other merge tasks.
pub struct KWayMergeTask {
    merge: Arc<KeyedMerge>,
    task_index: usize,
}

impl KWayMergeTask {
    /// Runs the task. The task of a merge that finishes last returns the
    /// merge's output.
    pub fn execute(
        self,
        allocator: &mut SlabAllocator,
    ) -> Result<Option<MergedOutput>, ArrowError> {
        self.merge.execute_task(self.task_index, allocator)
    }
}

impl NodeIdOutput for KWayMergeTask {
    fn node_id(&self) -> usize {
        self.merge.find_node_of_task(self.task_index)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::init_test_free_pool;
    use arrow_array::ArrayRef;
    use arrow_array::builder::StringViewBuilder;
    use arrow_array::cast::AsArray;
    use arrow_array::{Int64Array, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};

    fn int_batch(values: &[i64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values.to_vec()))]).unwrap()
    }

    fn ascending() -> Vec<OrderBy> {
        vec![OrderBy::new(0, false, true)]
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

    #[test]
    fn a_run_that_ends_with_a_batch_of_no_rows_is_planned_without_it() {
        let run_of = |batches: Vec<RecordBatch>| {
            let run = KeyedRun::try_from_sorted_batches(&ascending(), batches).unwrap();
            MergeRun::from_keyed_run(run, 0)
        };
        let runs = vec![
            run_of(vec![int_batch(&[1, 2]), int_batch(&[])]),
            run_of(vec![int_batch(&[3, 4])]),
        ];

        let plan = KWayMergePlan::try_new(ascending().into(), runs, 1, 1).unwrap();

        let KWayMergePlan::Identity(output) = plan else {
            panic!("runs that follow one another must not create merge work");
        };
        assert_eq!(output.batches().len(), 2);
    }

    #[test]
    fn runs_that_overlap_become_merge_tasks() {
        let runs = vec![
            MergeRun::new(vec![int_batch(&[1, 9])], 0),
            MergeRun::new(vec![int_batch(&[4, 5])], 0),
        ];

        let plan = KWayMergePlan::try_new(ascending().into(), runs, 1, 1).unwrap();

        assert!(matches!(plan, KWayMergePlan::Parallel(tasks) if !tasks.is_empty()));
    }

    fn string_batch(values: &[&str]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "key",
            DataType::Utf8View,
            false,
        )]));
        RecordBatch::try_new(
            schema,
            vec![Arc::new(StringViewArray::from(values.to_vec()))],
        )
        .unwrap()
    }

    fn execute_plan(plan: KWayMergePlan) -> MergedOutput {
        let KWayMergePlan::Parallel(tasks) = plan else {
            panic!("runs that overlap must create merge work");
        };
        let mut allocator = SlabAllocator::new(false);
        tasks
            .into_iter()
            .filter_map(|task| task.execute(&mut allocator).unwrap())
            .next()
            .expect("the last task returns the merge's output")
    }

    #[test]
    fn the_outputs_of_two_merges_merge_into_key_order() {
        init_test_free_pool(16);
        let merge_for_a_later_merge = |runs: Vec<MergeRun>| {
            let plan = KWayMergePlan::try_new_for_a_later_merge(ascending().into(), runs, 2, 1);
            execute_plan(plan.unwrap())
        };
        let short_strings = merge_for_a_later_merge(vec![
            MergeRun::new(vec![string_batch(&["b", "d"])], 0),
            MergeRun::new(vec![string_batch(&["a", "c"])], 0),
        ]);
        let longer_strings = merge_for_a_later_merge(vec![
            MergeRun::new(vec![string_batch(&["bb longer", "cc"])], 1),
            MergeRun::new(vec![string_batch(&["aa", "dd longer"])], 1),
        ]);

        let node_outputs = vec![short_strings.into_run(0), longer_strings.into_run(1)];
        let merged =
            execute_plan(KWayMergePlan::try_new(ascending().into(), node_outputs, 2, 1).unwrap());

        let keys: Vec<String> = merged
            .batches()
            .iter()
            .flat_map(|batch| {
                let keys = batch.batch().column(0).as_string_view();
                (0..batch.batch().num_rows())
                    .map(|row| keys.value(row).to_string())
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(
            keys,
            ["a", "aa", "b", "bb longer", "c", "cc", "d", "dd longer"]
        );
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
        let plan = KWayMergePlan::try_new(order_by.into(), runs, 1, 4).unwrap();
        execute_plan(plan)
            .into_batches()
            .into_iter()
            .map(LocatedBatch::into_batch)
            .collect()
    }

    #[test]
    fn equal_long_keys_merge_in_run_order() {
        init_test_free_pool(64);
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

        let tags = batches.iter().flat_map(|batch| {
            batch
                .column(2)
                .as_primitive::<arrow_array::types::Int64Type>()
                .values()
                .iter()
                .copied()
        });
        assert_eq!(tags.collect::<Vec<_>>(), (0..8).collect::<Vec<_>>());
    }
}
