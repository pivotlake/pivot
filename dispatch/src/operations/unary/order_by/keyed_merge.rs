//! Merging sorted runs by their packed keys.
//!
//! The runs of a merge are [`KeyedRun`]s. A run either stores its keys in
//! key order, each naming its row, or holds its rows in key order and stores
//! no keys (see the docs of [`KeyedRun`]'s module). The merge works in three
//! steps:
//!
//! 1. **One layout.** Each run laid its keys out for its own rows. Keys of
//!    different runs only compare when they are laid out alike, so the merge
//!    takes, of each key column, the widest layout any run gave it. A run
//!    whose stored keys are laid out differently is copied into key order,
//!    and keys that are not stored are packed in that layout when they are
//!    needed.
//! 2. **Independent tasks.** The merge samples the keys of every run, orders
//!    the sample, and takes rows at even steps through it as boundaries. The
//!    rows between two boundaries are one merge task, and tasks run on
//!    different workers at once. A task cuts its rows the same way into sort
//!    chunks that fit a worker's cache. A merge of two runs takes no sample
//!    for its tasks: it finds each boundary by a search in the two runs.
//!    The sample of a large merge is read and ordered by the workers that
//!    run its tasks, before they merge (see [`TaskSample`]): the one worker
//!    that plans a merge does no work that grows with the rows.
//! 3. **Order, then copy once.** A chunk gathers the keys of its stretch of
//!    every run, copying stored keys and packing the others from their rows,
//!    which it reads front to back. It orders the keys (the stretches are
//!    sorted already) and copies the rows they name into output batches. The
//!    leading key columns are not copied: they are rebuilt from the keys
//!    (see [`KeyColumnInKeys`]).
//!
//! Boundaries divide the rows by an order in which no two rows are equal:
//! by key, then, when keys do not decide alone, by the full sort key read
//! from the rows, then by the number of their run, then by their place in
//! the run. A boundary is a row, and everything before it in that order
//! lies on one side. So rows with equal keys can lie on both sides of a
//! boundary, and a key that fills every run does not make a task or a chunk
//! larger than planned. Among rows whose equal keys only their rows order,
//! the boundaries are not evenly spaced (see `pick_boundaries`).
//!
//! That is the order of the boundaries, not of the output. Between two
//! boundaries, rows that are equal in the whole sort key come out run after
//! run, the runs that store no keys before the runs that store them, and
//! the rows of one run in the order they have in it.

use std::any::Any;
use std::cell::RefCell;
use std::cmp::Ordering;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, OnceLock};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::ArrowError;

use super::batch_sort::MERGE_SLICE_ROWS;
use super::k_way_merge::{LocatedBatch, MergedOutput};
use super::key_columns::KeyColumnInKeys;
use super::keyed_run::{KeyLayout, KeyedRun, PooledRows, RunKeys, StoredKeys};
use super::keys::{KeyOrdering, KeyedRow, Packed, PackedKeyPrefix, SortKey};
use crate::arrays::{BatchRowTaker, RowBuffersOfSets, RowLayout, TakerBatches};
use crate::memory::SlabAllocator;
use crate::operations::unary::order_by_limit::OrderBy;

/// How many merge tasks a merge gets for every worker that runs them. More
/// tasks than workers let a worker that finishes early take another.
const TASKS_PER_WORKER: usize = 4;

/// The fewest rows a merge task is planned to hold.
const MIN_TASK_ROWS: usize = MERGE_SLICE_ROWS;

/// The fewest rows a merge task is planned to hold for every run of the
/// merge. A task searches every run twice, for where its rows begin and
/// end, and each search reads a dozen rows or more. With this many rows to
/// a run, those searches read few rows next to the rows the task merges,
/// also when a merge has hundreds of short runs.
const MIN_TASK_ROWS_PER_RUN: usize = 256;

/// One row in this many of every run is sampled to place the boundaries
/// between merge tasks.
const TASK_SAMPLE_STRIDE: usize = 512;

/// The most sampled keys a merge orders while it is planned. Ordering this
/// many takes a fraction of a millisecond. A merge with more leaves its
/// sample to the workers that run its tasks (see [`TaskSample`]), so that the
/// planning does not take longer the more rows the merge has.
const MAX_SAMPLES_ORDERED_BY_THE_PLAN: usize = 4096;

/// How many sampled keys the plan of a large merge reads for every piece it
/// divides the sample into (see [`TaskSample`]). The pieces only share out
/// the work of ordering the sample, so they need not be even, and this few
/// keys place them well enough.
const SPLITTER_SAMPLES_PER_PIECE: usize = 32;

/// One row in this many of every run's rows in a merge task is sampled to
/// place the boundaries between the task's sort chunks.
const CHUNK_SAMPLE_STRIDE: usize = 64;

/// How many bytes the keys of a sort chunk of a merge task are planned to
/// take at most. The keys of a chunk are ordered together, and ordering them
/// needs a second list as long as the first. Both fit a worker's 2 MB cache
/// at this size, whatever the width of a key.
const SORT_CHUNK_KEY_BYTES: usize = 1 << 20;

/// A key width that a run's stored keys can be read as.
trait RunKey: SortKey + Send + Sync + 'static {
    /// The entries of `run`, which must hold keys of this width.
    fn get_rows(run: &StoredKeys) -> &PooledRows<Self>;
}

macro_rules! impl_run_key {
    ($key:ty, $variant:ident) => {
        impl RunKey for $key {
            fn get_rows(run: &StoredKeys) -> &PooledRows<Self> {
                match run {
                    StoredKeys::$variant(rows) => rows,
                    _ => unreachable!("every run of a merge packs its keys alike"),
                }
            }
        }
    };
}
impl_run_key!(u32, Bits32);
impl_run_key!(Packed<1>, Bits64);
impl_run_key!(Packed<2>, Bits128);
impl_run_key!(Packed<3>, Bits192);
impl_run_key!(Packed<4>, Bits256);

/// Runs `$body` with `$key` naming the key width that keys of `$bits` bits
/// are packed into.
macro_rules! with_key_width {
    ($bits:expr, |$key:ident| $body:expr) => {
        match $bits {
            0..=32 => {
                type $key = u32;
                $body
            }
            33..=64 => {
                type $key = Packed<1>;
                $body
            }
            65..=128 => {
                type $key = Packed<2>;
                $body
            }
            129..=192 => {
                type $key = Packed<3>;
                $body
            }
            _ => {
                type $key = Packed<4>;
                $body
            }
        }
    };
}

/// A row of a merge, as its run and its place in the run, in one number
/// that orders rows run after run. The place takes the low
/// [`ROW_BITS`](Self::ROW_BITS) bits and the run the bits above them: a run
/// can hold more rows than a `u32` counts (one made of batches that arrived
/// in key order has no limit, and neither has the output of an earlier
/// merge), and a merge orders one of these for every few dozen of its rows,
/// so it is kept to one word. It is aligned as a `u32` is, so that next to a
/// key of 32 bits it takes no padding.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(C, packed(4))]
struct RowOfRun(u64);

impl RowOfRun {
    /// A run of a merge holds fewer than 2^40 rows, a million million, and
    /// a merge fewer than 2^24 runs (see [`KeyedMerge::try_new`]).
    const ROW_BITS: u32 = 40;

    #[inline]
    fn new(run_index: usize, row: usize) -> Self {
        Self((run_index as u64) << Self::ROW_BITS | row as u64)
    }

    #[inline]
    fn find_run(self) -> usize {
        (self.0 >> Self::ROW_BITS) as usize
    }

    #[inline]
    fn find_row(self) -> usize {
        (self.0 & ((1 << Self::ROW_BITS) - 1)) as usize
    }
}

/// A sampled row that divides the rows of a merge: its key and where it is.
type Boundary<Key> = (Key, RowOfRun);

// A boundary is no wider than its key and one word.
const _: () = assert!(size_of::<Boundary<u32>>() == 12 && size_of::<Boundary<Packed<1>>>() == 16);

/// How one run of a merge gives its keys.
enum MergedRunKeys {
    /// The run's keys in key order, each naming its row.
    Stored(StoredKeys),
    /// The run's batches hold its rows in key order. Row `i` of the run is
    /// found through `rows_before_batch_end[batch]`, the rows the run's
    /// batches hold up to and including each.
    PackedFromRows { rows_before_batch_end: Vec<usize> },
}

/// Reads the keys of a merge's runs, whichever way each run gives them, for
/// the planning of the merge or for one of its tasks.
struct RunKeyReader<'merge, Key> {
    runs: &'merge [MergedRunKeys],
    /// Where each run's batches begin among all the batches.
    first_batch_of_run: &'merge [u32],
    /// How many bits each key column takes in the keys of every run.
    column_bits: &'merge [u32],
    /// Packs keys from rows of any batch of the merge, for the runs that
    /// store no keys. `None` when every run stores its keys, and when the
    /// sort key's first column cannot be packed.
    packed_key_prefix: Option<&'merge PackedKeyPrefix<'merge>>,
    /// Compares rows of any batches of the merge by the full sort key.
    /// `None` when the keys order the rows alone, and no comparison needs
    /// the rows.
    full_key_ordering: Option<&'merge KeyOrdering<'merge>>,
    /// The places of the rows whose keys are being packed, kept between
    /// uses.
    positions: RefCell<Vec<(u32, u32)>>,
    /// The keys of the rows one run was last asked for, kept between uses.
    keys_of_one_run: RefCell<Vec<KeyedRow<Key>>>,
}

impl<'merge, Key: RunKey> RunKeyReader<'merge, Key> {
    /// A reader of the keys of `runs`, which are laid out as `layout`.
    /// `packed_key_prefix` and `row_ordering` are the merge's (see
    /// [`KeyedMerge`]).
    fn new(
        runs: &'merge [MergedRunKeys],
        first_batch_of_run: &'merge [u32],
        layout: &'merge KeyLayout,
        packed_key_prefix: Option<&'merge PackedKeyPrefix<'merge>>,
        row_ordering: &'merge KeyOrdering<'merge>,
    ) -> Self {
        Self {
            runs,
            first_batch_of_run,
            column_bits: &layout.column_bits,
            packed_key_prefix,
            full_key_ordering: (!layout.order_the_rows).then_some(row_ordering),
            positions: RefCell::new(Vec::new()),
            keys_of_one_run: RefCell::new(Vec::new()),
        }
    }

    fn count_rows_of_run(&self, run_index: usize) -> usize {
        match &self.runs[run_index] {
            MergedRunKeys::Stored(keyed_rows) => keyed_rows.len(),
            MergedRunKeys::PackedFromRows {
                rows_before_batch_end,
            } => rows_before_batch_end.last().copied().unwrap_or(0),
        }
    }

    /// Where row `row` of run `run_index` is, as a batch among all the
    /// batches of the merge and a row of it.
    fn locate_row(&self, run_index: usize, row: usize) -> (u32, u32) {
        let first_batch = self.first_batch_of_run[run_index];
        match &self.runs[run_index] {
            MergedRunKeys::Stored(keyed_rows) => {
                let keyed_row = Key::get_rows(keyed_rows).get(row);
                (keyed_row.chunk + first_batch, keyed_row.row)
            }
            MergedRunKeys::PackedFromRows {
                rows_before_batch_end,
            } => {
                let batch = rows_before_batch_end.partition_point(|&rows| rows <= row);
                let rows_before_batch = match batch {
                    0 => 0,
                    _ => rows_before_batch_end[batch - 1],
                };
                (batch as u32 + first_batch, (row - rows_before_batch) as u32)
            }
        }
    }

    /// Appends to `positions` where the rows `rows` of run `run_index`, a
    /// run that stores no keys, are, each as a batch among all the batches
    /// of the merge and a row of it. The rows come in rising order, so the
    /// batch of each is found by moving on from the batch of the row before.
    fn append_positions(
        &self,
        run_index: usize,
        rows: impl Iterator<Item = usize>,
        positions: &mut Vec<(u32, u32)>,
    ) {
        let MergedRunKeys::PackedFromRows {
            rows_before_batch_end,
        } = &self.runs[run_index]
        else {
            unreachable!("only a run that stores no keys is asked where its rows are");
        };
        let mut rows = rows.peekable();
        let Some(&first_row) = rows.peek() else {
            return;
        };
        let first_batch = self.first_batch_of_run[run_index];
        let mut batch = rows_before_batch_end.partition_point(|&rows| rows <= first_row);
        let mut rows_before_batch = match batch {
            0 => 0,
            _ => rows_before_batch_end[batch - 1],
        };
        for row in rows {
            while row >= rows_before_batch_end[batch] {
                rows_before_batch = rows_before_batch_end[batch];
                batch += 1;
            }
            positions.push((batch as u32 + first_batch, (row - rows_before_batch) as u32));
        }
    }

    /// Appends to `positions` where the rows `stretch` of run `run_index`,
    /// a run that stores no keys, are, as [`append_positions`] does for any
    /// rows. The rows of a stretch follow each other, so they are listed a
    /// batch at a time.
    ///
    /// [`append_positions`]: Self::append_positions
    fn append_positions_of_stretch(
        &self,
        run_index: usize,
        stretch: Range<usize>,
        positions: &mut Vec<(u32, u32)>,
    ) {
        let MergedRunKeys::PackedFromRows {
            rows_before_batch_end,
        } = &self.runs[run_index]
        else {
            unreachable!("only a run that stores no keys is asked where its rows are");
        };
        let first_batch = self.first_batch_of_run[run_index];
        let mut batch = rows_before_batch_end.partition_point(|&rows| rows <= stretch.start);
        let mut next_row = stretch.start;
        while next_row < stretch.end {
            let rows_before_batch = match batch {
                0 => 0,
                _ => rows_before_batch_end[batch - 1],
            };
            let end_in_batch = stretch.end.min(rows_before_batch_end[batch]);
            let batch_among_all = batch as u32 + first_batch;
            positions.extend(
                (next_row - rows_before_batch..end_in_batch - rows_before_batch)
                    .map(|row| (batch_among_all, row as u32)),
            );
            next_row = end_in_batch;
            batch += 1;
        }
    }

    /// Replaces `keyed_rows` with the keys of the rows at `positions`, each
    /// a batch among all the batches of the merge and a row of it, packed
    /// from those rows. Returns whether these keys alone order these rows.
    fn pack_keys(&self, positions: &[(u32, u32)], keyed_rows: &mut Vec<KeyedRow<Key>>) -> bool {
        match &self.packed_key_prefix {
            Some(packed_key_prefix) => {
                packed_key_prefix
                    .pack_rows(self.column_bits, positions, keyed_rows)
                    .order_the_rows
            }
            // No key column packs: the keys hold nothing.
            None => {
                keyed_rows.clear();
                keyed_rows.extend(positions.iter().map(|&(chunk, row)| KeyedRow {
                    key: Key::EMPTY,
                    chunk,
                    row,
                }));
                positions.is_empty()
            }
        }
    }

    /// Appends to `keyed_rows` the stored keys of the rows `rows` of run
    /// `run_index`, each naming its row by a batch among all the batches of
    /// the merge.
    fn append_stored_keys(
        &self,
        run_index: usize,
        rows: impl Iterator<Item = usize>,
        keyed_rows: &mut Vec<KeyedRow<Key>>,
    ) {
        let MergedRunKeys::Stored(stored_rows) = &self.runs[run_index] else {
            unreachable!("only a run that stores its keys is asked for them");
        };
        let stored_rows = Key::get_rows(stored_rows);
        let first_batch = self.first_batch_of_run[run_index];
        keyed_rows.extend(rows.map(|row| {
            let stored_row = stored_rows.get(row);
            KeyedRow {
                key: stored_row.key,
                chunk: stored_row.chunk + first_batch,
                row: stored_row.row,
            }
        }));
    }

    /// Calls `read` with the keys of the rows `rows` of run `run_index`, in
    /// their order.
    fn read_keys<Read>(
        &self,
        run_index: usize,
        rows: impl Iterator<Item = usize>,
        read: impl FnOnce(&[KeyedRow<Key>]) -> Read,
    ) -> Read {
        let mut keys_of_one_run = self.keys_of_one_run.borrow_mut();
        match &self.runs[run_index] {
            MergedRunKeys::Stored(_) => {
                keys_of_one_run.clear();
                self.append_stored_keys(run_index, rows, &mut keys_of_one_run);
            }
            MergedRunKeys::PackedFromRows { .. } => {
                let mut positions = self.positions.borrow_mut();
                positions.clear();
                self.append_positions(run_index, rows, &mut positions);
                self.pack_keys(&positions, &mut keys_of_one_run);
            }
        }
        read(&keys_of_one_run)
    }

    /// Replaces `chunk_rows` with the keys of the rows `stretches` name,
    /// one stretch of rows of each run, and `stretch_lengths` with how many
    /// keys each stretch that has rows gave, in the order the stretches
    /// follow each other in `chunk_rows`. Every stretch's keys are in key
    /// order.
    ///
    /// The keys that no run stores are packed first, all in one go, from
    /// rows that lie one after the other in their runs' batches. The stored
    /// keys are copied after them.
    ///
    /// Returns whether the keys in `chunk_rows` alone order its rows. They
    /// may although the keys of the whole merge do not: a stored key holds
    /// its row's whole sort key, and the packed ones say so themselves.
    fn gather_keys_of_stretches(
        &self,
        stretches: &[Range<usize>],
        chunk_rows: &mut Vec<KeyedRow<Key>>,
        stretch_lengths: &mut Vec<usize>,
    ) -> bool {
        stretch_lengths.clear();
        let mut positions = self.positions.borrow_mut();
        positions.clear();
        for (run_index, stretch) in stretches.iter().enumerate() {
            let stores_no_keys =
                matches!(self.runs[run_index], MergedRunKeys::PackedFromRows { .. });
            if stores_no_keys && !stretch.is_empty() {
                self.append_positions_of_stretch(run_index, stretch.clone(), &mut positions);
                stretch_lengths.push(stretch.len());
            }
        }
        let keys_order_the_rows = self.pack_keys(&positions, chunk_rows);
        for (run_index, stretch) in stretches.iter().enumerate() {
            let stores_keys = matches!(self.runs[run_index], MergedRunKeys::Stored(_));
            if stores_keys && !stretch.is_empty() {
                // A stretch is copied a piece of the stored keys at a time.
                let MergedRunKeys::Stored(stored_rows) = &self.runs[run_index] else {
                    unreachable!("the run was just found to store its keys");
                };
                let first_batch = self.first_batch_of_run[run_index];
                Key::get_rows(stored_rows).visit_stretches(stretch.clone(), |stored_stretch| {
                    chunk_rows.extend(stored_stretch.iter().map(|stored_row| KeyedRow {
                        key: stored_row.key,
                        chunk: stored_row.chunk + first_batch,
                        row: stored_row.row,
                    }));
                });
                stretch_lengths.push(stretch.len());
            }
        }
        keys_order_the_rows
    }

    /// How row `row` of run `run_index` orders against `boundary`, a row at
    /// `boundary_position`: by key, and when keys do not decide alone, by
    /// the full sort key. Every comparison a cut depends on has to call the
    /// same rows equal, or two boundaries cut a run in the wrong order and
    /// its rows between the cuts are merged twice.
    #[inline]
    fn compare_with_boundary(
        &self,
        run_index: usize,
        row: usize,
        boundary: &Boundary<Key>,
        boundary_position: (u32, u32),
    ) -> Ordering {
        let compare_rows = |position: (u32, u32)| {
            self.full_key_ordering
                .as_ref()
                .expect("a merge that reads rows to order them has an ordering")
                .compare(position.into(), boundary_position.into())
        };
        // A stored key holds its row's whole sort key. When it is one of the
        // two that are compared the keys decide, and rows with equal keys
        // are equal, as when keys order all the rows.
        match &self.runs[run_index] {
            MergedRunKeys::Stored(keyed_rows) => {
                Key::get_rows(keyed_rows).get(row).key.cmp(&boundary.0)
            }
            MergedRunKeys::PackedFromRows { .. } => match self.full_key_ordering.is_none()
                || matches!(self.runs[boundary.1.find_run()], MergedRunKeys::Stored(_))
            {
                // The row's key is packed to compare it with the boundary's,
                // straight from its columns when they are all fixed-width.
                true => {
                    let key_of_row = self
                        .packed_key_prefix
                        .as_ref()
                        .and_then(|packed_key_prefix| {
                            let position = self.locate_row(run_index, row);
                            packed_key_prefix.pack_row::<Key>(self.column_bits, position)
                        })
                        .unwrap_or_else(|| {
                            self.read_keys(run_index, std::iter::once(row), |keys| keys[0].key)
                        });
                    key_of_row.cmp(&boundary.0)
                }
                false => compare_rows(self.locate_row(run_index, row)),
            },
        }
    }

    /// The boundaries that divide the rows of a merge of two runs into
    /// `piece_count` pieces of the same number of rows, give or take one:
    /// for each boundary the row that the piece after it begins with, as a
    /// run and a row of it.
    ///
    /// No row is sampled. Of the rows that come before a boundary in the
    /// order of the merge, some are the first run's and the rest the second
    /// run's, and a search finds how many are the first run's: each step
    /// compares one row of each run and halves what is left to try. So the
    /// boundaries of two runs cost a few rows read for every doubling of
    /// the runs' rows, where a sample costs a row read, and ordered, for
    /// every few hundred rows the runs hold.
    fn find_boundaries_of_two_runs(&self, piece_count: usize) -> Vec<RowOfRun> {
        let row_counts = [self.count_rows_of_run(0), self.count_rows_of_run(1)];
        let row_count = row_counts[0] + row_counts[1];
        // Whether a row of the first run comes before a row of the second
        // in the order of the merge. Of rows that tie, the first run's comes
        // first.
        let comes_first = |row_of_first_run: usize, row_of_second_run: usize| {
            let boundary = self.read_boundary(RowOfRun::new(1, row_of_second_run));
            let boundary_position = self.locate_row(1, row_of_second_run);
            self.compare_with_boundary(0, row_of_first_run, &boundary, boundary_position)
                != Ordering::Greater
        };
        let mut boundaries = Vec::with_capacity(piece_count.saturating_sub(1));
        // How many of the first run's rows come before the last boundary
        // found. The next boundary has at least as many before it.
        let mut first_run_rows_before = 0;
        for piece in 1..piece_count {
            let rows_before = piece * row_count / piece_count;
            let mut low = first_run_rows_before.max(rows_before.saturating_sub(row_counts[1]));
            let mut high = rows_before.min(row_counts[0]);
            while low < high {
                let middle = low + (high - low) / 2;
                // With `middle` rows of the first run before the boundary,
                // this is the last row of the second run before it. If the
                // first run's next row comes before that row, more than
                // `middle` rows of the first run come before the boundary.
                let last_of_second_run = rows_before - middle - 1;
                match comes_first(middle, last_of_second_run) {
                    true => low = middle + 1,
                    false => high = middle,
                }
            }
            first_run_rows_before = low;
            let second_run_rows_before = rows_before - low;
            let begins_with_first_run = second_run_rows_before == row_counts[1]
                || (low < row_counts[0] && comes_first(low, second_run_rows_before));
            boundaries.push(match begins_with_first_run {
                true => RowOfRun::new(0, low),
                false => RowOfRun::new(1, second_run_rows_before),
            });
        }
        boundaries
    }

    /// The boundary that the row at `row_of_run` is.
    fn read_boundary(&self, row_of_run: RowOfRun) -> Boundary<Key> {
        let rows = std::iter::once(row_of_run.find_row());
        let key = self.read_keys(row_of_run.find_run(), rows, |keys| keys[0].key);
        (key, row_of_run)
    }

    /// The keys of one row in `stride` of the rows `ranges` name, one range
    /// of each run.
    fn sample_keys(&self, ranges: &[Range<usize>], stride: usize) -> SampledKeys<Key> {
        SampledKeys {
            stride,
            first_rows: ranges.iter().map(|range| range.start).collect(),
            keys_of_runs: ranges
                .iter()
                .enumerate()
                .map(|(run_index, range)| {
                    self.read_keys(run_index, range.clone().step_by(stride), |sampled_keys| {
                        sampled_keys.iter().map(|keyed_row| keyed_row.key).collect()
                    })
                })
                .collect(),
        }
    }

    /// Picks `piece_count - 1` boundaries that divide the rows that
    /// `sampled_keys` were sampled of into pieces of about the same number
    /// of rows, in the order of the merge. The sampled rows are ordered by
    /// key, and the boundaries are sampled rows at even steps through them.
    ///
    /// Sampled rows with equal keys that only their rows order are not
    /// ordered by reading the rows: a sort of all the samples would read two
    /// rows for every comparison. They are ordered by how far through its
    /// run's samples each lies. A run's rows are in key order, so a row that
    /// lies further through its run tends to come later in the merge, and
    /// boundaries picked among such rows divide them about evenly as long as
    /// the runs hold alike rows.
    fn pick_boundaries(
        &self,
        sampled_keys: &SampledKeys<Key>,
        piece_count: usize,
    ) -> Vec<Boundary<Key>> {
        if piece_count <= 1 {
            return Vec::new();
        }
        let mut samples: Vec<Boundary<Key>> = Vec::new();
        for (run_index, keys) in sampled_keys.keys_of_runs.iter().enumerate() {
            let first_row = sampled_keys.first_rows[run_index];
            samples.extend(keys.iter().enumerate().map(|(sample, &key)| {
                let row = first_row + sample * sampled_keys.stride;
                (key, RowOfRun::new(run_index, row))
            }));
        }
        if samples.is_empty() {
            return Vec::new();
        }
        // The samples were gathered run after run, and every run's samples
        // are in order already. The stable sort finds those stretches and
        // merges them, which takes a pass over the samples for every
        // doubling of the runs. A sort that starts from nothing takes one
        // for every doubling of the samples.
        match self.full_key_ordering {
            None => samples.sort(),
            Some(_) => {
                // How far through its run's samples a sample lies, as its
                // number among them and how many they are.
                let locate_in_run = |sample: &Boundary<Key>| {
                    let run_index = sample.1.find_run();
                    let rows_into_range = sample.1.find_row() - sampled_keys.first_rows[run_index];
                    (
                        (rows_into_range / sampled_keys.stride) as u64,
                        sampled_keys.keys_of_runs[run_index].len() as u64,
                    )
                };
                samples.sort_by(|left, right| {
                    let (left_number, left_count) = locate_in_run(left);
                    let (right_number, right_count) = locate_in_run(right);
                    left.0
                        .cmp(&right.0)
                        .then_with(|| (left_number * right_count).cmp(&(right_number * left_count)))
                        .then_with(|| left.1.cmp(&right.1))
                });
            }
        }
        let mut boundaries: Vec<Boundary<Key>> = (1..piece_count)
            .map(|piece| samples[piece * samples.len() / piece_count])
            .collect();
        self.order_boundaries_by_rows(&mut boundaries);
        boundaries
    }

    /// Puts `boundaries`, which are in the order of a sample, into the order
    /// of the merge. Boundaries have to follow each other in that order.
    /// They differ from it only where equal keys are ordered by their rows,
    /// which a sample is not (see [`pick_boundaries`](Self::pick_boundaries)),
    /// and they are few, so their rows are read here.
    fn order_boundaries_by_rows(&self, boundaries: &mut [Boundary<Key>]) {
        let Some(full_key_ordering) = self.full_key_ordering else {
            return;
        };
        boundaries.sort_unstable_by(|left, right| {
            left.0
                .cmp(&right.0)
                .then_with(|| {
                    let stores_its_key = |boundary: &Boundary<Key>| {
                        matches!(self.runs[boundary.1.find_run()], MergedRunKeys::Stored(_))
                    };
                    // As in `compare_with_boundary`.
                    if stores_its_key(left) || stores_its_key(right) {
                        return Ordering::Equal;
                    }
                    let left_position = self.locate_row(left.1.find_run(), left.1.find_row());
                    let right_position = self.locate_row(right.1.find_run(), right.1.find_row());
                    full_key_ordering.compare(left_position.into(), right_position.into())
                })
                .then_with(|| left.1.cmp(&right.1))
        });
    }

    /// Where `boundary` cuts every run's `ranges`: for each run, the first
    /// row of its range that is not before the boundary in the order of the
    /// merge.
    ///
    /// With `sampled_keys`, keys sampled of rows that `ranges` lie within,
    /// the search of a run starts between its last sampled row whose key is
    /// below the boundary's and its first whose key is above it. Every row
    /// up to the former is before the boundary and every row from the latter
    /// on is not, so the search compares rows of one sampling stride.
    fn cut_runs(
        &self,
        ranges: &[Range<usize>],
        boundary: &Boundary<Key>,
        sampled_keys: Option<&SampledKeys<Key>>,
    ) -> Vec<usize> {
        let (boundary_run, boundary_row) = (boundary.1.find_run(), boundary.1.find_row());
        let boundary_position = self.locate_row(boundary_run, boundary_row);
        ranges
            .iter()
            .enumerate()
            .map(|(run_index, range)| {
                if run_index == boundary_run {
                    return boundary_row.clamp(range.start, range.end);
                }
                let (mut first_candidate, mut end) = match sampled_keys {
                    Some(sampled_keys) => sampled_keys.narrow_search(run_index, range, &boundary.0),
                    None => (range.start, range.end),
                };
                while first_candidate < end {
                    let middle = first_candidate + (end - first_candidate) / 2;
                    let ordering =
                        self.compare_with_boundary(run_index, middle, boundary, boundary_position);
                    // A row of an earlier run that ties with the boundary is
                    // before it, and a row of a later run that ties is not.
                    let is_before_boundary = match run_index < boundary_run {
                        true => ordering != Ordering::Greater,
                        false => ordering == Ordering::Less,
                    };
                    if is_before_boundary {
                        first_candidate = middle + 1;
                    } else {
                        end = middle;
                    }
                }
                first_candidate
            })
            .collect()
    }
}

/// The keys of rows sampled at even steps of every run of a merge: run
/// `r`'s sample `i` is the key of its row `first_rows[r] + i * stride`.
struct SampledKeys<Key> {
    stride: usize,
    first_rows: Vec<usize>,
    keys_of_runs: Vec<Vec<Key>>,
}

impl<Key: SortKey> SampledKeys<Key> {
    /// The rows of `range`, a range of run `run_index`, among which the
    /// first row that is not before a boundary with key `boundary_key` lies,
    /// as the first of them and the row after the last. Rows are ordered by
    /// key first, so a sampled row with a lower key is before the boundary
    /// and one with a higher key is not.
    fn narrow_search(
        &self,
        run_index: usize,
        range: &Range<usize>,
        boundary_key: &Key,
    ) -> (usize, usize) {
        let keys = &self.keys_of_runs[run_index];
        let first_row = self.first_rows[run_index];
        let lower_key_count = keys.partition_point(|key| key < boundary_key);
        let not_higher_key_count = keys.partition_point(|key| key <= boundary_key);
        let after_last_row_known_before = match lower_key_count {
            0 => range.start,
            _ => first_row + (lower_key_count - 1) * self.stride + 1,
        };
        let first_row_known_not_before = match not_higher_key_count == keys.len() {
            true => range.end,
            false => first_row + not_higher_key_count * self.stride,
        };
        let first_candidate = after_last_row_known_before.clamp(range.start, range.end);
        let end = first_row_known_not_before.clamp(first_candidate, range.end);
        (first_candidate, end)
    }
}

/// The sample of a large merge: the key of one row in [`TASK_SAMPLE_STRIDE`]
/// of every run, from which the boundaries between the merge tasks are
/// picked. The workers that run the merge's tasks read and order it between
/// them, each before its first task, in two rounds:
///
/// 1. **Read.** The runs are dealt out in as many shares as there are
///    workers. A worker takes a share, reads the sampled keys of its runs,
///    and puts each into the piece of the sample it belongs to. The pieces
///    are ranges of keys, divided by the splitters the plan picked.
/// 2. **Order.** A worker takes a piece, gathers what every share put into
///    it, and orders it. The pieces one after the other are then the whole
///    sample in order.
///
/// A worker goes on to the next round, and then to merging, when every
/// share or piece of the round is done, also those other workers took. It
/// waits for those, which takes as long as one share or piece does. If a
/// worker panics in either round, the workers that wait for it panic too,
/// and the query fails.
///
/// The plan does the only work on one thread: it reads a few keys for every
/// piece to pick the splitters. That does not grow with the rows of the
/// merge, where ordering the whole sample on the planning worker did.
struct TaskSample<Key> {
    /// How many sampled rows every run has.
    sample_counts: Vec<u64>,
    /// Whether the keys alone order the rows of the merge.
    keys_order_the_rows: bool,
    /// Sampled rows that divide the sample into pieces, in the sample's
    /// order: one fewer than there are pieces.
    splitters: Vec<Boundary<Key>>,
    /// The runs of every share: share `i` has the runs from
    /// `first_run_of_share[i]` up to `first_run_of_share[i + 1]`.
    first_run_of_share: Vec<usize>,
    next_share: AtomicUsize,
    shares_read: AtomicUsize,
    /// For every share, the samples of its runs, piece by piece.
    samples_of_shares: Vec<OnceLock<Vec<Vec<Boundary<Key>>>>>,
    next_piece: AtomicUsize,
    pieces_ordered: AtomicUsize,
    /// Every piece's samples in order.
    ordered_pieces: Vec<OnceLock<Vec<Boundary<Key>>>>,
    /// Whether a worker failed while it read a share or ordered a piece.
    /// Its share or piece is then never done, and the workers that wait for
    /// it fail too.
    a_worker_failed: AtomicBool,
}

/// Marks a [`TaskSample`] as failed when the worker that holds this is
/// unwound by a panic.
struct FailureMark<'sample>(&'sample AtomicBool);

impl Drop for FailureMark<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.store(true, AtomicOrdering::Release);
        }
    }
}

impl<Key: RunKey> TaskSample<Key> {
    /// The sample of the merge `key_reader` reads, whose runs have the rows
    /// `whole_runs`, to be ordered in `piece_count` pieces.
    fn new(
        key_reader: &RunKeyReader<Key>,
        whole_runs: &[Range<usize>],
        piece_count: usize,
    ) -> Self {
        let sample_counts: Vec<u64> = whole_runs
            .iter()
            .map(|run| run.len().div_ceil(TASK_SAMPLE_STRIDE) as u64)
            .collect();
        let sample_count = sample_counts.iter().sum::<u64>() as usize;
        // Every share gets about the same number of samples to read.
        let mut first_run_of_share = vec![0];
        let mut samples_before_run = 0;
        for (run_index, &samples_of_run) in sample_counts.iter().enumerate() {
            let share_of_run = samples_before_run * piece_count / sample_count.max(1);
            while first_run_of_share.len() <= share_of_run {
                first_run_of_share.push(run_index);
            }
            samples_before_run += samples_of_run as usize;
        }
        first_run_of_share.resize(piece_count + 1, whole_runs.len());

        let mut task_sample = Self {
            sample_counts,
            keys_order_the_rows: key_reader.full_key_ordering.is_none(),
            splitters: Vec::new(),
            first_run_of_share,
            next_share: AtomicUsize::new(0),
            shares_read: AtomicUsize::new(0),
            samples_of_shares: (0..piece_count).map(|_| OnceLock::new()).collect(),
            next_piece: AtomicUsize::new(0),
            pieces_ordered: AtomicUsize::new(0),
            ordered_pieces: (0..piece_count).map(|_| OnceLock::new()).collect(),
            a_worker_failed: AtomicBool::new(false),
        };
        // The splitters come from one sampled key in so many that there are
        // a few for every piece. They are sampled keys themselves.
        let splitter_stride =
            TASK_SAMPLE_STRIDE * (sample_count / (piece_count * SPLITTER_SAMPLES_PER_PIECE)).max(1);
        let splitter_keys = key_reader.sample_keys(whole_runs, splitter_stride);
        let mut splitter_samples: Vec<Boundary<Key>> = Vec::new();
        for (run_index, keys) in splitter_keys.keys_of_runs.iter().enumerate() {
            splitter_samples.extend(
                keys.iter().enumerate().map(|(number, &key)| {
                    (key, RowOfRun::new(run_index, number * splitter_stride))
                }),
            );
        }
        splitter_samples.sort_by(|left, right| task_sample.compare(left, right));
        task_sample.splitters = (1..piece_count)
            .map(|piece| splitter_samples[piece * splitter_samples.len() / piece_count])
            .collect();
        task_sample
    }

    /// How two sampled rows follow each other in the sample: by key, and
    /// when keys do not order the rows alone, by how far through its run's
    /// samples each lies (see [`RunKeyReader::pick_boundaries`]).
    fn compare(&self, left: &Boundary<Key>, right: &Boundary<Key>) -> Ordering {
        if self.keys_order_the_rows {
            return left.cmp(right);
        }
        let locate_in_run = |sample: &Boundary<Key>| {
            (
                (sample.1.find_row() / TASK_SAMPLE_STRIDE) as u64,
                self.sample_counts[sample.1.find_run()],
            )
        };
        let (left_number, left_count) = locate_in_run(left);
        let (right_number, right_count) = locate_in_run(right);
        left.0
            .cmp(&right.0)
            .then_with(|| (left_number * right_count).cmp(&(right_number * left_count)))
            .then_with(|| left.1.cmp(&right.1))
    }

    /// Takes part in reading and ordering the sample, and returns when all
    /// of it is in order (see the type's docs).
    fn order(&self, key_reader: &RunKeyReader<Key>) {
        let _failure_mark = FailureMark(&self.a_worker_failed);
        let piece_count = self.ordered_pieces.len();
        loop {
            let share = self.next_share.fetch_add(1, AtomicOrdering::Relaxed);
            if share >= piece_count {
                break;
            }
            let mut samples_of_pieces: Vec<Vec<Boundary<Key>>> =
                (0..piece_count).map(|_| Vec::new()).collect();
            for run_index in self.first_run_of_share[share]..self.first_run_of_share[share + 1] {
                let row_count = key_reader.count_rows_of_run(run_index);
                let sampled_rows = (0..row_count).step_by(TASK_SAMPLE_STRIDE);
                key_reader.read_keys(run_index, sampled_rows, |keyed_rows| {
                    // A run's samples are in order, so each belongs to the
                    // piece of the one before it or to a later piece.
                    let mut piece = 0;
                    for (number, keyed_row) in keyed_rows.iter().enumerate() {
                        let row = number * TASK_SAMPLE_STRIDE;
                        let sample = (keyed_row.key, RowOfRun::new(run_index, row));
                        while piece < self.splitters.len()
                            && self.compare(&self.splitters[piece], &sample) != Ordering::Greater
                        {
                            piece += 1;
                        }
                        samples_of_pieces[piece].push(sample);
                    }
                });
            }
            self.samples_of_shares[share]
                .set(samples_of_pieces)
                .unwrap_or_else(|_| unreachable!("a share is read by the one worker that took it"));
            self.shares_read.fetch_add(1, AtomicOrdering::Release);
        }
        while self.shares_read.load(AtomicOrdering::Acquire) < piece_count {
            self.fail_if_a_worker_failed();
            std::hint::spin_loop();
        }
        loop {
            let piece = self.next_piece.fetch_add(1, AtomicOrdering::Relaxed);
            if piece >= piece_count {
                break;
            }
            // Gathered share after share, the samples are stretches that are
            // in order already, which the stable sort merges.
            let mut samples: Vec<Boundary<Key>> = Vec::new();
            for samples_of_share in &self.samples_of_shares {
                let samples_of_pieces = samples_of_share
                    .get()
                    .expect("every share was read before a piece is ordered");
                samples.extend_from_slice(&samples_of_pieces[piece]);
            }
            samples.sort_by(|left, right| self.compare(left, right));
            self.ordered_pieces[piece].set(samples).unwrap_or_else(|_| {
                unreachable!("a piece is ordered by the one worker that took it")
            });
            self.pieces_ordered.fetch_add(1, AtomicOrdering::Release);
        }
        while self.pieces_ordered.load(AtomicOrdering::Acquire) < piece_count {
            self.fail_if_a_worker_failed();
            std::hint::spin_loop();
        }
    }

    /// Panics when another worker failed while it ordered the sample: the
    /// share or piece it took will never be done, and waiting for it would
    /// never end.
    fn fail_if_a_worker_failed(&self) {
        assert!(
            !self.a_worker_failed.load(AtomicOrdering::Acquire),
            "another worker failed while it ordered the sample of this merge"
        );
    }

    /// The boundaries that divide the merge into `task_count` tasks of about
    /// the same number of rows: the sampled rows at even steps through the
    /// ordered sample, each as a run and a row of it. The sample must be in
    /// order (see [`order`](Self::order)).
    fn pick_boundaries(&self, key_reader: &RunKeyReader<Key>, task_count: usize) -> Vec<RowOfRun> {
        let ordered_pieces: Vec<&Vec<Boundary<Key>>> = self
            .ordered_pieces
            .iter()
            .map(|piece| piece.get().expect("the sample is in order"))
            .collect();
        let sample_count: usize = ordered_pieces.iter().map(|piece| piece.len()).sum();
        let mut boundaries: Vec<Boundary<Key>> = Vec::with_capacity(task_count - 1);
        let mut piece = 0;
        let mut samples_before_piece = 0;
        for task in 1..task_count {
            let place = task * sample_count / task_count;
            while place >= samples_before_piece + ordered_pieces[piece].len() {
                samples_before_piece += ordered_pieces[piece].len();
                piece += 1;
            }
            boundaries.push(ordered_pieces[piece][place - samples_before_piece]);
        }
        key_reader.order_boundaries_by_rows(&mut boundaries);
        boundaries
            .into_iter()
            .map(|(_, row_of_run)| row_of_run)
            .collect()
    }
}

/// One merge of keyed runs, shared by the workers that run its tasks.
pub(super) struct KeyedMerge {
    /// How every run gives its keys.
    runs: Vec<MergedRunKeys>,
    /// How the keys of every run are laid out.
    layout: KeyLayout,
    /// Where each run's batches begin among all the batches.
    first_batch_of_run: Vec<u32>,
    /// Packs keys from rows of any batch of the merge, for the runs that
    /// store no keys. `None` when every run stores its keys, and when the
    /// sort key's first column cannot be packed. Made once for all the
    /// tasks: making it visits every batch of the merge.
    ///
    /// It points into the batches `row_taker` keeps, so it is declared, and
    /// dropped, before `row_taker`.
    packed_key_prefix: Option<PackedKeyPrefix<'static>>,
    /// Compares rows by the full sort key, for the rows the keys do not
    /// order. It reads the rows of any batch of the merge when the keys do
    /// not order the rows alone. When they do, nothing asks it anything,
    /// and it is bound to the first batch only. Made once for all the tasks
    /// and declared before `row_taker`, as `packed_key_prefix` is.
    row_ordering: KeyOrdering<'static>,
    /// Copies rows out of all the batches, in the order of the runs.
    row_taker: BatchRowTaker,
    /// The key columns that are read out of the packed keys.
    key_columns: Vec<KeyColumnInKeys>,
    /// The boundaries between the merge tasks, each a run and a row of it.
    /// Set by the plan, or, for a merge whose sample the workers order, by
    /// the first task that needs them once the sample is in order.
    task_boundaries: OnceLock<Vec<RowOfRun>>,
    /// The sample of a merge that is too large for the plan to order it: a
    /// [`TaskSample`] of the merge's key width. `None` when the plan picked
    /// the boundaries.
    task_sample: Option<Box<dyn Any + Send + Sync>>,
    /// The NUMA node whose workers run each task.
    task_nodes: Vec<usize>,
    /// Each task's output batches, set when the task is done, with what a
    /// later merge has to find in them.
    task_outputs: Vec<Mutex<Option<TakerBatches>>>,
    /// Whether the output of the merge is merged again (see
    /// [`KWayMergePlan::try_new_for_a_later_merge`]).
    ///
    /// [`KWayMergePlan::try_new_for_a_later_merge`]: super::KWayMergePlan::try_new_for_a_later_merge
    output_is_merged_again: bool,
    tasks_remaining: AtomicUsize,
}

impl KeyedMerge {
    /// Plans the merge of `runs`, each with the NUMA node its rows are on,
    /// into tasks for `worker_count` workers. `output_is_merged_again` says
    /// that the output goes to a later merge, which is allowed when the runs
    /// are all on one node.
    pub(super) fn try_new(
        order_by: Arc<[OrderBy]>,
        runs: Vec<(KeyedRun, usize)>,
        worker_count: usize,
        output_is_merged_again: bool,
    ) -> Result<Self, ArrowError> {
        // A row of the merge is named by its run and its place in the run
        // in one word (see `RowOfRun`).
        let most_rows_of_a_run = runs.iter().map(|(run, _)| run.row_count()).max();
        let fits_a_row_of_run = runs.len() < 1 << (u64::BITS - RowOfRun::ROW_BITS)
            && most_rows_of_a_run.is_none_or(|rows| rows < 1 << RowOfRun::ROW_BITS);
        if !fits_a_row_of_run {
            return Err(ArrowError::NotYetImplemented(format!(
                "a sort cannot merge {} runs of up to {} rows: a merge takes fewer than 2^24 runs \
                 of fewer than 2^40 rows each",
                runs.len(),
                most_rows_of_a_run.unwrap_or(0),
            )));
        }
        let (column_bits, null_flags) =
            KeyLayout::widen_to_all(&runs.iter().map(|(run, _)| &run.layout).collect::<Vec<_>>());
        let mut run_nodes: Vec<usize> = runs.iter().map(|&(_, node_id)| node_id).collect();
        run_nodes.sort_unstable();
        run_nodes.dedup();

        let mut keys_of_runs = Vec::with_capacity(runs.len());
        let mut first_batch_of_run = Vec::with_capacity(runs.len());
        let mut batch_sets = Vec::with_capacity(runs.len());
        let mut batch_count = 0;
        // Keys that leave out a column of the sort key do not order the
        // rows, whatever the runs say of the keys they came with.
        let keys_hold_every_key_column = column_bits.len() == order_by.len();
        let order_the_rows =
            keys_hold_every_key_column && runs.iter().all(|(run, _)| run.layout.order_the_rows);
        // The layout of the rows the merge reads from row buffers. Runs lay
        // their rows out alike, but for which columns have a null bit: a
        // run made before a column's first null has none for it. The merge
        // takes the layout with the most null bits.
        let row_layout: Option<Arc<RowLayout>> = runs
            .iter()
            .filter_map(|(run, _)| run.row_buffers.as_ref())
            .map(|rows| &rows.layout)
            .max_by_key(|layout| layout.count_null_bits())
            .cloned();
        // For every run that has its rows written side by side, those rows.
        // A run without them is read from its batches, whatever the other
        // runs have.
        let mut row_buffers: RowBuffersOfSets = Vec::with_capacity(runs.len());
        // The runs whose rows are copied here share one allocator. A merge
        // is planned on a worker that has none of its own at hand.
        let mut copying_allocator: Option<SlabAllocator> = None;
        for (mut run, _) in runs {
            // The merge reads stored keys and rows written side by side as
            // they are. So a run whose stored keys or whose rows are laid
            // out another way than the merge's is turned into rows in key
            // order first, and the merge packs its keys in its own layout.
            // So is every run with stored keys when the merge's keys leave
            // out a column of the sort key: a stored key then no longer
            // says how its row orders.
            //
            // A run with stored keys stays as it is when the merge's keys
            // hold every column and still do not order the rows alone,
            // because another run holds a string longer than a key holds.
            // Its own keys hold its rows' whole sort key, so a row whose
            // key equals one of them is equal to that row in the sort key.
            // Where boundaries are cut, such rows are called equal (see
            // `compare_with_boundary`). The sort of a chunk, which holds
            // every row between two cuts, may put them in any order. It
            // compares the zeros of the run's stand-in batches, which are
            // the same for every row of the run.
            let lays_rows_out_another_way = run
                .row_buffers
                .as_ref()
                .is_some_and(|rows| Some(&*rows.layout) != row_layout.as_deref());
            if !keys_hold_every_key_column
                || !run.layout.has_columns(&column_bits, &null_flags)
                || lays_rows_out_another_way
            {
                run.copy_rows_into_key_order(
                    &order_by,
                    copying_allocator.get_or_insert_with(|| SlabAllocator::new(false)),
                )?;
            }
            first_batch_of_run.push(batch_count as u32);
            batch_count += run.batches.batches().len();
            keys_of_runs.push(match run.keys {
                RunKeys::Stored(keyed_rows) => MergedRunKeys::Stored(keyed_rows),
                RunKeys::PackedFromRows { .. } => MergedRunKeys::PackedFromRows {
                    rows_before_batch_end: run
                        .batches
                        .batches()
                        .iter()
                        .scan(0, |rows, batch| {
                            *rows += batch.num_rows();
                            Some(*rows)
                        })
                        .collect(),
                },
            });
            row_buffers.push(run.row_buffers.map(|rows| rows.buffers));
            batch_sets.push(run.batches);
        }
        let layout = KeyLayout {
            column_bits,
            null_flags,
            order_the_rows,
        };

        let schema = batch_sets[0].batches()[0].schema();
        // The key columns are rebuilt from the keys, unless no run stores
        // keys. Every run then holds its rows in key order, the merge reads
        // each run's rows front to back, and copying a column that is read
        // that way costs less than rebuilding it.
        let some_run_stores_keys = keys_of_runs
            .iter()
            .any(|keys| matches!(keys, MergedRunKeys::Stored(_)));
        let key_columns = match some_run_stores_keys {
            true => KeyColumnInKeys::list_for(&order_by, &schema, &layout),
            false => Vec::new(),
        };
        let key_column_indexes: Vec<usize> = key_columns
            .iter()
            .map(|key_column| key_column.column_index)
            .collect();
        let rows = row_layout
            .as_deref()
            .map(|row_layout| (row_layout, row_buffers));
        let row_taker = BatchRowTaker::new(batch_sets, &key_column_indexes, rows);

        let all_batches = row_taker.list_batches();
        let some_run_stores_no_keys = keys_of_runs
            .iter()
            .any(|keys| matches!(keys, MergedRunKeys::PackedFromRows { .. }));
        let packed_key_prefix = match some_run_stores_no_keys {
            true => PackedKeyPrefix::try_new_with_null_flags(
                &order_by,
                all_batches.as_slice(),
                &layout.null_flags,
            ),
            false => None,
        };
        let batches_of_ordering = match layout.order_the_rows {
            true => &all_batches[..1],
            false => all_batches.as_slice(),
        };
        let row_ordering =
            KeyOrdering::try_new(&order_by, batches_of_ordering, batches_of_ordering)?;
        // SAFETY: the packer and the ordering point into the arrays of the
        // batches that `row_taker` keeps, and into nothing else: not into
        // `all_batches`, the list they were made from. Nothing changes those
        // batches, and the merge keeps them for as long as it keeps these
        // two, which it only lends out for as long as it is borrowed itself.
        let (packed_key_prefix, row_ordering) = unsafe {
            (
                std::mem::transmute::<Option<PackedKeyPrefix<'_>>, Option<PackedKeyPrefix<'static>>>(
                    packed_key_prefix,
                ),
                std::mem::transmute::<KeyOrdering<'_>, KeyOrdering<'static>>(row_ordering),
            )
        };

        type PlannedTasks = (
            usize,
            Option<Vec<RowOfRun>>,
            Option<Box<dyn Any + Send + Sync>>,
        );
        let (task_count, task_boundaries, task_sample): PlannedTasks =
            with_key_width!(layout.column_bits.iter().sum::<u32>(), |Key| {
                let key_reader = RunKeyReader::<Key>::new(
                    &keys_of_runs,
                    &first_batch_of_run,
                    &layout,
                    packed_key_prefix.as_ref(),
                    &row_ordering,
                );
                let whole_runs: Vec<Range<usize>> = (0..keys_of_runs.len())
                    .map(|run_index| 0..key_reader.count_rows_of_run(run_index))
                    .collect();
                let row_count: usize = whole_runs.iter().map(Range::len).sum();
                let min_task_rows = MIN_TASK_ROWS.max(keys_of_runs.len() * MIN_TASK_ROWS_PER_RUN);
                let planned_task_count = (TASKS_PER_WORKER * worker_count)
                    .min(row_count / min_task_rows)
                    .max(1);
                let sample_count: usize = whole_runs
                    .iter()
                    .map(|run| run.len().div_ceil(TASK_SAMPLE_STRIDE))
                    .sum();
                if planned_task_count == 1 {
                    (1, Some(Vec::new()), None)
                } else if keys_of_runs.len() == 2 {
                    let boundaries = key_reader.find_boundaries_of_two_runs(planned_task_count);
                    (planned_task_count, Some(boundaries), None)
                } else if sample_count <= MAX_SAMPLES_ORDERED_BY_THE_PLAN {
                    let boundaries: Vec<RowOfRun> = key_reader
                        .pick_boundaries(
                            &key_reader.sample_keys(&whole_runs, TASK_SAMPLE_STRIDE),
                            planned_task_count,
                        )
                        .into_iter()
                        .map(|(_, row_of_run)| row_of_run)
                        .collect();
                    (planned_task_count, Some(boundaries), None)
                } else {
                    let task_sample =
                        TaskSample::<Key>::new(&key_reader, &whole_runs, worker_count);
                    (planned_task_count, None, Some(Box::new(task_sample)))
                }
            });
        assert!(
            !output_is_merged_again || run_nodes.len() == 1,
            "a merge whose output is merged again has its runs on one NUMA node"
        );

        Ok(Self {
            runs: keys_of_runs,
            layout,
            first_batch_of_run,
            packed_key_prefix,
            row_ordering,
            row_taker,
            key_columns,
            task_boundaries: task_boundaries.map(OnceLock::from).unwrap_or_default(),
            task_sample,
            // The tasks of a merge of one node's runs run on that node. A
            // merge across nodes deals its tasks out to them in turn.
            task_nodes: (0..task_count)
                .map(|task_index| run_nodes[task_index % run_nodes.len()])
                .collect(),
            task_outputs: (0..task_count).map(|_| Mutex::new(None)).collect(),
            output_is_merged_again,
            tasks_remaining: AtomicUsize::new(task_count),
        })
    }

    pub(super) fn task_count(&self) -> usize {
        self.task_outputs.len()
    }

    /// The NUMA node whose workers run task `task_index`.
    pub(super) fn find_node_of_task(&self, task_index: usize) -> usize {
        self.task_nodes[task_index]
    }

    /// Runs merge task `task_index`. The task that finishes last returns
    /// the output of the whole merge.
    pub(super) fn execute_task(
        &self,
        task_index: usize,
        allocator: &mut SlabAllocator,
    ) -> Result<Option<MergedOutput>, ArrowError> {
        let output_batches = with_key_width!(self.layout.column_bits.iter().sum::<u32>(), |Key| {
            self.merge_task_rows::<Key>(task_index, allocator)
        })?;
        // What a later merge has to find in the task's batches is found
        // here, by the task that has just written them.
        *self.task_outputs[task_index]
            .lock()
            .expect("no worker panics while it holds a task's output") =
            Some(TakerBatches::new(output_batches));
        if self.tasks_remaining.fetch_sub(1, AtomicOrdering::AcqRel) != 1 {
            return Ok(None);
        }
        let task_outputs = self.task_outputs.iter().map(|task_output| {
            task_output
                .lock()
                .expect("no worker panics while it holds a task's output")
                .take()
                .expect("every task set its output before the last one finished")
        });
        Ok(Some(match self.output_is_merged_again {
            true => MergedOutput::from_prepared_batches(
                TakerBatches::concat(task_outputs.collect()),
                self.task_nodes[0],
                self.layout.clone(),
            ),
            false => MergedOutput::from_located_batches(
                task_outputs
                    .zip(&self.task_nodes)
                    .flat_map(|(task_output, &node_id)| {
                        task_output
                            .into_batches()
                            .into_iter()
                            .map(move |batch| LocatedBatch::new(batch, node_id))
                    })
                    .collect(),
                Some(self.layout.clone()),
            ),
        }))
    }

    /// The rows of merge task `task_index`, in key order, as output batches
    /// of at most [`MERGE_SLICE_ROWS`] rows.
    fn merge_task_rows<Key: RunKey>(
        &self,
        task_index: usize,
        allocator: &mut SlabAllocator,
    ) -> Result<Vec<RecordBatch>, ArrowError> {
        let key_reader = RunKeyReader::<Key>::new(
            &self.runs,
            &self.first_batch_of_run,
            &self.layout,
            self.packed_key_prefix.as_ref(),
            &self.row_ordering,
        );

        let run_count = self.runs.len();
        let whole_runs: Vec<Range<usize>> = (0..run_count)
            .map(|run_index| 0..key_reader.count_rows_of_run(run_index))
            .collect();
        let task_boundaries: &[RowOfRun] = match &self.task_sample {
            None => self
                .task_boundaries
                .get()
                .expect("the plan picks the boundaries of a merge that has no task sample"),
            Some(task_sample) => {
                let task_sample = task_sample
                    .downcast_ref::<TaskSample<Key>>()
                    .expect("the task sample has the key width of the merge");
                task_sample.order(&key_reader);
                self.task_boundaries
                    .get_or_init(|| task_sample.pick_boundaries(&key_reader, self.task_count()))
            }
        };
        let read_task_boundary =
            |boundary_index: usize| key_reader.read_boundary(task_boundaries[boundary_index]);
        let task_starts = match task_index {
            0 => vec![0; run_count],
            _ => key_reader.cut_runs(&whole_runs, &read_task_boundary(task_index - 1), None),
        };
        let task_ends = match task_index < task_boundaries.len() {
            true => key_reader.cut_runs(&whole_runs, &read_task_boundary(task_index), None),
            false => whole_runs.iter().map(|range| range.end).collect(),
        };
        let task_ranges: Vec<Range<usize>> = task_starts
            .iter()
            .zip(&task_ends)
            .map(|(&start, &end)| start..end)
            .collect();
        let task_rows: usize = task_ranges.iter().map(Range::len).sum();
        // A merge whose keys do not order the rows alone also reads the
        // rows it compares while it orders a chunk, and those have to fit
        // the cache next to the chunk's keys. So its chunks are as small as
        // they can be while a search for a chunk's end still reads few rows
        // next to the chunk's own: the rows of one sampling stride of every
        // run, and an output batch at least.
        let most_chunk_rows = SORT_CHUNK_KEY_BYTES / size_of::<KeyedRow<Key>>();
        let sort_chunk_rows = match self.layout.order_the_rows {
            true => most_chunk_rows,
            false => (run_count * CHUNK_SAMPLE_STRIDE)
                .clamp(MERGE_SLICE_ROWS.min(most_chunk_rows), most_chunk_rows),
        };
        let chunk_count = task_rows.div_ceil(sort_chunk_rows).max(1);
        let sampled_keys = key_reader.sample_keys(&task_ranges, CHUNK_SAMPLE_STRIDE);
        let chunk_boundaries = key_reader.pick_boundaries(&sampled_keys, chunk_count);

        let mut output_batches = Vec::with_capacity(task_rows.div_ceil(MERGE_SLICE_ROWS));
        let mut chunk_rows: Vec<KeyedRow<Key>> = Vec::new();
        // The list each chunk's sort moves its rows to and from.
        let mut spare_rows: Vec<KeyedRow<Key>> = Vec::new();
        let mut stretch_lengths = Vec::with_capacity(run_count);
        let mut mapping: Vec<(u32, u32)> = Vec::new();
        let mut remaining_ranges = task_ranges;
        for chunk_index in 0..=chunk_boundaries.len() {
            let chunk_ends = match chunk_boundaries.get(chunk_index) {
                Some(boundary) => {
                    key_reader.cut_runs(&remaining_ranges, boundary, Some(&sampled_keys))
                }
                None => remaining_ranges.iter().map(|range| range.end).collect(),
            };
            let stretches: Vec<Range<usize>> = remaining_ranges
                .iter()
                .zip(&chunk_ends)
                .map(|(remaining, &end)| remaining.start..end)
                .collect();
            for (remaining, &end) in remaining_ranges.iter_mut().zip(&chunk_ends) {
                remaining.start = end;
            }
            let keys_order_the_chunk = key_reader.gather_keys_of_stretches(
                &stretches,
                &mut chunk_rows,
                &mut stretch_lengths,
            );
            if chunk_rows.is_empty() {
                continue;
            }
            KeyedRow::merge_sorted_stretches(
                &mut chunk_rows,
                keys_order_the_chunk,
                &stretch_lengths,
                &self.row_ordering,
                &mut spare_rows,
            );
            mapping.clear();
            mapping.extend(
                chunk_rows
                    .iter()
                    .map(|keyed_row| (keyed_row.chunk, keyed_row.row)),
            );

            let output_batch_count = mapping.len().div_ceil(MERGE_SLICE_ROWS);
            let output_batch_rows = mapping.len().div_ceil(output_batch_count);
            let output_batch_mappings: Vec<&[(u32, u32)]> =
                mapping.chunks(output_batch_rows).collect();
            let key_arrays: Vec<(usize, Vec<ArrayRef>)> = self
                .key_columns
                .iter()
                .map(|key_column| {
                    let arrays = chunk_rows
                        .chunks(output_batch_rows)
                        .map(|batch_rows| key_column.build_array(allocator, batch_rows))
                        .collect();
                    (key_column.column_index, arrays)
                })
                .collect();
            output_batches.extend(self.row_taker.take(
                allocator,
                &output_batch_mappings,
                &key_arrays,
            )?);
        }
        Ok(output_batches)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::init_test_free_pool;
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

    /// The merge of `runs`, each a run of batches whose rows are in key
    /// order, planned for four workers.
    fn plan_merge(order_by: &[OrderBy], runs: &[Vec<RecordBatch>]) -> KeyedMerge {
        let runs = runs
            .iter()
            .filter(|run| !run.is_empty())
            .map(|run| {
                let run = KeyedRun::try_from_sorted_batches(order_by, run.clone()).unwrap();
                (run, 0)
            })
            .collect();
        KeyedMerge::try_new(order_by.to_vec().into(), runs, 4, false).unwrap()
    }

    fn merge_all(order_by: &[OrderBy], runs: &[Vec<RecordBatch>]) -> Vec<RecordBatch> {
        let merge = plan_merge(order_by, runs);
        let mut allocator = SlabAllocator::new(false);
        let mut merged = None;
        for task_index in 0..merge.task_count() {
            merged = merge.execute_task(task_index, &mut allocator).unwrap();
        }
        merged
            .expect("the last task returns the merge's output")
            .into_batches()
            .into_iter()
            .map(LocatedBatch::into_batch)
            .collect()
    }

    /// How many rows task `task_index` of `merge` produced. The task must
    /// be done, and the merge must have tasks that are not.
    fn count_rows_of_task(merge: &KeyedMerge, task_index: usize) -> usize {
        let task_output = merge.task_outputs[task_index].lock().unwrap();
        let batches = task_output.as_ref().unwrap().batches();
        batches.iter().map(RecordBatch::num_rows).sum()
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

    #[test]
    fn an_empty_run_contributes_nothing() {
        init_test_free_pool(16);
        let runs = vec![vec![int_batch(&[3, 8])], vec![], vec![int_batch(&[5])]];

        let merged_batches = merge_all(&ascending(), &runs);

        assert_eq!(int_column(&merged_batches, 0), vec![3, 5, 8]);
    }

    #[test]
    fn a_merge_whose_tasks_order_its_sample_is_divided_evenly() {
        init_test_free_pool(64);
        let run_count = 40;
        let rows_per_run: i64 = 60_000;
        let keys: Vec<i64> = (0..rows_per_run).collect();
        let runs = vec![vec![int_batch(&keys)]; run_count];
        let merge = plan_merge(&ascending(), &runs);
        let mut allocator = SlabAllocator::new(false);

        let rows_by_task: Vec<usize> = (0..merge.task_count() - 1)
            .map(|task_index| {
                merge.execute_task(task_index, &mut allocator).unwrap();
                count_rows_of_task(&merge, task_index)
            })
            .collect();
        let merged_batches = merge_all(&ascending(), &runs);

        let row_count = run_count * rows_per_run as usize;
        let average_task_rows = row_count.div_ceil(merge.task_count());
        let most_rows_in_a_task = rows_by_task.iter().copied().max().unwrap();
        assert!(merge.task_sample.is_some());
        assert!(most_rows_in_a_task <= average_task_rows + TASK_SAMPLE_STRIDE * run_count);
        assert!(int_column(&merged_batches, 0).is_sorted());
        assert_eq!(int_column(&merged_batches, 0).len(), row_count);
    }

    #[test]
    fn the_tasks_of_a_merge_of_two_runs_hold_the_same_number_of_rows() {
        init_test_free_pool(64);
        let evens: Vec<i64> = (0..20_000).map(|value| value * 2).collect();
        let repeated: Vec<i64> = (0..12_000).map(|value| value / 3).collect();
        let runs = vec![vec![int_batch(&evens)], vec![int_batch(&repeated)]];
        let merge = plan_merge(&ascending(), &runs);
        let mut allocator = SlabAllocator::new(false);

        let rows_by_task: Vec<usize> = (0..merge.task_count() - 1)
            .map(|task_index| {
                merge.execute_task(task_index, &mut allocator).unwrap();
                count_rows_of_task(&merge, task_index)
            })
            .collect();
        let merged_batches = merge_all(&ascending(), &runs);

        let average_task_rows = 32_000 / merge.task_count();
        assert!(merge.task_count() > 1);
        assert!(
            rows_by_task
                .iter()
                .all(|&rows| rows.abs_diff(average_task_rows) <= 1)
        );
        assert!(int_column(&merged_batches, 0).is_sorted());
        assert_eq!(int_column(&merged_batches, 0).len(), 32_000);
    }

    #[test]
    fn no_merge_task_of_identical_runs_gets_more_than_a_sample_stride_per_run_over_the_average() {
        init_test_free_pool(64);
        let run_count = 100;
        let rows_per_run: i64 = 12_000;
        let keys: Vec<i64> = (0..rows_per_run).collect();
        let runs = vec![vec![int_batch(&keys)]; run_count];
        let merge = plan_merge(&ascending(), &runs);
        let mut allocator = SlabAllocator::new(false);

        let rows_by_task: Vec<usize> = (0..merge.task_count() - 1)
            .map(|task_index| {
                merge.execute_task(task_index, &mut allocator).unwrap();
                count_rows_of_task(&merge, task_index)
            })
            .collect();

        let row_count = run_count * rows_per_run as usize;
        let average_task_rows = row_count.div_ceil(merge.task_count());
        let most_rows_in_a_task = rows_by_task.iter().copied().max().unwrap();
        assert!(merge.task_count() > 1);
        assert!(most_rows_in_a_task <= average_task_rows + TASK_SAMPLE_STRIDE * run_count);
    }
}
