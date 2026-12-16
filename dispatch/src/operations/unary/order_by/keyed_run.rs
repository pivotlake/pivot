//! A sorted run, as the sort holds it between making it and merging it.
//!
//! The merge orders rows by their packed keys, and a run gives it those keys
//! in one of two ways:
//!
//! * **Stored keys.** The run is the packed keys of its rows in key order,
//!   each naming its row as a batch and a row of that batch. The rows stay
//!   in the order they arrived in and are copied once, by the merge, into
//!   the output. The batches they arrived in are let go of, and every
//!   column is kept in one place: the packed keys, for the sort key's
//!   columns that every key holds whole, and for the other columns the
//!   batches' rows written side by side (see [`RowLayout`]), so that the
//!   copy reads a row from one place. A run is kept this way when its keys
//!   alone order its rows, so that the keys are the only record of the
//!   order that is needed, and its rows can be written side by side.
//! * **Rows in key order.** The run is batches that hold its rows, and no
//!   others, in key order. It stores no keys: the merge packs the keys of
//!   the rows it is about to order, reading them front to back. A run is
//!   kept this way when its rows arrived in key order, when its keys do
//!   not order its rows alone (a string longer than a key holds, a sort key
//!   wider than a key), and when its rows cannot be written side by side
//!   (a struct in a column the keys do not hold). Rows with equal
//!   keys are ordered by reading the rows, so the run's rows are copied
//!   into key order when it is made, and those reads go through memory in
//!   order. A run is also kept this way when it is one of many that divide
//!   the rows of the same batches among them, as the buckets of a window
//!   do: its rows are then copied together while the batches are in the
//!   cache (see [`RunSorter::sort_into_run_of_copied_rows`]).
//!
//! A merge reads stored keys and rows written side by side only as they
//! are, and needs no row of a run with stored keys to say how it orders:
//! such a run's keys hold its rows' whole sort key. It turns a run with
//! stored keys that it cannot read that way into rows in key order first
//! (see [`KeyedRun::copy_rows_into_key_order`]).

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, OnceLock};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::Buffer;
use arrow_schema::{ArrowError, Schema};

use super::batch_sort::MERGE_SLICE_ROWS;
use super::key_columns::KeyColumnInKeys;
use super::keys::{
    KeyOrdering, KeyedRow, MAX_PACKED_BITS, Packed, PackedKeyPrefix, PackedKeys, SortKey,
};
use crate::arrays::{BatchRowTaker, RowLayout, TakerBatches};
use crate::memory::{BUFFER_SIZE, SlabAllocator, SlabBuffer};
use crate::operations::unary::order_by_limit::OrderBy;

/// The lists a worker packs and orders the keys of a run in, kept from one
/// run to the next so that their memory is used again: a run's keys take a
/// few megabytes, and a sort that allocated them anew for every run had the
/// kernel hand out and clear that much fresh memory each time.
#[derive(Default)]
pub struct SortScratch {
    /// The entries of the run sorted last.
    keyed_rows: Option<KeyedRows>,
    /// The list the sort moved them to and from.
    spare_rows: Option<KeyedRows>,
}

/// The packed keys of rows, in the key width their sort key packs into,
/// each with the place of its row: what a sort packs and orders. A run
/// stores them as [`StoredKeys`].
pub(super) enum KeyedRows {
    Bits32(Vec<KeyedRow<u32>>),
    Bits64(Vec<KeyedRow<Packed<1>>>),
    Bits128(Vec<KeyedRow<Packed<2>>>),
    Bits192(Vec<KeyedRow<Packed<3>>>),
    Bits256(Vec<KeyedRow<Packed<4>>>),
}

/// Runs `$body` with `$rows` bound to the keyed rows `$keyed_rows` holds,
/// whatever their key width.
macro_rules! with_keyed_rows {
    ($keyed_rows:expr, |$rows:ident| $body:expr) => {
        match $keyed_rows {
            KeyedRows::Bits32($rows) => $body,
            KeyedRows::Bits64($rows) => $body,
            KeyedRows::Bits128($rows) => $body,
            KeyedRows::Bits192($rows) => $body,
            KeyedRows::Bits256($rows) => $body,
        }
    };
}

/// How many entries one piece of a run's stored keys holds. A piece is
/// allocated like the other buffers of a sort, next to them in a buffer of
/// the pool, so it has to be a small part of one: at 12 to 40 bytes an
/// entry, a piece takes 48 to 160 KiB of the pool's 2 MiB buffers. A power
/// of two.
const STORED_KEY_PIECE_ROWS: usize = 4096;

/// Entries of a run, each a packed key with the place of its row, in memory
/// of the buffer pool. They lie in pieces of [`STORED_KEY_PIECE_ROWS`]
/// entries, so they are read one at a time or a piece's stretch at a time,
/// and not as one slice.
pub(super) struct PooledRows<Key> {
    pieces: Vec<SlabBuffer<KeyedRow<Key>>>,
    len: usize,
}

impl<Key: SortKey> PooledRows<Key> {
    /// A copy of `keyed_rows`, in their order, in memory from `allocator`.
    fn copy_from(keyed_rows: &[KeyedRow<Key>], allocator: &mut SlabAllocator) -> Self {
        let pieces = keyed_rows
            .chunks(STORED_KEY_PIECE_ROWS)
            .map(|entries| {
                let piece = allocator.create_slab_buffer::<KeyedRow<Key>>(entries.len(), false);
                // SAFETY: the piece has room for the entries and shares no
                // memory with them.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        entries.as_ptr(),
                        piece.ptr_at_index(0),
                        entries.len(),
                    );
                }
                piece
            })
            .collect();
        Self {
            pieces,
            len: keyed_rows.len(),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.len
    }

    /// Entry `row`, counted in key order.
    #[inline(always)]
    pub(super) fn get(&self, row: usize) -> &KeyedRow<Key> {
        assert!(row < self.len);
        // SAFETY: every piece but the last holds `STORED_KEY_PIECE_ROWS`
        // entries, and the last holds the rest of the `len` entries.
        unsafe {
            &*self.pieces[row / STORED_KEY_PIECE_ROWS].ptr_at_index(row % STORED_KEY_PIECE_ROWS)
        }
    }

    /// Calls `visit` with the entries `rows`, in their order, a stretch of
    /// one piece at a time.
    pub(super) fn visit_stretches(
        &self,
        rows: std::ops::Range<usize>,
        mut visit: impl FnMut(&[KeyedRow<Key>]),
    ) {
        assert!(rows.end <= self.len);
        let mut row = rows.start;
        while row < rows.end {
            let row_in_piece = row % STORED_KEY_PIECE_ROWS;
            let stretch = (STORED_KEY_PIECE_ROWS - row_in_piece).min(rows.end - row);
            let piece = &self.pieces[row / STORED_KEY_PIECE_ROWS];
            // SAFETY: the stretch lies within the entries of one piece.
            visit(unsafe { std::slice::from_raw_parts(piece.ptr_at_index(row_in_piece), stretch) });
            row += stretch;
        }
    }
}

/// The packed keys a run stores until it is merged: its rows' keys in key
/// order, in the key width its sort key packs into, each with the place of
/// its row. They lie in memory of the buffer pool, as the rows do, so that
/// a sort's memory is the pool's to count.
pub(super) enum StoredKeys {
    Bits32(PooledRows<u32>),
    Bits64(PooledRows<Packed<1>>),
    Bits128(PooledRows<Packed<2>>),
    Bits192(PooledRows<Packed<3>>),
    Bits256(PooledRows<Packed<4>>),
}

/// Runs `$body` with `$rows` bound to the entries `$stored_keys` holds,
/// whatever their key width.
macro_rules! with_stored_keys {
    ($stored_keys:expr, |$rows:ident| $body:expr) => {
        match $stored_keys {
            StoredKeys::Bits32($rows) => $body,
            StoredKeys::Bits64($rows) => $body,
            StoredKeys::Bits128($rows) => $body,
            StoredKeys::Bits192($rows) => $body,
            StoredKeys::Bits256($rows) => $body,
        }
    };
}

impl StoredKeys {
    pub(super) fn len(&self) -> usize {
        with_stored_keys!(self, |rows| rows.len())
    }
}

impl KeyedRows {
    /// Where each entry's row is, in the entries' order.
    pub(super) fn list_positions(&self) -> Vec<(u32, u32)> {
        with_keyed_rows!(self, |rows| rows
            .iter()
            .map(|keyed_row| (keyed_row.chunk, keyed_row.row))
            .collect())
    }

    /// The entries, in their order, copied into memory from `allocator` for
    /// a run to store.
    fn copy_into_pool(&self, allocator: &mut SlabAllocator) -> StoredKeys {
        match self {
            Self::Bits32(rows) => StoredKeys::Bits32(PooledRows::copy_from(rows, allocator)),
            Self::Bits64(rows) => StoredKeys::Bits64(PooledRows::copy_from(rows, allocator)),
            Self::Bits128(rows) => StoredKeys::Bits128(PooledRows::copy_from(rows, allocator)),
            Self::Bits192(rows) => StoredKeys::Bits192(PooledRows::copy_from(rows, allocator)),
            Self::Bits256(rows) => StoredKeys::Bits256(PooledRows::copy_from(rows, allocator)),
        }
    }

    /// The packed keys of `rows`, in the order of `rows`, each column taking
    /// the bits `column_bits` gives it, with what the packing reports about
    /// them. Without a `packed_key_prefix`, which is when the sort key's
    /// first column cannot be packed, the keys hold nothing and order
    /// nothing.
    ///
    /// `recycled` is a list of entries that is no longer needed. When it is
    /// of the key width these rows pack into, the keys are packed into its
    /// memory.
    pub(super) fn pack(
        packed_key_prefix: Option<&PackedKeyPrefix>,
        rows: &[(u32, u32)],
        column_bits: &[u32],
        recycled: Option<Self>,
    ) -> (Self, PackedKeys) {
        let Some(packed_key_prefix) = packed_key_prefix else {
            let keyed_rows = rows
                .iter()
                .map(|&(chunk, row)| KeyedRow {
                    key: u32::EMPTY,
                    chunk,
                    row,
                })
                .collect();
            let packed_keys = PackedKeys {
                order_the_rows: false,
                bits_from_first_cut_off_column: 0,
            };
            return (Self::Bits32(keyed_rows), packed_keys);
        };
        macro_rules! pack_as {
            ($variant:ident) => {{
                let mut keyed_rows = match recycled {
                    Some(Self::$variant(keyed_rows)) => keyed_rows,
                    _ => Vec::new(),
                };
                let packed_keys = packed_key_prefix.pack_rows(column_bits, rows, &mut keyed_rows);
                (Self::$variant(keyed_rows), packed_keys)
            }};
        }
        // One arm per key width, so the packing is compiled for each.
        match column_bits.iter().sum::<u32>() {
            0..=32 => pack_as!(Bits32),
            33..=64 => pack_as!(Bits64),
            65..=128 => pack_as!(Bits128),
            129..=192 => pack_as!(Bits192),
            _ => pack_as!(Bits256),
        }
    }

    /// Puts the entries in key order. `packed_keys` is what the packing
    /// reported about the keys, and `ordering` reads the rows the entries
    /// name, for the keys that do not decide. `spare_rows` is a list the
    /// sort may move the entries to and from: it is made one of the entries'
    /// key width if it is not.
    pub(super) fn sort(
        &mut self,
        packed_keys: &PackedKeys,
        ordering: &KeyOrdering,
        spare_rows: &mut Option<Self>,
    ) {
        macro_rules! sort_as {
            ($variant:ident) => {{
                if !matches!(spare_rows, Some(Self::$variant(_))) {
                    *spare_rows = Some(Self::$variant(Vec::new()));
                }
                let (Self::$variant(rows), Some(Self::$variant(spare_rows))) = (self, spare_rows)
                else {
                    unreachable!("both lists were just seen to be of this key width");
                };
                KeyedRow::sort_packed_rows(rows, packed_keys, ordering, spare_rows)
            }};
        }
        match self {
            Self::Bits32(_) => sort_as!(Bits32),
            Self::Bits64(_) => sort_as!(Bits64),
            Self::Bits128(_) => sort_as!(Bits128),
            Self::Bits192(_) => sort_as!(Bits192),
            Self::Bits256(_) => sort_as!(Bits256),
        }
    }
}

/// How the keys of a run are laid out, and what they leave to the rows.
#[derive(Clone)]
pub(super) struct KeyLayout {
    /// How many bits each packed key column takes, its null flag included.
    /// The columns are the first columns of the sort key.
    pub(super) column_bits: Vec<u32>,
    /// Whether each packed key column has a null flag above its value.
    pub(super) null_flags: Vec<bool>,
    /// Whether the keys alone order the rows. When they do not, rows with
    /// equal keys are ordered by the full sort key, read from the rows.
    pub(super) order_the_rows: bool,
}

impl KeyLayout {
    /// The columns of the layout every run of a merge is brought to: of each
    /// column the widest value any of `layouts` gives it, with a null flag
    /// when any has one, for as many columns as every layout packs and a
    /// packed key holds. Returned as each column's bits and whether it has a
    /// null flag.
    pub(super) fn widen_to_all(layouts: &[&KeyLayout]) -> (Vec<u32>, Vec<bool>) {
        let column_count = layouts
            .iter()
            .map(|layout| layout.column_bits.len())
            .min()
            .expect("a merge has runs");
        let mut column_bits = Vec::with_capacity(column_count);
        let mut null_flags = Vec::with_capacity(column_count);
        let mut used_bits = 0;
        for column in 0..column_count {
            let value_bits = layouts
                .iter()
                .map(|layout| layout.column_bits[column] - u32::from(layout.null_flags[column]))
                .max()
                .expect("a merge has runs");
            let has_null_flag = layouts.iter().any(|layout| layout.null_flags[column]);
            let bits = value_bits + u32::from(has_null_flag);
            if used_bits + bits > MAX_PACKED_BITS {
                break;
            }
            used_bits += bits;
            column_bits.push(bits);
            null_flags.push(has_null_flag);
        }
        (column_bits, null_flags)
    }

    pub(super) fn has_columns(&self, column_bits: &[u32], null_flags: &[bool]) -> bool {
        self.column_bits == column_bits && self.null_flags == null_flags
    }

    /// The layout the keys of all the rows of `batches` get when they are
    /// packed, found without packing them. What the keys leave to the rows
    /// is not known for sure (see
    /// [`PackedKeyPrefix::are_keys_sure_to_order_rows`]).
    fn plan_for_batches(
        packed_key_prefix: Option<&PackedKeyPrefix>,
        batches: &[RecordBatch],
    ) -> Self {
        let Some(packed_key_prefix) = packed_key_prefix else {
            return Self {
                column_bits: Vec::new(),
                null_flags: Vec::new(),
                order_the_rows: false,
            };
        };
        let rows: Vec<(u32, u32)> = match packed_key_prefix.plans_bits_from_rows() {
            true => batches
                .iter()
                .enumerate()
                .flat_map(|(batch_index, batch)| {
                    (0..batch.num_rows() as u32).map(move |row| (batch_index as u32, row))
                })
                .collect(),
            false => Vec::new(),
        };
        let column_bits = packed_key_prefix.plan_column_bits(&rows);
        Self {
            null_flags: packed_key_prefix.list_null_flags()[..column_bits.len()].to_vec(),
            order_the_rows: packed_key_prefix.are_keys_sure_to_order_rows(&column_bits),
            column_bits,
        }
    }
}

/// The widest layout the runs of one sort have packed their keys in so far,
/// and the columns in which their rows have held a null, shared by the
/// workers that make the sort's runs.
///
/// A run lays its keys out for its own rows: a string column takes the bytes
/// of the run's longest string, and a column gets a null flag when the run
/// holds a null in it. A merge needs one layout for all its runs. A run
/// whose stored keys are laid out differently is turned into rows in key
/// order, on the one worker that plans the merge, and the merge packs its
/// keys again. So every run packs its keys at least as wide as any run
/// before it did, and all but the first runs of a sort reach the merge in
/// one layout.
pub struct WidestKeyLayout {
    /// For each column of the sort key, the most bits its value took in the
    /// keys of a run, its null flag aside.
    value_bits: Vec<AtomicU32>,
    /// For each column of the sort key, whether the keys of a run had a
    /// null flag for it.
    null_flags: Vec<AtomicBool>,
    /// For each column of the batches, whether a run that wrote its rows
    /// side by side had a null in it. Sized by the first such run. A run's
    /// rows get a null bit for each of these columns, so that all but the
    /// first runs of a sort lay their rows out alike, as they do their
    /// keys.
    columns_with_nulls: OnceLock<Vec<AtomicBool>>,
}

impl WidestKeyLayout {
    pub fn new(key_column_count: usize) -> Self {
        Self {
            value_bits: (0..key_column_count).map(|_| AtomicU32::new(0)).collect(),
            null_flags: (0..key_column_count)
                .map(|_| AtomicBool::new(false))
                .collect(),
            columns_with_nulls: OnceLock::new(),
        }
    }

    /// The numbers of the columns in which `batches`, or the batches of a
    /// run that asked this before, hold a null. What these batches hold is
    /// recorded for the runs after them.
    fn record_columns_with_nulls(&self, batches: &[RecordBatch]) -> Vec<usize> {
        let column_count = batches[0].num_columns();
        let columns_with_nulls = self
            .columns_with_nulls
            .get_or_init(|| (0..column_count).map(|_| AtomicBool::new(false)).collect());
        (0..column_count)
            .filter(|&column| {
                let holds_null = batches
                    .iter()
                    .any(|batch| batch.column(column).null_count() > 0);
                columns_with_nulls[column].fetch_or(holds_null, Ordering::Relaxed) || holds_null
            })
            .collect()
    }

    fn list_null_flags(&self) -> Vec<bool> {
        self.null_flags
            .iter()
            .map(|flag| flag.load(Ordering::Relaxed))
            .collect()
    }

    fn record_null_flags(&self, null_flags: &[bool]) {
        for (widest_flag, &flag) in self.null_flags.iter().zip(null_flags) {
            widest_flag.fetch_or(flag, Ordering::Relaxed);
        }
    }

    /// The bits each key column takes in a run that planned `column_bits`
    /// for its own rows, with the null flags `null_flags`: of each column
    /// the wider of what the run planned and what any run before it took.
    /// What this run takes is recorded for the runs after it. Columns are
    /// kept for as long as they fit a packed key together.
    fn widen(&self, column_bits: &[u32], null_flags: &[bool]) -> Vec<u32> {
        let mut widened_bits = Vec::with_capacity(column_bits.len());
        let mut used_bits = 0;
        for (column, (&bits, &has_null_flag)) in column_bits.iter().zip(null_flags).enumerate() {
            let value_bits = bits - u32::from(has_null_flag);
            let widest_value_bits = self.value_bits[column]
                .fetch_max(value_bits, Ordering::Relaxed)
                .max(value_bits);
            let bits = widest_value_bits + u32::from(has_null_flag);
            if used_bits + bits > MAX_PACKED_BITS {
                break;
            }
            used_bits += bits;
            widened_bits.push(bits);
        }
        widened_bits
    }
}

/// The rows of a set of batches written side by side, batch by batch.
#[derive(Clone)]
pub(super) struct RowBuffers {
    pub(super) layout: Arc<RowLayout>,
    /// One buffer of rows for every batch.
    pub(super) buffers: Arc<Vec<Buffer>>,
}

/// What a run that stores its keys holds in place of the batches its rows
/// arrived in.
#[derive(Clone)]
struct LaidOutRows {
    /// The batches' rows written side by side. `None` when the packed keys
    /// hold every column, and a row would hold nothing.
    row_buffers: Option<RowBuffers>,
    /// For every batch, a batch of its columns and rows that holds no
    /// values (see [`RowLayout::make_stand_in_batch`]).
    batches: Arc<TakerBatches>,
}

impl LaidOutRows {
    /// Writes the rows of `batches`, which are sorted by `order_by`, side by
    /// side with `allocator`, so that the batches can be let go of. `None`
    /// when the rows cannot be written that way.
    ///
    /// Every column has one place. The sort key's columns that every key of
    /// every run holds whole are in the packed keys (see
    /// [`KeyColumnInKeys::list_columns_read_from_keys`]), and every other
    /// column is in the rows. So the rows can be written when every other
    /// column is of a type that can lie in a row, and the rows of each
    /// batch fit one buffer.
    ///
    /// A row has a null bit for every column in which these batches, or
    /// those of a run the sort made before, hold a null, as
    /// `widest_key_layout` has it.
    fn try_lay_out(
        order_by: &[OrderBy],
        batches: &Arc<TakerBatches>,
        widest_key_layout: &WidestKeyLayout,
        allocator: &mut SlabAllocator,
    ) -> Result<Option<Self>, ArrowError> {
        let schema = batches.batches()[0].schema();
        let columns_with_nulls = widest_key_layout.record_columns_with_nulls(batches.batches());
        let layout = Arc::new(plan_row_layout(order_by, &schema, &columns_with_nulls));
        let columns_in_keys: Vec<usize> =
            KeyColumnInKeys::list_columns_read_from_keys(order_by, &schema)
                .into_iter()
                .map(|(_, column_index)| column_index)
                .collect();
        // The zeroed bytes every column of a stand-in batch shares: enough
        // for the widest value a column has. They are one buffer, so
        // batches whose rows outgrow one at that width are not let go of.
        let most_rows = batches
            .batches()
            .iter()
            .map(RecordBatch::num_rows)
            .max()
            .unwrap_or(0);
        let absent_bytes = most_rows * size_of::<u128>();
        let rows_can_be_laid_out = layout.holds_all_columns_but(&schema, &columns_in_keys)
            && absent_bytes < BUFFER_SIZE
            && batches
                .batches()
                .iter()
                .all(|batch| layout.has_room_for_rows_of(batch));
        if !rows_can_be_laid_out {
            return Ok(None);
        }

        let row_buffers = (layout.count_columns() > 0).then(|| RowBuffers {
            buffers: Arc::new(
                batches
                    .batches()
                    .iter()
                    .map(|batch| layout.lay_out_batch(allocator, batch))
                    .collect(),
            ),
            layout: layout.clone(),
        });
        // Aligned for the widest value a column has, and zeroed here.
        let absent_values = allocator
            .create_slab_buffer::<u128>(absent_bytes.div_ceil(size_of::<u128>()).max(1), false);
        // SAFETY: the buffer holds at least `absent_bytes` bytes.
        unsafe { std::ptr::write_bytes(absent_values.ptr_at_index(0) as *mut u8, 0, absent_bytes) };
        let absent_values = absent_values.into_buffer(absent_bytes);
        let stand_in_batches = batches
            .batches()
            .iter()
            .map(|batch| layout.make_stand_in_batch(batch, &absent_values))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Some(Self {
            row_buffers,
            batches: Arc::new(TakerBatches::new(stand_in_batches)),
        }))
    }
}

/// How a run gives the merge its keys (see the module docs).
pub(super) enum RunKeys {
    /// The keys in key order, each naming its row in the run's batches.
    Stored(StoredKeys),
    /// The run's batches hold its rows, and no others, in key order, and a
    /// key is packed from its row when it is needed.
    PackedFromRows { row_count: usize },
}

/// A sorted run (see the module docs).
pub struct KeyedRun {
    pub(super) keys: RunKeys,
    /// How the run's keys are laid out, stored or not.
    pub(super) layout: KeyLayout,
    /// For a run that holds its rows in key order, the batches that hold
    /// them. For a run with stored keys, batches that stand in for the ones
    /// its rows arrived in and hold no values. Either way with what a merge
    /// has to find in them before it can copy a row. Runs with stored keys
    /// that were made from the same batches share them.
    pub(super) batches: Arc<TakerBatches>,
    /// The rows of a run with stored keys written side by side, when a row
    /// holds anything.
    pub(super) row_buffers: Option<RowBuffers>,
}

impl KeyedRun {
    pub fn row_count(&self) -> usize {
        match &self.keys {
            RunKeys::Stored(keyed_rows) => keyed_rows.len(),
            RunKeys::PackedFromRows { row_count } => *row_count,
        }
    }

    /// The run of `batches`, whose rows are in key order from the first
    /// batch's first row to the last batch's last. The rows stay where they
    /// are and no key is packed.
    pub fn try_from_sorted_batches(
        order_by: &[OrderBy],
        mut batches: Vec<RecordBatch>,
    ) -> Result<Self, ArrowError> {
        // A batch without rows holds no row of the run, and whoever asks
        // for a run's first or last row asks its first or last batch.
        batches.retain(|batch| batch.num_rows() > 0);
        let layout = KeyLayout::plan_for_batches(
            PackedKeyPrefix::try_new(order_by, batches.as_slice()).as_ref(),
            &batches,
        );
        Ok(Self::from_sorted_batches(batches, layout))
    }

    /// The run of `batches`, whose rows are in key order from the first
    /// batch's first row to the last batch's last, and whose keys are laid
    /// out as `layout` when they are packed. For a caller that knows the
    /// layout already, such as a merge that hands its output to another
    /// merge: no row is read to plan one.
    pub(super) fn from_sorted_batches(batches: Vec<RecordBatch>, layout: KeyLayout) -> Self {
        Self::from_prepared_sorted_batches(Arc::new(TakerBatches::new(batches)), layout)
    }

    /// Like [`from_sorted_batches`](Self::from_sorted_batches), for batches
    /// in which what a merge has to find was found already.
    pub(super) fn from_prepared_sorted_batches(
        batches: Arc<TakerBatches>,
        layout: KeyLayout,
    ) -> Self {
        Self {
            keys: RunKeys::PackedFromRows {
                row_count: batches.batches().iter().map(RecordBatch::num_rows).sum(),
            },
            layout,
            batches,
            row_buffers: None,
        }
    }

    /// The batches that hold the run's rows and no others in key order,
    /// which a run that stores no keys has.
    pub(super) fn find_batches_in_key_order(&self) -> Option<&[RecordBatch]> {
        match &self.keys {
            RunKeys::PackedFromRows { .. } => Some(self.batches.batches()),
            RunKeys::Stored(_) => None,
        }
    }

    /// Copies the rows of a run with stored keys into key order, into
    /// batches of [`MERGE_SLICE_ROWS`] rows, with `allocator`, and lets go
    /// of the keys: the run then holds rows in key order. Each column is
    /// read from where the run has it: its rows written side by side, or
    /// its keys, which were packed for the sort key `order_by`. A run that
    /// holds rows in key order already is left as it is.
    pub fn copy_rows_into_key_order(
        &mut self,
        order_by: &[OrderBy],
        allocator: &mut SlabAllocator,
    ) -> Result<(), ArrowError> {
        let RunKeys::Stored(stored_keys) = &self.keys else {
            return Ok(());
        };
        let schema = self.batches.batches()[0].schema();
        let key_columns = KeyColumnInKeys::list_for(order_by, &schema, &self.layout);
        let key_column_indexes: Vec<usize> = key_columns
            .iter()
            .map(|key_column| key_column.column_index)
            .collect();
        let rows = self
            .row_buffers
            .as_ref()
            .map(|rows| (&*rows.layout, vec![Some(rows.buffers.clone())]));
        let row_taker = BatchRowTaker::new(vec![self.batches.clone()], &key_column_indexes, rows);
        let batches = with_stored_keys!(stored_keys, |pooled_rows| {
            let mut keyed_rows = Vec::with_capacity(pooled_rows.len());
            pooled_rows.visit_stretches(0..pooled_rows.len(), |stretch| {
                keyed_rows.extend_from_slice(stretch)
            });
            let mut batches = Vec::with_capacity(keyed_rows.len().div_ceil(MERGE_SLICE_ROWS));
            for keyed_rows_of_batch in keyed_rows.chunks(MERGE_SLICE_ROWS) {
                let positions: Vec<(u32, u32)> = keyed_rows_of_batch
                    .iter()
                    .map(|keyed_row| (keyed_row.chunk, keyed_row.row))
                    .collect();
                let key_arrays: Vec<(usize, Vec<ArrayRef>)> = key_columns
                    .iter()
                    .map(|key_column| {
                        let array = key_column.build_array(allocator, keyed_rows_of_batch);
                        (key_column.column_index, vec![array])
                    })
                    .collect();
                batches.extend(row_taker.take(allocator, &[positions.as_slice()], &key_arrays)?);
            }
            batches
        });
        *self = Self::from_sorted_batches(batches, self.layout.clone());
        Ok(())
    }

    /// The run of the rows at `positions` of `batches`, which are in key
    /// order, copied in that order into batches of [`MERGE_SLICE_ROWS`]
    /// rows. It stores no keys, and packs them as `layout` when a merge
    /// asks.
    fn try_copy_rows(
        batches: &Arc<TakerBatches>,
        positions: &[(u32, u32)],
        layout: KeyLayout,
        allocator: &mut SlabAllocator,
    ) -> Result<Self, ArrowError> {
        let batch_positions: Vec<&[(u32, u32)]> = positions.chunks(MERGE_SLICE_ROWS).collect();
        let row_taker = BatchRowTaker::new(vec![batches.clone()], &[], None);
        Ok(Self::from_sorted_batches(
            row_taker.take(allocator, &batch_positions, &[])?,
            layout,
        ))
    }

    /// The run's rows in key order, for a caller that works on rows. The
    /// run's keys were packed for the sort key `order_by`.
    pub fn into_batches_in_key_order(
        mut self,
        order_by: &[OrderBy],
        allocator: &mut SlabAllocator,
    ) -> Result<Vec<RecordBatch>, ArrowError> {
        self.copy_rows_into_key_order(order_by, allocator)?;
        Ok(match Arc::try_unwrap(self.batches) {
            Ok(batches) => batches.into_batches(),
            Err(shared_batches) => shared_batches.batches().to_vec(),
        })
    }

    /// Visits every batch the run names rows of, for a caller that rewrites
    /// columns the sort key does not read. The run must be the only one
    /// made from its batches.
    pub(crate) fn visit_batches_mut(&mut self, visit: &mut dyn FnMut(&mut RecordBatch)) {
        Arc::get_mut(&mut self.batches)
            .expect("a run whose batches are visited shares them with no other run")
            .visit_batches_mut(visit);
    }
}

/// Sorts rows of one set of batches into runs: all of them into one run, or
/// several disjoint groups of them into a run each. What has to be found in
/// the batches to read their sort keys is found once for all the runs.
pub struct RunSorter<'batches> {
    order_by: &'batches [OrderBy],
    batches: &'batches Arc<TakerBatches>,
    ordering: KeyOrdering<'batches>,
    /// `None` when the sort key's first column cannot be packed.
    packed_key_prefix: Option<PackedKeyPrefix<'batches>>,
    widest_key_layout: &'batches WidestKeyLayout,
    /// The batches' rows written side by side, once a run asked for them.
    /// The inner `None` says that they are not worth writing or cannot be.
    laid_out_rows: Option<Option<LaidOutRows>>,
}

impl<'batches> RunSorter<'batches> {
    pub fn try_new(
        order_by: &'batches [OrderBy],
        batches: &'batches Arc<TakerBatches>,
        widest_key_layout: &'batches WidestKeyLayout,
    ) -> Result<Self, ArrowError> {
        // A column that had a null flag in a run before gets one here too.
        let packed_key_prefix = PackedKeyPrefix::try_new_with_null_flags(
            order_by,
            batches.batches(),
            &widest_key_layout.list_null_flags(),
        );
        if let Some(packed_key_prefix) = &packed_key_prefix {
            widest_key_layout.record_null_flags(&packed_key_prefix.list_null_flags());
        }
        Ok(Self {
            order_by,
            batches,
            ordering: KeyOrdering::try_new(order_by, batches.batches(), batches.batches())?,
            packed_key_prefix,
            widest_key_layout,
            laid_out_rows: None,
        })
    }

    /// The positions of every row of the batches, batch after batch.
    pub fn list_all_rows(&self) -> Vec<(u32, u32)> {
        self.batches
            .batches()
            .iter()
            .enumerate()
            .flat_map(|(batch_index, batch)| {
                (0..batch.num_rows() as u32).map(move |row| (batch_index as u32, row))
            })
            .collect()
    }

    /// Sorts `rows`, each a batch and a row of it, into a run.
    ///
    /// When the keys alone order the rows, and the batches' rows can be
    /// written side by side, the run stores the keys and its rows stay in
    /// the order they arrived in. Otherwise its rows are copied into key
    /// order, with `allocator`, and it stores no keys (see the module
    /// docs).
    ///
    /// The keys are packed and ordered in the lists of `scratch`, which a
    /// caller that sorts run after run keeps between them.
    pub fn sort_into_run(
        &mut self,
        rows: &[(u32, u32)],
        allocator: &mut SlabAllocator,
        scratch: &mut SortScratch,
    ) -> Result<KeyedRun, ArrowError> {
        let (keyed_rows, layout) = self.sort_keys_of_rows(rows, scratch);
        let laid_out_rows = match layout.order_the_rows {
            true => self.lay_rows_out_once(allocator)?,
            false => None,
        };
        let run = self.make_run(&keyed_rows, layout, laid_out_rows, allocator)?;
        scratch.keyed_rows = Some(keyed_rows);
        Ok(run)
    }

    /// Sorts `rows`, each a batch and a row of it, into a run whose rows
    /// are copied into key order, with `allocator`, and which stores no
    /// keys.
    ///
    /// For a caller that divides the rows of its batches among many runs.
    /// Copying one run's rows out of the batches while the batches are in
    /// the cache costs less than reading them, a row here and a row there
    /// in every batch, when the runs are merged later. The rows also end up
    /// in memory of the caller's choice.
    ///
    /// A run whose keys order its rows and hold every column of them is
    /// the exception: a merge rebuilds its rows from the keys and reads no
    /// row, so the run keeps its keys and nothing is copied.
    pub fn sort_into_run_of_copied_rows(
        &mut self,
        rows: &[(u32, u32)],
        allocator: &mut SlabAllocator,
        scratch: &mut SortScratch,
    ) -> Result<KeyedRun, ArrowError> {
        let (keyed_rows, layout) = self.sort_keys_of_rows(rows, scratch);
        let schema = self.batches.batches()[0].schema();
        let keys_hold_every_column = layout.order_the_rows
            && KeyColumnInKeys::list_for(self.order_by, &schema, &layout).len()
                == schema.fields().len();
        let laid_out_rows = match keys_hold_every_column {
            true => self.lay_rows_out_once(allocator)?,
            false => None,
        };
        let run = self.make_run(&keyed_rows, layout, laid_out_rows, allocator)?;
        scratch.keyed_rows = Some(keyed_rows);
        Ok(run)
    }

    /// The packed keys of `rows` in key order, with their layout, which is
    /// at least as wide as that of any run the sort made before. They are
    /// packed and ordered in the lists of `scratch`, and the caller hands
    /// the packed list back to it when it is done with the keys.
    fn sort_keys_of_rows(
        &self,
        rows: &[(u32, u32)],
        scratch: &mut SortScratch,
    ) -> (KeyedRows, KeyLayout) {
        debug_assert!(
            rows.iter().all(|&(batch, row)| {
                (row as usize) < self.batches.batches()[batch as usize].num_rows()
            }),
            "every position names a row of the sorter's batches"
        );
        let (column_bits, null_flags) = match &self.packed_key_prefix {
            Some(packed_key_prefix) => {
                let mut null_flags = packed_key_prefix.list_null_flags();
                let column_bits = self
                    .widest_key_layout
                    .widen(&packed_key_prefix.plan_column_bits(rows), &null_flags);
                null_flags.truncate(column_bits.len());
                (column_bits, null_flags)
            }
            None => (Vec::new(), Vec::new()),
        };
        let (mut keyed_rows, packed_keys) = KeyedRows::pack(
            self.packed_key_prefix.as_ref(),
            rows,
            &column_bits,
            scratch.keyed_rows.take(),
        );
        keyed_rows.sort(&packed_keys, &self.ordering, &mut scratch.spare_rows);
        let layout = KeyLayout {
            column_bits,
            null_flags,
            order_the_rows: packed_keys.order_the_rows,
        };
        (keyed_rows, layout)
    }

    /// The run of `keyed_rows`, which are in key order and laid out as
    /// `layout`. With `laid_out_rows`, it stores the keys, in memory from
    /// `allocator`, and holds its rows as they were laid out. Without, its
    /// rows are copied into key order with `allocator` and it stores no
    /// keys.
    fn make_run(
        &self,
        keyed_rows: &KeyedRows,
        layout: KeyLayout,
        laid_out_rows: Option<LaidOutRows>,
        allocator: &mut SlabAllocator,
    ) -> Result<KeyedRun, ArrowError> {
        match laid_out_rows {
            Some(laid_out_rows) => Ok(KeyedRun {
                keys: RunKeys::Stored(keyed_rows.copy_into_pool(allocator)),
                layout,
                batches: laid_out_rows.batches,
                row_buffers: laid_out_rows.row_buffers,
            }),
            None => {
                let positions = keyed_rows.list_positions();
                KeyedRun::try_copy_rows(self.batches, &positions, layout, allocator)
            }
        }
    }

    /// What a run that stores its keys holds in place of the batches,
    /// worked out the first time this is called. `None` when the batches'
    /// rows cannot be written side by side (see
    /// [`LaidOutRows::try_lay_out`]).
    fn lay_rows_out_once(
        &mut self,
        allocator: &mut SlabAllocator,
    ) -> Result<Option<LaidOutRows>, ArrowError> {
        if self.laid_out_rows.is_none() {
            self.laid_out_rows = Some(LaidOutRows::try_lay_out(
                self.order_by,
                self.batches,
                self.widest_key_layout,
                allocator,
            )?);
        }
        Ok(self.laid_out_rows.clone().flatten())
    }
}

/// The layout of the rows of batches of `schema` that are sorted by
/// `order_by`: every column that can lie in a row and is not read back out
/// of the packed keys, with a null bit for those of `columns_with_nulls`.
pub(super) fn plan_row_layout(
    order_by: &[OrderBy],
    schema: &Schema,
    columns_with_nulls: &[usize],
) -> RowLayout {
    let columns_read_from_keys: Vec<usize> =
        KeyColumnInKeys::list_columns_read_from_keys(order_by, schema)
            .into_iter()
            .map(|(_, column_index)| column_index)
            .collect();
    RowLayout::plan(schema, &columns_read_from_keys, columns_with_nulls)
}
