//! Copying rows out of many record batches at once, for a sort that leaves
//! rows where they arrived until it knows their order.
//!
//! [`BatchRowTaker`] copies any rows of a fixed set of batches, as often as
//! it is asked. [`RowLayout`] writes the columns of a batch side by side, row
//! after row, so that the taker reads a whole row from one place in memory
//! and not one value from each column's array.

use std::sync::Arc;

use arrow::array::ArrayData;
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch, downcast_primitive_array, make_array};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer};
use arrow_schema::{ArrowError, DataType, Schema};

use super::accumulator::{DataBlock, INLINE_VIEW_LEN, copy_value};
use super::{ValidityBuilder, take_chunked_per_mapping};
use crate::memory::SlabAllocator;

/// Record batches with what has to be found in each of them before one of
/// their rows can be read: where each column's values are, and where its
/// validity is when it has nulls. It is found once, when this is made, and
/// every [`BatchRowTaker`] of rows of these batches reads it from here.
///
/// Many takers can take rows of the same batches: a sort that divides the
/// rows of its batches into many runs gives every run the same
/// `TakerBatches`, and making a taker for one of those runs then costs a
/// copy of a pointer per batch and column, not a visit to every batch.
pub struct TakerBatches {
    batches: Vec<RecordBatch>,
    columns: Vec<ColumnOfBatches>,
}

/// Where one column's values are in each batch of a [`TakerBatches`].
enum ColumnOfBatches {
    FixedWidth {
        width: usize,
        first_values: Vec<*const u8>,
        /// Each batch's validity, null for a batch without nulls.
        validity: Vec<*const NullBuffer>,
        has_nulls: bool,
    },
    Views {
        batches: Vec<ViewsOfBatch>,
        has_nulls: bool,
    },
    /// A column that is taken batch by batch through
    /// [`take_chunked_per_mapping`], such as a struct or a dictionary.
    Other,
}

/// A view column in one batch: its views, the buffers of the values that
/// do not fit their view, and its validity, null when it has no nulls.
#[derive(Clone, Copy)]
struct ViewsOfBatch {
    views: *const u128,
    data_buffers: *const [Buffer],
    validity: *const NullBuffer,
}

// SAFETY: the pointers point into arrays of `batches`, which this owns and
// which nothing changes while the pointers are kept.
unsafe impl Send for TakerBatches {}
unsafe impl Sync for TakerBatches {}

impl TakerBatches {
    /// `batches` must have the same columns. A fixed-width column that is
    /// not as wide in every batch stops the query here: rows are read at
    /// the width of the first batch's column.
    pub fn new(batches: Vec<RecordBatch>) -> Self {
        let column_count = batches.first().map_or(0, RecordBatch::num_columns);
        let columns = (0..column_count)
            .map(|column_index| {
                let chunks: Vec<&dyn Array> = batches
                    .iter()
                    .map(|batch| batch.column(column_index).as_ref())
                    .collect();
                let has_nulls = chunks.iter().any(|chunk| chunk.null_count() > 0);
                let find_validity = |chunk: &dyn Array| match chunk.nulls() {
                    Some(validity) if chunk.null_count() > 0 => std::ptr::from_ref(validity),
                    _ => std::ptr::null(),
                };
                let data_type = chunks[0].data_type();
                match data_type {
                    DataType::Utf8View | DataType::BinaryView => ColumnOfBatches::Views {
                        batches: chunks
                            .iter()
                            .map(|&chunk| {
                                let (views, data_buffers) = match chunk.data_type() {
                                    DataType::Utf8View => {
                                        let chunk = chunk.as_string_view();
                                        (chunk.views().as_ptr(), chunk.data_buffers())
                                    }
                                    _ => {
                                        let chunk = chunk.as_binary_view();
                                        (chunk.views().as_ptr(), chunk.data_buffers())
                                    }
                                };
                                ViewsOfBatch {
                                    views,
                                    data_buffers: std::ptr::from_ref(data_buffers),
                                    validity: find_validity(chunk),
                                }
                            })
                            .collect(),
                        has_nulls,
                    },
                    _ => match data_type.primitive_width() {
                        Some(width @ (1 | 2 | 4 | 8 | 16)) => {
                            assert!(
                                chunks
                                    .iter()
                                    .all(|chunk| chunk.data_type().primitive_width() == Some(width)),
                                "column {column_index} is {width} bytes wide in every batch of a set"
                            );
                            ColumnOfBatches::FixedWidth {
                            width,
                            first_values: chunks
                                .iter()
                                .map(|&chunk| find_first_value(chunk, width))
                                .collect(),
                            validity: chunks.iter().map(|&chunk| find_validity(chunk)).collect(),
                            has_nulls,
                        }
                        }
                        _ => ColumnOfBatches::Other,
                    },
                }
            })
            .collect();
        Self { batches, columns }
    }

    /// One set of the batches of `sets`, set after set. No batch is visited
    /// again: what was found in each set is put together.
    pub fn concat(sets: Vec<TakerBatches>) -> Self {
        let mut sets = sets.into_iter().filter(|set| !set.batches.is_empty());
        let Some(mut all) = sets.next() else {
            return Self::new(Vec::new());
        };
        for set in sets {
            all.batches.extend(set.batches);
            for (column, column_of_set) in all.columns.iter_mut().zip(set.columns) {
                match (column, column_of_set) {
                    (
                        ColumnOfBatches::FixedWidth {
                            width,
                            first_values,
                            validity,
                            has_nulls,
                        },
                        ColumnOfBatches::FixedWidth {
                            width: width_of_set,
                            first_values: first_values_of_set,
                            validity: validity_of_set,
                            has_nulls: set_has_nulls,
                        },
                    ) => {
                        assert_eq!(*width, width_of_set, "a column is as wide in every set");
                        first_values.extend(first_values_of_set);
                        validity.extend(validity_of_set);
                        *has_nulls |= set_has_nulls;
                    }
                    (
                        ColumnOfBatches::Views { batches, has_nulls },
                        ColumnOfBatches::Views {
                            batches: batches_of_set,
                            has_nulls: set_has_nulls,
                        },
                    ) => {
                        batches.extend(batches_of_set);
                        *has_nulls |= set_has_nulls;
                    }
                    (ColumnOfBatches::Other, ColumnOfBatches::Other) => {}
                    _ => unreachable!("the sets have the same columns"),
                }
            }
        }
        all
    }

    pub fn batches(&self) -> &[RecordBatch] {
        &self.batches
    }

    pub fn into_batches(self) -> Vec<RecordBatch> {
        self.batches
    }

    /// Lets `visit` change every batch, and then finds again what a taker
    /// reads of them.
    ///
    /// The batches stay where they are afterwards, so a caller may keep
    /// their addresses and replace a batch later. What a taker reads of a
    /// fixed-width or a view column is found here, though, right after
    /// `visit`: a later replacement must keep the arrays of those columns
    /// and may change only columns a taker reads through the batch, such
    /// as a struct.
    pub fn visit_batches_mut(&mut self, visit: &mut dyn FnMut(&mut RecordBatch)) {
        let mut batches = std::mem::take(&mut self.batches);
        for batch in &mut batches {
            visit(batch);
        }
        *self = Self::new(batches);
    }
}

/// Copies rows out of fixed sets of record batches, any number of times.
/// What has to be found in each batch before a row can be read (where its
/// values are, whether it has nulls) is found once for each set (see
/// [`TakerBatches`]), however many takers are made of it and however many
/// times rows are taken.
///
/// The rows a caller asks for may lie anywhere in the batches, so each read
/// is likely to wait for memory. While a string is copied, the taker asks
/// the CPU to fetch the string that is [`STRING_PREFETCH_ROWS`] rows further
/// on, so that those waits overlap. The reads of a fixed-width column do not
/// depend on each other, and the CPU overlaps them by itself.
pub struct BatchRowTaker {
    /// The batches rows are taken of, set after set. A mapping names a
    /// batch by its place among the batches of all the sets. The sets keep
    /// the memory the pointers of `columns` point into.
    batch_sets: Vec<Arc<TakerBatches>>,
    columns: Vec<TakerColumn>,
    /// Where each batch's rows start in its row buffer, null for a batch
    /// that has none, and how many bytes a row takes. Empty and zero for a
    /// taker that was given no row buffers.
    row_starts: Vec<*const u8>,
    row_width: usize,
    /// Keeps the memory `row_starts` points into.
    _row_buffers: Vec<Arc<Vec<Buffer>>>,
}

/// How many rows ahead of the string being copied the taker asks the CPU to
/// fetch a string's view.
const STRING_PREFETCH_ROWS: usize = 32;

/// How many output rows are taken from row buffers at a time. The first
/// column's pass over a block waits for each row's memory. The passes of the
/// other columns then find the rows in the cache nearest the CPU, which holds
/// a block of rows up to about 120 bytes wide.
const ROW_BLOCK_ROWS: usize = 512;

/// The bytes the CPU fetches from memory together.
const CACHE_LINE_BYTES: usize = 64;

/// Memory that starts on a cache line, as a batch's rows do.
#[repr(align(64))]
struct CacheLine {
    _bytes: [u8; CACHE_LINE_BYTES],
}

/// For every batch set of a taker, the row buffers of the set's batches,
/// when the set's rows were laid out side by side.
pub type RowBuffersOfSets = Vec<Option<Arc<Vec<Buffer>>>>;

/// A column that is read out of the row buffers, as
/// [`BatchRowTaker::take_from_rows`] reads it.
struct ColumnInRows<'taker> {
    /// The column's number in the batches.
    column_index: usize,
    /// Where the column lies in a row, and how many bytes it takes there.
    offset: usize,
    width: usize,
    /// For a view column, each batch's buffers of the values that do not
    /// fit their view.
    data_buffers: Option<&'taker [*const [Buffer]]>,
    /// Where the column's values are in each batch, for the batches that
    /// have no row buffer. Empty when every batch has one.
    batch_values: &'taker [*const u8],
    /// Each batch's validity, null for a batch without nulls, when a batch
    /// that has no row buffer holds a null in the column.
    validity: Option<&'taker [*const NullBuffer]>,
    /// Where a row says whether its value in the column is null, when the
    /// rows have a bit for it: the byte's place in a row and the bit in it.
    null_bit: Option<(usize, u8)>,
}

/// One column's place in a row of a [`RowLayout`].
#[derive(Clone, Copy, PartialEq)]
struct RowColumn {
    column_index: usize,
    offset: usize,
    width: usize,
    is_view: bool,
    /// The number of the column's bit among the null bits of a row, when it
    /// has one.
    null_bit: Option<usize>,
}

/// Which columns of a batch are written next to each other, row after row,
/// and where each lies in a row.
///
/// A column is laid out when it is either fixed-width (1, 2, 4, 8 or 16
/// bytes) or a string or binary view column, of which the row holds the
/// 16-byte view. A row's bytes are the columns in their order in the batch.
/// After them come the null bits, one for every column the layout was told
/// can hold a null, set for a null. A layout that was told of none has no
/// such bytes.
///
/// A row that takes no more than a cache line is padded to a power of two.
/// Rows are read back in an order that is not theirs, a row here and a row
/// there, and every cache line a row lies in is then fetched for that row
/// alone. Rows of a power of two bytes that start on a cache line (see
/// [`lay_out_batch`](Self::lay_out_batch)) each lie in one line. Of rows of
/// 24, 40 or 56 bytes, between one in eight and one in two would cross
/// into a second line, and reading such rows measured up to a half slower
/// than reading rows padded to the next power of two. A wider row is
/// padded to a multiple of 8.
#[derive(PartialEq)]
pub struct RowLayout {
    columns: Vec<RowColumn>,
    /// Where the bytes of the null bits begin in a row.
    null_bytes_offset: usize,
    row_width: usize,
}

/// Where the values of a fixed-width array, or the views of a view array,
/// begin. `width` is the bytes a value takes. A primitive array hands out
/// its values directly. Any other fixed-width array is read through its
/// `ArrayData`, which shares the array's memory, so the address outlives it.
pub(crate) fn find_first_value(array: &dyn Array, width: usize) -> *const u8 {
    match array.data_type() {
        DataType::Utf8View => array.as_string_view().views().as_ptr() as *const u8,
        DataType::BinaryView => array.as_binary_view().views().as_ptr() as *const u8,
        _ => downcast_primitive_array!(
            array => { array.values().as_ptr().cast::<u8>() }
            _ => {
                let data = array.to_data();
                // SAFETY: the offset stays within the buffer's allocation.
                unsafe { data.buffers()[0].as_ptr().add(data.offset() * width) }
            }
        ),
    }
}

impl RowLayout {
    /// The layout for batches of `schema`, without the columns numbered in
    /// `excluded_columns`. The columns numbered in `columns_with_nulls` get
    /// a null bit, and no batch that is laid out may hold a null in another
    /// column.
    pub fn plan(schema: &Schema, excluded_columns: &[usize], columns_with_nulls: &[usize]) -> Self {
        let mut columns = Vec::new();
        let mut offset = 0;
        let mut null_bit_count = 0;
        for (column_index, field) in schema.fields().iter().enumerate() {
            if excluded_columns.contains(&column_index) {
                continue;
            }
            let (width, is_view) = match field.data_type() {
                DataType::Utf8View | DataType::BinaryView => (16, true),
                data_type => match data_type.primitive_width() {
                    Some(width @ (1 | 2 | 4 | 8 | 16)) => (width, false),
                    _ => continue,
                },
            };
            let null_bit = columns_with_nulls.contains(&column_index).then(|| {
                null_bit_count += 1;
                null_bit_count - 1
            });
            columns.push(RowColumn {
                column_index,
                offset,
                width,
                is_view,
                null_bit,
            });
            offset += width;
        }
        let columns_width = offset + null_bit_count.div_ceil(8);
        let row_width = match columns_width {
            0 => 0,
            1..=CACHE_LINE_BYTES => columns_width.next_power_of_two(),
            _ => columns_width.next_multiple_of(8),
        };
        Self {
            columns,
            null_bytes_offset: offset,
            row_width,
        }
    }

    /// How many columns of the layout have a null bit.
    pub fn count_null_bits(&self) -> usize {
        self.columns
            .iter()
            .filter(|column| column.null_bit.is_some())
            .count()
    }

    pub fn count_columns(&self) -> usize {
        self.columns.len()
    }

    /// Whether the rows of `batch`, laid out, fit the one buffer that
    /// [`lay_out_batch`](Self::lay_out_batch) writes them to.
    pub fn has_room_for_rows_of(&self, batch: &RecordBatch) -> bool {
        (batch.num_rows() * self.row_width).next_multiple_of(CACHE_LINE_BYTES)
            < crate::memory::BUFFER_SIZE
    }

    /// Whether the layout holds every column of `schema` but
    /// `other_columns`, so that whoever has a batch's rows laid out, and
    /// those other columns, needs no values of the batch.
    pub fn holds_all_columns_but(&self, schema: &Schema, other_columns: &[usize]) -> bool {
        (0..schema.fields().len()).all(|column_index| {
            other_columns.contains(&column_index)
                || self
                    .columns
                    .iter()
                    .any(|row_column| row_column.column_index == column_index)
        })
    }

    /// What is kept of `batch` once its rows are laid out and it is let go
    /// of: a batch of the same columns and rows in which no column has
    /// values of its own. Rows are named by a batch and a row of it, and
    /// this batch stands where `batch` stood.
    ///
    /// Every column's values are `absent_values`, zeroed bytes of at least
    /// the column's width for every row, without nulls. Nothing reads them
    /// for a row's values: a column the layout holds is read from the rows,
    /// and any other from where whoever keeps the batch has it, as a sort
    /// has a key column in its packed keys. A reader that only needs the
    /// same answer for every row of the batch, whatever it is, may read
    /// them: the batch is a valid one of zeros and empty strings. They are
    /// without nulls because a sort that binds its key packer to all the
    /// batches of a merge counts the nulls of the key columns, and must
    /// not find any here.
    ///
    /// A view column keeps the batch's buffers of the values that do not
    /// fit their view: the views in the rows name those.
    ///
    /// The layout must [hold every column](Self::holds_all_columns_but) of
    /// `batch` but fixed-width ones.
    pub fn make_stand_in_batch(
        &self,
        batch: &RecordBatch,
        absent_values: &Buffer,
    ) -> Result<RecordBatch, ArrowError> {
        let row_count = batch.num_rows();
        let columns: Vec<ArrayRef> = batch
            .columns()
            .iter()
            .enumerate()
            .map(|(column_index, column)| {
                let row_column = self
                    .columns
                    .iter()
                    .find(|row_column| row_column.column_index == column_index);
                let width = match row_column {
                    Some(row_column) => row_column.width,
                    None => column
                        .data_type()
                        .primitive_width()
                        .expect("a column the rows do not hold is fixed-width"),
                };
                assert!(absent_values.len() >= row_count * width);
                let mut stand_in = ArrayData::builder(column.data_type().clone())
                    .len(row_count)
                    .add_buffer(absent_values.clone());
                // A view array's buffers after the first hold the values
                // that do not fit their view.
                for data_buffer in &column.to_data().buffers()[1..] {
                    stand_in = stand_in.add_buffer(data_buffer.clone());
                }
                // SAFETY: a fixed-width or a view array of `row_count`
                // values is one buffer of at least that many values, and
                // zeroed bytes are values of either kind: a zeroed view is
                // an empty value, which names no other buffer.
                make_array(unsafe { stand_in.build_unchecked() })
            })
            .collect();
        RecordBatch::try_new(batch.schema(), columns)
    }

    /// The rows of `batch`, one after the other from the start of a cache
    /// line, each as the layout's columns side by side. The batch must be
    /// one the layout [has room for](Self::has_room_for_rows_of). Written a block of
    /// rows at a time, one column after the other within the block, so both
    /// the column read and the rows written stay in the cache nearest the
    /// CPU.
    pub fn lay_out_batch(&self, allocator: &mut SlabAllocator, batch: &RecordBatch) -> Buffer {
        let row_count = batch.num_rows();
        let bytes = row_count * self.row_width;
        if bytes == 0 {
            return Buffer::from(Vec::<u8>::new());
        }
        assert!(
            self.has_room_for_rows_of(batch),
            "a batch whose rows are laid out is one the layout has room for"
        );
        assert!(
            self.columns.iter().all(|column| {
                column.null_bit.is_some() || batch.column(column.column_index).null_count() == 0
            }),
            "a column that holds a null has a null bit"
        );
        assert!(
            self.columns.iter().all(|column| {
                let data_type = batch.column(column.column_index).data_type();
                match column.is_view {
                    true => matches!(data_type, DataType::Utf8View | DataType::BinaryView),
                    false => data_type.primitive_width() == Some(column.width),
                }
            }),
            "the batch holds the layout's columns at the layout's widths"
        );
        let slab =
            allocator.create_slab_buffer::<CacheLine>(bytes.div_ceil(CACHE_LINE_BYTES), false);
        let rows = slab.ptr_at_index(0) as *mut u8;
        let row_width = self.row_width;
        let first_values: Vec<*const u8> = self
            .columns
            .iter()
            .map(|column| {
                find_first_value(batch.column(column.column_index).as_ref(), column.width)
            })
            .collect();
        for block_start in (0..row_count).step_by(ROW_BLOCK_ROWS) {
            let block_end = (block_start + ROW_BLOCK_ROWS).min(row_count);
            for (column, &first_value) in self.columns.iter().zip(&first_values) {
                let offset = column.offset;
                macro_rules! copy_column_as {
                    ($value:ty) => {
                        for row in block_start..block_end {
                            // SAFETY: the row is in the batch, and its slot
                            // in the slab. Neither needs to be aligned.
                            unsafe {
                                let value =
                                    (first_value as *const $value).add(row).read_unaligned();
                                (rows.add(row * row_width + offset) as *mut $value)
                                    .write_unaligned(value);
                            }
                        }
                    };
                }
                match column.width {
                    1 => copy_column_as!(u8),
                    2 => copy_column_as!(u16),
                    4 => copy_column_as!(u32),
                    8 => copy_column_as!(u64),
                    _ => copy_column_as!(u128),
                }
            }
        }
        let null_bytes = self.count_null_bits().div_ceil(8);
        if null_bytes == 0 {
            return slab.into_buffer(bytes);
        }
        for row in 0..row_count {
            // SAFETY: the row's null bytes are in its slot in the slab.
            unsafe {
                std::ptr::write_bytes(
                    rows.add(row * row_width + self.null_bytes_offset),
                    0,
                    null_bytes,
                );
            }
        }
        for column in &self.columns {
            let (Some(null_bit), Some(nulls)) =
                (column.null_bit, batch.column(column.column_index).nulls())
            else {
                continue;
            };
            let null_rows = (0..row_count).filter(|&row| nulls.is_null(row));
            for row in null_rows {
                // SAFETY: the row's null bytes and the column's value are in
                // the row's slot in the slab.
                unsafe {
                    *rows.add(row * row_width + self.null_bytes_offset + null_bit / 8) |=
                        1 << (null_bit % 8);
                    // The view of a null names no value: it is written as
                    // the empty view, which whoever reads the row can follow.
                    if column.is_view {
                        (rows.add(row * row_width + column.offset) as *mut u128).write_unaligned(0);
                    }
                }
            }
        }
        slab.into_buffer(bytes)
    }
}

/// Where one column's values are, batch by batch, over the batches of all
/// the sets of a taker.
enum TakerColumn {
    FixedWidth {
        width: usize,
        first_values: Vec<*const u8>,
        /// Each batch's validity, null for a batch without nulls, when any
        /// batch has a null.
        validity: Option<Vec<*const NullBuffer>>,
    },
    Views {
        sources: Vec<ViewsOfBatch>,
        has_nulls: bool,
    },
    /// A column that is taken batch by batch through
    /// [`take_chunked_per_mapping`], such as a struct or a dictionary.
    Other,
    /// A column the caller builds itself and hands to [`BatchRowTaker::take`].
    Provided,
    /// A column read out of the batches' row buffers, at `offset` in a row,
    /// and out of the batch itself for a batch that has no row buffer (see
    /// [`ColumnInRows`] for the other fields).
    InRows {
        offset: usize,
        width: usize,
        data_buffers: Option<Vec<*const [Buffer]>>,
        batch_values: Vec<*const u8>,
        validity: Option<Vec<*const NullBuffer>>,
        null_bit: Option<(usize, u8)>,
    },
}

// SAFETY: the pointers point into arrays of the batch sets and into the row
// buffers, which the taker keeps and nothing changes.
unsafe impl Send for BatchRowTaker {}
unsafe impl Sync for BatchRowTaker {}

/// Asks the CPU to bring the cache line at `address` in. Reads nothing.
#[inline(always)]
fn prefetch_for_read(address: *const u8) {
    #[cfg(target_arch = "aarch64")]
    // SAFETY: a prefetch does not read memory and cannot fault.
    unsafe {
        std::arch::asm!(
            "prfm pldl1keep, [{0}]",
            in(reg) address,
            options(nostack, preserves_flags, readonly)
        );
    }
    #[cfg(target_arch = "x86_64")]
    // SAFETY: a prefetch does not read memory and cannot fault.
    unsafe {
        std::arch::x86_64::_mm_prefetch(address as *const i8, std::arch::x86_64::_MM_HINT_T0);
    }
}

impl BatchRowTaker {
    /// A taker of rows of the batches of `batch_sets`, which must have the
    /// same columns and a batch each at least. The columns numbered in
    /// `provided_columns` are not taken: the caller hands their arrays to
    /// [`take`](Self::take).
    ///
    /// With `rows`, a layout and, for every set that has them, each of its
    /// batches' rows laid out by it (see [`RowLayout::lay_out_batch`]), the
    /// layout's columns are read from those rows. A set without them has
    /// those columns read from its batches, and may hold nulls in them.
    pub fn new(
        batch_sets: Vec<Arc<TakerBatches>>,
        provided_columns: &[usize],
        rows: Option<(&RowLayout, RowBuffersOfSets)>,
    ) -> Self {
        assert!(
            batch_sets.iter().all(|set| !set.batches.is_empty()),
            "a taker is made of sets that have batches"
        );
        let (row_columns, null_bytes_offset, row_width, row_buffers) = match rows {
            Some((layout, row_buffers)) => (
                layout.columns.clone(),
                layout.null_bytes_offset,
                layout.row_width,
                row_buffers,
            ),
            None => (Vec::new(), 0, 0, Vec::new()),
        };
        assert!(
            row_buffers.is_empty()
                || (row_buffers.len() == batch_sets.len()
                    && row_buffers.iter().zip(&batch_sets).all(|(buffers, set)| {
                        buffers
                            .as_ref()
                            .is_none_or(|buffers| buffers.len() == set.batches.len())
                    }))
        );
        for (buffers, set) in row_buffers.iter().zip(&batch_sets) {
            let rows_fill_their_buffers = buffers
                .iter()
                .flat_map(|buffers| buffers.iter())
                .zip(&set.batches)
                .all(|(rows_of_batch, batch)| rows_of_batch.len() == batch.num_rows() * row_width);
            assert!(
                rows_fill_their_buffers,
                "a row buffer holds a row for every row of its batch"
            );
        }
        let some_set_has_no_row_buffers = row_buffers.iter().any(Option::is_none);
        let batch_count: usize = batch_sets.iter().map(|set| set.batches.len()).sum();
        let columns = (0..batch_sets[0].columns.len())
            .map(|column_index| {
                if provided_columns.contains(&column_index) {
                    return TakerColumn::Provided;
                }
                let columns_of_sets = batch_sets.iter().map(|set| &set.columns[column_index]);
                let row_column = row_columns
                    .iter()
                    .find(|row_column| row_column.column_index == column_index);
                if let Some(row_column) = row_column {
                    // What a batch without a row buffer is read from: where
                    // the column's values are in it, and its validity.
                    let mut batch_values = Vec::new();
                    let mut validity = Vec::new();
                    let mut some_set_has_nulls = false;
                    if some_set_has_no_row_buffers {
                        for (set, rows_of_set) in batch_sets.iter().zip(&row_buffers) {
                            // A set with row buffers is read from them. Its
                            // batches may no longer hold the column (see
                            // `RowLayout::make_stand_in_batch`), so nothing
                            // of them is looked at.
                            if rows_of_set.is_some() {
                                batch_values.extend(std::iter::repeat_n(
                                    std::ptr::null(),
                                    set.batches.len(),
                                ));
                                validity.extend(std::iter::repeat_n(
                                    std::ptr::null(),
                                    set.batches.len(),
                                ));
                                continue;
                            }
                            match &set.columns[column_index] {
                                ColumnOfBatches::FixedWidth {
                                    width,
                                    first_values,
                                    validity: validity_of_set,
                                    has_nulls,
                                } => {
                                    assert_eq!(
                                        *width, row_column.width,
                                        "a column is as wide in a batch as in the rows"
                                    );
                                    batch_values.extend_from_slice(first_values);
                                    validity.extend_from_slice(validity_of_set);
                                    some_set_has_nulls |= has_nulls;
                                }
                                ColumnOfBatches::Views { batches, has_nulls } => {
                                    batch_values.extend(
                                        batches.iter().map(|batch| batch.views.cast::<u8>()),
                                    );
                                    validity.extend(batches.iter().map(|batch| batch.validity));
                                    some_set_has_nulls |= has_nulls;
                                }
                                ColumnOfBatches::Other => {
                                    unreachable!("a column that lies in rows has values or views")
                                }
                            }
                        }
                    }
                    return TakerColumn::InRows {
                        offset: row_column.offset,
                        width: row_column.width,
                        data_buffers: row_column.is_view.then(|| {
                            let mut data_buffers = Vec::with_capacity(batch_count);
                            for column in columns_of_sets {
                                let ColumnOfBatches::Views { batches, .. } = column else {
                                    unreachable!("a view column is one in every set");
                                };
                                data_buffers.extend(batches.iter().map(|batch| batch.data_buffers));
                            }
                            data_buffers
                        }),
                        batch_values,
                        validity: some_set_has_nulls.then_some(validity),
                        null_bit: row_column.null_bit.map(|null_bit| {
                            (null_bytes_offset + null_bit / 8, 1 << (null_bit % 8))
                        }),
                    };
                }
                match &batch_sets[0].columns[column_index] {
                    ColumnOfBatches::FixedWidth { width, .. } => {
                        let mut first_values_of_all = Vec::with_capacity(batch_count);
                        let mut validity_of_all = Vec::with_capacity(batch_count);
                        let mut some_set_has_nulls = false;
                        for column in columns_of_sets {
                            let ColumnOfBatches::FixedWidth {
                                width: width_of_set,
                                first_values,
                                validity,
                                has_nulls,
                            } = column
                            else {
                                unreachable!("a fixed-width column is one in every set");
                            };
                            assert_eq!(width_of_set, width, "a column is as wide in every set");
                            first_values_of_all.extend_from_slice(first_values);
                            validity_of_all.extend_from_slice(validity);
                            some_set_has_nulls |= has_nulls;
                        }
                        TakerColumn::FixedWidth {
                            width: *width,
                            first_values: first_values_of_all,
                            validity: some_set_has_nulls.then_some(validity_of_all),
                        }
                    }
                    ColumnOfBatches::Views { .. } => {
                        let mut sources = Vec::with_capacity(batch_count);
                        let mut some_set_has_nulls = false;
                        for column in columns_of_sets {
                            let ColumnOfBatches::Views { batches, has_nulls } = column else {
                                unreachable!("a view column is one in every set");
                            };
                            sources.extend_from_slice(batches);
                            some_set_has_nulls |= has_nulls;
                        }
                        TakerColumn::Views {
                            sources,
                            has_nulls: some_set_has_nulls,
                        }
                    }
                    ColumnOfBatches::Other => TakerColumn::Other,
                }
            })
            .collect();
        Self {
            columns,
            row_starts: row_buffers
                .iter()
                .zip(&batch_sets)
                .flat_map(|(buffers, set)| {
                    (0..set.batches.len()).map(move |batch| match buffers {
                        Some(buffers) => buffers[batch].as_ptr(),
                        None => std::ptr::null(),
                    })
                })
                .collect(),
            row_width,
            _row_buffers: row_buffers.into_iter().flatten().collect(),
            batch_sets,
        }
    }

    /// Every batch rows are taken of, in the order a mapping numbers them.
    pub fn list_batches(&self) -> Vec<&RecordBatch> {
        self.batch_sets
            .iter()
            .flat_map(|set| set.batches.iter())
            .collect()
    }

    /// Takes the columns that lie in the row buffers, for every mapping of
    /// `mappings`: per column, in the order the columns have in the batches,
    /// its number and its array for each mapping.
    ///
    /// The rows a mapping names are read a block at a time, one column after
    /// the other within the block. The values of a view column that do not
    /// fit their view are copied in a pass of their own over the block,
    /// after a pass that asks the CPU to fetch all of them.
    ///
    /// A row of a batch that has no row buffer is read from the batch's own
    /// columns, and whether its value is null from the batch's validity. A
    /// row in a row buffer says so itself, in the column's null bit.
    fn take_from_rows(
        &self,
        allocator: &mut SlabAllocator,
        mappings: &[&[(u32, u32)]],
    ) -> Vec<(usize, Vec<ArrayRef>)> {
        let schema = self.batch_sets[0].batches[0].schema();
        let row_columns: Vec<ColumnInRows> = self
            .columns
            .iter()
            .enumerate()
            .filter_map(|(column_index, column)| match column {
                TakerColumn::InRows {
                    offset,
                    width,
                    data_buffers,
                    batch_values,
                    validity,
                    null_bit,
                } => Some(ColumnInRows {
                    column_index,
                    offset: *offset,
                    width: *width,
                    data_buffers: data_buffers.as_deref(),
                    batch_values,
                    validity: validity.as_deref(),
                    null_bit: *null_bit,
                }),
                _ => None,
            })
            .collect();
        let mut taken: Vec<(usize, Vec<ArrayRef>)> = row_columns
            .iter()
            .map(|column| (column.column_index, Vec::with_capacity(mappings.len())))
            .collect();
        if row_columns.is_empty() {
            return taken;
        }
        let row_starts = self.row_starts.as_slice();
        let row_width = self.row_width;
        for &mapping in mappings {
            let row_count = mapping.len();
            // Every output is aligned for the widest value a column holds.
            let outputs: Vec<_> = row_columns
                .iter()
                .map(|column| {
                    allocator.create_slab_buffer::<u128>(
                        (row_count * column.width).div_ceil(size_of::<u128>()),
                        false,
                    )
                })
                .collect();
            let mut value_blocks: Vec<(Vec<DataBlock>, Option<usize>)> =
                row_columns.iter().map(|_| (Vec::new(), None)).collect();
            for block_start in (0..row_count).step_by(ROW_BLOCK_ROWS) {
                let block = &mapping[block_start..(block_start + ROW_BLOCK_ROWS).min(row_count)];
                for (column_number, column) in row_columns.iter().enumerate() {
                    let (offset, width) = (column.offset, column.width);
                    let batch_values = column.batch_values;
                    let output = outputs[column_number].ptr_at_index(0) as *mut u8;
                    macro_rules! take_column_as {
                        ($value:ty) => {{
                            // SAFETY: the output holds `row_count` values.
                            let output = unsafe { (output as *mut $value).add(block_start) };
                            for (block_row, &(chunk, row)) in block.iter().enumerate() {
                                // SAFETY: every mapping pair names a row of
                                // a batch. The row is in the batch's row
                                // buffer, or, when the batch has none, its
                                // value is in the batch's own column.
                                unsafe {
                                    let row_start = row_starts[chunk as usize];
                                    let value_address = match row_start.is_null() {
                                        false => row_start.add(row as usize * row_width + offset),
                                        true => batch_values[chunk as usize]
                                            .add(row as usize * size_of::<$value>()),
                                    };
                                    let value = (value_address as *const $value).read_unaligned();
                                    output.add(block_row).write(value);
                                }
                            }
                        }};
                    }
                    match width {
                        1 => take_column_as!(u8),
                        2 => take_column_as!(u16),
                        4 => take_column_as!(u32),
                        8 => take_column_as!(u64),
                        _ => take_column_as!(u128),
                    }
                    let Some(data_buffers) = column.data_buffers else {
                        continue;
                    };
                    // SAFETY: the block's views were just written.
                    let views = unsafe {
                        std::slice::from_raw_parts_mut(
                            (output as *mut u128).add(block_start),
                            block.len(),
                        )
                    };
                    // The view of a null names no value: it is made the
                    // empty view before the values are looked up. In a row
                    // buffer it was written as one.
                    if let Some(validity) = column.validity {
                        for (view, &(chunk, row)) in views.iter_mut().zip(block) {
                            // SAFETY: a validity that is not null is that of
                            // a batch the taker keeps.
                            let is_null = unsafe { validity[chunk as usize].as_ref() }
                                .is_some_and(|validity| validity.is_null(row as usize));
                            if is_null {
                                *view = 0;
                            }
                        }
                    }
                    let locate_value = |view: u128, chunk: u32| {
                        let buffer = (view >> 64) as u32 as usize;
                        let offset = (view >> 96) as u32 as usize;
                        // SAFETY: the buffers are those of a view column of a
                        // batch the taker keeps.
                        let buffers = unsafe { &*data_buffers[chunk as usize] };
                        &buffers[buffer][offset..offset + view as u32 as usize]
                    };
                    for (view, &(chunk, _)) in views.iter().zip(block) {
                        if *view as u32 > INLINE_VIEW_LEN {
                            prefetch_for_read(locate_value(*view, chunk).as_ptr());
                        }
                    }
                    let (blocks, open_block_idx) = &mut value_blocks[column_number];
                    for (view, &(chunk, _)) in views.iter_mut().zip(block) {
                        if *view as u32 > INLINE_VIEW_LEN {
                            *view = copy_value(
                                blocks,
                                open_block_idx,
                                locate_value(*view, chunk),
                                allocator,
                            );
                        }
                    }
                }
            }
            for ((column, output), ((blocks, _), (_, arrays))) in row_columns
                .iter()
                .zip(outputs)
                .zip(value_blocks.into_iter().zip(taken.iter_mut()))
            {
                let nulls = (column.validity.is_some() || column.null_bit.is_some()).then(|| {
                    let mut bitmap = ValidityBuilder::with_capacity(allocator, row_count);
                    for &(chunk, row) in mapping {
                        let row_start = row_starts[chunk as usize];
                        let is_valid = match (row_start.is_null(), column.null_bit) {
                            // SAFETY: the row is in its batch's row buffer,
                            // and its null bytes with it.
                            (false, Some((byte_offset, bit))) => unsafe {
                                *row_start.add(row as usize * row_width + byte_offset) & bit == 0
                            },
                            (false, None) => true,
                            // SAFETY: a validity that is not null is that of
                            // a batch the taker keeps.
                            (true, _) => column.validity.is_none_or(|validity| {
                                unsafe { validity[chunk as usize].as_ref() }
                                    .is_none_or(|validity| validity.is_valid(row as usize))
                            }),
                        };
                        bitmap.append_n(1, is_valid);
                    }
                    NullBuffer::new(BooleanBuffer::new(bitmap.into_buffer(), 0, row_count))
                });
                let out = ArrayData::builder(schema.field(column.column_index).data_type().clone())
                    .len(row_count)
                    .add_buffer(output.into_buffer(row_count * column.width))
                    .add_buffers(
                        blocks
                            .into_iter()
                            .map(DataBlock::into_buffer)
                            .collect::<Vec<Buffer>>(),
                    )
                    .nulls(nulls);
                // SAFETY: a column is its values, or its views and the
                // blocks the values that do not fit a view were copied into,
                // and its validity, gathered row by row.
                arrays.push(make_array(unsafe { out.build_unchecked() }));
            }
        }
        taken
    }

    /// Takes rows into new record batches, one for every mapping of
    /// `mappings`. A mapping pair names a batch of the taker and a row of
    /// it. A column is taken for all the mappings before the next one is,
    /// so that only that column of the batches has to stay in the CPU's
    /// cache while it is read.
    ///
    /// `provided` holds, for every column the taker was told not to take,
    /// the column's number and its array for each mapping.
    pub fn take(
        &self,
        allocator: &mut SlabAllocator,
        mappings: &[&[(u32, u32)]],
        provided: &[(usize, Vec<ArrayRef>)],
    ) -> Result<Vec<RecordBatch>, ArrowError> {
        let schema = self.batch_sets[0].batches[0].schema();
        let mut columns_of_output: Vec<Vec<ArrayRef>> =
            vec![Vec::with_capacity(self.columns.len()); mappings.len()];
        let mut taken_from_rows = self.take_from_rows(allocator, mappings).into_iter();
        for (column_index, column) in self.columns.iter().enumerate() {
            let data_type = schema.field(column_index).data_type();
            let taken: Vec<ArrayRef> = match column {
                TakerColumn::FixedWidth {
                    width,
                    first_values,
                    validity,
                } => {
                    let mut arrays = Vec::with_capacity(mappings.len());
                    for &mapping in mappings {
                        let values = match *width {
                            1 => self.gather_fixed_width::<u8>(allocator, first_values, mapping),
                            2 => self.gather_fixed_width::<u16>(allocator, first_values, mapping),
                            4 => self.gather_fixed_width::<u32>(allocator, first_values, mapping),
                            8 => self.gather_fixed_width::<u64>(allocator, first_values, mapping),
                            _ => self.gather_fixed_width::<u128>(allocator, first_values, mapping),
                        };
                        let nulls = validity.as_ref().map(|chunk_validity| {
                            gather_validity(allocator, chunk_validity, mapping)
                        });
                        let out = ArrayData::builder(data_type.clone())
                            .len(mapping.len())
                            .add_buffer(values)
                            .nulls(nulls);
                        // SAFETY: a fixed-width array is a single values
                        // buffer plus its validity, and both gather verbatim
                        // per taken row.
                        arrays.push(make_array(unsafe { out.build_unchecked() }));
                    }
                    arrays
                }
                TakerColumn::Views { sources, has_nulls } => {
                    let mut arrays = Vec::with_capacity(mappings.len());
                    for &mapping in mappings {
                        let (views, data_buffers) = self.gather_views(allocator, sources, mapping);
                        let nulls = has_nulls.then(|| {
                            let mut bitmap =
                                ValidityBuilder::with_capacity(allocator, mapping.len());
                            for &(chunk, row) in mapping {
                                // SAFETY: a validity that is not null is
                                // that of a batch the taker keeps.
                                let valid = unsafe { sources[chunk as usize].validity.as_ref() }
                                    .is_none_or(|validity| validity.is_valid(row as usize));
                                bitmap.append_n(1, valid);
                            }
                            NullBuffer::new(BooleanBuffer::new(
                                bitmap.into_buffer(),
                                0,
                                mapping.len(),
                            ))
                        });
                        let out = ArrayData::builder(data_type.clone())
                            .len(mapping.len())
                            .add_buffer(views)
                            .add_buffers(data_buffers)
                            .nulls(nulls);
                        // SAFETY: each view is either inline, rebuilt over
                        // the block its value's bytes were just copied into,
                        // or the empty view of a row the bitmap marks null.
                        arrays.push(make_array(unsafe { out.build_unchecked() }));
                    }
                    arrays
                }
                TakerColumn::InRows { .. } => {
                    let (taken_column, arrays) = taken_from_rows
                        .next()
                        .expect("every column in the rows was taken");
                    assert_eq!(taken_column, column_index);
                    arrays
                }
                TakerColumn::Provided => provided
                    .iter()
                    .find(|(provided_column, _)| *provided_column == column_index)
                    .expect("the caller provides every column it said it would")
                    .1
                    .clone(),
                TakerColumn::Other => {
                    let chunks: Vec<&dyn Array> = self
                        .list_batches()
                        .into_iter()
                        .map(|batch| batch.column(column_index).as_ref())
                        .collect();
                    take_chunked_per_mapping(allocator, &chunks, mappings)?
                }
            };
            for (output_columns, array) in columns_of_output.iter_mut().zip(taken) {
                output_columns.push(array);
            }
        }
        columns_of_output
            .into_iter()
            .map(|columns| RecordBatch::try_new(schema.clone(), columns))
            .collect()
    }

    fn gather_fixed_width<T: Copy>(
        &self,
        allocator: &mut SlabAllocator,
        first_values: &[*const u8],
        mapping: &[(u32, u32)],
    ) -> Buffer {
        let slab = allocator.create_slab_buffer::<T>(mapping.len(), false);
        // SAFETY: every mapping pair names a valid row of the batch it
        // points at, and the slab holds `mapping.len()` slots. Unaligned
        // reads tolerate sliced offsets.
        unsafe {
            let dst = slab.ptr_at_index(0);
            for (out_idx, &(chunk, row)) in mapping.iter().enumerate() {
                dst.add(out_idx).write(
                    (first_values[chunk as usize] as *const T)
                        .add(row as usize)
                        .read_unaligned(),
                );
            }
        }
        slab.into_buffer(mapping.len() * size_of::<T>())
    }

    fn gather_views(
        &self,
        allocator: &mut SlabAllocator,
        sources: &[ViewsOfBatch],
        mapping: &[(u32, u32)],
    ) -> (Buffer, Vec<Buffer>) {
        let slab = allocator.create_slab_buffer::<u128>(mapping.len(), false);
        let mut blocks: Vec<DataBlock> = Vec::new();
        let mut open_block_idx = None;
        for (out_idx, &(chunk, row)) in mapping.iter().enumerate() {
            if let Some(&(later_chunk, later_row)) = mapping.get(out_idx + STRING_PREFETCH_ROWS) {
                // SAFETY: the address is inside the later batch's views.
                prefetch_for_read(unsafe {
                    sources[later_chunk as usize].views.add(later_row as usize) as *const u8
                });
            }
            let ViewsOfBatch {
                views,
                data_buffers,
                validity,
            } = sources[chunk as usize];
            // SAFETY: a validity that is not null, and the data buffers, are
            // those of a batch the taker keeps.
            let (validity, data_buffers) = unsafe { (validity.as_ref(), &*data_buffers) };
            let valid = validity.is_none_or(|validity| validity.is_valid(row as usize));
            // SAFETY: every mapping pair names a valid row of the batch it
            // points at. Unaligned reads tolerate sliced offsets.
            let view = if valid {
                unsafe { views.add(row as usize).read_unaligned() }
            } else {
                0
            };
            let length = view as u32;
            let copied = if length <= INLINE_VIEW_LEN {
                view
            } else {
                // The bytes the view names: its buffer, at its offset.
                let buffer = (view >> 64) as u32 as usize;
                let offset = (view >> 96) as u32 as usize;
                let value = &data_buffers[buffer][offset..offset + length as usize];
                copy_value(&mut blocks, &mut open_block_idx, value, allocator)
            };
            // SAFETY: the slab holds `mapping.len()` slots.
            unsafe { slab.ptr_at_index(out_idx).write(copied) };
        }
        (
            slab.into_buffer(mapping.len() * size_of::<u128>()),
            blocks.into_iter().map(DataBlock::into_buffer).collect(),
        )
    }
}

/// A new array of `data_type`, which holds values of `T`,
/// with the values of `values` in their order and the validity `nulls`.
pub fn build_fixed_width_array<T: Copy>(
    allocator: &mut SlabAllocator,
    data_type: &DataType,
    values: impl ExactSizeIterator<Item = T>,
    nulls: Option<NullBuffer>,
) -> ArrayRef {
    assert_eq!(
        data_type.primitive_width(),
        Some(size_of::<T>()),
        "the values are as wide as the array's type"
    );
    let row_count = values.len();
    let slab = allocator.create_slab_buffer::<T>(row_count, false);
    // SAFETY: the slab holds `row_count` slots, and no more than that many
    // values are written, whatever the iterator yields.
    let written_rows = unsafe {
        let dst = slab.ptr_at_index(0);
        values.take(row_count).fold(0, |row, value| {
            dst.add(row).write(value);
            row + 1
        })
    };
    assert_eq!(
        written_rows, row_count,
        "the iterator yields as many values as it said"
    );
    let out = ArrayData::builder(data_type.clone())
        .len(row_count)
        .add_buffer(slab.into_buffer(row_count * size_of::<T>()))
        .nulls(nulls);
    // SAFETY: a fixed-width array is its values buffer and its validity.
    make_array(unsafe { out.build_unchecked() })
}

/// The validity of the rows `mapping` names, as a
/// slab-backed bitmap.
fn gather_validity(
    allocator: &mut SlabAllocator,
    chunk_validity: &[*const NullBuffer],
    mapping: &[(u32, u32)],
) -> NullBuffer {
    let mut bitmap = ValidityBuilder::with_capacity(allocator, mapping.len());
    for &(chunk, row) in mapping {
        // SAFETY: a validity that is not null is that of a batch the taker
        // that calls this keeps.
        let valid = unsafe { chunk_validity[chunk as usize].as_ref() }
            .is_none_or(|validity| validity.is_valid(row as usize));
        bitmap.append_n(1, valid);
    }
    NullBuffer::new(BooleanBuffer::new(bitmap.into_buffer(), 0, mapping.len()))
}

#[cfg(test)]
mod tests {
    use arrow_array::{Int32Array, Int64Array, StringViewArray};
    use arrow_schema::Field;

    use super::*;
    use crate::memory::init_test_free_pool;

    fn named_batch(ids: Vec<Option<i64>>, names: Vec<&str>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8View, false),
        ]));
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringViewArray::from(names)),
        ];
        RecordBatch::try_new(schema, columns).unwrap()
    }

    #[test]
    fn rows_of_two_batches_are_taken_into_one_batch_per_mapping() {
        init_test_free_pool(4);
        let long_name = "a name too long to fit in a view";
        let batches = vec![
            named_batch(vec![Some(10), None], vec!["ten", long_name]),
            named_batch(vec![Some(20)], vec!["twenty"]),
        ];
        let taker = BatchRowTaker::new(vec![Arc::new(TakerBatches::new(batches))], &[], None);

        let taken = taker
            .take(
                &mut SlabAllocator::new(false),
                &[&[(1, 0), (0, 1)], &[(0, 0)]],
                &[],
            )
            .unwrap();

        let expected = [
            named_batch(vec![Some(20), None], vec!["twenty", long_name]),
            named_batch(vec![Some(10)], vec!["ten"]),
        ];
        assert_eq!(taken, expected);
    }

    #[test]
    #[should_panic(expected = "column 0 is 8 bytes wide in every batch of a set")]
    fn batches_that_hold_a_column_at_two_widths_are_refused() {
        let batch_of = |ids: ArrayRef| RecordBatch::try_from_iter([("id", ids)]).unwrap();
        let wide = batch_of(Arc::new(Int64Array::from(vec![1])));
        let narrow = batch_of(Arc::new(Int32Array::from(vec![1])));

        TakerBatches::new(vec![wide, narrow]);
    }

    /// Says it yields three values, and yields two.
    struct TwoOfThree(std::ops::Range<i64>);

    impl Iterator for TwoOfThree {
        type Item = i64;

        fn next(&mut self) -> Option<i64> {
            self.0.next()
        }

        fn size_hint(&self) -> (usize, Option<usize>) {
            (3, Some(3))
        }
    }

    impl ExactSizeIterator for TwoOfThree {}

    #[test]
    #[should_panic(expected = "the iterator yields as many values as it said")]
    fn an_array_is_not_built_of_fewer_values_than_its_iterator_said() {
        init_test_free_pool(4);
        let mut allocator = SlabAllocator::new(false);

        build_fixed_width_array(&mut allocator, &DataType::Int64, TwoOfThree(0..2), None);
    }

    #[test]
    fn rows_written_side_by_side_are_taken_without_the_batch_they_came_from() {
        init_test_free_pool(4);
        let mut allocator = SlabAllocator::new(false);
        let long_name = "a name too long to fit in a view";
        let batch = named_batch(vec![Some(10), None], vec!["ten", long_name]);
        let layout = RowLayout::plan(&batch.schema(), &[], &[0]);
        let rows = layout.lay_out_batch(&mut allocator, &batch);
        let absent_values = Buffer::from(vec![0u128; batch.num_rows()]);
        let stand_in = layout.make_stand_in_batch(&batch, &absent_values).unwrap();
        let taker = BatchRowTaker::new(
            vec![Arc::new(TakerBatches::new(vec![stand_in]))],
            &[],
            Some((&layout, vec![Some(Arc::new(vec![rows]))])),
        );

        let taken = taker
            .take(&mut allocator, &[&[(0, 1), (0, 0)]], &[])
            .unwrap();

        let expected = [named_batch(vec![None, Some(10)], vec![long_name, "ten"])];
        assert_eq!(taken, expected);
    }
}
