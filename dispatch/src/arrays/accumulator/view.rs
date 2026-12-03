//! Accumulating a byte-view column (`Utf8View` or `BinaryView`).
//!
//! A view column is two things: 16-byte views, one per row, and the data
//! buffers the values too long to inline live in. The views always accumulate
//! into a slab of their own. Where the bytes behind them come from is decided
//! per append, by how much of the source the append takes:
//!
//! - An append taking at least [`RETAIN_SHARE_PERCENT`] of the source's rows
//!   copies no bytes. The source's data buffers join the emitted array's buffer
//!   list, each listed once however many sources share it, and each view's
//!   buffer index is renumbered onto it, so the emitted array keeps that source
//!   alive. A source whose buffers are all already on the list is renumbered
//!   onto the entries it has, whatever share the append takes, since
//!   referencing them again keeps nothing extra alive.
//! - A smaller append copies each value into blocks the column owns, so the
//!   emitted array names nothing of that source. Retaining a source for a few
//!   rows would pin its whole page (a decompressed page is a ring slot) for as
//!   long as the accumulation and then the emitted batch live, which under a
//!   selective filter is one pinned page per source batch for the whole scan.
//!
//! A value of up to [`INLINE_VIEW_LEN`] bytes needs neither: it lives inside its
//! own view, and both paths copy that view across as it lies.

use super::BUFFER_SIZE;
use super::column::{ChunkedColumn, ColumnAccumulator, EncodedRowIds, split_encoded_id};
use super::fixed_width::gather_fixed_width;
use super::validity::ValidityMask;
use crate::arrays::view_buffers::BufferList;
use crate::memory::{SlabAllocator, SlabBuffer};
use arrow::array::ArrayData;
use arrow_array::builder::make_view;
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, make_array};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer};
use arrow_schema::{ArrowError, DataType};

/// Bytes a view column takes for copied values at a time. Well under a slab, so
/// blocks pack into the buffers the allocator is bumping through rather than
/// taking one apiece and leaving the rest unused.
const DATA_BLOCK_SIZE: usize = 256 * 1024;

/// A byte-view value up to this length lives inside its view, with no data
/// buffer behind it.
pub(in crate::arrays) const INLINE_VIEW_LEN: u32 = 12;

/// The share of a source's rows an append must take for the source's data
/// buffers to be retained rather than its values copied (see the module docs).
const RETAIN_SHARE_PERCENT: usize = 15;

/// A column of byte views, with the bytes behind them held as the module docs say.
pub(super) struct ViewColumn {
    data_type: DataType,
    capacity: usize,
    views: SlabBuffer<u128>,
    /// The emitted array's data buffers, in the order the views' buffer
    /// indices name them: retained source buffers, each listed once, and owned
    /// blocks, as the appends that added them came.
    buffers: BufferList<DataBlock>,
    /// The position on `buffers` of the block copied values are going into.
    /// Retained buffers can follow it on the list, so it need not be the last
    /// entry.
    open_block_idx: Option<usize>,
    validity: ValidityMask,
    /// Per-batch rebase cache for multi-batch appends: how a batch's views
    /// are renumbered onto the list, decided when its buffers were registered.
    /// An entry is live only while its generation matches `generation`, which
    /// [`take_array`](ColumnAccumulator::take_array) bumps because the buffer
    /// list resets with every emitted batch.
    batch_rebases: Vec<(u64, Rebase)>,
    generation: u64,
}

/// One data buffer of an accumulating view column, shared with the chunked
/// take ([`crate::arrays::take_chunked`]), whose view gather copies
/// values the same way.
///
/// A copied value lands in slab memory, except for the one case the ring cannot
/// serve: a value's bytes must be one contiguous run, and the ring hands out
/// runs of at most [`BUFFER_SIZE`]. A single value larger than that gets a heap
/// buffer of its own, one allocation of exactly that value's size. Retaining
/// the source buffer it came from would copy nothing, but it would pin however
/// much else that buffer holds, which copying exists to avoid.
pub(in crate::arrays) enum DataBlock {
    /// A source's data buffer, referenced as it is.
    Retained(Buffer),
    /// A block this column fills with copied values.
    Slab {
        slab: SlabBuffer<u8>,
        /// Bytes the block can hold.
        size: usize,
        /// Bytes written so far.
        used: usize,
    },
    /// A single copied value too large for any slab.
    OversizedValue(Vec<u8>),
}

impl DataBlock {
    /// Hand the block's bytes to Arrow. A slab block rides in the buffer's
    /// allocation `Arc`, so it returns to the pool with the last reference to
    /// the array.
    pub(in crate::arrays) fn into_buffer(self) -> Buffer {
        match self {
            Self::Retained(buffer) => buffer,
            Self::Slab { slab, used, .. } => slab.into_buffer(used),
            Self::OversizedValue(bytes) => Buffer::from_vec(bytes),
        }
    }
}

impl From<Buffer> for DataBlock {
    fn from(buffer: Buffer) -> Self {
        Self::Retained(buffer)
    }
}

/// Where an append's values go, decided by [`ViewColumn::place_source_buffer`].
enum Placement {
    /// Keep the views pointing at the source's buffers, renumbered onto where
    /// those sit on the buffer list.
    Rebase(Rebase),
    /// Copy the values into owned blocks.
    Copy,
}

/// How the views of one source are renumbered onto the emitted array's buffer
/// list.
enum Rebase {
    /// The source's buffers sit on the list as one run in the source's order,
    /// starting at this position, so every buffer index moves by it.
    Shift(u32),
    /// Where each of the source's buffers sits on the list, by its index on
    /// the source.
    Remap(Box<[u32]>),
}

/// The bits of a view that hold its buffer index.
const BUFFER_INDEX_BITS: u128 = (u32::MAX as u128) << 64;

impl Rebase {
    /// The rebase for a source whose buffers sit at `positions` on the list,
    /// one per source buffer in the source's order.
    fn from_positions(positions: Vec<u32>) -> Self {
        let base = positions[0];
        let one_run = positions
            .iter()
            .enumerate()
            .all(|(index, &position)| position as usize == base as usize + index);
        if one_run {
            Self::Shift(base)
        } else {
            Self::Remap(positions.into_boxed_slice())
        }
    }

    /// `view` renumbered onto the list. A view inlining its value names no
    /// buffer and comes back as it is.
    #[inline(always)]
    fn renumber(&self, view: u128) -> u128 {
        if view as u32 <= INLINE_VIEW_LEN {
            return view;
        }
        match self {
            Self::Shift(base) => view + ((*base as u128) << 64),
            Self::Remap(positions) => {
                let index = (view >> 64) as u32 as usize;
                (view & !BUFFER_INDEX_BITS) | ((positions[index] as u128) << 64)
            }
        }
    }
}

impl ViewColumn {
    pub(super) fn new(
        data_type: &DataType,
        capacity: usize,
        allocator: &mut SlabAllocator,
    ) -> Self {
        Self {
            data_type: data_type.clone(),
            capacity,
            views: allocator.create_slab_buffer(capacity, false),
            buffers: BufferList::new(),
            open_block_idx: None,
            validity: ValidityMask::new(capacity),
            batch_rebases: Vec::new(),
            generation: 1,
        }
    }

    /// Decide where an append of `selected` of a source's `source_rows` rows
    /// puts its values, retaining the source's buffers when it does. Each
    /// source buffer is looked up on the list once.
    fn place_source_buffer(
        &mut self,
        source_buffers: &[Buffer],
        selected: usize,
        source_rows: usize,
    ) -> Placement {
        if source_buffers.is_empty() {
            // Every value of the source inlines, so no view will be renumbered.
            return Placement::Rebase(Rebase::Shift(0));
        }
        let held: Vec<Option<u32>> = source_buffers
            .iter()
            .map(|buffer| self.buffers.find(buffer))
            .collect();
        if held.iter().any(Option::is_none) && selected * 100 < source_rows * RETAIN_SHARE_PERCENT {
            return Placement::Copy;
        }
        let positions = held
            .into_iter()
            .zip(source_buffers)
            .map(|(position, buffer)| {
                position.unwrap_or_else(|| self.buffers.find_or_append(buffer))
            })
            .collect();
        Placement::Rebase(Rebase::from_positions(positions))
    }

    /// Read the view at `row` through a batch's resolved values pointer, whose
    /// array offset is already applied.
    #[inline(always)]
    fn view_at(values: *const u8, row: usize) -> u128 {
        // SAFETY: `row` is an in-bounds position of the batch the pointer
        // resolves, which holds one 16-byte view per element.
        unsafe { (values as *const u128).add(row).read_unaligned() }
    }

    /// Append rows gathered across the chunks of a [`ChunkedColumn`]. The
    /// chunks are retained whatever share of each the append takes: a caller
    /// holding rows as chunks keeps them alive for as long as it gathers from
    /// them, so referencing them pins nothing the caller does not pin already.
    /// Buffers that many chunks share are listed once.
    fn append_batches<I: Copy + Into<u64>>(
        &mut self,
        column: &ChunkedColumn,
        ids: &[I],
        shift: u32,
        destination_start: usize,
    ) {
        self.validity
            .append_by_ids(ids, shift, destination_start, |batch| {
                column.data[batch]
                    .nulls()
                    .filter(|nulls| nulls.null_count() > 0)
            });
        if self.batch_rebases.len() < column.data.len() {
            self.batch_rebases
                .resize_with(column.data.len(), || (0, Rebase::Shift(0)));
        }
        let Self {
            views,
            buffers,
            batch_rebases,
            generation,
            ..
        } = self;
        // SAFETY: the views slab has capacity for `destination_start` plus the
        // appended rows (checked by the caller).
        unsafe {
            let mut dst = views.ptr_at_index(destination_start);
            for &id in ids {
                let (batch_idx, row) = split_encoded_id(id, shift);
                let mut view = Self::view_at(*column.values.get_unchecked(batch_idx), row);
                // A view longer than the inline limit points into its batch's
                // data buffers (buffers 1 onward); register those once per
                // emitted batch and renumber the buffer index onto the list.
                if view as u32 > INLINE_VIEW_LEN {
                    let entry = batch_rebases.get_unchecked_mut(batch_idx);
                    if entry.0 != *generation {
                        let rebase = retain_source(buffers, &column.data[batch_idx].buffers()[1..]);
                        *entry = (*generation, rebase);
                    }
                    view = entry.1.renumber(view);
                }
                dst.write(view);
                dst = dst.add(1);
            }
        }
    }

    /// Append indexed views that keep pointing at the source's data buffers,
    /// renumbered by `rebase`.
    fn append_rebasing_indices(
        &mut self,
        rebase: &Rebase,
        views: &[u128],
        indices: &[u32],
        destination_start: usize,
    ) {
        unsafe {
            let src = views.as_ptr();
            let dst = self.views.ptr_at_index(destination_start);
            if let Rebase::Shift(0) = rebase {
                gather_fixed_width::<u128>(src.cast(), dst.cast(), indices);
            } else {
                for (destination, &row) in indices.iter().enumerate() {
                    let view = src.add(row as usize).read_unaligned();
                    dst.add(destination).write(rebase.renumber(view));
                }
            }
        }
    }

    /// Append a contiguous range of views that keep pointing at the source's data
    /// buffers, renumbered by `rebase`.
    fn append_rebasing_range(
        &mut self,
        rebase: &Rebase,
        views: &[u128],
        start: usize,
        len: usize,
        destination_start: usize,
    ) {
        unsafe {
            let src = views.as_ptr();
            let dst = self.views.ptr_at_index(destination_start);
            if let Rebase::Shift(0) = rebase {
                std::ptr::copy_nonoverlapping(src.add(start), dst, len);
            } else {
                for (destination, row) in (start..start + len).enumerate() {
                    let view = src.add(row).read_unaligned();
                    dst.add(destination).write(rebase.renumber(view));
                }
            }
        }
    }

    /// Append views over bytes copied into this column's own blocks, so the emitted
    /// array holds nothing of the source. An inlined value is its own view and comes
    /// over as it lies; a longer one's bytes are copied and re-viewed against the
    /// block they land in.
    fn append_copying_values<I>(
        &mut self,
        views: &[u128],
        source_buffers: &[Buffer],
        rows: I,
        destination_start: usize,
        allocator: &mut SlabAllocator,
    ) where
        I: IntoIterator<Item = usize>,
    {
        for (destination, row) in (destination_start..).zip(rows) {
            let view = views[row];
            let length = view as u32;
            let copied = if length <= INLINE_VIEW_LEN {
                view
            } else {
                // The bytes a long view names: its buffer, at its offset.
                let buffer = (view >> 64) as u32 as usize;
                let offset = (view >> 96) as u32 as usize;
                let value = &source_buffers[buffer][offset..offset + length as usize];
                copy_value(
                    self.buffers.entries_mut(),
                    &mut self.open_block_idx,
                    value,
                    allocator,
                )
            };
            // SAFETY: the slab has room for `destination_start` plus the appended
            // rows, which the caller checked against the capacity.
            unsafe { *self.views.ptr_at_index(destination) = copied };
        }
    }
}

impl ColumnAccumulator for ViewColumn {
    fn append_from_indices(
        &mut self,
        column: &ArrayRef,
        indices: &[u32],
        destination_start: usize,
        allocator: &mut SlabAllocator,
    ) {
        if indices.is_empty() {
            return;
        }
        let (views, source_buffers, nulls) = source_parts(column);
        self.validity
            .append_indices(nulls, indices, destination_start);
        match self.place_source_buffer(source_buffers, indices.len(), column.len()) {
            Placement::Rebase(rebase) => {
                self.append_rebasing_indices(&rebase, views, indices, destination_start)
            }
            Placement::Copy => self.append_copying_values(
                views,
                source_buffers,
                indices.iter().map(|&row| row as usize),
                destination_start,
                allocator,
            ),
        }
    }

    fn append_from_range(
        &mut self,
        column: &ArrayRef,
        start: usize,
        len: usize,
        destination_start: usize,
        allocator: &mut SlabAllocator,
    ) {
        if len == 0 {
            return;
        }
        let (views, source_buffers, nulls) = source_parts(column);
        self.validity
            .append_range(nulls, start, len, destination_start);
        match self.place_source_buffer(source_buffers, len, column.len()) {
            Placement::Rebase(rebase) => {
                self.append_rebasing_range(&rebase, views, start, len, destination_start)
            }
            Placement::Copy => self.append_copying_values(
                views,
                source_buffers,
                start..start + len,
                destination_start,
                allocator,
            ),
        }
    }

    fn append_from_mask(
        &mut self,
        column: &ArrayRef,
        mask: &BooleanBuffer,
        selected_count: usize,
        destination_start: usize,
        allocator: &mut SlabAllocator,
    ) {
        if selected_count == 0 {
            return;
        }
        let (views, source_buffers, nulls) = source_parts(column);
        self.validity.append_mask(nulls, mask, destination_start);
        // One placement for the whole selection: the share the append takes
        // of the source is what decides it, not the length of any one run.
        match self.place_source_buffer(source_buffers, selected_count, column.len()) {
            Placement::Rebase(rebase) => {
                let mut destination = destination_start;
                for (start, end) in mask.set_slices() {
                    self.append_rebasing_range(&rebase, views, start, end - start, destination);
                    destination += end - start;
                }
            }
            Placement::Copy => self.append_copying_values(
                views,
                source_buffers,
                mask.set_slices().flat_map(|(start, end)| start..end),
                destination_start,
                allocator,
            ),
        }
    }

    fn append_from_batches(
        &mut self,
        column: &ChunkedColumn,
        ids: EncodedRowIds<'_>,
        shift: u32,
        destination_start: usize,
        _allocator: &mut SlabAllocator,
    ) {
        match ids {
            EncodedRowIds::Narrow(ids) => {
                self.append_batches(column, ids, shift, destination_start)
            }
            EncodedRowIds::Wide(ids) => self.append_batches(column, ids, shift, destination_start),
        }
    }

    fn take_array(
        &mut self,
        len: usize,
        allocator: &mut SlabAllocator,
    ) -> Result<ArrayRef, ArrowError> {
        self.generation += 1;
        let fresh = allocator.create_slab_buffer(self.capacity, false);
        let views = std::mem::replace(&mut self.views, fresh).into_buffer(len * size_of::<u128>());
        self.open_block_idx = None;
        let buffers: Vec<Buffer> = self
            .buffers
            .take_entries()
            .into_iter()
            .map(DataBlock::into_buffer)
            .collect();
        let out = ArrayData::builder(self.data_type.clone())
            .len(len)
            .add_buffer(views)
            .add_buffers(buffers)
            .nulls(self.validity.take(len));
        // SAFETY: every appended view was rebased onto the buffer list emitted
        // with it, or built over the block its bytes were copied into, so all
        // view references stay valid. Views of null rows hold whatever bytes the
        // source held, which the validity marks as not a value.
        Ok(make_array(unsafe { out.build_unchecked() }))
    }
}

/// How `source`'s views are renumbered onto `buffers`, retaining each of its
/// buffers not listed yet.
fn retain_source(buffers: &mut BufferList<DataBlock>, source: &[Buffer]) -> Rebase {
    Rebase::from_positions(
        source
            .iter()
            .map(|buffer| buffers.find_or_append(buffer))
            .collect(),
    )
}

/// Borrow view metadata through the concrete array type. `to_data` would clone
/// and drop an Arc per data buffer on every append.
fn source_parts(source: &ArrayRef) -> (&[u128], &[Buffer], Option<&NullBuffer>) {
    match source.data_type() {
        DataType::Utf8View => {
            let array = source.as_string_view();
            (array.views(), array.data_buffers(), array.nulls())
        }
        DataType::BinaryView => {
            let array = source.as_binary_view();
            (array.views(), array.data_buffers(), array.nulls())
        }
        _ => unreachable!("built only for view types"),
    }
}

/// Copy `value` into the block being filled, the one at `open_block_idx`,
/// opening one (or a larger one for an outsized value) as needed, and return
/// the view naming where it landed.
pub fn copy_value(
    blocks: &mut Vec<DataBlock>,
    open_block_idx: &mut Option<usize>,
    value: &[u8],
    allocator: &mut SlabAllocator,
) -> u128 {
    if value.len() > BUFFER_SIZE {
        blocks.push(DataBlock::OversizedValue(value.to_vec()));
        return make_view(value, blocks.len() as u32 - 1, 0);
    }
    let free = match open_block_idx.map(|block| &blocks[block]) {
        Some(DataBlock::Slab { size, used, .. }) => size - used,
        Some(_) => unreachable!("the block being filled is always a slab block"),
        None => 0,
    };
    if free < value.len() {
        // A value too large for a standard block takes a block sized to it,
        // which still fits one slab (anything larger took the branch above).
        let size = DATA_BLOCK_SIZE.max(value.len());
        blocks.push(DataBlock::Slab {
            slab: allocator.create_slab_buffer(size, false),
            size,
            used: 0,
        });
        *open_block_idx = Some(blocks.len() - 1);
    }
    let block = open_block_idx.expect("a block was just ensured");
    let DataBlock::Slab { slab, used, .. } = &mut blocks[block] else {
        unreachable!("the block being filled is always a slab block")
    };
    let offset = *used;
    // SAFETY: the block holds `size` bytes and `offset + value.len()` is within
    // it, which is what the free-space check above establishes.
    unsafe {
        std::ptr::copy_nonoverlapping(value.as_ptr(), slab.ptr_at_index(offset), value.len());
    }
    *used += value.len();
    make_view(value, block as u32, offset as u32)
}
