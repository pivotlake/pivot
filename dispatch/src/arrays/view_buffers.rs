//! Building a byte-view array over other arrays' data buffers without copying
//! values, listing each buffer the views reference once.
//!
//! Arrow's kernels list buffers per input array: `take` keeps an input's whole
//! list, `concat` appends every input's list, and `interleave` lists a buffer
//! once per input array that holds it. Arrays that share one buffer, or a
//! result fed back into the next merge, then list it over and over, and every
//! entry costs a reference-count update whenever the array is cloned or
//! dropped. [`take_pruning_view_buffers`], [`prune_view_buffers`] and
//! [`interleave`] list a buffer once, by its address, however many inputs name
//! it.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::array::ByteView;
use arrow::compute::kernels::interleave::interleave as arrow_interleave;
use arrow::compute::take as arrow_take;
use arrow_array::cast::AsArray;
use arrow_array::types::{BinaryViewType, ByteViewType, StringViewType};
use arrow_array::{Array, ArrayRef, GenericByteViewArray, StructArray, UInt32Array};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, ScalarBuffer};
use arrow_schema::{ArrowError, DataType};

use crate::arrays::accumulator::INLINE_VIEW_LEN;

/// A buffer's address and length, which together tell two buffers apart.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(in crate::arrays) struct BufferKey {
    address: usize,
    len: usize,
}

impl BufferKey {
    pub(in crate::arrays) fn of(buffer: &Buffer) -> Self {
        Self {
            address: buffer.as_ptr() as usize,
            len: buffer.len(),
        }
    }
}

/// A byte-view array's data-buffer list under construction, on which a source
/// buffer is listed once however many sources name it. `E` is the entry type:
/// plain buffers, or blocks that may also hold values copied out of a source.
///
/// Comparing buffers by address is sound because the list holds a clone of
/// every buffer it lists: those clones keep the allocations alive, so an
/// address that still matches cannot have been freed and handed to a different
/// buffer in the meantime.
pub(in crate::arrays) struct BufferList<E> {
    entries: Vec<E>,
    /// The position of each listed source buffer, by its [`BufferKey`].
    positions: HashMap<BufferKey, u32>,
}

impl<E: From<Buffer>> BufferList<E> {
    pub(in crate::arrays) fn new() -> Self {
        Self {
            entries: Vec::new(),
            positions: HashMap::new(),
        }
    }

    /// Where `buffer` sits on the list, if it is listed.
    pub(in crate::arrays) fn find(&self, buffer: &Buffer) -> Option<u32> {
        self.positions.get(&BufferKey::of(buffer)).copied()
    }

    /// Where `buffer` sits on the list, appending it first if it is not listed
    /// yet.
    pub(in crate::arrays) fn find_or_append(&mut self, buffer: &Buffer) -> u32 {
        let entries = &mut self.entries;
        *self
            .positions
            .entry(BufferKey::of(buffer))
            .or_insert_with(|| {
                entries.push(E::from(buffer.clone()));
                entries.len() as u32 - 1
            })
    }

    /// The entries, for appending blocks that are no source's buffer, such as
    /// the ones copied values go into. [`find`](Self::find) never returns
    /// those.
    pub(in crate::arrays) fn entries_mut(&mut self) -> &mut Vec<E> {
        &mut self.entries
    }

    /// Hand out the entries and empty the list.
    pub(in crate::arrays) fn take_entries(&mut self) -> Vec<E> {
        self.positions.clear();
        std::mem::take(&mut self.entries)
    }
}

/// Arrow's [`take`](arrow_take), except that a byte-view column's taken views
/// are renumbered as they are gathered, onto a list of only the data buffers
/// the taken rows reference, each once. Any other column is taken by Arrow and
/// then pruned (see [`prune_view_buffers`]).
pub fn take_pruning_view_buffers(
    array: &ArrayRef,
    indices: &UInt32Array,
) -> Result<ArrayRef, ArrowError> {
    match array.data_type() {
        DataType::Utf8View => Ok(Arc::new(take_byte_views(
            array.as_byte_view::<StringViewType>(),
            indices,
        ))),
        DataType::BinaryView => Ok(Arc::new(take_byte_views(
            array.as_byte_view::<BinaryViewType>(),
            indices,
        ))),
        _ => Ok(prune_view_buffers(&arrow_take(array, indices, None)?)),
    }
}

/// `array` with each byte-view column listing only the data buffers its views
/// reference, each once, and its views renumbered to match. No value is
/// copied, and a column that already lists only such buffers is returned as
/// it is. A struct's children are pruned the same way; any other array is
/// returned as it is.
pub fn prune_view_buffers(array: &ArrayRef) -> ArrayRef {
    match array.data_type() {
        DataType::Utf8View => prune_byte_view_buffers::<StringViewType>(array),
        DataType::BinaryView => prune_byte_view_buffers::<BinaryViewType>(array),
        DataType::Struct(fields) if !fields.is_empty() => {
            let array = array.as_struct();
            let children = array.columns().iter().map(prune_view_buffers).collect();
            Arc::new(StructArray::new(
                fields.clone(),
                children,
                array.nulls().cloned(),
            ))
        }
        _ => array.clone(),
    }
}

/// Arrow's [`interleave`](arrow_interleave), except that a byte-view column
/// lists each data buffer its rows reference once, however many of `chunks`
/// hold it.
pub fn interleave(
    chunks: &[&dyn Array],
    locations: &[(usize, usize)],
) -> Result<ArrayRef, ArrowError> {
    match chunks.first().map(|chunk| chunk.data_type()) {
        Some(DataType::Utf8View) => {
            let chunks: Vec<_> = chunks.iter().map(|chunk| chunk.as_string_view()).collect();
            Ok(Arc::new(interleave_byte_views(&chunks, locations)))
        }
        Some(DataType::BinaryView) => {
            let chunks: Vec<_> = chunks.iter().map(|chunk| chunk.as_binary_view()).collect();
            Ok(Arc::new(interleave_byte_views(&chunks, locations)))
        }
        _ => arrow_interleave(chunks, locations),
    }
}

fn take_byte_views<T: ByteViewType + ?Sized>(
    source: &GenericByteViewArray<T>,
    indices: &UInt32Array,
) -> GenericByteViewArray<T> {
    let rows = indices.values();
    let source_views = source.views();
    let mut renumbering = ViewRenumbering::new(vec![source.data_buffers()], rows.len());
    let views: ScalarBuffer<u128> = rows
        .iter()
        .enumerate()
        .map(|(i, &row)| {
            if indices.is_valid(i) {
                renumbering.renumber(0, source_views[row as usize])
            } else {
                0
            }
        })
        .collect();
    let nulls = (source.null_count() > 0 || indices.null_count() > 0).then(|| {
        NullBuffer::new(BooleanBuffer::collect_bool(rows.len(), |i| {
            indices.is_valid(i) && source.is_valid(rows[i] as usize)
        }))
    });
    // SAFETY: every view is inline, the empty view of a null row, or
    // renumbered onto the entry for the very buffer it named, so it still
    // points at the same bytes.
    unsafe { GenericByteViewArray::new_unchecked(views, renumbering.into_buffers(), nulls) }
}

fn prune_byte_view_buffers<T: ByteViewType>(array: &ArrayRef) -> ArrayRef {
    let typed = array.as_byte_view::<T>();
    if lists_only_referenced_buffers(typed) {
        return array.clone();
    }
    let mut renumbering = ViewRenumbering::new(vec![typed.data_buffers()], typed.len());
    let views: ScalarBuffer<u128> = typed
        .views()
        .iter()
        .map(|&view| renumbering.renumber(0, view))
        .collect();
    // SAFETY: every view is inline or renumbered onto the entry for the very
    // buffer it named, so it still points at the same bytes.
    Arc::new(unsafe {
        GenericByteViewArray::<T>::new_unchecked(
            views,
            renumbering.into_buffers(),
            typed.nulls().cloned(),
        )
    })
}

/// Whether every buffer `array` lists is referenced by one of its views and
/// listed once, so that pruning would change nothing. A column without data
/// buffers, or with more buffers than views, is answered without a pass over
/// its views.
fn lists_only_referenced_buffers<T: ByteViewType + ?Sized>(
    array: &GenericByteViewArray<T>,
) -> bool {
    let buffers = array.data_buffers();
    if buffers.is_empty() {
        return true;
    }
    if buffers.len() > array.len() {
        return false;
    }
    let mut referenced = vec![false; buffers.len()];
    for &view in array.views() {
        if view as u32 > INLINE_VIEW_LEN {
            referenced[(view >> 64) as u32 as usize] = true;
        }
    }
    let mut listed = HashSet::with_capacity(buffers.len());
    referenced.into_iter().all(|referenced| referenced)
        && buffers
            .iter()
            .all(|buffer| listed.insert(BufferKey::of(buffer)))
}

fn interleave_byte_views<T: ByteViewType + ?Sized>(
    chunks: &[&GenericByteViewArray<T>],
    locations: &[(usize, usize)],
) -> GenericByteViewArray<T> {
    let sources = chunks.iter().map(|chunk| chunk.data_buffers()).collect();
    let mut renumbering = ViewRenumbering::new(sources, locations.len());
    let views: ScalarBuffer<u128> = locations
        .iter()
        .map(|&(chunk, row)| renumbering.renumber(chunk, chunks[chunk].views()[row]))
        .collect();
    let nulls = chunks.iter().any(|chunk| chunk.null_count() > 0).then(|| {
        NullBuffer::new(BooleanBuffer::collect_bool(locations.len(), |i| {
            let (chunk, row) = locations[i];
            chunks[chunk].is_valid(row)
        }))
    });
    // SAFETY: every view is inline or renumbered onto the entry for the very
    // buffer it named, so it still points at the same bytes.
    unsafe { GenericByteViewArray::new_unchecked(views, renumbering.into_buffers(), nulls) }
}

/// A source buffer no view has referenced yet.
const UNLISTED: u32 = u32::MAX;

/// Renumbers the views of several sources onto one [`BufferList`], listing a
/// source buffer the first time a view references it.
struct ViewRenumbering<'a> {
    sources: Vec<&'a [Buffer]>,
    /// Each source buffer's position on `list`, kept only when there are at
    /// least as many views to renumber as source buffers. With fewer views,
    /// each long view finds its buffer on `list` by address instead, so a few
    /// rows of sources listing many buffers need no scratch per buffer.
    known_positions: Option<SourcePositions>,
    list: BufferList<Buffer>,
}

/// One slot per buffer of every source: the buffer's position on the list,
/// [`UNLISTED`] until a view references it.
struct SourcePositions {
    /// Where each source's slots start.
    starts: Vec<usize>,
    slots: Vec<u32>,
}

impl<'a> ViewRenumbering<'a> {
    /// Ready to renumber `view_count` views of `sources`.
    fn new(sources: Vec<&'a [Buffer]>, view_count: usize) -> Self {
        let buffer_count: usize = sources.iter().map(|buffers| buffers.len()).sum();
        let known_positions = (view_count >= buffer_count).then(|| {
            let mut starts = Vec::with_capacity(sources.len());
            let mut start = 0;
            for buffers in &sources {
                starts.push(start);
                start += buffers.len();
            }
            SourcePositions {
                starts,
                slots: vec![UNLISTED; buffer_count],
            }
        });
        Self {
            sources,
            known_positions,
            list: BufferList::new(),
        }
    }

    /// `view`, a view of source `source`, renumbered onto the list.
    fn renumber(&mut self, source: usize, view: u128) -> u128 {
        if view as u32 <= INLINE_VIEW_LEN {
            return view;
        }
        let view = ByteView::from(view);
        let index = view.buffer_index as usize;
        let buffer = &self.sources[source][index];
        let position = match &mut self.known_positions {
            Some(known) => {
                let slot = &mut known.slots[known.starts[source] + index];
                if *slot == UNLISTED {
                    *slot = self.list.find_or_append(buffer);
                }
                *slot
            }
            None => self.list.find_or_append(buffer),
        };
        view.with_buffer_index(position).as_u128()
    }

    fn into_buffers(mut self) -> Vec<Buffer> {
        self.list.take_entries()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::StringViewArray;
    use arrow_array::builder::make_view;

    const LONG_VALUE: &str = "a value longer than twelve bytes";

    /// A `Utf8View` array of `rows` copies of [`LONG_VALUE`], each living at
    /// offset 0 of `buffers[0]`, listing all of `buffers`.
    fn long_rows(buffers: Vec<Buffer>, rows: usize) -> StringViewArray {
        let prefix = u32::from_le_bytes(LONG_VALUE.as_bytes()[..4].try_into().unwrap());
        let view = LONG_VALUE.len() as u128 | (prefix as u128) << 32;
        StringViewArray::try_new(vec![view; rows].into(), buffers, None).unwrap()
    }

    fn long_value_buffer() -> Buffer {
        Buffer::from_slice_ref(LONG_VALUE.as_bytes())
    }

    fn buffer_pointers(array: &ArrayRef) -> Vec<*const u8> {
        array
            .as_string_view()
            .data_buffers()
            .iter()
            .map(|buffer| buffer.as_ptr())
            .collect()
    }

    /// A `Utf8View` array whose row `i` is the value `value(i)`, living alone
    /// in data buffer `i`.
    fn make_one_buffer_per_row(rows: usize, value: impl Fn(usize) -> String) -> ArrayRef {
        let values: Vec<String> = (0..rows).map(value).collect();
        let views: Vec<u128> = values
            .iter()
            .enumerate()
            .map(|(row, value)| make_view(value.as_bytes(), row as u32, 0))
            .collect();
        let buffers: Vec<Buffer> = values
            .iter()
            .map(|value| Buffer::from_slice_ref(value.as_bytes()))
            .collect();
        Arc::new(StringViewArray::try_new(views.into(), buffers, None).unwrap())
    }

    #[test]
    fn pruning_lists_a_repeated_buffer_once_and_drops_unreferenced_ones() {
        let shared = long_value_buffer();
        let unreferenced = long_value_buffer();
        let array: ArrayRef = Arc::new(long_rows(
            vec![shared.clone(), unreferenced, shared.clone(), shared.clone()],
            3,
        ));

        let pruned = prune_view_buffers(&array);

        assert_eq!(buffer_pointers(&pruned), vec![shared.as_ptr()]);
        assert_eq!(&pruned, &array);
    }

    #[test]
    fn returns_an_all_inline_column_untouched() {
        let array: ArrayRef = Arc::new(StringViewArray::from(vec!["short", "tiny", "inline"]));

        let pruned = prune_view_buffers(&array);

        assert!(Arc::ptr_eq(&pruned, &array));
    }

    #[test]
    fn returns_a_column_listing_only_referenced_buffers_untouched() {
        let array: ArrayRef = Arc::new(long_rows(vec![long_value_buffer()], 3));

        let pruned = prune_view_buffers(&array);

        assert!(Arc::ptr_eq(&pruned, &array));
    }

    #[test]
    fn takes_one_row_of_a_column_listing_many_buffers_onto_one_buffer() {
        let array = make_one_buffer_per_row(1000, |row| format!("row {row}, out of line"));

        let taken = take_pruning_view_buffers(&array, &UInt32Array::from(vec![500])).unwrap();

        assert_eq!(taken.as_string_view().value(0), "row 500, out of line");
        assert_eq!(taken.as_string_view().data_buffers().len(), 1);
    }

    #[test]
    fn takes_rows_and_nulls_like_arrow() {
        let array: ArrayRef = Arc::new(StringViewArray::from(vec![
            Some(LONG_VALUE),
            None,
            Some("short"),
        ]));
        let indices = UInt32Array::from(vec![Some(2), None, Some(1), Some(0)]);

        let taken = take_pruning_view_buffers(&array, &indices).unwrap();

        assert_eq!(&taken, &arrow_take(&array, &indices, None).unwrap());
    }

    #[test]
    fn interleaving_chunks_that_share_a_buffer_lists_it_once() {
        let shared = long_value_buffer();
        let chunks: Vec<StringViewArray> = (0..20)
            .map(|_| long_rows(vec![shared.clone()], 4))
            .collect();
        let chunks: Vec<&dyn Array> = chunks.iter().map(|chunk| chunk as &dyn Array).collect();
        let locations: Vec<(usize, usize)> = (0..20).map(|chunk| (chunk, chunk % 4)).collect();

        let interleaved = interleave(&chunks, &locations).unwrap();

        assert_eq!(buffer_pointers(&interleaved), vec![shared.as_ptr()]);
        assert_eq!(
            &interleaved,
            &arrow_interleave(&chunks, &locations).unwrap()
        );
    }

    #[test]
    fn interleaving_keeps_nulls_and_inline_values() {
        let first = StringViewArray::from(vec![Some("short"), None]);
        let second = StringViewArray::from(vec![None, Some(LONG_VALUE)]);
        let chunks: Vec<&dyn Array> = vec![&first, &second];
        let locations = [(1, 1), (0, 1), (0, 0), (1, 0)];

        let interleaved = interleave(&chunks, &locations).unwrap();

        let expected = StringViewArray::from(vec![Some(LONG_VALUE), None, Some("short"), None]);
        assert_eq!(interleaved.as_string_view(), &expected);
    }
}
