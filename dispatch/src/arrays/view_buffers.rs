//! Building a byte-view array over other arrays' data buffers without copying
//! values, listing each buffer the views reference once.
//!
//! Arrow's kernels list buffers per input array: `take` keeps an input's whole
//! list, `concat` appends every input's list, and `interleave` lists a buffer
//! once per input array that holds it. Arrays that share one buffer, or a
//! result fed back into the next merge, then list it over and over, and every
//! entry costs a reference-count update whenever the array is cloned or
//! dropped. [`prune_view_buffers`] and [`interleave`] list a buffer once, by
//! its address, however many inputs name it.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::ByteView;
use arrow::compute::kernels::interleave::interleave as arrow_interleave;
use arrow_array::cast::AsArray;
use arrow_array::types::ByteViewType;
use arrow_array::{Array, ArrayRef, GenericByteViewArray, StructArray};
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

/// `array` with each byte-view column listing only the data buffers its views
/// reference, each once, and its views renumbered to match. No value is
/// copied. A struct's children are pruned the same way; any other array is
/// returned as it is.
pub fn prune_view_buffers(array: &ArrayRef) -> ArrayRef {
    match array.data_type() {
        DataType::Utf8View => Arc::new(prune_byte_view_buffers(array.as_string_view())),
        DataType::BinaryView => Arc::new(prune_byte_view_buffers(array.as_binary_view())),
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

fn prune_byte_view_buffers<T: ByteViewType + ?Sized>(
    array: &GenericByteViewArray<T>,
) -> GenericByteViewArray<T> {
    let mut list = DistinctBufferList::new(vec![array.data_buffers()]);
    let views: ScalarBuffer<u128> = array
        .views()
        .iter()
        .map(|&view| list.rebase(0, view))
        .collect();
    // SAFETY: every view is inline or renumbered onto the entry for the very
    // buffer it named, so it still points at the same bytes.
    unsafe {
        GenericByteViewArray::new_unchecked(views, list.into_buffers(), array.nulls().cloned())
    }
}

fn interleave_byte_views<T: ByteViewType + ?Sized>(
    chunks: &[&GenericByteViewArray<T>],
    locations: &[(usize, usize)],
) -> GenericByteViewArray<T> {
    let mut list =
        DistinctBufferList::new(chunks.iter().map(|chunk| chunk.data_buffers()).collect());
    let views: ScalarBuffer<u128> = locations
        .iter()
        .map(|&(chunk, row)| list.rebase(chunk, chunks[chunk].views()[row]))
        .collect();
    let nulls = chunks.iter().any(|chunk| chunk.null_count() > 0).then(|| {
        NullBuffer::new(BooleanBuffer::collect_bool(locations.len(), |i| {
            let (chunk, row) = locations[i];
            chunks[chunk].is_valid(row)
        }))
    });
    // SAFETY: every view is inline or renumbered onto the entry for the very
    // buffer it named, so it still points at the same bytes.
    unsafe { GenericByteViewArray::new_unchecked(views, list.into_buffers(), nulls) }
}

/// A source buffer no view has referenced yet.
const UNLISTED: u32 = u32::MAX;

/// The data-buffer list of a byte-view array being built from the views of
/// several sources. A source buffer joins the list the first time a view
/// references it, and a later reference to the same buffer, from whichever
/// source, resolves to that entry.
///
/// Comparing by address is sound because the sources are borrowed for as long
/// as the list is built, so no buffer they hold can be freed and its address
/// handed to another in the meantime.
struct DistinctBufferList<'a> {
    sources: Vec<&'a [Buffer]>,
    /// Where each source's buffers start in `positions`.
    source_starts: Vec<usize>,
    /// Each source buffer's position on `buffers`, [`UNLISTED`] until a view
    /// references it.
    positions: Vec<u32>,
    /// The position of each listed buffer, by its [`BufferKey`].
    listed: HashMap<BufferKey, u32>,
    buffers: Vec<Buffer>,
}

impl<'a> DistinctBufferList<'a> {
    fn new(sources: Vec<&'a [Buffer]>) -> Self {
        let mut source_starts = Vec::with_capacity(sources.len());
        let mut total = 0;
        for buffers in &sources {
            source_starts.push(total);
            total += buffers.len();
        }
        Self {
            sources,
            source_starts,
            positions: vec![UNLISTED; total],
            listed: HashMap::new(),
            buffers: Vec::new(),
        }
    }

    /// `view`, a view of source `source`, renumbered onto this list, listing
    /// the buffer it names if this is the first reference to it.
    fn rebase(&mut self, source: usize, view: u128) -> u128 {
        if view as u32 <= INLINE_VIEW_LEN {
            return view;
        }
        let view = ByteView::from(view);
        let slot = self.source_starts[source] + view.buffer_index as usize;
        if self.positions[slot] == UNLISTED {
            let buffer = &self.sources[source][view.buffer_index as usize];
            let buffers = &mut self.buffers;
            self.positions[slot] = *self.listed.entry(BufferKey::of(buffer)).or_insert_with(|| {
                buffers.push(buffer.clone());
                buffers.len() as u32 - 1
            });
        }
        view.with_buffer_index(self.positions[slot]).as_u128()
    }

    fn into_buffers(self) -> Vec<Buffer> {
        self.buffers
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::StringViewArray;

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
