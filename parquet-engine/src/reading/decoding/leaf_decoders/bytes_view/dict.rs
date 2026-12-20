//! [`ViewDict`] — a pre-parsed string dictionary for RLE-dictionary-encoded
//! columns.
//!
//! The dictionary page contains plain-encoded (length-prefixed) strings.
//! [`DictFactory`] walks those strings — handling cross-buffer boundaries —
//! and builds one Arrow view per entry, in slab memory, so that each RLE
//! index can be resolved to a view in O(1).

use crate::reading::decoding::leaf_decoders::bytes_view::plain_page_decoder::{
    WALK_PREFETCH_BYTES, prefetch_line, read_u32_le_at, view_at,
};
use crate::reading::decoding::leaf_decoders::{Dict, DictFromBytes, DictFromVecBytes};
use arrow_array::builder::make_view;
use arrow_array::types::ByteViewType;
use arrow_array::{
    Array, ArrayRef, BooleanArray, GenericByteViewArray, RecordBatch, Scalar, StringViewArray,
};
use arrow_buffer::{BooleanBuffer, Buffer, ScalarBuffer};
use bytes::Bytes;
use dispatch::arrays::ViewBuilder;
use dispatch::memory::{
    BUFFER_SIZE, MultiBufferReader, MultiSlabBuffer, ReaderPosition, SlabAllocator, SlabBuffer,
};
use std::marker::PhantomData;
use std::ops::{Index, IndexMut};

/// Internal signal for cross-buffer boundary conditions during dictionary
/// parsing.
enum Error {
    /// The 4-byte length prefix straddles a buffer boundary.
    Len,
    /// The string body (of the given length) straddles a buffer boundary.
    String(u32),
}

/// Parses plain-encoded strings from scattered buffers into a [`ViewDict`].
pub(crate) struct DictFactory<B> {
    data: Vec<Bytes>,
    buffers: Vec<Buffer>,
    position: ReaderPosition,
    /// Room for `total_entries` views.
    views: B,
    /// How many entries have been parsed.
    len: usize,
    /// How many entries the page's header counts. The page's bytes past
    /// them are not parsed: `views` has no room for more.
    total_entries: usize,
}

impl<B: IndexMut<usize, Output = u128>> DictFactory<B> {
    /// `views` must have room for `total_entries` views.
    pub fn new(data: Vec<Bytes>, total_entries: usize, views: B) -> Self {
        Self {
            buffers: data.iter().map(|b| Buffer::from(b.clone())).collect(),
            data,
            position: Default::default(),
            views,
            len: 0,
            total_entries,
        }
    }

    fn push_view(&mut self, view: u128) {
        self.views[self.len] = view;
        self.len += 1;
    }

    /// Fast path: decode entries entirely within the current buffer.
    ///
    /// Returns `Err(Error::Len)` if a length prefix is split, or
    /// `Err(Error::String(len))` if a string body is split.
    fn decode_entries_for_current_buffer(&mut self) -> Result<(), Error> {
        let block_id = self.position.buffer_index as u32;
        let buffer: &[u8] = self.buffers[self.position.buffer_index].as_ref();
        let end = buffer.len();
        let mut offset = self.position.offset;
        while offset < end && self.len < self.total_entries {
            if offset + 4 > end {
                self.position.offset = offset;
                return Err(Error::Len);
            }
            if offset + WALK_PREFETCH_BYTES < end {
                prefetch_line(unsafe { buffer.as_ptr().add(offset + WALK_PREFETCH_BYTES) });
            }
            // SAFETY: `offset + 4 <= end` was just checked.
            let len = unsafe { read_u32_le_at(buffer, offset) };
            let start = offset + 4;
            let stop = start + len as usize;
            if stop > end {
                self.position.offset = start;
                return Err(Error::String(len));
            }
            // SAFETY: the entry's bytes lie inside `buffer`.
            let view = unsafe { view_at(buffer, start, len, block_id) };
            self.views[self.len] = view;
            self.len += 1;
            offset = stop;
        }
        self.position.offset = offset;

        Ok(())
    }

    /// Slow path: reads a string that spans a buffer boundary, allocates a
    /// new contiguous block for it, and records the view.
    fn read_string_across_boundaries(&mut self, length: usize) {
        let mut reader = MultiBufferReader::new(&self.data, &mut self.position);
        let bytes = reader.read_bytes(length);
        self.push_view(make_view(bytes.as_ref(), self.buffers.len() as u32, 0));
        self.buffers.push(Buffer::from(bytes));
    }

    /// Consumes the factory, parsing all dictionary entries and returning the
    /// finished [`ViewDict`].
    pub fn create_dict<V: ByteViewType>(mut self) -> ViewDict<V, B> {
        while self.position.buffer_index < self.data.len() && self.len < self.total_entries {
            match self.decode_entries_for_current_buffer() {
                Ok(_) => {
                    self.position.buffer_index += 1;
                    self.position.offset = 0;
                }
                Err(Error::Len) => {
                    let length = {
                        let mut reader = MultiBufferReader::new(&self.data, &mut self.position);
                        reader.read_u32_le()
                    };
                    self.read_string_across_boundaries(length as usize);
                }
                Err(Error::String(length)) => {
                    self.read_string_across_boundaries(length as usize);
                }
            }
        }

        ViewDict {
            data: self.buffers,
            views: self.views,
            len: self.len,
            phantom: PhantomData,
        }
    }
}

/// Pre-parsed byte-array dictionary for O(1) view lookups by RLE index.
///
/// `views[i]` is the 128-bit Arrow view for dictionary entry `i`. `data`
/// holds the backing blocks referenced by non-inline views. `V` names the
/// flavour of [`ViewBuilder`] the entries feed into (string or binary).
///
/// `B` is the slab memory holding the views. A dictionary whose views fit
/// one 2MB ring slot keeps them in a single [`SlabBuffer`], where every
/// lookup is plain pointer arithmetic. A larger one keeps them in a
/// [`MultiSlabBuffer`] and its per-element slab addressing.
pub struct ViewDict<V: ByteViewType, B> {
    /// Backing data blocks (original page buffers + any cross-boundary copies).
    data: Vec<Buffer>,
    /// One 128-bit view per dictionary entry.
    views: B,
    /// How many entries `views` holds.
    len: usize,
    phantom: PhantomData<fn() -> V>,
}

impl<V: ByteViewType, B: Index<usize, Output = u128>> ViewDict<V, B> {
    #[inline(always)]
    pub fn view(&self, idx: usize) -> u128 {
        assert!(
            idx < self.len,
            "entry {idx} of a dictionary of {}",
            self.len
        );
        self.views[idx]
    }

    /// The dictionary's entries as an Arrow array, so entry bytes can be
    /// read through Arrow's own view decoding.
    fn as_arrow_array(&self) -> GenericByteViewArray<V> {
        let views: Vec<u128> = (0..self.len).map(|idx| self.views[idx]).collect();
        GenericByteViewArray::<V>::new(ScalarBuffer::from(views), self.data.clone(), None)
    }

    #[cfg(test)]
    fn get_str(&self, idx: usize) -> String {
        use dispatch::env::MAX_INLINE_STRING_VIEW;
        let view = self.view(idx);
        let bytes = view.to_le_bytes();
        let len = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
        if len <= MAX_INLINE_STRING_VIEW {
            String::from_utf8(bytes[4..4 + len].to_vec()).unwrap()
        } else {
            let block_id = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
            let offset = u32::from_le_bytes(bytes[12..16].try_into().unwrap()) as usize;
            String::from_utf8(self.data[block_id][offset..offset + len].to_vec()).unwrap()
        }
    }
}

impl<V: ByteViewType, B: Index<usize, Output = u128> + Send + Sync + 'static> Dict
    for ViewDict<V, B>
{
    type Builder = ViewBuilder<V>;
    type Item = u128;
    type EqConstant = Vec<u8>;

    /// The scalar matches when its array is a single, valid `StringViewArray`
    /// element; anything else yields `None`.
    fn eq_constant_from_scalar(scalar: &Scalar<ArrayRef>) -> Option<Vec<u8>> {
        let (arr, _) = arrow_array::Datum::get(scalar);
        let strings = arr.as_any().downcast_ref::<StringViewArray>()?;
        (strings.len() == 1 && strings.is_valid(0)).then(|| strings.value(0).as_bytes().to_vec())
    }

    fn len(&self) -> usize {
        self.len
    }

    #[inline(always)]
    fn entry(&self, idx: usize) -> Self::Item {
        self.view(idx)
    }

    #[inline(always)]
    unsafe fn entry_unchecked(&self, idx: usize) -> Self::Item {
        self.views[idx]
    }

    fn register_onto(&self, builder: &mut Self::Builder) {
        for (i, buffer) in self.data.iter().enumerate() {
            if builder.append_block(buffer.clone()) != i as u32 {
                panic!("Unexpected id");
            }
        }
    }

    fn filter_record_batch_by_const(
        &self,
        batch: RecordBatch,
        column: usize,
        needle: &Vec<u8>,
    ) -> RecordBatch {
        // Every row of a fully dictionary-encoded chunk copies its dictionary
        // entry's 128-bit view verbatim, so once we know which entry holds
        // `needle`, "row equals needle" becomes "row view equals that entry's
        // view" - an integer comparison instead of a string comparison.
        let entries = self.as_arrow_array();
        let needle_entry = GenericByteViewArray::<V>::new(
            ScalarBuffer::from(vec![make_view(needle, 0, 0)]),
            vec![Buffer::from(needle.as_slice())],
            None,
        );
        let matches = arrow_ord::cmp::eq(&entries, &Scalar::new(&needle_entry))
            .expect("the needle entry is built as the entries' own type");
        // A unique entry must hold the needle: with duplicates, matching rows
        // may carry either view and no single view decides the equality. When
        // no entry holds it, the query's `Filter` drops the rows instead.
        if matches.true_count() != 1 {
            return batch;
        }
        let matching_entry = matches
            .values()
            .set_indices()
            .next()
            .expect("true_count is one");
        let matching_view = self.view(matching_entry);

        let views = batch
            .column(column)
            .as_any()
            .downcast_ref::<GenericByteViewArray<V>>()
            .expect("the pushed constant only installs on this column's own type")
            .views();
        let keep = BooleanBuffer::collect_bool(views.len(), |i| views[i] == matching_view);
        if keep.count_set_bits() == keep.len() {
            return batch;
        }
        arrow_select::filter::filter_record_batch(&batch, &BooleanArray::new(keep, None))
            .expect("the mask is built to the batch's row count")
    }
}

// Unlike a fixed-width dictionary, the view count doesn't shrink with the
// page's byte size, so one contiguous page doesn't bound the views to one
// slab: `MAX_ENTRIES` does. A single buffer can't straddle, so its entries
// parse on the fast path throughout.
impl<V: ByteViewType> DictFromBytes for ViewDict<V, SlabBuffer<u128>> {
    const MAX_ENTRIES: usize = BUFFER_SIZE / size_of::<u128>();

    fn new_from_bytes(data: Bytes, size: usize, allocator: &mut SlabAllocator) -> Self {
        let views = allocator.create_slab_buffer(size, false);
        DictFactory::new(vec![data], size, views).create_dict()
    }
}

impl<V: ByteViewType> DictFromVecBytes for ViewDict<V, MultiSlabBuffer<u128>> {
    fn new_from_vec_bytes(data: Vec<Bytes>, size: usize, allocator: &mut SlabAllocator) -> Self {
        let views = allocator.create_multi_slab_buffer(size, false);
        DictFactory::new(data, size, views).create_dict()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::types::StringViewType;
    use bytes::Bytes;
    use dispatch::memory::init_test_free_pool;

    fn encode_plain(strings: &[&str]) -> Vec<u8> {
        let mut data = Vec::new();
        for s in strings {
            data.extend_from_slice(&(s.len() as u32).to_le_bytes());
            data.extend_from_slice(s.as_bytes());
        }
        data
    }

    fn decode_entries(
        data: Vec<Bytes>,
        num_entries: usize,
    ) -> ViewDict<StringViewType, MultiSlabBuffer<u128>> {
        init_test_free_pool(4);
        ViewDict::new_from_vec_bytes(data, num_entries, &mut SlabAllocator::new(true))
    }

    #[test]
    fn test_single_buffer() {
        let data = vec![Bytes::from(encode_plain(&["aa", "bb", "cc"]))];
        let dict = decode_entries(data, 3);

        assert_eq!(dict.len(), 3);
        assert_eq!(dict.get_str(0), "aa");
        assert_eq!(dict.get_str(1), "bb");
        assert_eq!(dict.get_str(2), "cc");
    }

    #[test]
    fn test_two_clean_buffers() {
        let data = vec![
            Bytes::from(encode_plain(&["aa"])),
            Bytes::from(encode_plain(&["bb"])),
        ];
        let dict = decode_entries(data, 2);

        assert_eq!(dict.len(), 2);
        assert_eq!(dict.get_str(0), "aa");
        assert_eq!(dict.get_str(1), "bb");
    }

    #[test]
    fn test_string_body_crosses_boundary() {
        let all = encode_plain(&["aa", "hello"]);
        let data = vec![
            Bytes::from(all[..10].to_vec()),
            Bytes::from(all[10..].to_vec()),
        ];
        let dict = decode_entries(data, 2);

        assert_eq!(dict.len(), 2);
        assert_eq!(dict.get_str(0), "aa");
        assert_eq!(dict.get_str(1), "hello");
    }

    #[test]
    fn test_length_prefix_crosses_boundary() {
        let all = encode_plain(&["aa", "bb"]);
        let data = vec![
            Bytes::from(all[..8].to_vec()),
            Bytes::from(all[8..].to_vec()),
        ];
        let dict = decode_entries(data, 2);

        assert_eq!(dict.len(), 2);
        assert_eq!(dict.get_str(0), "aa");
        assert_eq!(dict.get_str(1), "bb");
    }

    #[test]
    fn test_three_clean_buffers() {
        let data = vec![
            Bytes::from(encode_plain(&["aa"])),
            Bytes::from(encode_plain(&["bb"])),
            Bytes::from(encode_plain(&["cc"])),
        ];
        let dict = decode_entries(data, 3);

        assert_eq!(dict.len(), 3);
        assert_eq!(dict.get_str(0), "aa");
        assert_eq!(dict.get_str(1), "bb");
        assert_eq!(dict.get_str(2), "cc");
    }

    #[test]
    fn a_dictionary_of_more_entries_than_one_slab_holds_keeps_them_all() {
        let entry_count = BUFFER_SIZE / size_of::<u128>() + 1000;
        let mut strings = vec![""; entry_count];
        strings[entry_count - 1] = "last";
        let data = vec![Bytes::from(encode_plain(&strings))];

        let dict = decode_entries(data, entry_count);

        assert_eq!(dict.len(), entry_count);
        assert_eq!(dict.get_str(0), "");
        assert_eq!(dict.get_str(entry_count - 1), "last");
    }

    #[test]
    fn entries_past_the_count_in_the_page_header_are_not_parsed() {
        let data = vec![Bytes::from(encode_plain(&["aa", "bb", "cc"]))];

        let dict = decode_entries(data, 2);

        assert_eq!(dict.len(), 2);
        assert_eq!(dict.get_str(1), "bb");
    }
}
