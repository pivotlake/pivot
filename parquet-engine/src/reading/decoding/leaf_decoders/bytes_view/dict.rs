//! [`ViewDict`] — a pre-parsed string dictionary for RLE-dictionary-encoded
//! columns.
//!
//! The dictionary page contains plain-encoded (length-prefixed) strings.
//! [`DictFactory`] walks those strings — handling cross-buffer boundaries —
//! and builds a list of Arrow views so that each RLE index can be
//! resolved to a view in O(1).
//!
//! A view of an entry longer than a view can hold is a buffer of the page
//! and a place in it, so the dictionary holds the page's bytes. A holder
//! that keeps the dictionary long between two uses can keep the views
//! without the bytes (see [`Dict::unpin_page_bytes`]): they stay right for
//! as long as the bytes come back cut into buffers at the same places.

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
use dispatch::memory::{MultiBufferReader, ReaderPosition, SlabAllocator};
use std::marker::PhantomData;

/// Internal signal for cross-buffer boundary conditions during dictionary
/// parsing.
enum Error {
    /// The 4-byte length prefix straddles a buffer boundary.
    Len,
    /// The string body (of the given length) straddles a buffer boundary.
    String(u32),
}

/// Parses plain-encoded strings from scattered buffers into a [`ViewDict`].
pub(crate) struct DictFactory {
    data: Vec<Bytes>,
    buffers: Vec<Buffer>,
    position: ReaderPosition,
    views: Vec<u128>,
}

impl DictFactory {
    pub fn new(data: Vec<Bytes>, total_entries: usize) -> Self {
        Self {
            buffers: data.iter().map(|b| Buffer::from(b.clone())).collect(),
            data,
            position: Default::default(),
            views: Vec::with_capacity(total_entries),
        }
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
        while offset < end {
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
            self.views
                .push(unsafe { view_at(buffer, start, len, block_id) });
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
        self.views
            .push(make_view(bytes.as_ref(), self.buffers.len() as u32, 0));
        self.buffers.push(Buffer::from(bytes));
    }

    /// Consumes the factory, parsing all dictionary entries and returning the
    /// finished [`ViewDict`].
    pub fn create_dict<V: ByteViewType>(mut self) -> ViewDict<V> {
        while self.position.buffer_index < self.data.len() {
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

        let straddling_entries = self.buffers.split_off(self.data.len());
        ViewDict {
            page_buffer_lengths: self.data.iter().map(Bytes::len).collect(),
            page_buffers: self.buffers,
            straddling_entries,
            views: ScalarBuffer::from(self.views),
            phantom: PhantomData,
        }
    }
}

/// Pre-parsed byte-array dictionary for O(1) view lookups by RLE index.
///
/// `views[i]` is the 128-bit Arrow view for dictionary entry `i`. A view
/// that is not inline names one of the dictionary's blocks by its place:
/// the page's buffers first, then the straddling entries. `V` names the
/// flavour of [`ViewBuilder`] the entries feed into (string or binary).
pub struct ViewDict<V: ByteViewType> {
    /// The buffers of the dictionary's page. None while the dictionary is
    /// unpinned.
    page_buffers: Vec<Buffer>,
    /// How long each buffer of the page was when the views were built.
    page_buffer_lengths: Vec<usize>,
    /// A copy of each entry that lay across two of the page's buffers, in
    /// a buffer of its own.
    straddling_entries: Vec<Buffer>,
    /// One 128-bit view per dictionary entry.
    views: ScalarBuffer<u128>,
    phantom: PhantomData<fn() -> V>,
}

impl<V: ByteViewType> ViewDict<V> {
    #[inline(always)]
    pub fn view(&self, idx: usize) -> u128 {
        self.views[idx]
    }

    /// The blocks the views name, in the order of the places they name
    /// them by.
    fn list_blocks(&self) -> impl Iterator<Item = &Buffer> {
        assert_eq!(
            self.page_buffers.len(),
            self.page_buffer_lengths.len(),
            "an unpinned dictionary is not read through"
        );
        self.page_buffers.iter().chain(&self.straddling_entries)
    }

    /// The dictionary's entries as an Arrow array, so entry bytes can be
    /// read through Arrow's own view decoding.
    fn as_arrow_array(&self) -> GenericByteViewArray<V> {
        GenericByteViewArray::<V>::new(
            self.views.clone(),
            self.list_blocks().cloned().collect::<Vec<Buffer>>(),
            None,
        )
    }

    #[cfg(test)]
    fn get_str(&self, idx: usize) -> String {
        use dispatch::env::MAX_INLINE_STRING_VIEW;
        let view = self.views[idx];
        let bytes = view.to_le_bytes();
        let len = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
        if len <= MAX_INLINE_STRING_VIEW {
            String::from_utf8(bytes[4..4 + len].to_vec()).unwrap()
        } else {
            let block_id = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
            let offset = u32::from_le_bytes(bytes[12..16].try_into().unwrap()) as usize;
            let block = self.list_blocks().nth(block_id).unwrap();
            String::from_utf8(block[offset..offset + len].to_vec()).unwrap()
        }
    }
}

impl<V: ByteViewType> Dict for ViewDict<V> {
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
        self.views.len()
    }

    #[inline(always)]
    fn entry(&self, idx: usize) -> Self::Item {
        self.view(idx)
    }

    #[inline(always)]
    unsafe fn entry_unchecked(&self, idx: usize) -> Self::Item {
        unsafe { *self.views.get_unchecked(idx) }
    }

    fn register_onto(&self, builder: &mut Self::Builder) {
        for (i, buffer) in self.list_blocks().enumerate() {
            if builder.append_block(buffer.clone()) != i as u32 {
                panic!("Unexpected id");
            }
        }
    }

    fn holds_page_bytes(&self) -> bool {
        true
    }

    fn unpin_page_bytes(&self) -> Self {
        Self {
            page_buffers: Vec::new(),
            page_buffer_lengths: self.page_buffer_lengths.clone(),
            straddling_entries: self.straddling_entries.clone(),
            views: self.views.clone(),
            phantom: PhantomData,
        }
    }

    fn pin_page_bytes(&self, data: Vec<Bytes>) -> Option<Self> {
        let is_cut_alike = data
            .iter()
            .map(Bytes::len)
            .eq(self.page_buffer_lengths.iter().copied());
        is_cut_alike.then(|| Self {
            page_buffers: data.into_iter().map(Buffer::from).collect(),
            page_buffer_lengths: self.page_buffer_lengths.clone(),
            straddling_entries: self.straddling_entries.clone(),
            views: self.views.clone(),
            phantom: PhantomData,
        })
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
        let matching_view = self.views[matching_entry];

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

// The views are one list either way (unlike a fixed-width dictionary,
// the view count doesn't shrink with the page's byte size, so one contiguous
// buffer doesn't bound them); the split only decides what `DictFactory` has
// to handle. A single buffer can't straddle, so entries parse on the fast
// path throughout.
impl<V: ByteViewType> DictFromBytes for ViewDict<V> {
    fn new_from_bytes(data: Bytes, size: usize, _allocator: &mut SlabAllocator) -> Self {
        DictFactory::new(vec![data], size).create_dict()
    }
}

impl<V: ByteViewType> DictFromVecBytes for ViewDict<V> {
    fn new_from_vec_bytes(data: Vec<Bytes>, size: usize, _allocator: &mut SlabAllocator) -> Self {
        DictFactory::new(data, size).create_dict()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::types::StringViewType;
    use bytes::Bytes;

    fn encode_plain(strings: &[&str]) -> Vec<u8> {
        let mut data = Vec::new();
        for s in strings {
            data.extend_from_slice(&(s.len() as u32).to_le_bytes());
            data.extend_from_slice(s.as_bytes());
        }
        data
    }

    #[test]
    fn an_unpinned_dictionary_reads_the_same_entries_once_its_bytes_are_back() {
        let strings = ["an entry too long for a view", "another entry of that kind"];
        let data = vec![Bytes::from(encode_plain(&strings))];
        let dict = decode_entries(data.clone(), 2);

        let pinned_again = dict.unpin_page_bytes().pin_page_bytes(data).unwrap();

        assert_eq!(pinned_again.get_str(1), "another entry of that kind");
    }

    #[test]
    fn an_unpinned_dictionary_is_not_pinned_over_bytes_cut_at_another_place() {
        let bytes = encode_plain(&["an entry too long for a view", "another entry of that kind"]);
        let dict = decode_entries(vec![Bytes::from(bytes.clone())], 2);
        let cut_in_two = vec![
            Bytes::copy_from_slice(&bytes[..10]),
            Bytes::copy_from_slice(&bytes[10..]),
        ];

        let pinned_again = dict.unpin_page_bytes().pin_page_bytes(cut_in_two);

        assert!(pinned_again.is_none());
    }

    fn decode_entries(data: Vec<Bytes>, num_entries: usize) -> ViewDict<StringViewType> {
        DictFactory::new(data, num_entries).create_dict()
    }

    #[test]
    fn test_single_buffer() {
        let data = vec![Bytes::from(encode_plain(&["aa", "bb", "cc"]))];
        let dict = decode_entries(data, 3);

        assert_eq!(dict.views.len(), 3);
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

        assert_eq!(dict.views.len(), 2);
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

        assert_eq!(dict.views.len(), 2);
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

        assert_eq!(dict.views.len(), 2);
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

        assert_eq!(dict.views.len(), 3);
        assert_eq!(dict.get_str(0), "aa");
        assert_eq!(dict.get_str(1), "bb");
        assert_eq!(dict.get_str(2), "cc");
    }
}
