//! Rebuild the list offsets and validity from a repeated leaf. The ordinary
//! scalar decoder still reads its values, including null elements, through
//! a mask excluding the placeholders for absent or empty lists.

use super::{BuiltDictionary, Error, LeafDecoder, Result, SharedDictionary};
use crate::thrift::headers::DictionaryPageHeader;
use crate::types::filter_mask::FilterMask;
use crate::types::page::{DecompressedPage, DecompressedPageType};
use arrow_array::{ArrayRef, ListArray, Scalar, new_empty_array};
use arrow_buffer::{NullBufferBuilder, OffsetBuffer};
use arrow_schema::FieldRef;
use bytes::Bytes;
use dispatch::memory::SlabAllocator;
use std::collections::VecDeque;
use std::sync::Arc;

struct ListLevel {
    element: FieldRef,
    /// A definition equal to this value marks an empty list, and a
    /// smaller one a null list.
    defined: u8,
    /// Counts of children still to emit, including the list in progress
    /// when a page boundary falls inside it.
    lengths: VecDeque<Option<usize>>,
}

pub struct ListDecoder {
    inner: Box<dyn LeafDecoder>,
    levels: Vec<ListLevel>,
}

impl ListDecoder {
    pub fn new(inner: Box<dyn LeafDecoder>, elements: Vec<FieldRef>, defined: &[u8]) -> Self {
        let levels = elements
            .into_iter()
            .zip(defined)
            .map(|(element, &defined)| ListLevel {
                element,
                defined,
                lengths: VecDeque::new(),
            })
            .collect();
        Self { inner, levels }
    }

    /// Repetition r continues the first r containers and starts a new
    /// child of the r-th. The definition says how far that child extends.
    /// Return whether this entry has a scalar slot (possibly null).
    fn append_entry(&mut self, repetition: u8, definition: u8) -> bool {
        let rep = repetition as usize;
        for (depth, level) in self
            .levels
            .iter_mut()
            .enumerate()
            .skip(rep.saturating_sub(1))
        {
            if depth >= rep {
                level
                    .lengths
                    .push_back((definition >= level.defined).then_some(0));
                if definition <= level.defined {
                    return false;
                }
            }
            *level
                .lengths
                .back_mut()
                .and_then(Option::as_mut)
                .expect("a repeated entry continues a present list") += 1;
        }
        true
    }

    fn read_elements(
        &mut self,
        allocator: &mut SlabAllocator,
        mut count: usize,
    ) -> Result<ArrayRef> {
        // Even a single list can exceed one slab. The largest scalar
        // carriers (views and Decimal128) occupy 16 bytes per value.
        const MAX_ELEMENTS: usize = dispatch::BUFFER_SIZE / 16;
        if count == 0 {
            return Ok(new_empty_array(
                self.levels.last().unwrap().element.data_type(),
            ));
        }
        if count <= MAX_ELEMENTS {
            return self.inner.read(allocator, count);
        }
        let mut chunks = Vec::with_capacity(count.div_ceil(MAX_ELEMENTS));
        while count > 0 {
            let size = count.min(MAX_ELEMENTS);
            chunks.push(self.inner.read(allocator, size)?);
            count -= size;
        }
        let arrays: Vec<_> = chunks.iter().map(|chunk| chunk.as_ref()).collect();
        Ok(arrow_select::concat::concat(&arrays)?)
    }
}

impl LeafDecoder for ListDecoder {
    fn available(&self) -> usize {
        self.levels[0].lengths.len()
    }

    fn insert_page(&mut self, mut page: DecompressedPage) {
        if let DecompressedPageType::Data(data) = &mut page.data {
            let levels = data
                .list_levels
                .as_ref()
                .expect("range cutter decoded LIST levels");
            let row_mask = data.filter_mask.take();
            let (mut row, mut run, mut end) = (0, 0, 0);
            let mut keep = true;
            let selection = levels
                .repetition
                .iter()
                .zip(&levels.definition)
                .map(|(&rep, &def)| {
                    // A page starting with a continuation touches the previous
                    // row, which is also the first row in this page's mask.
                    if (rep == 0 || row == 0)
                        && let Some(mask) = &row_mask
                    {
                        if row == end {
                            (keep, end) = mask.get_run_type_and_run_end(run);
                            run += 1;
                        }
                        row += 1;
                    }
                    keep && self.append_entry(rep, def)
                });
            data.filter_mask = FilterMask::from_selection(selection);
            if data.rows() == 0 {
                page.data = DecompressedPageType::SkippedData {
                    header: data.header.clone(),
                };
            }
        }
        self.inner.insert_page(page);
    }

    fn build_dictionary(
        &self,
        header: DictionaryPageHeader,
        data: Vec<Bytes>,
        allocator: &mut SlabAllocator,
    ) -> BuiltDictionary {
        self.inner.build_dictionary(header, data, allocator)
    }

    fn adopt_dictionary(&mut self, dictionary: SharedDictionary) {
        self.inner.adopt_dictionary(dictionary);
    }

    fn restart_at_page(&mut self, page_idx: usize) {
        for level in &mut self.levels {
            level.lengths.clear();
        }
        self.inner.restart_at_page(page_idx);
    }

    fn read(&mut self, allocator: &mut SlabAllocator, mut size: usize) -> Result<ArrayRef> {
        let mut containers = Vec::with_capacity(self.levels.len());
        for level in &mut self.levels {
            if size > level.lengths.len() {
                return Err(Error::NoPagesReady);
            }
            let mut validity = NullBufferBuilder::new(size);
            let mut offsets = Vec::with_capacity(size + 1);
            offsets.push(0);
            let mut count = 0_usize;
            for length in level.lengths.drain(..size) {
                validity.append(length.is_some());
                count += length.unwrap_or_default();
                offsets.push(
                    i32::try_from(count).map_err(|_| {
                        Error::InvalidList("too many elements for Arrow List offsets")
                    })?,
                );
            }
            containers.push((
                level.element.clone(),
                OffsetBuffer::new(offsets.into()),
                validity.finish(),
            ));
            size = count;
        }
        let mut array = self.read_elements(allocator, size)?;
        for (element, offsets, nulls) in containers.into_iter().rev() {
            array = Arc::new(ListArray::try_new(element, offsets, array, nulls)?);
        }
        Ok(array)
    }

    // A predicate on a list cannot be evaluated against individual elements.
    fn set_eq_constant(&mut self, _value: &Scalar<ArrayRef>) {}
}
