//! Encodes one row-group leaf at a time as Parquet pages.
//!
//! Each [`LeafChunkJob`] becomes one [`EncodedLeafChunk`]. Jobs run in
//! parallel, then the output channel routes each result to its file's assembly
//! worker.
//!
//! The [`shredder`](super::shredder) has already split every column into its
//! primitive leaves, so the encoder's input is one leaf's values in row-ordered
//! chunks. It materializes them into ring memory and encodes the result.
//!
//! Compaction uses [`ordered`] to index fragments in merge order. Both
//! writers prefer a dictionary, then delta where supported, then PLAIN.

pub(crate) mod delta;
mod dictionary;
mod ordered;
mod pages;
mod plain;
mod rle;

mod values;
use crate::thrift::general::CompressionCodec;
use crate::types::table::scalar_lt;
use arrow_array::{ArrayRef, Scalar};
pub(super) use ordered::{FragmentOrder, MergedValues, SourceRun, merge_leaf, order_fragment_rows};
pub(super) use pages::PageAssembler;
use pages::PageRange;
pub(super) use values::ColumnValues;

use crate::thrift::footer::Statistics;
use crate::thrift::general::Encoding;
use dispatch::memory::SlabAllocator;
use dispatch::{DefaultUnaryFactory, Sender, Unary, UnaryResult};

use super::compression;
use super::error::{WriteError, WriteResult};
use super::leaves::{DefLevels, Leaf};
use super::stats;
use super::types::{EncodedLeaf, EncodedLeafChunk, EncodedPage, LeafChunkJob};
use dispatch::arrays::concat_chunks;

pub(super) type LeafEncoderFactory = DefaultUnaryFactory<LeafEncoder>;

pub(super) fn factories(worker_count: usize) -> Vec<LeafEncoderFactory> {
    DefaultUnaryFactory::create_for_workers(worker_count)
}

#[derive(Default)]
pub(super) struct LeafEncoder {
    /// Initialized on first use so an inactive encoder holds no ring buffer.
    allocator: Option<SlabAllocator>,
    page_assembler: Option<PageAssembler>,
}

impl Unary<LeafChunkJob, EncodedLeafChunk> for LeafEncoder {
    fn consume(
        &mut self,
        job: LeafChunkJob,
        sender: &mut dyn Sender<EncodedLeafChunk>,
        _io: &mut dispatch::OperatorIO,
    ) -> UnaryResult<()> {
        let allocator = self
            .allocator
            .get_or_insert_with(|| SlabAllocator::new(false));
        let values = concat_chunks(allocator, &job.value_chunks).map_err(WriteError::from)?;
        let leaf = Leaf {
            path: job.path,
            values,
            def_levels: job
                .def_levels
                .map(|levels| DefLevels::PerRow(levels.into())),
            max_def_level: job.max_def_level,
        };
        let page_assembler = self.page_assembler.get_or_insert_with(PageAssembler::new);
        let encoded = encode_leaf(leaf, page_assembler)?;
        sender.send(EncodedLeafChunk {
            context: job.context,
            leaf_index: job.leaf_index,
            leaf: encoded,
        })?;
        Ok(())
    }
}

/// Release the original fragments as soon as a dictionary replaces them.
/// Only the definition levels and dictionary IDs are needed for the index page.
enum Pages<V> {
    Dictionary {
        entries: dictionary::DistinctValues,
        rows: usize,
        levels: Option<DefLevels>,
        max_def_level: i16,
    },
    Data {
        leaf: Leaf<V>,
        ranges: Vec<PageRange>,
        encoding: Encoding,
    },
}

/// Shared input for workers encoding different pages of one leaf.
pub(super) struct LeafPlan<V> {
    pages: Pages<V>,
    codec: CompressionCodec,
}

impl<V: ColumnValues> LeafPlan<V> {
    /// Return the page inputs and the footer fields that describe those pages.
    pub(super) fn new(mut leaf: Leaf<V>) -> WriteResult<(Self, EncodedLeaf)> {
        let physical_type = crate::arrow_to_parquet_physical(leaf.values.value_type())?;
        let path = std::mem::take(&mut leaf.path);
        let codec = compression::page_codec();
        let dictionary = dictionary::collect_distinct_values(&leaf.values)?;
        let (pages, data_page_encoding, statistics) = if let Some(entries) = dictionary {
            // Distinct values give the same bounds without scanning repeated rows.
            let statistics = leaf_statistics(&leaf, std::slice::from_ref(&entries.values));
            let pages = Pages::Dictionary {
                entries,
                rows: leaf.rows(),
                levels: leaf.def_levels,
                max_def_level: leaf.max_def_level,
            };
            (pages, Encoding::RLE_DICTIONARY, statistics)
        } else {
            let encoding = delta::encoding_for(leaf.values.value_type()).unwrap_or(Encoding::PLAIN);
            let statistics = leaf_statistics(&leaf, leaf.values.fragments());
            let ranges = pages::page_ranges(&leaf)?;
            (
                Pages::Data {
                    leaf,
                    ranges,
                    encoding,
                },
                encoding,
                statistics,
            )
        };
        let metadata = EncodedLeaf {
            path,
            physical_type,
            statistics,
            data_page_encoding,
            dictionary_page: None,
            data_pages: Vec::new(),
            codec,
        };
        Ok((Self { pages, codec }, metadata))
    }

    pub(super) fn count_pages(&self) -> usize {
        match &self.pages {
            Pages::Dictionary { .. } => 2, // distinct values, then row indices
            Pages::Data { ranges, .. } => ranges.len(),
        }
    }

    pub(super) fn encode_page(
        &self,
        page_index: usize,
        assembler: &mut PageAssembler,
    ) -> WriteResult<EncodedPage> {
        match &self.pages {
            Pages::Dictionary { entries, .. } if page_index == 0 => {
                entries.encode_values(self.codec, assembler)
            }
            Pages::Dictionary {
                entries,
                rows,
                levels,
                max_def_level,
            } => entries.encode_indices(
                *rows,
                levels.as_ref(),
                *max_def_level,
                self.codec,
                assembler,
            ),
            Pages::Data {
                leaf,
                ranges,
                encoding,
            } => {
                let range = ranges[page_index].clone();
                match *encoding {
                    Encoding::PLAIN => plain::encode_data_page(leaf, range, self.codec, assembler),
                    encoding => {
                        delta::encode_data_page(leaf, range, encoding, self.codec, assembler)
                    }
                }
            }
        }
    }
}

/// Encode a leaf sequentially for a regular write. Compaction distributes
/// the same page plan across workers.
pub(in crate::writing) fn encode_leaf<V: ColumnValues>(
    leaf: Leaf<V>,
    page_assembler: &mut PageAssembler,
) -> WriteResult<EncodedLeaf> {
    let (plan, metadata) = LeafPlan::new(leaf)?;
    let pages = (0..plan.count_pages())
        .map(|index| plan.encode_page(index, page_assembler))
        .collect::<WriteResult<Vec<_>>>()?;
    Ok(metadata.with_pages(pages))
}

/// Compute bounds from the original values or their dictionary. An all-null
/// leaf still needs a null count so readers can skip empty variant fallbacks.
fn leaf_statistics(leaf: &Leaf<impl ColumnValues>, values_to_bound: &[ArrayRef]) -> Statistics {
    let (min_value, max_value) = match fragment_bounds(values_to_bound) {
        Some((min, max)) => (stats::stat_bytes(&min), stats::stat_bytes(&max)),
        None => (None, None),
    };
    Statistics {
        // The deprecated pair, superseded by `min_value`/`max_value`.
        min: None,
        max: None,
        // Absent rows: the leaf spans every row, but stores only the present.
        null_count: Some((leaf.rows() - leaf.values.value_count()) as i64),
        distinct_count: None,
        // The bounds are recorded whole, never truncated.
        is_max_value_exact: max_value.as_ref().map(|_| true),
        is_min_value_exact: min_value.as_ref().map(|_| true),
        min_value,
        max_value,
        // A dictionary loses multiplicity. Count every NaN in the original fragments.
        nan_count: leaf.values.fragments().iter().map(stats::count_nans).sum(),
    }
}

// The order cannot change the bounds. Skip empty fragments but omit both
// bounds if any present fragment (e.g. a binary variant) lacks comparable ones.
fn fragment_bounds(fragments: &[ArrayRef]) -> Option<(ArrayRef, ArrayRef)> {
    let mut present = fragments.iter().filter(|values| !values.is_empty());
    let (min, max) = stats::column_min_max(present.next()?)?;
    let (mut min, mut max) = (Scalar::new(min), Scalar::new(max));
    for values in present {
        let (lower, upper) = stats::column_min_max(values)?;
        let (lower, upper) = (Scalar::new(lower), Scalar::new(upper));
        if scalar_lt(&lower, &min) {
            min = lower;
        }
        if scalar_lt(&max, &upper) {
            max = upper;
        }
    }
    Some((min.into_inner(), max.into_inner()))
}
