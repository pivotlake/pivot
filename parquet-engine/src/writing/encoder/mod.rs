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

/// A leaf that gets no dictionary, cut into the pages it is encoded as. A
/// page is encoded from the leaf's values and the page's rows alone, so the
/// pages can be encoded one by one, in any order and by different workers.
pub(in crate::writing) struct LeafCutIntoPages<V> {
    leaf: Leaf<V>,
    physical_type: i32,
    statistics: Statistics,
    /// A delta form where the leaf's type has one, PLAIN where it has none.
    data_page_encoding: Encoding,
    codec: CompressionCodec,
    /// The rows and the values of each page, in the leaf's order.
    page_ranges: Vec<PageRange>,
}

impl<V: ColumnValues> LeafCutIntoPages<V> {
    pub(in crate::writing) fn count_pages(&self) -> usize {
        self.page_ranges.len()
    }

    /// Encode the page at `page` among the leaf's pages.
    pub(in crate::writing) fn encode_page(
        &self,
        page: usize,
        page_assembler: &mut PageAssembler,
    ) -> WriteResult<EncodedPage> {
        let range = self.page_ranges[page].clone();
        match self.data_page_encoding {
            Encoding::PLAIN => {
                plain::encode_data_page(&self.leaf, range, self.codec, page_assembler)
            }
            encoding => {
                delta::encode_data_page(&self.leaf, range, encoding, self.codec, page_assembler)
            }
        }
    }

    /// The encoded leaf that `data_pages` make: every page of the leaf,
    /// encoded, in the leaf's order.
    pub(in crate::writing) fn assemble_leaf(&self, data_pages: Vec<EncodedPage>) -> EncodedLeaf {
        EncodedLeaf {
            path: self.leaf.path.clone(),
            physical_type: self.physical_type,
            statistics: self.statistics.clone(),
            dictionary_page: None,
            data_page_encoding: self.data_page_encoding,
            data_pages,
            codec: self.codec,
        }
    }
}

/// What deciding how a leaf is encoded leaves to do.
pub(in crate::writing) enum StartedLeafEncoding<V> {
    /// The leaf got a dictionary, which encodes it whole.
    Encoded(EncodedLeaf),
    /// The leaf got none, and its pages are still to encode.
    CutIntoPages(LeafCutIntoPages<V>),
}

/// Encode one leaf, preferring a dictionary, then a delta form, then PLAIN.
///
/// The order follows what each one costs the reader. A dictionary is best where
/// it fits: the values are stored once and the column becomes small integers,
/// which also lets a reader prune a row group by comparing against the
/// dictionary alone. Where it does not fit, the leaf used to fall to PLAIN and
/// pay the full width per value; a delta form instead packs the differences to
/// the width they need, which is most of the size of a key column. Floats, and
/// decimals too wide to store as an integer, have no delta form and still take
/// PLAIN.
pub(in crate::writing) fn encode_leaf<V: ColumnValues>(
    leaf: Leaf<V>,
    page_assembler: &mut PageAssembler,
) -> WriteResult<EncodedLeaf> {
    match start_encoding_leaf(leaf, page_assembler)? {
        StartedLeafEncoding::Encoded(leaf) => Ok(leaf),
        StartedLeafEncoding::CutIntoPages(leaf) => {
            let data_pages = (0..leaf.count_pages())
                .map(|page| leaf.encode_page(page, page_assembler))
                .collect::<WriteResult<_>>()?;
            Ok(leaf.assemble_leaf(data_pages))
        }
    }
}

/// Decide how a leaf is encoded (see [`encode_leaf`]), and encode it if it
/// gets a dictionary: a dictionary takes the leaf's distinct values, so it
/// encodes the leaf whole. A leaf that gets none is cut into its pages, which
/// are left to encode. That is the long part for a leaf of large values, and
/// the caller may spread the pages over several workers.
pub(in crate::writing) fn start_encoding_leaf<V: ColumnValues>(
    leaf: Leaf<V>,
    page_assembler: &mut PageAssembler,
) -> WriteResult<StartedLeafEncoding<V>> {
    let physical_type = crate::arrow_to_parquet_physical(leaf.values.value_type())?;
    let codec = compression::page_codec();
    let dictionary = dictionary::try_encode(&leaf, codec, page_assembler)?;
    // A leaf's bounds are those of its distinct values, which a dictionary
    // has collected and which are far fewer than its values.
    let values_to_bound = dictionary.as_ref().map_or_else(
        || leaf.values.fragments(),
        |dictionary| std::slice::from_ref(&dictionary.distinct_values),
    );
    let statistics = leaf_statistics(&leaf, values_to_bound);
    Ok(match dictionary {
        Some(dictionary) => StartedLeafEncoding::Encoded(EncodedLeaf {
            path: leaf.path,
            physical_type,
            statistics,
            dictionary_page: Some(dictionary.dictionary_page),
            data_page_encoding: Encoding::RLE_DICTIONARY,
            data_pages: vec![dictionary.index_page],
            codec,
        }),
        None => StartedLeafEncoding::CutIntoPages(LeafCutIntoPages {
            page_ranges: pages::page_ranges(&leaf)?,
            data_page_encoding: delta::encoding_for(leaf.values.value_type())
                .unwrap_or(Encoding::PLAIN),
            leaf,
            physical_type,
            statistics,
            codec,
        }),
    })
}

/// This leaf's footer statistics: the range of the values it stores, and how many
/// of its rows store none at all.
///
/// Every leaf gets them, which is what lets a reader prune row groups by any
/// column instead of only by the sort key. The null count is recorded even for a
/// leaf with no range to give (a leaf absent on every row has no values to take
/// one from), because it prunes on its own account: a shredded path's typed leaf
/// may only be trusted when every `value` fallback beside it is all-null, and the
/// null count is how a reader establishes that.
///
/// `values_to_bound` hold every distinct value of the leaf, and the range is
/// taken from them: the leaf's own values, or its dictionary's.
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
