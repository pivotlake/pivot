//! The dictionary encode path: a PLAIN dictionary page of the distinct values
//! plus one data page of RLE/bit-packed indices into it.
//!
//! Stop collecting entries when the dictionary would be too large or
//! too many rows have distinct values. Either case favors direct encoding.

mod distinct;

use crate::thrift::general::{CompressionCodec, Encoding};
use arrow_array::{Array, ArrayRef};

use super::super::error::WriteResult;
use super::super::leaves::DefLevels;
use super::super::types::EncodedPage;
use super::pages::{self, PageAssembler, PageKind};
use super::{plain, rle};
pub(super) use distinct::collect_distinct_values;

/// Fall back once the distinct values reach this PLAIN-encoded size — arrow's
/// default `dictionary_page_size_limit`.
const DICTIONARY_PAGE_SIZE_LIMIT: usize = 1024 * 1024;

/// Fall back once the distinct values reach this share of the leaf's rows, one
/// in five, which is what DuckDB's writer uses.
const MAX_DISTINCT_SHARE: usize = 5;

pub(super) struct DistinctValues {
    /// Unique values in order of first occurrence.
    pub(super) values: ArrayRef,
    /// The positions in `values` of the lowest and the highest of them, for
    /// strings, which order as their bytes do.
    bounds: Option<(u32, u32)>,
    /// Runs of dictionary IDs for non-null rows in output order.
    index_runs: Vec<rle::IndexRun>,
}

impl DistinctValues {
    /// Values that include the leaf's lowest and its highest: those two
    /// where collecting the distinct values found them, otherwise all of
    /// them.
    pub(super) fn list_values_to_bound(&self) -> Vec<ArrayRef> {
        match self.bounds {
            Some((lowest, highest)) => vec![
                self.values.slice(lowest as usize, 1),
                self.values.slice(highest as usize, 1),
            ],
            None => vec![self.values.clone()],
        }
    }

    pub(super) fn encode_values(
        &self,
        codec: CompressionCodec,
        assembler: &mut PageAssembler,
    ) -> WriteResult<EncodedPage> {
        let mut body = Vec::new();
        plain::encode_into(self.values.as_ref(), &mut body)?;
        assembler.assemble_page(
            0,
            body,
            PageKind::Dictionary {
                num_values: self.values.len(),
            },
            codec,
        )
    }

    /// Definition levels cover every row. Only non-null rows have dictionary IDs.
    pub(super) fn encode_indices(
        &self,
        num_rows: usize,
        levels: Option<&DefLevels>,
        max_def_level: i16,
        codec: CompressionCodec,
        assembler: &mut PageAssembler,
    ) -> WriteResult<EncodedPage> {
        let mut body = pages::start_data_page_body(levels, 0..num_rows, max_def_level);
        let bit_width = rle::bit_width(self.values.len().saturating_sub(1));
        body.push(bit_width);
        body.extend_from_slice(&rle::encode_index_runs(&self.index_runs, bit_width));
        assembler.assemble_page(
            num_rows as i64,
            body,
            PageKind::Data {
                num_values: num_rows,
                encoding: Encoding::RLE_DICTIONARY,
            },
            codec,
        )
    }
}
