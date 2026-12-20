//! The dictionary encode path: a PLAIN dictionary page of the distinct values
//! plus one data page of RLE/bit-packed indices into it.
//!
//! A dictionary pays while a column repeats itself: the values are stored once
//! and each row becomes a small integer. It stops paying as the column
//! approaches distinct, where the dictionary holds nearly every value anyway and
//! the indices are pure addition, and the leaf is better served by an encoding
//! that packs the values themselves.
//!
//! Which is why the test is on the count of distinct values rather than on their
//! size: a key column is close to fully distinct at any width, so a byte
//! threshold only catches it once the dictionary is enormous, while
//! [`MAX_DISTINCT_SHARE`] catches it immediately. The size limit stays as a
//! second guard for a column of few but very large values.

mod distinct;

use crate::thrift::general::{CompressionCodec, Encoding};
use arrow_array::{Array, ArrayRef};

use super::super::error::WriteResult;
use super::super::leaves::Leaf;
use super::super::types::EncodedPage;
use super::pages::{self, PageAssembler, PageKind};
use super::{ColumnValues, plain, rle};
use distinct::collect_distinct_values;

/// Fall back once the distinct values reach this PLAIN-encoded size — arrow's
/// default `dictionary_page_size_limit`.
const DICTIONARY_PAGE_SIZE_LIMIT: usize = 1024 * 1024;

/// Fall back once the distinct values reach this share of the leaf's rows, one
/// in five, which is what DuckDB's writer uses.
const MAX_DISTINCT_SHARE: usize = 5;

/// A leaf encoded with a dictionary.
pub(super) struct DictionaryEncodedLeaf {
    /// The distinct values, PLAIN-encoded.
    pub(super) dictionary_page: EncodedPage,
    /// Each row's value as its place among the distinct values.
    pub(super) index_page: EncodedPage,
    /// Values that include the leaf's lowest and its highest: those two
    /// where collecting the distinct values found them, otherwise all the
    /// distinct values.
    pub(super) values_to_bound: Vec<ArrayRef>,
}

/// Dictionary-encode a leaf if it pays: collect its distinct values, and
/// while they stay under both [`MAX_DISTINCT_SHARE`] of the rows and
/// [`DICTIONARY_PAGE_SIZE_LIMIT`], return the PLAIN dictionary page and the
/// RLE-encoded index page. `None` means the leaf is better encoded another way
/// — too many distinct values, too large a dictionary, or a type with no
/// dictionary form.
pub(super) fn try_encode(
    leaf: &Leaf<impl ColumnValues>,
    codec: CompressionCodec,
    page_assembler: &mut PageAssembler,
) -> WriteResult<Option<DictionaryEncodedLeaf>> {
    let Some(collected) = collect_distinct_values(&leaf.values)? else {
        return Ok(None);
    };
    let distinct = &collected.values;
    let index_runs = &collected.index_runs;
    // The PLAIN-encoded distinct values are the dictionary page body.
    let mut dict_raw = Vec::new();
    plain::encode_into(distinct.as_ref(), &mut dict_raw)?;

    let dictionary_page = dictionary_page(dict_raw, distinct.len(), codec, page_assembler)?;
    let index_page = index_page(
        leaf,
        index_runs,
        index_bit_width(distinct.len()),
        codec,
        page_assembler,
    )?;
    let values_to_bound = match collected.bounds {
        Some((lowest, highest)) => vec![
            distinct.slice(lowest as usize, 1),
            distinct.slice(highest as usize, 1),
        ],
        None => vec![collected.values],
    };
    Ok(Some(DictionaryEncodedLeaf {
        dictionary_page,
        index_page,
        values_to_bound,
    }))
}

/// Bits to encode an index into a dictionary of `len` entries — the width of its
/// largest index.
fn index_bit_width(len: usize) -> u8 {
    rle::bit_width(len.saturating_sub(1))
}

/// Encode the dictionary page: the distinct values, already PLAIN-encoded into
/// `raw`. A dictionary page has no rows of its own.
fn dictionary_page(
    raw: Vec<u8>,
    num_values: usize,
    codec: CompressionCodec,
    page_assembler: &mut PageAssembler,
) -> WriteResult<EncodedPage> {
    page_assembler.assemble_page(0, raw, PageKind::Dictionary { num_values }, codec)
}

/// Encode the index data page: the leaf's definition levels, then a one-byte
/// index bit-width followed by the RLE/bit-packed indices. One page covers the
/// whole leaf, so it carries every row's level; the indices cover only the rows
/// that store a value.
fn index_page(
    leaf: &Leaf<impl ColumnValues>,
    index_runs: &[rle::IndexRun],
    bit_width: u8,
    codec: CompressionCodec,
    page_assembler: &mut PageAssembler,
) -> WriteResult<EncodedPage> {
    let num_rows = leaf.rows();
    let mut body =
        pages::start_data_page_body(leaf.def_levels.as_ref(), 0..num_rows, leaf.max_def_level);
    body.push(bit_width);
    body.extend_from_slice(&rle::encode_index_runs(index_runs, bit_width));

    page_assembler.assemble_page(
        num_rows as i64,
        body,
        PageKind::Data {
            num_values: num_rows,
            encoding: Encoding::RLE_DICTIONARY,
        },
        codec,
    )
}
