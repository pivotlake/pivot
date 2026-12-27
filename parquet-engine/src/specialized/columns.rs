//! Readers over one column chunk's pages, a batch of rows at a time, and its
//! dictionary page.

use super::Error;
use super::bits::Unpacked;
use super::delta::DeltaDecoder;
use super::hybrid::HybridDecoder;
use super::scan::ColumnChunkPages;
use crate::thrift::general::Encoding;
use crate::types::page::DataPage;

/// The dictionary indices of a dictionary-encoded column chunk.
pub struct IndexReader<'a> {
    chunk: &'a ColumnChunkPages,
    pages: std::slice::Iter<'a, DataPage>,
    decoder: Option<HybridDecoder>,
    left_in_page: usize,
}

impl<'a> IndexReader<'a> {
    /// Fails for a chunk with a page that is not dictionary encoded, or whose
    /// indices are wider than `max_width` bits. Every index read is below
    /// `1 << max_width`.
    pub fn new(chunk: &'a ColumnChunkPages, max_width: u32) -> Result<Self, Error> {
        for page in &chunk.pages {
            if !matches!(
                page.header.encoding,
                Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
            ) {
                return Err(Error::Unsupported(format!(
                    "expected dictionary-encoded pages, found {}",
                    page.header.encoding
                )));
            }
            let width = chunk
                .slice_page_values(page)
                .first()
                .copied()
                .ok_or_else(|| Error::Unsupported("an empty dictionary-encoded page".into()))?;
            if u32::from(width) > max_width {
                return Err(Error::Unsupported(format!(
                    "indices {width} bits wide where at most {max_width} were expected"
                )));
            }
        }
        Ok(Self {
            chunk,
            pages: chunk.pages.iter(),
            decoder: None,
            left_in_page: 0,
        })
    }

    /// Decodes the next `out.len()` indices. The chunk must hold them.
    #[inline]
    pub fn read<T: Unpacked>(&mut self, out: &mut [T]) {
        let mut filled = 0;
        while filled < out.len() {
            if self.left_in_page == 0 {
                let page = self
                    .pages
                    .next()
                    .expect("the chunk holds the rows asked for");
                self.left_in_page = page.header.num_values as usize;
                self.decoder = Some(HybridDecoder::new(self.chunk.slice_page_values(page)));
                continue;
            }
            let count = (out.len() - filled).min(self.left_in_page);
            self.decoder
                .as_mut()
                .expect("a page is open")
                .read(&mut out[filled..filled + count]);
            self.left_in_page -= count;
            filled += count;
        }
        // The caller's next batch is most likely this size again.
        if let Some(decoder) = &self.decoder {
            decoder.prefetch_next(out.len().min(self.left_in_page));
        }
    }
}

/// The values of a `DELTA_BINARY_PACKED` 64-bit integer column chunk.
pub struct DeltaReader<'a> {
    chunk: &'a ColumnChunkPages,
    pages: std::slice::Iter<'a, DataPage>,
    decoder: Option<DeltaDecoder>,
    left_in_page: usize,
}

impl<'a> DeltaReader<'a> {
    /// Fails for a chunk with a page in another encoding.
    pub fn new(chunk: &'a ColumnChunkPages) -> Result<Self, Error> {
        for page in &chunk.pages {
            if page.header.encoding != Encoding::DELTA_BINARY_PACKED {
                return Err(Error::Unsupported(format!(
                    "expected delta-packed pages, found {}",
                    page.header.encoding
                )));
            }
        }
        Ok(Self {
            chunk,
            pages: chunk.pages.iter(),
            decoder: None,
            left_in_page: 0,
        })
    }

    /// Decodes the next `out.len()` values. The chunk must hold them.
    #[inline]
    pub fn read(&mut self, out: &mut [i64]) {
        let mut filled = 0;
        while filled < out.len() {
            if self.left_in_page == 0 {
                let page = self
                    .pages
                    .next()
                    .expect("the chunk holds the rows asked for");
                self.left_in_page = page.header.num_values as usize;
                self.decoder = Some(DeltaDecoder::new(self.chunk.slice_page_values(page)));
                continue;
            }
            let count = (out.len() - filled).min(self.left_in_page);
            self.decoder
                .as_mut()
                .expect("a page is open")
                .read(&mut out[filled..filled + count]);
            self.left_in_page -= count;
            filled += count;
        }
        // The caller's next batch is most likely this size again.
        if let Some(decoder) = &self.decoder {
            decoder.prefetch_next(out.len().min(self.left_in_page));
        }
    }

    /// Decodes the next `out.len()` values of a chunk whose values all lie in
    /// `0..=u32::MAX`. The chunk must hold them.
    #[inline]
    pub fn read_u32(&mut self, out: &mut [u32]) {
        let mut filled = 0;
        while filled < out.len() {
            if self.left_in_page == 0 {
                let page = self
                    .pages
                    .next()
                    .expect("the chunk holds the rows asked for");
                self.left_in_page = page.header.num_values as usize;
                self.decoder = Some(DeltaDecoder::new(self.chunk.slice_page_values(page)));
                continue;
            }
            let count = (out.len() - filled).min(self.left_in_page);
            self.decoder
                .as_mut()
                .expect("a page is open")
                .read_u32(&mut out[filled..filled + count]);
            self.left_in_page -= count;
            filled += count;
        }
        // The caller's next batch is most likely this size again.
        if let Some(decoder) = &self.decoder {
            decoder.prefetch_next(out.len().min(self.left_in_page));
        }
    }
}

impl ColumnChunkPages {
    fn dictionary_bytes(&self) -> Result<(usize, &[u8]), Error> {
        let (entries, bytes) = self
            .dictionary
            .as_ref()
            .ok_or_else(|| Error::Unsupported("the chunk has no dictionary page".into()))?;
        Ok((*entries, bytes))
    }

    /// The entries of a dictionary of 64-bit integers.
    pub fn read_i64_dictionary(&self) -> Result<Vec<i64>, Error> {
        let (entries, bytes) = self.dictionary_bytes()?;
        if bytes.len() != entries * 8 {
            return Err(Error::Unsupported(
                "the dictionary is not plain 64-bit integers".into(),
            ));
        }
        Ok(bytes
            .chunks_exact(8)
            .map(|entry| i64::from_le_bytes(entry.try_into().unwrap()))
            .collect())
    }

    /// The entries of a dictionary of 32-bit integers.
    pub fn read_i32_dictionary(&self) -> Result<Vec<i32>, Error> {
        let (entries, bytes) = self.dictionary_bytes()?;
        if bytes.len() != entries * 4 {
            return Err(Error::Unsupported(
                "the dictionary is not plain 32-bit integers".into(),
            ));
        }
        Ok(bytes
            .chunks_exact(4)
            .map(|entry| i32::from_le_bytes(entry.try_into().unwrap()))
            .collect())
    }

    /// The entries of a dictionary of byte arrays.
    pub fn read_byte_array_dictionary(&self) -> Result<Vec<&[u8]>, Error> {
        let (entries, bytes) = self.dictionary_bytes()?;
        let mut values = Vec::with_capacity(entries);
        let mut position = 0;
        for _ in 0..entries {
            let malformed = || Error::Unsupported("the dictionary is not plain byte arrays".into());
            let length_bytes = bytes.get(position..position + 4).ok_or_else(malformed)?;
            let length = u32::from_le_bytes(length_bytes.try_into().unwrap()) as usize;
            position += 4;
            values.push(
                bytes
                    .get(position..position + length)
                    .ok_or_else(malformed)?,
            );
            position += length;
        }
        Ok(values)
    }
}
