//! Which codec page bodies are compressed with, and compressing them.

use std::sync::OnceLock;

use crate::thrift::general::CompressionCodec;

use super::error::WriteResult;

/// The codec every written page takes (`PIVOT_PAGE_CODEC`: `snappy`, `lz4` or
/// `zstd`, default `snappy`). An unrecognized value panics rather than
/// silently writing snappy.
pub(super) fn page_codec() -> CompressionCodec {
    static CODEC: OnceLock<CompressionCodec> = OnceLock::new();
    *CODEC.get_or_init(|| match std::env::var("PIVOT_PAGE_CODEC") {
        Err(std::env::VarError::NotPresent) => CompressionCodec::SNAPPY,
        Ok(value) => match value.as_str() {
            "snappy" => CompressionCodec::SNAPPY,
            "lz4" => CompressionCodec::LZ4_RAW,
            "zstd" => CompressionCodec::ZSTD,
            other => panic!("PIVOT_PAGE_CODEC must be snappy, lz4 or zstd, got {other:?}"),
        },
        Err(err) => panic!("PIVOT_PAGE_CODEC: {err}"),
    })
}

/// The level passed to the zstd encoder (`PIVOT_ZSTD_LEVEL`, default the
/// library's own default, 3).
fn zstd_level() -> i32 {
    static LEVEL: OnceLock<i32> = OnceLock::new();
    *LEVEL.get_or_init(|| {
        dispatch::env::get_env_var_with_default("PIVOT_ZSTD_LEVEL", zstd::DEFAULT_COMPRESSION_LEVEL)
    })
}

/// The most bytes a page body of `raw_len` bytes can compress to, which is
/// what [`PageCompressor::compress`] needs room for.
pub(super) fn get_most_compressed_len(codec: CompressionCodec, raw_len: usize) -> usize {
    match codec {
        CompressionCodec::SNAPPY => snap::raw::max_compress_len(raw_len),
        CompressionCodec::LZ4_RAW => lz4_flex::block::get_maximum_output_size(raw_len),
        CompressionCodec::ZSTD => zstd::zstd_safe::compress_bound(raw_len),
        other => panic!("the writer has no encoder for {other}"),
    }
}

/// Compresses page bodies, one after another.
pub(super) struct PageCompressor {
    /// Kept from page to page with the table it looks repeated bytes up in.
    snappy: snap::raw::Encoder,
}

impl PageCompressor {
    pub(super) fn new() -> Self {
        Self {
            snappy: snap::raw::Encoder::new(),
        }
    }

    /// Compress one page body into the front of `compressed` and return how
    /// many bytes that took. `compressed` must have room for
    /// [`get_most_compressed_len`] of them. LZ4 is the raw block format, one
    /// block per page; zstd is one frame per page. Only reachable with a
    /// codec [`page_codec`] hands out.
    pub(super) fn compress(
        &mut self,
        codec: CompressionCodec,
        raw: &[u8],
        compressed: &mut [u8],
    ) -> WriteResult<usize> {
        Ok(match codec {
            CompressionCodec::SNAPPY => self.snappy.compress(raw, compressed)?,
            CompressionCodec::LZ4_RAW => lz4_flex::block::compress_into(raw, compressed)
                .expect("the output has room for the most lz4 can produce"),
            CompressionCodec::ZSTD => {
                zstd::bulk::compress_to_buffer(raw, compressed, zstd_level())?
            }
            other => panic!("the writer has no encoder for {other}"),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The knob is read once per process, and a plain `cargo test` starts
    /// without it, so this pins the default; a run that sets the knob skips
    /// the assertion rather than restating the parser.
    #[test]
    fn page_codec_defaults_to_snappy() {
        if std::env::var_os("PIVOT_PAGE_CODEC").is_some() {
            return;
        }

        assert_eq!(page_codec(), CompressionCodec::SNAPPY);
    }

    /// Each codec's output is what its own decoder reads back, which is what
    /// the reader will be handed.
    #[test]
    fn each_codec_round_trips_a_page() {
        let raw: Vec<u8> = (0..4096).map(|i| (i % 251) as u8).collect();

        for codec in [
            CompressionCodec::SNAPPY,
            CompressionCodec::LZ4_RAW,
            CompressionCodec::ZSTD,
        ] {
            let mut compressed = vec![0; get_most_compressed_len(codec, raw.len())];
            let compressed_len = PageCompressor::new()
                .compress(codec, &raw, &mut compressed)
                .unwrap();
            compressed.truncate(compressed_len);

            let read = match codec {
                CompressionCodec::SNAPPY => snap::raw::Decoder::new().decompress_vec(&compressed),
                CompressionCodec::LZ4_RAW => lz4_flex::block::decompress(&compressed, raw.len())
                    .map_err(|_| snap::Error::Header),
                CompressionCodec::ZSTD => {
                    zstd::bulk::decompress(&compressed, raw.len()).map_err(|_| snap::Error::Header)
                }
                other => panic!("untested codec {other}"),
            };
            assert_eq!(read.unwrap(), raw, "{codec}");
        }
    }
}
