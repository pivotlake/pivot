//! The bytes of a decompressed page that the memory budget counts for
//! exactly as long as something holds them.
//!
//! A decompressed page is passed on as shared byte buffers. A fixed-width
//! column's decoder copies the values out and lets the page go. A string
//! column's decoder builds arrays that point into the page, so the page
//! lives as long as the last decoded batch that points into it, wherever
//! that batch was sent. Nobody can tell from the outside which it is.
//!
//! So the count is put inside the bytes themselves: the
//! [`ReleasedRowsCutter`](super::released_rows_cutter::ReleasedRowsCutter)
//! wraps each buffer of a page it cuts rows of with a pin of the block of
//! the pool the buffer lies in (see [`BlockPin`]). The pin is dropped when
//! the last reference to the buffer is, and the block is counted as held,
//! whole, for as long as any buffer of any page pins it.
//!
//! The [`DecompressGate`](super::decompress_gate::DecompressGate) does the
//! same with the compressed bytes of a page it passes on, which hold their
//! blocks until the page is decompressed.

use bytes::Bytes;
use dispatch::memory::BlockPin;

/// One buffer of a page, with the pin that counts its block.
pub(crate) struct CountedPageBytes {
    bytes: Bytes,
    _pin: BlockPin,
}

impl CountedPageBytes {
    /// `bytes` as bytes that hold `pin`, the pin of the block they lie in,
    /// until the last reference to them is dropped.
    pub(crate) fn wrap(bytes: Bytes, pin: BlockPin) -> Bytes {
        Bytes::from_owner(Self { bytes, _pin: pin })
    }
}

impl AsRef<[u8]> for CountedPageBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
