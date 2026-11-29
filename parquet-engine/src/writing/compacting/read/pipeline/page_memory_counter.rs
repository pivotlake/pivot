//! Makes the memory budget count each decompressed page for exactly as long
//! as something holds its bytes.
//!
//! A decompressed page is passed on as shared byte buffers. A fixed-width
//! column's decoder copies the values out and lets the page go. A string
//! column's decoder builds arrays that point into the page, so the page
//! lives as long as the last decoded batch that points into it, wherever
//! that batch was sent. Nobody can tell from the outside which it is.
//!
//! So the [`PageMemoryCounter`] puts the count inside the bytes themselves:
//! it wraps each buffer of a page with a pin of the block of the pool the
//! buffer lies in (see [`BlockPin`]). The pin is dropped when the last
//! reference to the buffer is, and the block is counted as held, whole,
//! for as long as any buffer of any page pins it.

use std::sync::Arc;

use bytes::Bytes;
use dispatch::UnaryResult;
use dispatch::memory::BlockPin;
use dispatch::{BuildContext, Built, BuiltUnary, OperatorIO, Sender, Unary, UnaryFactory};

use crate::DecompressedPage;
use crate::types::page::{DataPage, DecompressedPageType};
use crate::writing::compacting::memory_budget::MemoryBudget;

/// One buffer of a decompressed page, with the pin that counts its block.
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

/// Wraps the bytes of every decompressed page it passes on so that the
/// memory budget counts them until nothing holds them. It neither reads
/// nor changes the bytes.
pub(crate) struct PageMemoryCounter {
    memory_budget: Arc<MemoryBudget>,
}

impl PageMemoryCounter {
    /// One counter per worker.
    pub(crate) fn create_for_workers(
        memory_budget: &Arc<MemoryBudget>,
        worker_count: usize,
    ) -> Vec<Self> {
        (0..worker_count)
            .map(|_| Self {
                memory_budget: memory_budget.clone(),
            })
            .collect()
    }

    /// Wrap each of `buffers`, the bytes of one page, with a pin of the
    /// block it lies in. The `DecompressGate` counted the page's
    /// decompressed size as held when it let the page through. That count
    /// is given back here: from now on the blocks are counted.
    fn count_page_buffers(&self, buffers: &mut [Bytes]) {
        for buffer in buffers.iter_mut().filter(|buffer| !buffer.is_empty()) {
            let pin = self.memory_budget.pin_block_of(buffer);
            self.memory_budget.subtract(buffer.len());
            *buffer = CountedPageBytes::wrap(std::mem::take(buffer), pin);
        }
    }
}

impl UnaryFactory<DecompressedPage, DecompressedPage> for PageMemoryCounter {
    type Unary = Self;

    fn build_unary(self, _context: &mut BuildContext) -> BuiltUnary<Self> {
        Built::new(self)
    }
}

impl Unary<DecompressedPage, DecompressedPage> for PageMemoryCounter {
    fn consume(
        &mut self,
        mut page: DecompressedPage,
        sender: &mut dyn Sender<DecompressedPage>,
        _io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        match &mut page.data {
            DecompressedPageType::Dict { data, .. }
            | DecompressedPageType::Data(DataPage { data, .. }) => self.count_page_buffers(data),
            DecompressedPageType::SkippedData { .. } => {}
        }
        sender.send(page)?;
        Ok(())
    }
}
