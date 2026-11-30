//! The operators a compaction's read adds between the operators a scan
//! fetches, decompresses and decodes with: the gate that lets a read's
//! compressed pages on as the compacter releases the rows, the cutter that
//! cuts its decompressed pages once the memory budget has room for them,
//! what those and the compacter share, and the bytes that make the budget
//! count a decompressed page while something holds it.
//!
//! Neither the gate nor the cutter holds the pages that wait for their
//! rows. Each keeps where such a page lies in its file and lets go of its
//! bytes, which the compressed and the decompressed cache keep for as long
//! as nothing else needs their memory. A page whose bytes are gone when
//! its rows are released is read again.

pub(crate) mod counted_page_bytes;
pub(crate) mod decompress_gate;
pub(crate) mod gated_reads;
pub(crate) mod released_rows_cutter;
