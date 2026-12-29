//! Sales of one store on their way to the worker that sums up the sales of that store. Each
//! sale is the slot of its item and its price, and the chunk says which of the two scans of
//! the plan it is from.

use super::price_sums::{PriceEntry, is_entry_of};
use dispatch::WorkerIdOutput;
use sql_semantics::pipeline::channels;
use sql_semantics::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

/// Whether each entry stands for the row at its place, which is a sale of the store.
pub open spec fn are_entries_of(entries: Seq<PriceEntry>, rows: Seq<Row>, store: int) -> bool {
    &&& rows.len() == entries.len()
    &&& forall|j: int| 0 <= j < rows.len() ==> is_entry_of(#[trigger] entries[j], rows[j], store)
}

/// Sales of one store from one of the two scans.
pub struct PriceChunk {
    /// The worker that sums up the sales of the store.
    pub owner: usize,
    /// Whether the sales are from the scan that the averages are computed of. The others are
    /// from the scan that the revenues are compared of.
    pub is_for_averages: bool,
    /// The key of the store.
    pub store: i32,
    pub entries: Vec<PriceEntry>,
    /// The sales as the plan has them.
    pub rows: Ghost<Seq<Row>>,
}

impl channels::WorkerIdOutputSpecImpl for PriceChunk {
    open spec fn worker(&self) -> int {
        self.owner as int
    }
}

impl WorkerIdOutput for PriceChunk {
    fn worker_id(&self) -> usize {
        self.owner
    }
}

impl PriceChunk {
    /// Whether the chunk has sales of its store, and is for the worker that the key of the
    /// store gives.
    pub open spec fn is_right(&self, worker_count: int) -> bool {
        &&& 0 <= self.store
        &&& 0 <= self.owner < worker_count
        &&& self.store as int % worker_count == self.owner
        &&& are_entries_of(self.entries@, self.rows@, self.store as int)
    }
}

/// The sales of a chunk.
pub open spec fn rows_in_chunk() -> spec_fn(PriceChunk) -> Rows {
    |chunk: PriceChunk| chunk.rows@.to_multiset()
}

/// The sales of a chunk if it is from this scan, and otherwise nothing.
pub open spec fn rows_if_kind(chunk: PriceChunk, is_for_averages: bool) -> Rows {
    if chunk.is_for_averages == is_for_averages {
        chunk.rows@.to_multiset()
    } else {
        Multiset::empty()
    }
}

pub open spec fn rows_of_kind(is_for_averages: bool) -> spec_fn(PriceChunk) -> Rows {
    |chunk: PriceChunk| rows_if_kind(chunk, is_for_averages)
}

} // verus!
