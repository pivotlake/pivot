//! The deleted-rows family: the rows a table format deleted from a data
//! file, as a scan gathered them ([`DeletedRows`]).
//!
//! A table format stores the rows it deleted from a data file in objects of
//! its own, and a scan gathers them into one bit per row of the data file.
//! The cached form is those bits, whole 64-bit words in the machine's byte
//! order, which may be split across slots. Beside them the cache keeps the
//! objects they were gathered from and how many rows they delete, so a count
//! of the file's rows needs none of the bits.
//!
//! An entry is derived from the objects of deletes and not from the bytes of
//! the data file, so it is no other form of what the pages family holds: the
//! cache is a family of its own.

use crate::memory::cache::cached::Cached;
use crate::memory::cache::ring_cache::SourceRange;
use crate::memory::slab::FrozenSlab;
use std::sync::Arc;

/// The rows deleted from a data file, pinned for as long as this is held.
pub struct DeletedRows {
    /// The bits, one per row of the data file, in order.
    pub words: Vec<FrozenSlab>,
    pub meta: DeletedRowsMeta,
}

/// What the cache keeps beside the bits of a file's deleted rows.
#[derive(Clone)]
pub struct DeletedRowsMeta {
    /// The objects the rows were gathered from, every one of them.
    pub sources: Arc<[SourceRange]>,
    /// How many of the file's rows are deleted.
    pub deleted_row_count: u64,
}

impl Cached for DeletedRows {
    type Meta = DeletedRowsMeta;

    fn from_slabs(meta: &Self::Meta, slabs: Vec<FrozenSlab>) -> Self {
        Self {
            words: slabs,
            meta: meta.clone(),
        }
    }
}
