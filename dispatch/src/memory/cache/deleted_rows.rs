//! The deleted-rows family: the rows a table format deleted from a data
//! file, as a scan gathered them ([`DeletedRows`]).
//!
//! A table format stores the rows it deleted from a data file in objects of
//! its own, and a scan gathers them. The cached form is the bytes whoever
//! keeps the rows writes them as, which may be split across slots at any
//! byte. Beside them the cache keeps the names of the objects they were
//! gathered from: a lookup compares them, so that rows kept under the same
//! fingerprint for other objects are not taken for this file's.
//!
//! An entry is derived from the objects of deletes and not from the bytes of
//! the data file, so it is no other form of what the pages family holds: the
//! cache is a family of its own.

use crate::memory::cache::cached::Cached;
use crate::memory::slab::FrozenSlab;
use std::sync::Arc;

/// The rows deleted from a data file, pinned for as long as this is held.
pub struct DeletedRows {
    /// The bytes the rows were written as, in order.
    pub bytes: Vec<FrozenSlab>,
    pub meta: DeletedRowsMeta,
}

/// What the cache keeps beside the bytes of a file's deleted rows.
#[derive(Clone)]
pub struct DeletedRowsMeta {
    /// The objects the rows were gathered from, every one of them, as
    /// whoever keeps the rows names them.
    pub sources: Arc<[u8]>,
}

impl Cached for DeletedRows {
    type Meta = DeletedRowsMeta;

    fn from_slabs(meta: &Self::Meta, slabs: Vec<FrozenSlab>) -> Self {
        Self {
            bytes: slabs,
            meta: meta.clone(),
        }
    }
}
