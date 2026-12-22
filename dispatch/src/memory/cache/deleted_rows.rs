//! The deleted-rows family: the rows a table format deleted from a data
//! file, as a scan gathered them ([`DeletedRows`]).
//!
//! A table format stores the rows it deleted from a data file in objects of
//! its own, and a scan gathers them into one bit per row of the data file.
//! The cache keeps one entry per data file: those bits, and beside them the
//! objects they were gathered from ([`DeletesObject`]).
//!
//! The objects a table stores a file's deleted rows in change as it deletes
//! more of them, so whoever looks an entry up compares the objects it covers
//! with those the table names now. An entry that covers exactly those holds
//! the file's deleted rows, and one that covers only some of them holds the
//! rows those delete, which the rows of the others are added to.
//!
//! An entry is derived from the objects of deletes and not from the bytes of
//! the data file, so it is no other form of what the pages family holds: the
//! cache is a family of its own.

use crate::io::FileRange;
use crate::memory::cache::cached::Cached;
use crate::memory::slab::FrozenSlab;
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;

/// Where an object is stored, which tells it from every other with nothing
/// of it opened.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ObjectLocation {
    /// The path of a local file.
    Local(PathBuf),
    /// A remote URL to the end of its path.
    Remote(String),
}

/// One object rows deleted from a data file are gathered from: the bytes
/// `range` of what is stored at `location`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct DeletesObject {
    pub location: ObjectLocation,
    pub range: FileRange,
}

/// The rows deleted from a data file, pinned for as long as this is held.
pub struct DeletedRows {
    /// One bit per row of the data file, in order: whole 64-bit words in
    /// the machine's byte order, which may be split across slabs, each slab
    /// holding whole words.
    pub bitmap: Vec<FrozenSlab>,
    pub meta: DeletedRowsMeta,
}

/// What the cache keeps beside the bits of a file's deleted rows.
#[derive(Clone)]
pub struct DeletedRowsMeta {
    /// The objects the bits were gathered from, every one of them.
    pub covered_objects: Arc<HashSet<DeletesObject>>,
}

impl Cached for DeletedRows {
    type Meta = DeletedRowsMeta;

    fn from_slabs(meta: &Self::Meta, slabs: Vec<FrozenSlab>) -> Self {
        Self {
            bitmap: slabs,
            meta: meta.clone(),
        }
    }
}
