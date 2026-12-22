//! Keeping the deleted rows a scan gathered of a data file, for the scans
//! after it to read as few of the file's deleted positions again as the
//! table's deletes since leave them to.
//!
//! The rows are kept in the cache of deleted rows (see
//! [`dispatch::memory::DeletedRows`]), which lets go of them as it does of
//! pages. It keeps one bitmap per data file, identified as the caches
//! identify a file (see [`OpenFile`]), and beside it the objects the bitmap
//! was gathered from, each named by where the table's metadata says it is
//! stored, a blob by its slice of its file too. No object is opened to ask
//! for the rows.
//!
//! A scan compares the objects the bitmap kept for a file covers with those
//! the table names for the file now (see [`KeptDeletedRows`]):
//!
//! - The same objects: the bitmap is the file's deleted rows, and the scan
//!   reads nothing.
//! - Some of them and no other: the scan reads only the objects the bitmap
//!   does not cover, adds their positions to a copy of it, and keeps that in
//!   its place. So a table that stores each delete of a file's rows in one
//!   more object has only the new object read.
//! - Otherwise, the bitmap holding the rows of an object the table no
//!   longer names for the file, or none being kept: the scan reads every
//!   object, and keeps what it gathers in place of what was kept.
//!
//! One bitmap is kept per data file, so scans of two versions of a table
//! that name other objects for a file each replace what the other kept. A
//! file some of whose positions planning read has its rows kept nowhere:
//! nothing identifies what those were read from.

use crate::reading::deleted_positions::PositionsObject;
use crate::types::deletes::FileDeletes;
use crate::types::deletion_bitmap::DeletionBitmap;
use dispatch::io::{FileRange, OpenFile};
use dispatch::memory::{Cache, CacheKey, DeletedRows, DeletedRowsMeta, DeletesObject};
use object_storage::DataFile;
use std::collections::HashSet;
use std::convert::Infallible;
use std::sync::Arc;

/// Name the bytes `range` of the object `file`, which positions are read
/// from, apart from every other range and every other object.
fn identify_object(file: &DataFile, range: FileRange) -> DeletesObject {
    DeletesObject {
        location: file.source.identify(),
        range,
    }
}

/// What the cache of deleted rows keeps of one data file, for a scan whose
/// table stores the file's positions in the objects of a [`DeletedRowsKey`].
/// The rows are pinned in the cache for as long as a bitmap of them is
/// held, which its last holder has to drop on a worker.
pub(crate) enum KeptDeletedRows {
    /// The rows of exactly those objects: the file's deleted rows.
    Whole(DeletionBitmap),
    /// The rows of some of those objects and of no other.
    Partial(PartialDeletedRows),
    /// Nothing the scan can start from.
    Nothing,
}

/// The rows some of the objects of a data file's positions delete.
pub(crate) struct PartialDeletedRows {
    pub(crate) deleted: DeletionBitmap,
    covered_objects: Arc<HashSet<DeletesObject>>,
}

impl PartialDeletedRows {
    /// Whether the rows hold those `object` deletes.
    pub(crate) fn covers(&self, object: &PositionsObject) -> bool {
        let (file, range) = object.find_bytes();
        self.covered_objects.contains(&identify_object(file, range))
    }
}

/// What the deleted rows of one data file are looked up and kept by in the
/// cache: the file and the objects its positions are stored in.
pub(crate) struct DeletedRowsKey {
    /// The data file. The rows are derived from no byte of it, so they are
    /// kept at no offset of it and span none.
    cache_key: CacheKey,
    /// The objects the table stores the file's positions in, however it
    /// lists them.
    objects: Arc<HashSet<DeletesObject>>,
}

impl DeletedRowsKey {
    /// The key of the rows the positions `deletes` leaves unread delete from
    /// `data_file`. `None` when planning read some of the file's positions,
    /// which nothing here identifies.
    pub(crate) fn new(data_file: &OpenFile, deletes: &FileDeletes) -> Option<Self> {
        if deletes.read_positions().is_some() {
            return None;
        }
        let mut objects = HashSet::new();
        if let Some(unread) = deletes.unread() {
            unread.visit_objects(|file, range| {
                objects.insert(identify_object(file, range));
            });
        }
        Some(Self {
            cache_key: CacheKey::new(data_file.clone(), 0, 0),
            objects: Arc::new(objects),
        })
    }

    /// What the cache keeps of the file's rows that a scan of this key's
    /// objects can use.
    pub(crate) fn find_deleted_rows(&self, cache: &Cache<DeletedRows>) -> KeptDeletedRows {
        let Some(kept) = cache.get(&self.cache_key) else {
            return KeptDeletedRows::Nothing;
        };
        let covered_objects = kept.meta.covered_objects;
        if !covered_objects.is_subset(&self.objects) {
            return KeptDeletedRows::Nothing;
        }
        let deleted = DeletionBitmap::from_cached_words(kept.bitmap);
        if covered_objects.len() == self.objects.len() {
            return KeptDeletedRows::Whole(deleted);
        }
        KeptDeletedRows::Partial(PartialDeletedRows {
            deleted,
            covered_objects,
        })
    }

    /// Keep `deleted`, the rows of every object of this key as a scan
    /// gathered them, in place of what the cache keeps of the file, and hand
    /// back the bitmap that reads them from the cache, pinned there for as
    /// long as it is held.
    ///
    /// The bitmap is `deleted` itself when the cache keeps nothing, and for
    /// a file of no row, whose rows would take no slot for the cache to let
    /// go of them with.
    pub(crate) fn keep_deleted_rows(
        &self,
        cache: &Cache<DeletedRows>,
        deleted: DeletionBitmap,
    ) -> DeletionBitmap {
        if !cache.is_enabled() || deleted.count_word_bytes() == 0 {
            return deleted;
        }
        let kept = cache.replace(self.cache_key.clone(), |fill| {
            let mut first_word = 0;
            for mut slab in fill.get_bytes(deleted.count_word_bytes()) {
                deleted.copy_words_into(first_word, slab.as_mut_slice());
                first_word += slab.size() / size_of::<u64>();
            }
            Ok::<_, Infallible>(DeletedRowsMeta {
                covered_objects: self.objects.clone(),
            })
        });
        let Ok(kept) = kept;
        DeletionBitmap::from_cached_words(kept.bitmap)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dispatch::io::LocalFile;
    use dispatch::memory::{BUFFER_SIZE, init_test_free_pool, memory_ctx};
    use std::path::Path;

    #[test]
    fn deleted_rows_kept_across_two_slots_of_the_cache_are_found_as_gathered() {
        init_test_free_pool(8);
        let cache = memory_ctx().deleted_rows_cache();
        let positions_per_slot = BUFFER_SIZE as u64 * 8;
        let positions = [3, 64, positions_per_slot - 1, positions_per_slot + 70];
        let gathered = DeletionBitmap::from_treemap(&positions.into_iter().collect());
        let data_file = LocalFile::new(tempfile::tempfile().unwrap(), Path::new("data file"));
        let data_file = OpenFile::Local(data_file.unwrap());
        let key = DeletedRowsKey::new(&data_file, &FileDeletes::new(None, None, None)).unwrap();

        let kept = key.keep_deleted_rows(cache, gathered);
        let KeptDeletedRows::Whole(found) = key.find_deleted_rows(cache) else {
            panic!("the rows are kept for the objects they were gathered from");
        };

        for deleted in [kept, found] {
            let deleted: Vec<u64> = deleted
                .deleted_positions_in(0..2 * positions_per_slot)
                .collect();
            assert_eq!(deleted, positions);
        }
    }
}
