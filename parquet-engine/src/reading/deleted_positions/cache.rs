//! Keeping the deleted rows a scan gathered of a data file, for the scans
//! after it to read none of the file's deleted positions again.
//!
//! The rows are kept in the cache of deleted rows (see
//! [`dispatch::memory::DeletedRows`]), which lets go of them as it does of
//! pages: a scan that finds a file's rows there takes them as they are, and
//! one that does not gathers them and keeps them.
//!
//! They are kept under the data file, identified as the caches identify a
//! file (see [`OpenFile`]), and every object its positions are stored in,
//! each named by where the table's metadata says it is stored, a blob by its
//! slice of its file too. No object is opened to ask for the rows. A table
//! whose metadata names one object more for the file, or one less, asks for
//! rows kept under another key, so no scan is handed the rows of another
//! version of the table. A file some of whose positions planning read has
//! its rows kept nowhere: nothing identifies what those were read from.

use crate::types::deletes::FileDeletes;
use crate::types::deletion_bitmap::DeletionBitmap;
use dispatch::io::{FileRange, OpenFile};
use dispatch::memory::{Cache, CacheKey, Clock, DeletedRows, DeletedRowsMeta};
use object_storage::{DataFile, LocationIdentity};
use std::convert::Infallible;
use std::hash::{DefaultHasher, Hasher};

/// How many rows are deleted from `data_file`, when `cache` keeps the rows
/// `deletes` leaves unread. Finding them is a use of them, counted on
/// `clock`, the clock of the cache's pool.
pub(crate) fn find_kept_deleted_row_count(
    cache: &Cache<DeletedRows>,
    clock: &Clock,
    data_file: &OpenFile,
    deletes: &FileDeletes,
) -> Option<u64> {
    DeletedRowsKey::new(data_file, deletes)?.find_deleted_row_count(cache, clock)
}

/// Name the bytes `range` of the object `file`, which positions are read
/// from, apart from every other range and every other object: where the
/// object is stored, how long that is, and the range.
fn name_source(file: &DataFile, range: FileRange) -> Vec<u8> {
    let (kind, location) = match file.source.identify() {
        LocationIdentity::Local(path) => (b'L', path.as_os_str().as_encoded_bytes()),
        LocationIdentity::Remote(url) => (b'R', url.as_bytes()),
    };
    let mut name = Vec::with_capacity(1 + 3 * size_of::<u64>() + location.len());
    name.push(kind);
    for number in [location.len(), range.offset, range.len] {
        name.extend_from_slice(&(number as u64).to_le_bytes());
    }
    name.extend_from_slice(location);
    name
}

/// What the deleted rows of one data file are kept under in the cache: the
/// file and the objects its positions are stored in.
pub(crate) struct DeletedRowsKey {
    /// The data file, at an offset that is a fingerprint of the objects. The
    /// rows are derived from no byte of the data file, so they span none.
    cache_key: CacheKey,
    /// The names of the objects (see [`name_source`]), one after the other
    /// in the order of the names: however a table lists the objects, the
    /// same ones make the same key. The cache keeps the names beside the
    /// rows, and rows kept under the same fingerprint for other objects are
    /// not this file's.
    sources: Vec<u8>,
}

impl DeletedRowsKey {
    /// The key of the rows the positions `deletes` leaves unread delete from
    /// `data_file`. `None` when planning read some of the file's positions,
    /// which nothing here identifies.
    pub(crate) fn new(data_file: &OpenFile, deletes: &FileDeletes) -> Option<Self> {
        if deletes.read_positions().is_some() {
            return None;
        }
        let mut names = Vec::new();
        if let Some(unread) = deletes.unread() {
            unread.visit_objects(|file, range| names.push(name_source(file, range)));
        }
        names.sort_unstable();
        let sources = names.concat();
        let mut fingerprint = DefaultHasher::new();
        fingerprint.write(&sources);
        Some(Self {
            cache_key: CacheKey::new(data_file.clone(), fingerprint.finish() as usize, 0),
            sources,
        })
    }

    /// The rows kept under this key, pinned in the cache for as long as the
    /// bitmap is held, which its last holder has to drop on a worker.
    pub(crate) fn find_deleted_rows(&self, cache: &Cache<DeletedRows>) -> Option<DeletionBitmap> {
        let kept = cache.get(&self.cache_key)?;
        (*kept.meta.sources == *self.sources).then(|| DeletionBitmap::from_cached_words(kept.words))
    }

    /// How many rows are kept under this key, read without pinning them: for
    /// a thread that is no worker's to ask. Reading it is a use of the rows,
    /// counted on `clock`, the clock of the cache's pool.
    pub(crate) fn find_deleted_row_count(
        &self,
        cache: &Cache<DeletedRows>,
        clock: &Clock,
    ) -> Option<u64> {
        let count_if_of_these_objects = |meta: &DeletedRowsMeta| {
            (*meta.sources == *self.sources).then_some(meta.deleted_row_count)
        };
        cache.read_meta(&self.cache_key, clock, count_if_of_these_objects)?
    }

    /// Keep `deleted`, the rows a scan gathered, under this key, and hand
    /// back the bitmap that reads them from the cache, pinned there for as
    /// long as it is held. When another scan kept the same rows meanwhile,
    /// the cache keeps those, and the bitmap reads this scan's own copy.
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
        let kept = cache.insert(self.cache_key.clone(), |fill| {
            let mut first_word = 0;
            let mut deleted_row_count = 0;
            for mut slab in fill.get_bytes(deleted.count_word_bytes()) {
                deleted_row_count += deleted.copy_words_into(first_word, slab.as_mut_slice());
                first_word += slab.size() / size_of::<u64>();
            }
            Ok::<_, Infallible>(DeletedRowsMeta {
                sources: self.sources.as_slice().into(),
                deleted_row_count,
            })
        });
        let Ok(kept) = kept;
        DeletionBitmap::from_cached_words(kept.words)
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
        let found = key.find_deleted_rows(cache).unwrap();

        for deleted in [kept, found] {
            let deleted: Vec<u64> = deleted
                .deleted_positions_in(0..2 * positions_per_slot)
                .collect();
            assert_eq!(deleted, positions);
        }
        let deleted_row_count = key.find_deleted_row_count(cache, memory_ctx().clock());
        assert_eq!(deleted_row_count, Some(4));
    }
}
