//! Keeping the deleted rows a scan gathered of a data file, for the scans
//! after it to read none of the file's deleted positions again.
//!
//! The rows are kept in the cache of deleted rows (see
//! [`dispatch::memory::DeletedRows`]), which lets go of them as it does of
//! pages: a scan that finds a file's rows there takes them as they are, and
//! one that does not gathers them and keeps them.
//!
//! They are kept under the data file and every object its positions are
//! stored in, each identified as the caches identify a file (see
//! [`OpenFile`]), a blob by its slice of its file too. A table whose
//! metadata names one object more for the file, or one less, asks for rows
//! kept under another key, so no scan is handed the rows of another version
//! of the table. A file some of whose positions planning read has its rows
//! kept nowhere: nothing identifies what those were read from.

use crate::reading::deleted_positions::{PositionsObject, fail_to_read};
use crate::types::deletes::{DeleteError, FileDeletes};
use crate::types::deletion_bitmap::DeletionBitmap;
use dispatch::io::OpenFile;
use dispatch::memory::{Cache, CacheKey, DeletedRows, DeletedRowsMeta, SourceRange};
use std::collections::hash_map::DefaultHasher;
use std::convert::Infallible;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

/// One object of a data file's deleted positions, opened: where its bytes
/// are read from.
pub(crate) struct OpenedPositionsObject {
    pub(crate) object: PositionsObject,
    pub(crate) open_file: OpenFile,
}

impl OpenedPositionsObject {
    /// Open every object the positions `deletes` leaves unread are stored
    /// in. Nothing of a remote object is asked of its store.
    pub(crate) fn open_all(deletes: &FileDeletes) -> Result<Vec<Self>, DeleteError> {
        let unread = deletes
            .unread()
            .expect("the objects opened are those of positions still to be read");
        let open = |object: PositionsObject| {
            let file = object.locate().file;
            let open_file = file.source.clone().open_read(file.file.size);
            let open_file = open_file.map_err(|error| fail_to_read(&file, error))?;
            Ok(Self { object, open_file })
        };
        PositionsObject::list(unread)
            .into_iter()
            .map(open)
            .collect()
    }

    /// The bytes of the object its positions are read from.
    fn locate_source(&self) -> SourceRange {
        let range = self.object.locate().range;
        SourceRange::new(self.open_file.clone(), range.offset, range.len)
    }
}

/// How many rows are deleted from `data_file`, when `cache` keeps the rows
/// `deletes` leaves unread. `None` as well when an object of them does not
/// open: the scan that reads it says why.
pub(crate) fn find_kept_deleted_row_count(
    cache: &Cache<DeletedRows>,
    data_file: &OpenFile,
    deletes: &FileDeletes,
) -> Option<u64> {
    let objects = OpenedPositionsObject::open_all(deletes).ok()?;
    DeletedRowsKey::new(data_file, deletes, &objects)?.find_deleted_row_count(cache)
}

/// What the deleted rows of one data file are kept under in the cache: the
/// file and the objects its positions are stored in.
pub(crate) struct DeletedRowsKey {
    /// The data file, at an offset that is a fingerprint of the objects. The
    /// rows are derived from no byte of the data file, so they span none.
    cache_key: CacheKey,
    /// The objects, in an order of their own: however a table lists them,
    /// the same objects make the same key. The cache keeps them beside the
    /// rows, and rows kept under the same fingerprint for other objects are
    /// not this file's.
    sources: Arc<[SourceRange]>,
}

impl DeletedRowsKey {
    /// The key of the rows `objects`, every object of positions of
    /// `deletes`, delete from `data_file`. `None` when planning read some of
    /// the file's positions, which nothing here identifies.
    pub(crate) fn new(
        data_file: &OpenFile,
        deletes: &FileDeletes,
        objects: &[OpenedPositionsObject],
    ) -> Option<Self> {
        if deletes.read_positions().is_some() {
            return None;
        }
        let hash_source = |source: &SourceRange| {
            let mut hasher = DefaultHasher::new();
            (&source.file, source.offset, source.len).hash(&mut hasher);
            hasher.finish()
        };
        let mut sources: Vec<SourceRange> = objects
            .iter()
            .map(OpenedPositionsObject::locate_source)
            .collect();
        sources.sort_by_cached_key(hash_source);
        let mut fingerprint = DefaultHasher::new();
        for source in &sources {
            hash_source(source).hash(&mut fingerprint);
        }
        Some(Self {
            cache_key: CacheKey::new(data_file.clone(), fingerprint.finish() as usize, 0),
            sources: sources.into(),
        })
    }

    /// The rows kept under this key, pinned in the cache for as long as the
    /// bitmap is held, which its last holder has to drop on a worker.
    pub(crate) fn find_deleted_rows(&self, cache: &Cache<DeletedRows>) -> Option<DeletionBitmap> {
        let kept = cache.get(&self.cache_key)?;
        (kept.meta.sources == self.sources).then(|| DeletionBitmap::from_cached_words(kept.words))
    }

    /// How many rows are kept under this key, read without pinning them: for
    /// a thread that is no worker's to ask.
    pub(crate) fn find_deleted_row_count(&self, cache: &Cache<DeletedRows>) -> Option<u64> {
        let count_if_of_these_objects = |meta: &DeletedRowsMeta| {
            (meta.sources == self.sources).then_some(meta.deleted_row_count)
        };
        cache.read_meta(&self.cache_key, count_if_of_these_objects)?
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
                sources: self.sources.clone(),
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
        let key = DeletedRowsKey::new(&data_file, &FileDeletes::new(None, None, None), &[]);
        let key = key.unwrap();

        let kept = key.keep_deleted_rows(cache, gathered);
        let found = key.find_deleted_rows(cache).unwrap();

        for deleted in [kept, found] {
            let deleted: Vec<u64> = deleted
                .deleted_positions_in(0..2 * positions_per_slot)
                .collect();
            assert_eq!(deleted, positions);
        }
        assert_eq!(key.find_deleted_row_count(cache), Some(4));
    }
}
