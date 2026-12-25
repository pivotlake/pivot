//! Keeping the deleted rows a scan gathered of a data file, for the scans
//! after it to read as few of the file's deleted positions again as the
//! table's deletes since leave them to.
//!
//! The rows are kept in the cache of deleted rows (see
//! [`dispatch::memory::DeletedRows`]), which lets go of them as it does of
//! pages. It keeps one roaring bitmap per data file (see
//! [`crate::types::deletion_bitmap`]), which takes what the deleted
//! positions take and not a bit per row of the file, and a scan reads it
//! where the cache holds it. The data file is identified as the caches
//! identify a file (see [`OpenFile`]). Beside the bitmap are the objects it
//! was gathered from, each named by where the table's metadata says it is
//! stored and which of its bytes hold the file's positions. No object is
//! opened to ask for the rows.
//!
//! A scan compares the objects the bitmap kept for a file covers with those
//! the table names for the file now (see [`CachedDeletedRows`]):
//!
//! - The same objects: the bitmap is the file's deleted rows, and the scan
//!   reads nothing.
//! - Some of them and no other: the scan reads only the objects the bitmap
//!   does not cover, adds their positions to those it holds, and keeps the
//!   bitmap of them all in its place. So a table that stores each delete of
//!   a file's rows in one more object has only the new object read.
//! - Otherwise, the bitmap holding the rows of an object the table no
//!   longer names for the file, or none being kept: the scan reads every
//!   object, and keeps what it gathers in place of what was kept.
//!
//! One bitmap is kept per data file, so scans of two versions of a table
//! that name other objects for a file each replace what the other kept.
//!
//! A blob holds every deleted position of its file as the bitmap a scan
//! reads, so nothing is gathered from it: the first scan to read the blob
//! copies its bitmap into the cache, where it is the file's one object.
//!
//! A scan asks twice whether the cache holds a file's deleted rows whole:
//! when it fills its queues, a forecast that pins nothing (see
//! [`DeletedRowsKey::peek_is_cached_whole`]), and when a fetcher is handed a
//! file they seemed to be held for, when the rows are taken where the cache
//! holds them (see [`DeletedRowsKey::find_whole`]).

use crate::reading::deleted_positions::identify_positions_object;
use crate::types::deletes::{DeletedPositionsFile, FileDeletes};
use crate::types::deletion_bitmap::DeletionBitmap;
use crate::types::deletion_bitmap_builder::RoaringEncoding;
use crate::types::segmented_bytes::SegmentedBytes;
use bytes::Bytes;
use dispatch::io::OpenFile;
use dispatch::memory::{Cache, CacheKey, DeletedRows, DeletedRowsMeta, FrozenSlab, ObjectSlice};
use std::collections::HashSet;
use std::convert::Infallible;
use std::sync::Arc;

/// What the cache of deleted rows keeps of one data file, for a scan whose
/// table stores the file's positions in the objects of a [`DeletedRowsKey`].
/// The rows are pinned in the cache for as long as a bitmap of them is
/// held, which its last holder has to drop on a worker.
pub(crate) enum CachedDeletedRows {
    /// The rows of exactly those objects: the file's deleted rows.
    Whole(DeletionBitmap),
    /// The rows of some of those objects and of no other.
    Partial(PartialDeletedRows),
    /// Nothing the scan can start from.
    Unusable,
}

/// The rows some of the objects of a data file's positions delete.
pub(crate) struct PartialDeletedRows {
    pub(crate) deleted: DeletionBitmap,
    covered_objects: Arc<HashSet<ObjectSlice>>,
}

impl PartialDeletedRows {
    /// Whether the rows hold those `file` deletes.
    pub(crate) fn covers(&self, file: &DeletedPositionsFile) -> bool {
        let object = identify_positions_object(&file.file, file.get_byte_range());
        self.covered_objects.contains(&object)
    }
}

/// What the deleted rows of one data file are looked up and kept by in the
/// cache: the file and the objects its positions are stored in.
pub(crate) struct DeletedRowsKey {
    /// The data file. The rows are derived from no byte of it, so they are
    /// kept at no offset of it and span none.
    cache_key: CacheKey,
    /// The objects the table stores the file's positions in, however it
    /// lists them: each by where it is and the bytes of it a scan reads.
    objects: Arc<HashSet<ObjectSlice>>,
}

impl DeletedRowsKey {
    /// The key of the rows the positions `deletes` stores delete from
    /// `data_file`.
    pub(crate) fn new(data_file: &OpenFile, deletes: &FileDeletes) -> Self {
        let objects = match deletes {
            FileDeletes::Blob(blob) => {
                let object = identify_positions_object(&blob.slice.file, blob.slice.range);
                HashSet::from([object])
            }
            FileDeletes::ParquetFiles(files) => {
                assert!(!files.is_empty(), "deleted positions are stored somewhere");
                let objects = files
                    .iter()
                    .map(|file| identify_positions_object(&file.file, file.get_byte_range()));
                objects.collect()
            }
        };
        Self {
            cache_key: CacheKey::new(data_file.clone(), 0, 0),
            objects: Arc::new(objects),
        }
    }

    /// What the cache keeps of the file's rows that a scan of this key's
    /// objects can use.
    pub(crate) fn find_deleted_rows(&self, cache: &Cache<DeletedRows>) -> CachedDeletedRows {
        let Some(cached) = cache.get(&self.cache_key) else {
            return CachedDeletedRows::Unusable;
        };
        let covered_objects = cached.meta.covered_objects;
        if !covered_objects.is_subset(&self.objects) {
            return CachedDeletedRows::Unusable;
        }
        let deleted = read_cached_rows(cached.bytes);
        if covered_objects.len() == self.objects.len() {
            return CachedDeletedRows::Whole(deleted);
        }
        CachedDeletedRows::Partial(PartialDeletedRows {
            deleted,
            covered_objects,
        })
    }

    /// Whether the cache seems to keep the rows of exactly this key's
    /// objects: whether [`find_deleted_rows`](Self::find_deleted_rows) would
    /// find them [whole](CachedDeletedRows::Whole). Nothing is pinned and the
    /// cache is left as it was, so the rows may be gone by the time they are
    /// looked up.
    pub(crate) fn peek_is_cached_whole(&self, cache: &Cache<DeletedRows>) -> bool {
        let covers_these_objects = cache.inspect_meta(&self.cache_key, |cached| {
            *cached.covered_objects == *self.objects
        });
        covers_these_objects == Some(true)
    }

    /// The file's deleted rows, read where the cache keeps them and pinned
    /// there for as long as the bitmap is held; `None` when it does not keep
    /// the rows of exactly this key's objects.
    pub(crate) fn find_whole(&self, cache: &Cache<DeletedRows>) -> Option<DeletionBitmap> {
        match self.find_deleted_rows(cache) {
            CachedDeletedRows::Whole(deleted) => Some(deleted),
            CachedDeletedRows::Partial(_) | CachedDeletedRows::Unusable => None,
        }
    }

    /// Write `encoding`, the rows of every object of this key as a scan
    /// gathered them, into the cache in place of what it keeps of the file,
    /// and hand back the bitmap that reads them there, pinned for as long as
    /// it is held.
    ///
    /// The bitmap reads bytes on the heap when the cache keeps nothing.
    pub(crate) fn cache_deleted_rows(
        &self,
        cache: &Cache<DeletedRows>,
        encoding: &RoaringEncoding,
    ) -> DeletionBitmap {
        if !cache.is_enabled() {
            return encoding.to_bitmap();
        }
        self.cache_roaring_bytes(cache, encoding.count_bytes(), |write| encoding.write(write))
    }

    /// Copy `deleted`, the rows of this key's one object as a scan opened
    /// them where the object's bytes are, into the cache in place of what it
    /// keeps of the file, and hand back the bitmap that reads them there,
    /// pinned for as long as it is held.
    ///
    /// `deleted` itself is handed back when the cache keeps nothing.
    pub(crate) fn cache_opened_rows(
        &self,
        cache: &Cache<DeletedRows>,
        deleted: DeletionBitmap,
    ) -> DeletionBitmap {
        if !cache.is_enabled() {
            return deleted;
        }
        self.cache_roaring_bytes(cache, deleted.count_roaring_bytes(), |write| {
            deleted.write_roaring_bytes(write)
        })
    }

    /// Write the `byte_count` bytes of a roaring bitmap, which `write_bitmap`
    /// hands over a piece at a time, into the cache in place of what it
    /// keeps of the file, as the rows of every object of this key, and hand
    /// back the bitmap that reads them there.
    fn cache_roaring_bytes(
        &self,
        cache: &Cache<DeletedRows>,
        byte_count: usize,
        write_bitmap: impl FnOnce(&mut dyn FnMut(&[u8])),
    ) -> DeletionBitmap {
        let cached = cache.insert(self.cache_key.clone(), |fill| {
            let mut slabs = fill.get_bytes(byte_count).into_iter();
            let mut slab = slabs.next().expect("a bitmap takes at least its count");
            let mut written = 0;
            write_bitmap(&mut |mut piece| {
                while !piece.is_empty() {
                    if written == slab.size() {
                        slab = slabs.next().expect("as many bytes as were planned");
                        written = 0;
                    }
                    let fits = piece.len().min(slab.size() - written);
                    slab.as_mut_slice()[written..written + fits].copy_from_slice(&piece[..fits]);
                    written += fits;
                    piece = &piece[fits..];
                }
            });
            Ok::<_, Infallible>(DeletedRowsMeta {
                covered_objects: self.objects.clone(),
            })
        });
        let Ok(cached) = cached;
        read_cached_rows(cached.bytes)
    }
}

/// The bitmap that reads the roaring bitmap `slabs` hold between them, as a
/// [`DeletedRowsKey`] wrote it.
fn read_cached_rows(slabs: Vec<FrozenSlab>) -> DeletionBitmap {
    let segments = slabs.into_iter().map(Bytes::from_owner).collect();
    let bytes = SegmentedBytes::new(segments);
    let len = bytes.len();
    DeletionBitmap::from_roaring(bytes, 0..len, None)
        .expect("the cache of deleted rows holds the bitmaps this wrote")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::deletion_bitmap_builder::DeletionBitmapBuilder;
    use dispatch::io::LocalFile;
    use dispatch::memory::{BUFFER_SIZE, SlabAllocator, init_test_free_pool, memory_ctx};
    use std::path::Path;

    #[test]
    fn deleted_rows_kept_across_slots_of_the_cache_are_found_as_gathered() {
        init_test_free_pool(8);
        let cache = memory_ctx().deleted_rows_cache();
        let row_count = BUFFER_SIZE as u64 * 8 * 2;
        // Every third position of each 64: containers of a bit per position,
        // more bytes between them than one slot holds.
        let every_third_of_a_word = (0x9249_2492_4924_9249u64).to_le_bytes();
        let mut allocator = SlabAllocator::new(true);
        let gathered = DeletionBitmapBuilder::new(row_count, &mut allocator);
        gathered
            .add_words(0, &every_third_of_a_word.repeat(row_count as usize / 64))
            .unwrap();
        gathered.add_range(row_count - 100..row_count).unwrap();
        let encoding = gathered.encode();
        let data_file = LocalFile::new(tempfile::tempfile().unwrap(), Path::new("data file"));
        let data_file = OpenFile::Local(data_file.unwrap());
        let key = DeletedRowsKey::new(&data_file, &crate::test_utils::build_unread_deletes());

        let cached = key.cache_deleted_rows(cache, &encoding);
        let CachedDeletedRows::Whole(found) = key.find_deleted_rows(cache) else {
            panic!("the rows are kept for the objects they were gathered from");
        };

        let gathered_count = encoding.to_bitmap().count_deleted_in(0..row_count);
        assert!(encoding.count_bytes() > BUFFER_SIZE);
        for deleted in [cached, found] {
            let middle = row_count / 2;
            assert_eq!(deleted.count_deleted_in(0..row_count), gathered_count);
            assert_eq!(
                deleted.list_deleted_in(middle - 4..middle + 4),
                [middle - 4, middle - 1, middle, middle + 3]
            );
            assert_eq!(deleted.count_deleted_in(row_count - 100..row_count), 100);
        }
    }
}
