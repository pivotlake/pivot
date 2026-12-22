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
//! stored. No object is opened to ask for the rows.
//!
//! A scan compares the objects the bitmap kept for a file covers with those
//! the table names for the file now (see [`KeptDeletedRows`]):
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
//! Two files have their rows kept nowhere. One whose positions a blob
//! stores: every scan reads the blob's bytes as the compressed cache holds
//! them. And one some of whose positions planning read: nothing identifies
//! what those were read from.

use crate::reading::deleted_positions::PositionsObject;
use crate::types::deletes::{FileDeletes, UnreadDeletes};
use crate::types::deletion_bitmap::DeletionBitmap;
use crate::types::deletion_bitmap_builder::RoaringEncoding;
use crate::types::segmented_bytes::SegmentedBytes;
use bytes::Bytes;
use dispatch::io::{FileRange, OpenFile};
use dispatch::memory::{Cache, CacheKey, DeletedRows, DeletedRowsMeta, DeletesObject, FrozenSlab};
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
    /// which nothing here identifies, and for a file whose positions a blob
    /// stores, which are read where the blob's bytes are and kept nowhere
    /// else.
    pub(crate) fn new(data_file: &OpenFile, deletes: &FileDeletes) -> Option<Self> {
        let is_read_in_place = matches!(deletes.unread(), Some(UnreadDeletes::Blob(_)));
        if deletes.read_positions().is_some() || is_read_in_place {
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
        let deleted = read_kept_rows(kept.bytes);
        if covered_objects.len() == self.objects.len() {
            return KeptDeletedRows::Whole(deleted);
        }
        KeptDeletedRows::Partial(PartialDeletedRows {
            deleted,
            covered_objects,
        })
    }

    /// Write `encoding`, the rows of every object of this key as a scan
    /// gathered them, into the cache in place of what it keeps of the file,
    /// and hand back the bitmap that reads them there, pinned for as long as
    /// it is held.
    ///
    /// The bitmap reads bytes on the heap when the cache keeps nothing.
    pub(crate) fn keep_deleted_rows(
        &self,
        cache: &Cache<DeletedRows>,
        encoding: &RoaringEncoding,
    ) -> DeletionBitmap {
        if !cache.is_enabled() {
            return encoding.to_bitmap();
        }
        let kept = cache.replace(self.cache_key.clone(), |fill| {
            let mut slabs = fill.get_bytes(encoding.count_bytes()).into_iter();
            let mut slab = slabs.next().expect("a bitmap takes at least its count");
            let mut written = 0;
            encoding.write(|mut piece| {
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
        let Ok(kept) = kept;
        read_kept_rows(kept.bytes)
    }
}

/// The bitmap that reads the roaring bitmap `slabs` hold between them, as
/// [`DeletedRowsKey::keep_deleted_rows`] wrote it.
fn read_kept_rows(slabs: Vec<FrozenSlab>) -> DeletionBitmap {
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
        let key = DeletedRowsKey::new(&data_file, &FileDeletes::new(None, None, None)).unwrap();

        let kept = key.keep_deleted_rows(cache, &encoding);
        let KeptDeletedRows::Whole(found) = key.find_deleted_rows(cache) else {
            panic!("the rows are kept for the objects they were gathered from");
        };

        assert!(encoding.count_bytes() > BUFFER_SIZE);
        for deleted in [kept, found] {
            let middle = row_count / 2;
            assert_eq!(
                deleted.count_deleted_in(0..row_count),
                encoding.count_positions()
            );
            assert_eq!(
                deleted.list_deleted_in(middle - 4..middle + 4),
                [middle - 4, middle - 1, middle, middle + 3]
            );
            assert_eq!(deleted.count_deleted_in(row_count - 100..row_count), 100);
        }
    }
}
