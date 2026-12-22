//! Keeping the deleted rows a scan gathered of a data file, for the scans
//! after it to read none of the file's deleted positions again.
//!
//! The rows are kept in the cache of deleted rows (see
//! [`dispatch::memory::DeletedRows`]), which lets go of them as it does of
//! pages: a scan that finds a file's rows there reads them where they are,
//! and one that does not gathers them and keeps them. They are kept as a
//! roaring bitmap (see [`crate::types::roaring_positions`]), which takes
//! what the deleted positions take and not a bit per row of the file.
//!
//! A file whose positions one blob stores as a roaring bitmap has nothing
//! kept here: every scan reads the blob's bytes as the compressed cache
//! holds them (see [`FileDeletes::open_in_place`]).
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
use crate::types::roaring_positions::SegmentedBytes;
use bytes::Bytes;
use dispatch::io::{FileRange, OpenFile};
use dispatch::memory::{Cache, CacheKey, DeletedRows, DeletedRowsMeta, FrozenSlab};
use object_storage::{DataFile, LocationIdentity};
use std::convert::Infallible;
use std::hash::{DefaultHasher, Hasher};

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
    /// which nothing here identifies, and for a file whose positions are
    /// read where a blob's bytes are, which are kept nowhere else.
    pub(crate) fn new(data_file: &OpenFile, deletes: &FileDeletes) -> Option<Self> {
        if deletes.read_positions().is_some() || deletes.open_in_place().is_some() {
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
        (*kept.meta.sources == *self.sources).then(|| read_kept_rows(kept.bytes))
    }

    /// Keep `deleted`, the rows a scan gathered a bit per position, under
    /// this key as a roaring bitmap, and hand back the bitmap that reads
    /// them from the cache, pinned there for as long as it is held. When
    /// another scan kept the same rows meanwhile, the cache keeps those, and
    /// the bitmap reads this scan's own copy.
    ///
    /// The bitmap is `deleted` itself when the cache keeps nothing.
    pub(crate) fn keep_deleted_rows(
        &self,
        cache: &Cache<DeletedRows>,
        deleted: DeletionBitmap,
    ) -> DeletionBitmap {
        if !cache.is_enabled() {
            return deleted;
        }
        let encoding = deleted.plan_roaring_encoding();
        let kept = cache.insert(self.cache_key.clone(), |fill| {
            let mut slabs = fill.get_bytes(encoding.len()).into_iter();
            let mut slab = slabs.next().expect("a bitmap takes at least its count");
            let mut written = 0;
            deleted.write_roaring_encoding(&encoding, |mut piece| {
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
                sources: self.sources.as_slice().into(),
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
    use crate::types::deletion_bitmap::DeletionBitmapBuilder;
    use dispatch::io::LocalFile;
    use dispatch::memory::{BUFFER_SIZE, init_test_free_pool, memory_ctx};
    use std::path::Path;

    #[test]
    fn deleted_rows_kept_across_slots_of_the_cache_are_found_as_gathered() {
        init_test_free_pool(8);
        let cache = memory_ctx().deleted_rows_cache();
        let row_count = BUFFER_SIZE as u64 * 8 * 2;
        // Every third position of each 64: containers of a bit per position,
        // more bytes between them than one slot holds.
        let every_third_of_a_word = (0x9249_2492_4924_9249u64).to_le_bytes();
        let gathered = DeletionBitmapBuilder::new(row_count);
        gathered
            .add_words(0, &every_third_of_a_word.repeat(row_count as usize / 64))
            .unwrap();
        gathered.add_range(row_count - 100..row_count).unwrap();
        let gathered = gathered.finish();
        let deleted_row_count = gathered.count_deleted_in(0..row_count);
        let data_file = LocalFile::new(tempfile::tempfile().unwrap(), Path::new("data file"));
        let data_file = OpenFile::Local(data_file.unwrap());
        let key = DeletedRowsKey::new(&data_file, &FileDeletes::new(None, None, None)).unwrap();

        let kept = key.keep_deleted_rows(cache, gathered);
        let found = key.find_deleted_rows(cache).unwrap();

        for deleted in [kept, found] {
            let middle = row_count / 2;
            let around_the_middle: Vec<u64> = deleted
                .deleted_positions_in(middle - 4..middle + 4)
                .collect();
            assert_eq!(deleted.count_deleted_in(0..row_count), deleted_row_count);
            assert_eq!(
                around_the_middle,
                [middle - 4, middle - 1, middle, middle + 3]
            );
            assert!(deleted.is_deleted(row_count - 100) && deleted.is_deleted(row_count - 1));
        }
    }
}
