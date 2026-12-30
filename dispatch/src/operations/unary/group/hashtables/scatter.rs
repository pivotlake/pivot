//! Per-partition rows produced by radix scatter and consumed by merge.
//!
//! Every value stores its rows at the hash table entry layout:
//!
//! ```text
//! hash | key | stored value
//! ```
//!
//! For a compiled value the layout is fully constant; for a dynamic value the
//! stride comes from the query. Values are seeded directly in the destination
//! row either way.
//!
//! Rows are written through a [`PartitionAllocator`], which keeps every
//! partition's rows in slabs that the partitions of a group share, and which
//! can spill sealed buffers to disk. Once a worker is done consuming, the
//! allocator is taken apart into each partition's [`PartitionRows`], which the
//! merge reads.

use super::hash_table::{PersistedKey, entry_layout, prefetch_l1_line};
use crate::io::{FileRange, IORequesterError, LocalFile, ReadData};
use crate::memory::{
    BUFFER_SIZE, Dynamic, FrozenSlab, NO_SLAB, PartitionAllocator, PartitionSlab, SPILL_BLOCK_SIZE,
    SlabEntry, SpilledBuffer, SpilledSlab, Spiller, padded_to_spill_block,
};
use crate::operations::unary::group::values::AggregationValue;
use bytes::Bytes;
use std::cell::UnsafeCell;
use std::marker::PhantomData;

/// Target size of a partition's slabs once it has filled a few, and of the
/// first one, which is kept small so a partition with a handful of rows wastes
/// little.
const SLAB_BYTES: usize = 64 * 1024;
const FIRST_SLAB_BYTES: usize = SLAB_BYTES / 32;

/// Copyable layout for scatter rows.
///
/// The caller holds one layout value for all partitions. Keeping it out of
/// each partition's state keeps the layout fields local in the scatter loop.
pub struct ScatterLayout<V: AggregationValue + ?Sized> {
    hash_offset: usize,
    key_offset: usize,
    value_offset: usize,
    stride: usize,
    align: usize,
    metadata: V::StorageMetadata,
}

impl<V: AggregationValue + ?Sized> Clone for ScatterLayout<V> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<V: AggregationValue + ?Sized> Copy for ScatterLayout<V> {}

impl<V: AggregationValue + ?Sized> ScatterLayout<V> {
    /// Bytes from one row to the next.
    pub fn stride(&self) -> usize {
        self.stride
    }

    /// The alignment a row's address must have for its fields to be read in
    /// place.
    pub fn align(&self) -> usize {
        self.align
    }

    /// The row layout shared by every partition.
    ///
    /// `N` is the specialized slot count of the surrounding
    /// [`dispatch_arity`](AggregationValue::dispatch_arity) body: a nonzero
    /// `N` derives the layout from that constant so it folds, while `N == 0`
    /// reads the runtime metadata off the shared context.
    pub fn new<KP: PersistedKey, const N: usize>(ctx: &V::SharedContext) -> Self {
        let metadata = if N == 0 {
            V::storage_metadata(ctx)
        } else {
            V::metadata_for_arity::<N>()
        };
        let layout = entry_layout::<KP, V>(metadata);
        ScatterLayout {
            hash_offset: layout.hash_offset,
            key_offset: layout.key_offset,
            value_offset: layout.value_offset,
            stride: layout.stride,
            align: layout.align,
            metadata,
        }
    }
}

/// Where a worker scatters rows while it consumes.
pub struct ScatterRows<KP: PersistedKey, V: AggregationValue + ?Sized> {
    allocator: PartitionAllocator<Dynamic>,
    /// How many partitions rows are scattered into, which the allocator is
    /// sized for.
    partition_count: usize,
    row_size: usize,
    // A raw-pointer marker: a plain `(KP, V)` tuple would require `V: Sized`.
    _phantom: PhantomData<(KP, *const V)>,
}

impl<KP: PersistedKey, V: AggregationValue + ?Sized> ScatterRows<KP, V> {
    pub fn new(layout: ScatterLayout<V>, partition_count: usize) -> Self {
        Self {
            allocator: PartitionAllocator::new(
                Dynamic::new(layout.stride, layout.align, FIRST_SLAB_BYTES, SLAB_BYTES),
                partition_count,
            ),
            partition_count,
            row_size: layout.stride,
            _phantom: PhantomData,
        }
    }

    /// Spill the next sealed buffer, if there is one. See
    /// [`PartitionAllocator::spill`].
    pub fn spill(
        &mut self,
        spiller: &mut Spiller,
        count: usize,
    ) -> Result<Vec<SpilledBuffer>, IORequesterError> {
        self.allocator.spill(spiller, count)
    }

    /// Appends a row to `partition` and initializes its value in place.
    #[inline(always)]
    pub fn push_with(
        &mut self,
        layout: ScatterLayout<V>,
        partition: usize,
        hash: u64,
        key: KP,
        seed: impl FnOnce(&mut V),
    ) {
        let row = self.allocator.reserve(partition).as_mut_ptr();
        // Field offsets come from the caller's shared layout snapshot, and the
        // row is `stride` bytes aligned for its fields.
        unsafe {
            *(row.add(layout.hash_offset) as *mut u64) = hash;
            (row.add(layout.key_offset) as *mut KP).write(key);
            seed(V::from_entry_mut(
                row.add(layout.value_offset),
                layout.metadata,
            ));
        }
    }

    /// Every partition's rows, in partition order, for the merge to read: the
    /// rows still in the allocator, and the partition's spilled slabs as weak
    /// handles (`spilled[partition]`), which the merge resolves when it gets
    /// to the partition.
    pub fn into_partition_rows(self, spilled: Vec<Vec<SpilledSlab>>) -> ScatteredRows<KP, V> {
        assert!(
            spilled.is_empty() || spilled.len() == self.partition_count,
            "one spilled-slab list per scatter partition, or none when nothing spilled"
        );
        let row_size = self.row_size;
        let (slabs, contents) = self.allocator.into_partitions();
        let mut spilled = spilled.into_iter();
        let partitions = contents
            .into_iter()
            .map(|contents| {
                PartitionRows::new(
                    contents.first_slab,
                    contents.rows,
                    spilled.next().unwrap_or_default(),
                    contents.spill_file,
                    row_size,
                )
            })
            .collect();
        ScatteredRows { slabs, partitions }
    }
}

/// A worker's scatter rows once it has consumed: every slab it wrote, in one
/// list with each partition's slabs chained (see [`SlabEntry`]), and each
/// partition's rows, which know the partition's first slab. An entry's slab
/// is `None` once it has been released.
pub struct ScatteredRows<KP: PersistedKey, V: AggregationValue + ?Sized> {
    pub slabs: Vec<SlabEntry>,
    pub partitions: Vec<PartitionRows<KP, V>>,
}

/// The rows of one partition that exist only on disk, as the stretches of
/// its spill file to read back.
#[derive(Clone)]
pub struct OnDiskRows {
    pub file: LocalFile,
    pub stretches: Vec<OnDiskStretch>,
}

/// A slab as it is stored in a spill file: where its bytes begin, how many
/// there are, and how many bytes of rows they decompress to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoredSlab {
    /// Where the slab's bytes begin: in the file, or in the stretch of it
    /// that an [`OnDiskStretch`] reads back.
    pub start: usize,
    pub stored_len: usize,
    pub row_bytes: usize,
}

/// A stretch of a spill file that holds one or more stored slabs and is no
/// longer than a ring buffer, so that one slab of memory takes it. Its offset
/// and length are multiples of the spill block size, as direct IO wants, so
/// it may begin before its first slab and end after its last.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OnDiskStretch {
    pub range: FileRange,
    /// The slabs in the stretch, in file order, each starting where
    /// [`StoredSlab::start`] says counted from the stretch's beginning.
    pub slabs: Vec<StoredSlab>,
}

impl OnDiskStretch {
    /// Each slab's stored bytes, cut out of the stretch as it was read back,
    /// with the bytes of rows they hold.
    pub fn cut_stored_slabs<'a>(
        &'a self,
        stretch: &'a Bytes,
    ) -> impl Iterator<Item = (Bytes, usize)> + 'a {
        assert_eq!(
            stretch.len(),
            self.range.len,
            "the bytes read back are not the stretch that was asked for"
        );
        self.slabs.iter().map(|slab| {
            (
                stretch.slice(slab.start..slab.start + slab.stored_len),
                slab.row_bytes,
            )
        })
    }
}

/// Gather `slabs`, given by where each is stored in the file, into stretches
/// of whole blocks holding slabs that follow one another there, of at most
/// `longest` bytes each. What was written as many slabs is then read back in
/// as few reads as the bytes allow.
fn join_adjacent_slabs(mut slabs: Vec<StoredSlab>, longest: usize) -> Vec<OnDiskStretch> {
    slabs.sort_unstable_by_key(|slab| slab.start);
    let mut stretches: Vec<OnDiskStretch> = Vec::new();
    for slab in slabs {
        let first_block = slab.start - slab.start % SPILL_BLOCK_SIZE;
        let end_of_last_block = padded_to_spill_block(slab.start + slab.stored_len);
        match stretches.last_mut() {
            Some(last)
                if first_block <= last.range.offset + last.range.len
                    && end_of_last_block - last.range.offset <= longest =>
            {
                last.range.len = end_of_last_block - last.range.offset;
                last.slabs.push(StoredSlab {
                    start: slab.start - last.range.offset,
                    ..slab
                });
            }
            _ => stretches.push(OnDiskStretch {
                range: FileRange::new(first_block, end_of_last_block - first_block),
                slabs: vec![StoredSlab {
                    start: slab.start - first_block,
                    ..slab
                }],
            }),
        }
    }
    stretches
}

/// One partition's scatter rows, as the merge reads them: the partition's
/// first slab in the worker's slab list (see [`ScatteredRows`]), from which
/// its slabs chain, and the file ranges of the rows that are only on disk,
/// which the merge loads before it runs. Holds no heap memory of its own
/// unless the partition spilled, so releasing it after the merge frees
/// nothing but the slabs.
pub struct PartitionRows<KP: PersistedKey, V: AggregationValue + ?Sized> {
    first_slab: u32,
    /// The partition's spilled rows, if it ever spilled. Boxed so that the
    /// usual partition, which never did, is a few words: a worker has a
    /// thousand and more of these, built at flush.
    spill: Option<Box<SpilledPartitionRows>>,
    /// Rows in memory and on disk together.
    rows: usize,
    row_size: usize,
    _phantom: PhantomData<(KP, *const V)>,
}

/// Where a partition's spilled rows are.
struct SpilledPartitionRows {
    /// The spilled slabs not yet resolved into `resident` or `on_disk`; see
    /// [`PartitionRows::resolve_spilled`].
    handles: Vec<SpilledSlab>,
    /// Spilled slabs whose buffers were still resident when the partition
    /// was resolved, read after the slabs in the worker's slab list.
    resident: Vec<PartitionSlab>,
    /// The file the partition's spilled rows went to.
    file: LocalFile,
    on_disk: Option<OnDiskRows>,
}

// SAFETY: the slabs are frozen, so reading them from any thread is sound.
unsafe impl<KP: PersistedKey, V: AggregationValue + ?Sized> Send for PartitionRows<KP, V> {}
unsafe impl<KP: PersistedKey, V: AggregationValue + ?Sized> Sync for PartitionRows<KP, V> {}

impl<KP: PersistedKey, V: AggregationValue + ?Sized> PartitionRows<KP, V> {
    fn new(
        first_slab: u32,
        rows_in_slabs: usize,
        spilled: Vec<SpilledSlab>,
        spill_file: Option<LocalFile>,
        row_size: usize,
    ) -> Self {
        let bytes_spilled: usize = spilled.iter().map(|handle| handle.slab.size()).sum();
        assert!(
            spill_file.is_some() || spilled.is_empty(),
            "a partition with spilled slabs has the file they went to"
        );
        let spill = spill_file.map(|file| {
            Box::new(SpilledPartitionRows {
                handles: spilled,
                resident: Vec::new(),
                file,
                on_disk: None,
            })
        });
        Self {
            rows: rows_in_slabs + bytes_spilled / row_size,
            first_slab,
            spill,
            row_size,
            _phantom: PhantomData,
        }
    }

    /// The partition's slabs in memory, each with its row count: the chain
    /// from its first slab through the worker's slab list, then the spilled
    /// slabs found resident when the partition was resolved.
    ///
    /// SAFETY: `slabs` is the worker's whole slab list, shared with the jobs
    /// of the other partitions, which empty their own partitions' entries as
    /// they release them; this reads only the entries of this partition's
    /// chain, which only this partition's job touches (see the `Sync` impl
    /// of `PartitionBuffers`).
    fn slabs<'a>(
        &'a self,
        slabs: &'a [UnsafeCell<SlabEntry>],
    ) -> impl Iterator<Item = (&'a FrozenSlab, usize)> + 'a {
        let mut next = self.first_slab;
        let chain = std::iter::from_fn(move || {
            while next != NO_SLAB {
                let entry = unsafe { &*slabs[next as usize].get() };
                next = entry.next;
                // The chain's entries lie wherever the slabs happened to
                // close, so the next one is a cache miss; fetching it now
                // hides the miss under the scan of this slab's rows.
                if next != NO_SLAB {
                    prefetch_l1_line(slabs.as_ptr().wrapping_add(next as usize) as *const u8);
                }
                if let Some(slab) = &entry.slab {
                    return Some((slab, entry.rows));
                }
            }
            None
        });
        chain.chain(
            self.spill
                .iter()
                .flat_map(|spill| spill.resident.iter())
                .map(|slab| (&slab.slab, slab.rows)),
        )
    }

    /// Settle where the partition's spilled rows are read from, now that the
    /// merge is about to read them: a slab whose buffer is still resident is
    /// read from memory, and holding the upgraded handle keeps it there until
    /// these rows are dropped; a slab whose buffer was evicted is loaded from
    /// the partition's file. A partition's slabs were appended to its file
    /// one after another, so evicted slabs that are neighbours there are
    /// loaded as one stretch.
    pub fn resolve_spilled(&mut self) {
        let Some(spill) = &mut self.spill else {
            return;
        };
        let mut ranges = Vec::new();
        for handle in spill.handles.drain(..) {
            match handle.slab.upgrade() {
                Some(slab) => spill.resident.push(PartitionSlab {
                    rows: slab.size() / self.row_size,
                    slab,
                }),
                None => ranges.push(StoredSlab {
                    start: handle.file_offset as usize,
                    stored_len: handle.stored_len,
                    row_bytes: handle.slab.size(),
                }),
            }
        }
        if !ranges.is_empty() {
            spill.on_disk = Some(OnDiskRows {
                file: spill.file.clone(),
                stretches: join_adjacent_slabs(ranges, BUFFER_SIZE),
            });
        }
    }

    /// Number of rows in the partition, in memory and on disk together.
    pub fn len(&self) -> usize {
        self.rows
    }

    /// The partition's first slab in the worker's slab list, `NO_SLAB` if it
    /// has none; its slabs chain from there.
    pub fn first_slab(&self) -> u32 {
        self.first_slab
    }

    /// The rows that have to be loaded from disk before the partition can be
    /// merged, if any.
    pub fn on_disk(&self) -> Option<&OnDiskRows> {
        self.spill.as_ref()?.on_disk.as_ref()
    }

    /// Visits every row in memory, given the worker's slab list. Rows on
    /// disk are visited through [`for_each_loaded`](Self::for_each_loaded)
    /// once they have been read.
    #[inline(always)]
    pub fn for_each(
        &self,
        slabs: &[UnsafeCell<SlabEntry>],
        layout: ScatterLayout<V>,
        mut f: impl FnMut(u64, &KP, &V),
    ) {
        for (slab, rows) in self.slabs(slabs) {
            let mut row = slab.as_slice().as_ptr();
            for _ in 0..rows {
                unsafe {
                    let hash = *(row.add(layout.hash_offset) as *const u64);
                    let key = &*(row.add(layout.key_offset) as *const KP);
                    f(
                        hash,
                        key,
                        V::from_entry(row.add(layout.value_offset), layout.metadata),
                    );
                    row = row.add(layout.stride);
                }
            }
        }
    }

    /// Visits every row in `loaded`, the data read back for this partition's
    /// [`on_disk`](Self::on_disk) ranges. Each range holds whole rows, but the
    /// read may hand a range back in several pieces, so a row that straddles
    /// two pieces, or sits in a piece whose address is not aligned for a row,
    /// is copied into `row_scratch` first. The scratch must hold one row and
    /// be aligned for it.
    pub fn for_each_loaded(
        layout: ScatterLayout<V>,
        loaded: &[ReadData],
        row_scratch: &mut [u8],
        mut f: impl FnMut(u64, &KP, &V),
    ) {
        assert!(row_scratch.len() >= layout.stride);
        assert!((row_scratch.as_ptr() as usize).is_multiple_of(layout.align));
        let mut visit = |row: *const u8| unsafe {
            let hash = *(row.add(layout.hash_offset) as *const u64);
            let key = &*(row.add(layout.key_offset) as *const KP);
            f(
                hash,
                key,
                V::from_entry(row.add(layout.value_offset), layout.metadata),
            );
        };
        for range in loaded {
            let mut pieces = range.bytes.iter().map(|piece| piece.as_ref()).peekable();
            // Bytes of a row that began at the end of the previous piece.
            let mut carried = 0;
            while let Some(piece) = pieces.next() {
                let mut rest = piece;
                if carried > 0 {
                    let needed = layout.stride - carried;
                    row_scratch[carried..layout.stride].copy_from_slice(&rest[..needed]);
                    visit(row_scratch.as_ptr());
                    rest = &rest[needed..];
                    carried = 0;
                }
                let whole_rows = rest.len() / layout.stride;
                let aligned = (rest.as_ptr() as usize).is_multiple_of(layout.align);
                for row in rest.chunks_exact(layout.stride).take(whole_rows) {
                    if aligned {
                        visit(row.as_ptr());
                    } else {
                        row_scratch[..layout.stride].copy_from_slice(row);
                        visit(row_scratch.as_ptr());
                    }
                }
                let tail = &rest[whole_rows * layout.stride..];
                if !tail.is_empty() {
                    assert!(
                        pieces.peek().is_some(),
                        "a range read back from a spill file holds whole rows"
                    );
                    row_scratch[..tail.len()].copy_from_slice(tail);
                    carried = tail.len();
                }
            }
        }
    }

    /// Visits rows as [`for_each`](Self::for_each) does and exposes a future
    /// row for software prefetching.
    #[inline(always)]
    pub fn for_each_prefetched<const AHEAD: usize>(
        &self,
        slabs: &[UnsafeCell<SlabEntry>],
        layout: ScatterLayout<V>,
        mut f: impl FnMut(u64, &KP, &V, Option<(u64, &KP)>),
    ) {
        for (slab, rows) in self.slabs(slabs) {
            let mut row = slab.as_slice().as_ptr();
            for i in 0..rows {
                unsafe {
                    let hash = *(row.add(layout.hash_offset) as *const u64);
                    let key = &*(row.add(layout.key_offset) as *const KP);
                    let ahead = (i + AHEAD < rows).then(|| {
                        let ahead_row = row.add(AHEAD * layout.stride);
                        (
                            *(ahead_row.add(layout.hash_offset) as *const u64),
                            &*(ahead_row.add(layout.key_offset) as *const KP),
                        )
                    });
                    f(
                        hash,
                        key,
                        V::from_entry(row.add(layout.value_offset), layout.metadata),
                        ahead,
                    );
                    row = row.add(layout.stride);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operations::unary::group::values::{Compiled, CountSlot};
    use bytes::Bytes;

    type CountValue = Compiled<(CountSlot,), u8>;

    /// A slab stored uncompressed: as many bytes as it has rows.
    fn stored(start: usize, len: usize) -> StoredSlab {
        StoredSlab {
            start,
            stored_len: len,
            row_bytes: len,
        }
    }

    #[test]
    fn slabs_that_follow_one_another_are_joined_up_to_the_longest_allowed() {
        // Three slabs back to back from the start of the file, each taking
        // one or two blocks, then one further on. Given out of order.
        let slabs = vec![
            stored(3 * 4096, 100),
            stored(0, 4000),
            stored(4096, 5000),
            stored(6 * 4096, 4096),
        ];

        let stretches = join_adjacent_slabs(slabs, 3 * 4096);

        assert_eq!(
            stretches,
            [
                OnDiskStretch {
                    range: FileRange::new(0, 3 * 4096),
                    slabs: vec![stored(0, 4000), stored(4096, 5000)],
                },
                OnDiskStretch {
                    range: FileRange::new(3 * 4096, 4096),
                    slabs: vec![stored(0, 100)],
                },
                OnDiskStretch {
                    range: FileRange::new(6 * 4096, 4096),
                    slabs: vec![stored(0, 4096)],
                },
            ]
        );
    }

    #[test]
    fn slabs_packed_inside_blocks_are_read_as_the_whole_blocks_around_them() {
        // Two compressed slabs packed one after the other, the first starting
        // partway into a block and the second ending in the next one.
        let slabs = vec![
            StoredSlab {
                start: 5000,
                stored_len: 3000,
                row_bytes: 9000,
            },
            StoredSlab {
                start: 8000,
                stored_len: 1000,
                row_bytes: 7000,
            },
        ];

        let stretches = join_adjacent_slabs(slabs.clone(), 1 << 20);

        assert_eq!(
            stretches,
            [OnDiskStretch {
                range: FileRange::new(4096, 2 * 4096),
                slabs: vec![
                    StoredSlab {
                        start: 5000 - 4096,
                        ..slabs[0]
                    },
                    StoredSlab {
                        start: 8000 - 4096,
                        ..slabs[1]
                    },
                ],
            }]
        );
    }

    #[test]
    fn stored_slabs_are_cut_out_of_a_stretch_without_what_surrounds_them() {
        let stretch = OnDiskStretch {
            range: FileRange::new(0, 3 * 4096),
            slabs: vec![stored(0, 3), stored(4096, 4098)],
        };
        let mut read_back = vec![0u8; 3 * 4096];
        read_back[..3].fill(1);
        read_back[4096..4096 + 4098].fill(2);
        let read_back = Bytes::from(read_back);

        let cut: Vec<(Bytes, usize)> = stretch.cut_stored_slabs(&read_back).collect();

        assert_eq!(cut.len(), 2);
        assert_eq!((&cut[0].0[..], cut[0].1), (&[1u8; 3][..], 3));
        assert_eq!((&cut[1].0[..], cut[1].1), (&[2u8; 4098][..], 4098));
    }

    /// Rows of `hash | key | count` as they would be read back from a spill
    /// file: `rows` of them, cut into pieces at `cuts`.
    fn rows_read_back(layout: ScatterLayout<CountValue>, rows: u64, cuts: &[usize]) -> ReadData {
        let mut bytes = vec![0u8; layout.stride() * rows as usize];
        for row in 0..rows {
            let start = row as usize * layout.stride();
            bytes[start + layout.hash_offset..start + layout.hash_offset + 8]
                .copy_from_slice(&row.to_ne_bytes());
            bytes[start + layout.key_offset..start + layout.key_offset + 4]
                .copy_from_slice(&(row as i32 * 10).to_ne_bytes());
        }
        let mut pieces = Vec::new();
        let mut from = 0;
        for &cut in cuts {
            pieces.push(Bytes::copy_from_slice(&bytes[from..cut]));
            from = cut;
        }
        pieces.push(Bytes::copy_from_slice(&bytes[from..]));
        ReadData {
            offset: 0,
            bytes: pieces,
        }
    }

    #[test]
    fn rows_read_back_in_pieces_are_visited_whole_and_in_order() {
        let layout = ScatterLayout::<CountValue>::new::<i32, 0>(&());
        // Cut inside the second row and exactly on the boundary after the third.
        let loaded = [rows_read_back(
            layout,
            5,
            &[layout.stride() + 3, 3 * layout.stride()],
        )];
        // Scratch aligned for any row: `u128` words cover every field type.
        let mut scratch_words = vec![0u128; layout.stride().div_ceil(16)];
        let row_scratch = unsafe {
            std::slice::from_raw_parts_mut(
                scratch_words.as_mut_ptr() as *mut u8,
                scratch_words.len() * 16,
            )
        };
        let mut seen = Vec::new();

        PartitionRows::<i32, CountValue>::for_each_loaded(
            layout,
            &loaded,
            row_scratch,
            |hash, key, _| seen.push((hash, *key)),
        );

        assert_eq!(seen, [(0, 0), (1, 10), (2, 20), (3, 30), (4, 40)]);
    }
}
