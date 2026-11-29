//! [`Cache<V>`]: entries of one derived form, packed into shared ring slots.
//!
//! ```text
//!   files: FileMap                       tenants: SlotTenants        ring
//!   file A ─┬─ 4096  → Entry{ extents:[(17,0,700k)],  meta }    slot 17: [A@4096, A@90000]
//!           └─ 90000 → Entry{ extents:[(17,700k,1.3M)], meta }
//!   file B ─── 0     → Entry{ extents:[(17,2M-97k,97k),(42,0,50k)], meta }   slot 42: [B@0]
//! ```
//!
//! An entry at rest holds no pin, only placements, so the clock can take any
//! slot. The map insert is what publishes an entry: the builder writes the
//! bytes, then `insert` takes the file's write lock and adds the entry, so the
//! lock is the happens-before between the writes and any reader; no validity
//! bitmap is needed.
//!
//! Eviction takes a whole slot and drops every entry with bytes in it. An
//! entry straddling into another slot dies whole; its bytes there become dead
//! space until that slot is itself reclaimed. Each view pins exactly the slots
//! it reads, so a view stays valid however long it is held.
//!
//! A reader that knows it will not ask for an entry again can drop it (see
//! [`Cache::drop_entry`]). A slot goes back to the free pool as soon as no
//! entry is left in it and nothing reads it, instead of lying at rest until
//! the clock takes it: the clock counts each slot's entries, and the cache
//! changes that count under the lock of the table it lists the entry in or
//! takes it out of.

use crate::env::get_env_var_with_default;
use crate::io::OpenFile;
use crate::memory::cache::cached::Cached;
use crate::memory::cache::file_map::FileMap;
use crate::memory::cache::fill::{CacheFill, CarvedSlab, SlotExtent};
use crate::memory::cache::id::CacheId;
use crate::memory::cache::ring_cache::{Reclaimed, RingCache, SourceRange};
use crate::memory::cache::slot_tenants::SlotTenants;
use crate::memory::context::memory_ctx;
use crate::memory::slab::{FrozenSlab, Slab, SlabBacking};
use crate::memory::write_buffer::ProbedSlot;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Identity of a cache entry: the file bytes it was derived from. The map key
/// is `(file, offset)`; `span` is checked on lookup so an entry derived from a
/// differently sized region at the same offset (an earlier version of the
/// file) is never served.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct CacheKey {
    pub file: OpenFile,
    pub offset: usize,
    pub span: usize,
}

impl CacheKey {
    pub fn new(file: OpenFile, offset: usize, span: usize) -> Self {
        Self { file, offset, span }
    }
}

/// One segment of a range lookup, in file order.
pub enum Segment<V> {
    /// An entry the cache holds over `[offset, offset + span)`, rebuilt and
    /// pinned for as long as it is held.
    Cached {
        offset: usize,
        span: usize,
        value: V,
    },
    /// A stretch of the range no entry covers.
    Gap { offset: usize, len: usize },
}

/// A cached value at rest: where its bytes are and what rebuilding it needs.
struct Entry<V: Cached> {
    /// The source span, from the key, for the lookup check and for walking a
    /// range in file order.
    span: usize,
    extents: Vec<SlotExtent>,
    meta: V::Meta,
}

impl<V: Cached> Entry<V> {
    /// Pin every extent's slot, touch the clock, and rebuild the value. `None`
    /// (no pins kept) if any slot is mid-reclaim.
    fn pin_and_rebuild(&self) -> Option<V> {
        let mut slabs = Vec::with_capacity(self.extents.len());
        for extent in &self.extents {
            let pin = std::sync::Arc::new(memory_ctx().ring().try_read(extent.slot as usize)?);
            memory_ctx().clock().touch(extent.slot as usize);
            let ptr = unsafe { (pin.ptr as *mut u8).add(extent.offset as usize) };
            slabs.push(Slab::new(ptr, extent.len as usize, SlabBacking::Cached(pin)).freeze());
        }
        Some(V::from_slabs(&self.meta, slabs))
    }

    fn lives_in(&self, slot: usize) -> bool {
        self.extents
            .iter()
            .any(|extent| extent.slot as usize == slot)
    }
}

/// One file's entries, by source offset.
type EntryMap<V> = BTreeMap<usize, Entry<V>>;

pub struct Cache<V: Cached> {
    id: CacheId,
    files: FileMap<EntryMap<V>>,
    tenants: SlotTenants<CacheKey>,
    /// Entries across every file; the cold fast path of `get_range`.
    entries: AtomicUsize,
    /// When off, `insert` builds into working memory and `get` always misses.
    enabled: bool,
}

impl<V: Cached> Cache<V> {
    /// `slot_count` is the ring's size. `kill_switch` names the environment
    /// variable that disables the cache (default on).
    pub fn new(id: CacheId, slot_count: usize, kill_switch: &str) -> Self {
        Self::with_enabled(id, slot_count, get_env_var_with_default(kill_switch, true))
    }

    pub fn with_enabled(id: CacheId, slot_count: usize, enabled: bool) -> Self {
        Self {
            id,
            files: FileMap::new(),
            tenants: SlotTenants::new(slot_count),
            entries: AtomicUsize::new(0),
            enabled,
        }
    }

    /// Build the entry for `key` straight into the cache and return it. The
    /// builder carves slabs from the fill and writes them; the slabs it
    /// carved, in order, are what the value is rebuilt over. A builder error
    /// caches nothing: the carved bytes stay dead until their slots recycle.
    /// A key already cached by then (a duplicate-insert race) keeps the
    /// incumbent; the freshly built value is still returned, readable.
    pub fn insert<E>(
        &self,
        key: CacheKey,
        build: impl FnOnce(&mut CacheFill) -> Result<V::Meta, E>,
    ) -> Result<V, E> {
        if !self.enabled {
            let mut fill = CacheFill::transient();
            let meta = build(&mut fill)?;
            return Ok(V::from_slabs(
                &meta,
                Self::collect_slabs(fill.into_carved_slabs()),
            ));
        }
        let cursor = memory_ctx().fill_cursor(self.id);
        let mut fill = CacheFill::packed(self.id, cursor, &self.tenants, &key);
        let meta = build(&mut fill)?;
        let carved = fill.into_carved_slabs();
        let extents = carved
            .iter()
            .map(|carved| carved.extent.expect("a packed fill places every slab"))
            .collect();
        let value = V::from_slabs(&meta, Self::collect_slabs(carved));
        self.claim(key, extents, meta);
        Ok(value)
    }

    fn collect_slabs(carved: Vec<CarvedSlab>) -> Vec<FrozenSlab> {
        carved.into_iter().map(|carved| carved.slab).collect()
    }

    /// Publish the entry under the file's write lock. A key whose offset is
    /// already present loses: the incumbent stays.
    fn claim(&self, key: CacheKey, extents: Vec<SlotExtent>, meta: V::Meta) {
        let inserted = self.files.with_table_or_create(&key.file, |table| {
            if table.contains_key(&key.offset) {
                return false;
            }
            for extent in &extents {
                memory_ctx().clock().count_entry_added(extent.slot as usize);
            }
            table.insert(
                key.offset,
                Entry {
                    span: key.span,
                    extents,
                    meta,
                },
            );
            true
        });
        if inserted {
            self.entries.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// The entry for `key`, pinned and rebuilt. Misses if absent, if the
    /// cached span differs from `key.span`, or if a slot is mid-reclaim.
    pub fn get(&self, key: &CacheKey) -> Option<V> {
        if !self.enabled {
            return None;
        }
        self.files
            .with_table(&key.file, |table| {
                table
                    .get(&key.offset)
                    .filter(|entry| entry.span == key.span)
                    .and_then(Entry::pin_and_rebuild)
            })
            .flatten()
    }

    /// Resolve `[offset, offset + len)` of `file` into segments in file order:
    /// each entry found (pinned) and each stretch between them. Entries are
    /// keyed by the spans the caller derived them from, so the gaps are whole
    /// units of whatever the caller caches (whole pages, for the page cache).
    pub fn get_range(&self, file: &OpenFile, offset: usize, len: usize) -> Vec<Segment<V>> {
        let mut segments = SegmentList::new(offset, len);
        if len == 0 {
            return segments.finish();
        }
        // Cold fast path: nothing is cached anywhere, so skip the locks.
        if !self.enabled || self.is_empty() {
            return segments.finish();
        }
        self.files.with_table(file, |table| {
            for (&entry_offset, entry) in table.range(offset..offset + len) {
                match entry.pin_and_rebuild() {
                    Some(value) => segments.push_cached(entry_offset, entry.span, value),
                    // Mid-reclaim: as good as absent.
                    None => segments.skip(entry_offset, entry.span),
                }
            }
        });
        segments.finish()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.load(Ordering::Relaxed) == 0
    }

    /// Count `entry`, which is being taken out of its file's table, as lying
    /// in none of its slots any more, and add to `emptied_slots` each slot
    /// it was the last entry of. Called under the lock the entry is taken
    /// out under, as the clock asks of every change to a slot's count.
    fn count_entry_removed(entry: &Entry<V>, emptied_slots: &mut Vec<usize>) {
        for extent in &entry.extents {
            if memory_ctx()
                .clock()
                .count_entry_removed(extent.slot as usize)
            {
                emptied_slots.push(extent.slot as usize);
            }
        }
    }

    /// Drop the entry for `key`, which its reader will not ask for again.
    /// Does nothing if the cache holds no such entry.
    ///
    /// A slot the entry was the last one of goes back to the free pool: at
    /// once if nothing reads it, and otherwise when its last reader lets go,
    /// which is often the caller itself, still holding the entry's bytes.
    pub fn drop_entry(&self, key: &CacheKey) {
        if !self.enabled {
            return;
        }
        let mut emptied_slots = Vec::new();
        let has_emptied_file = self.files.with_table_mut(&key.file, |table| {
            let is_cached = table
                .get(&key.offset)
                .is_some_and(|entry| entry.span == key.span);
            if !is_cached {
                return false;
            }
            let entry = table.remove(&key.offset).expect("checked present");
            Self::count_entry_removed(&entry, &mut emptied_slots);
            self.entries.fetch_sub(1, Ordering::Relaxed);
            table.is_empty()
        });
        if has_emptied_file == Some(true) {
            self.files.prune_if_empty(&key.file, BTreeMap::is_empty);
        }
        for slot in emptied_slots {
            self.release_slot_if_emptied(slot);
        }
    }

    /// Drop every entry of `slot` still placed there, returning their source
    /// ranges. Stale tenants (dropped another way, lost races, failed builds,
    /// re-inserted elsewhere) are filtered by the placement check. Sound only
    /// while `slot` is held exclusively.
    ///
    /// An entry that straddled into another slot may have been that slot's
    /// last, so the other slot is released too if nothing reads it.
    fn purge_slot(&self, slot: usize) -> Vec<SourceRange> {
        let mut dropped = Vec::new();
        let mut emptied_files = Vec::new();
        let mut emptied_slots = Vec::new();
        for key in self.tenants.take(slot) {
            let removed = self.files.with_table_mut(&key.file, |table| {
                let still_here = table
                    .get(&key.offset)
                    .is_some_and(|entry| entry.lives_in(slot));
                if !still_here {
                    return None;
                }
                let entry = table.remove(&key.offset).expect("checked present");
                Self::count_entry_removed(&entry, &mut emptied_slots);
                Some((entry.span, table.is_empty()))
            });
            if let Some(Some((span, emptied))) = removed {
                self.entries.fetch_sub(1, Ordering::Relaxed);
                dropped.push(SourceRange::new(key.file.clone(), key.offset, span));
                if emptied {
                    emptied_files.push(key.file);
                }
            }
        }
        for file in emptied_files {
            self.files.prune_if_empty(&file, BTreeMap::is_empty);
        }
        for emptied_slot in emptied_slots {
            if emptied_slot != slot {
                self.release_slot_if_emptied(emptied_slot);
            }
        }
        dropped
    }

    /// Whether the index lists an entry with bytes in `slot`. Reads the
    /// slot's tenants, so only while `slot` is held exclusively.
    fn has_entry_listed_in(&self, slot: usize) -> bool {
        self.tenants.list(slot).iter().any(|key| {
            let lives_here = self.files.with_table(&key.file, |table| {
                table
                    .get(&key.offset)
                    .is_some_and(|entry| entry.lives_in(slot))
            });
            lives_here == Some(true)
        })
    }

    /// Take `slot` exclusively if it is still ours, purge it, release it.
    fn take_slot(&self, slot: usize) -> Option<Reclaimed> {
        // The probe releases the hold in place if anything below unwinds: a
        // slot the cache still references must never reach the free pool.
        let probe = ProbedSlot::new(memory_ctx().ring().try_write(slot)?);
        if memory_ctx().clock().owner(slot) != Some(self.id) {
            return None;
        }
        let dropped = self.purge_slot(slot);
        memory_ctx().clock().release(slot);
        Some(Reclaimed {
            buffer: probe.take_for_reuse(),
            dropped,
        })
    }
}

impl<V: Cached> RingCache for Cache<V> {
    fn id(&self) -> CacheId {
        self.id
    }

    fn reclaim(&self, slot: usize) -> Option<Reclaimed> {
        self.take_slot(slot)
    }

    fn release_slot_if_emptied(&self, slot: usize) {
        let Some(buffer) = memory_ctx().ring().try_write(slot) else {
            return;
        };
        // Dropped without being taken, the probe leaves the slot as it was.
        let probe = ProbedSlot::new(buffer);
        let clock = memory_ctx().clock();
        if clock.owner(slot) != Some(self.id) || clock.count_entries(slot) != 0 {
            return;
        }
        debug_assert!(
            !self.has_entry_listed_in(slot),
            "slot {slot} counts no entry while the index lists one in it"
        );
        self.tenants.clear(slot);
        clock.release(slot);
        drop(probe.take_for_reuse()); // back to the free pool
    }

    fn reinforce_range(&self, range: &SourceRange) {
        if !self.enabled || range.len == 0 {
            return;
        }
        self.files.with_table(&range.file, |table| {
            // An entry starting before the range may still reach into it.
            if let Some((&entry_offset, entry)) = table.range(..range.offset).next_back()
                && entry_offset + entry.span > range.offset
            {
                for extent in &entry.extents {
                    memory_ctx().clock().reinforce(extent.slot as usize);
                }
            }
            for (_, entry) in table.range(range.offset..range.end()) {
                for extent in &entry.extents {
                    memory_ctx().clock().reinforce(extent.slot as usize);
                }
            }
        });
    }

    fn invalidate(&self, file: &OpenFile) {
        let mut emptied_slots = Vec::new();
        self.files.with_table_mut(file, |table| {
            self.entries.fetch_sub(table.len(), Ordering::Relaxed);
            for entry in std::mem::take(table).into_values() {
                Self::count_entry_removed(&entry, &mut emptied_slots);
            }
        });
        self.files.prune_if_empty(file, BTreeMap::is_empty);
        for slot in emptied_slots {
            self.release_slot_if_emptied(slot);
        }
    }

    fn clear(&self) -> usize {
        // Release this worker's fill pin first so its own fill slot can be
        // recycled below rather than skipped as pinned.
        memory_ctx().fill_cursor(self.id).release();
        let mut dropped = 0;
        let mut emptied_slots = Vec::new();
        self.files.drain(|_, table| {
            for entry in table.into_values() {
                dropped += 1;
                Self::count_entry_removed(&entry, &mut emptied_slots);
            }
        });
        self.entries.fetch_sub(dropped, Ordering::Relaxed);
        // A slot a peer still pins (its fill cursor, a reader) goes back when
        // that peer lets go of it; one a peer has packed an entry into since
        // the drain is no longer empty and stays.
        for slot in emptied_slots {
            self.release_slot_if_emptied(slot);
        }
        dropped
    }
}

/// Accumulates a range lookup's segments in file order, filling the stretches
/// between entries with gaps and merging adjacent gaps.
struct SegmentList<V> {
    segments: Vec<Segment<V>>,
    cursor: usize,
    end: usize,
}

impl<V> SegmentList<V> {
    fn new(offset: usize, len: usize) -> Self {
        Self {
            segments: Vec::new(),
            cursor: offset,
            end: offset + len,
        }
    }

    fn push_cached(&mut self, offset: usize, span: usize, value: V) {
        self.push_gap_up_to(offset);
        self.segments.push(Segment::Cached {
            offset,
            span,
            value,
        });
        self.cursor = offset + span;
    }

    /// An entry that could not be used: its span is a gap.
    fn skip(&mut self, offset: usize, span: usize) {
        self.push_gap_up_to(offset + span);
    }

    fn push_gap_up_to(&mut self, offset: usize) {
        let len = offset.saturating_sub(self.cursor);
        if len == 0 {
            return;
        }
        match self.segments.last_mut() {
            Some(Segment::Gap { len: previous, .. }) => *previous += len,
            _ => self.segments.push(Segment::Gap {
                offset: self.cursor,
                len,
            }),
        }
        self.cursor = offset;
    }

    fn finish(mut self) -> Vec<Segment<V>> {
        self.push_gap_up_to(self.end);
        self.segments
    }
}
