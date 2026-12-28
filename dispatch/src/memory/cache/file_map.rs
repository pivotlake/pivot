//! [`FileMap`]: a cache's index of what it holds, per file.
//!
//! ```text
//!   [RwLock<HashMap<OpenFile, RwLock<Table>>>; SHARD_COUNT]
//!     │            │                      │
//!     │            │                      └── one file's entries, keyed by file offset
//!     │            └── which of a shard's files have anything cached at all
//!     └── a file's shard, by the file's hash
//! ```
//!
//! Two lock levels so a lookup contends only on its own file, and so the outer
//! maps can be pruned of files that no longer hold anything: they are keyed by
//! an [`OpenFile`], which pins a descriptor or a connection, and a dead entry
//! would keep that alive for every file ever opened.
//!
//! The outer level is many maps, not one: a reader of a lock writes to the
//! lock's word too, so with one map every lookup of every thread would wait
//! for that one word, whichever file it is after. Lookups of different files
//! mostly take different shards' locks.
//!
//! Every access goes through a closure, so no guard ever escapes and the two
//! lock levels are always taken outer-then-inner, in one shard at a time.

use crate::io::OpenFile;
use ahash::{HashMap, RandomState};
use std::sync::{PoisonError, RwLock};

/// How many maps the files are spread over.
const SHARD_COUNT: usize = 256;

/// The files of one shard. Aligned so that no two shards' locks share a
/// cache line.
#[repr(align(128))]
struct Shard<Table> {
    files: RwLock<HashMap<OpenFile, RwLock<Table>>>,
}

pub struct FileMap<Table> {
    shards: Box<[Shard<Table>]>,
    /// Hashes a file to its shard.
    shard_hasher: RandomState,
}

impl<Table: Default> Default for FileMap<Table> {
    fn default() -> Self {
        Self {
            shards: (0..SHARD_COUNT)
                .map(|_| Shard {
                    files: RwLock::new(HashMap::default()),
                })
                .collect(),
            shard_hasher: RandomState::new(),
        }
    }
}

impl<Table: Default> FileMap<Table> {
    pub fn new() -> Self {
        Self::default()
    }

    /// The map of the shard `file` belongs to.
    fn find_shard(&self, file: &OpenFile) -> &RwLock<HashMap<OpenFile, RwLock<Table>>> {
        let shard = self.shard_hasher.hash_one(file) as usize % self.shards.len();
        &self.shards[shard].files
    }

    /// Read `file`'s table, if it has one.
    pub fn with_table<R>(&self, file: &OpenFile, read: impl FnOnce(&Table) -> R) -> Option<R> {
        let files = self.find_shard(file).read().unwrap();
        let table = files.get(file)?.read().unwrap();
        Some(read(&table))
    }

    /// Write `file`'s table, if it has one.
    pub fn with_table_mut<R>(
        &self,
        file: &OpenFile,
        write: impl FnOnce(&mut Table) -> R,
    ) -> Option<R> {
        let files = self.find_shard(file).read().unwrap();
        let mut table = files.get(file)?.write().unwrap();
        Some(write(&mut table))
    }

    /// [`with_table_mut`](Self::with_table_mut) that goes ahead on a lock
    /// another thread poisoned. For callers that run from a `Drop` during an
    /// unwind and must still take their entry out of the map: the table is
    /// only ever read and written under its lock, so a poisoned one holds a
    /// consistent table, and leaving the entry in would be the worse outcome.
    pub fn with_table_mut_tolerating_poison<R>(
        &self,
        file: &OpenFile,
        write: impl FnOnce(&mut Table) -> R,
    ) -> Option<R> {
        let files = self
            .find_shard(file)
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let mut table = files
            .get(file)?
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        Some(write(&mut table))
    }

    /// Write `file`'s table, creating it first if the file has none. The fast
    /// path takes only the outer read lock; a file that was pruned (or never
    /// seen) takes the outer write lock to create its table, with no lock
    /// upgrade in between.
    pub fn with_table_or_create<R>(
        &self,
        file: &OpenFile,
        write: impl FnOnce(&mut Table) -> R,
    ) -> R {
        let shard = self.find_shard(file);
        {
            let files = shard.read().unwrap();
            if let Some(table) = files.get(file) {
                return write(&mut table.write().unwrap());
            }
        }
        let mut files = shard.write().unwrap();
        let table = files.entry(file.clone()).or_default();
        write(table.get_mut().unwrap())
    }

    /// Drop `file`'s entry if its table is empty, re-checking under the outer
    /// write lock so a concurrent insert that just refilled it is kept.
    pub fn prune_if_empty(&self, file: &OpenFile, is_empty: impl Fn(&Table) -> bool) {
        let mut files = self.find_shard(file).write().unwrap();
        if let Some(table) = files.get(file)
            && is_empty(&table.read().unwrap())
        {
            files.remove(file);
        }
    }

    /// Take every table out, leaving the map empty.
    pub fn drain(&self) -> Vec<(OpenFile, Table)> {
        self.shards
            .iter()
            .flat_map(|shard| std::mem::take(&mut *shard.files.write().unwrap()))
            .map(|(file, table)| (file, table.into_inner().unwrap()))
            .collect()
    }

    /// Visit every file's table for writing, one at a time, holding the read
    /// lock of the file's shard meanwhile.
    pub fn for_each_table_mut(&self, mut visit: impl FnMut(&OpenFile, &mut Table)) {
        for shard in self.shards.iter() {
            let files = shard.files.read().unwrap();
            for (file, table) in files.iter() {
                visit(file, &mut table.write().unwrap());
            }
        }
    }

    #[cfg(test)]
    pub fn contains_file(&self, file: &OpenFile) -> bool {
        self.find_shard(file).read().unwrap().contains_key(file)
    }

    /// Poison every shard's lock, for tests of unwind paths.
    #[cfg(test)]
    pub(crate) fn poison(&self) {
        for shard in self.shards.iter() {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _guard = shard.files.write().unwrap();
                panic!("poison the file map lock");
            }));
        }
    }
}
