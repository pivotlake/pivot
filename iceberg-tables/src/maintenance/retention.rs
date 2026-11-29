//! How long a managed table keeps what its current snapshot no longer
//! references, and which snapshots and previous metadata files have outlived
//! that.
//!
//! A snapshot stays readable while a reader that loaded it may still be
//! reading: at least until its successor is older than the table's
//! retention window. Expiring it deletes the files only it used, so the
//! window is the only rule: no count of newer snapshots expires one that a
//! reader inside the window may hold. A table whose `gc.enabled` property
//! is `false` expires nothing.
//!
//! A table's history is taken to be linear: its current snapshot and that
//! snapshot's ancestors, oldest first, each the parent of the next, which
//! is its successor. A linear history gives up snapshots from its oldest
//! only: a snapshot expires when its successor is older than the window
//! and every snapshot before it has expired, so what expires is every
//! snapshot before the first one still inside the window. In a history
//! whose snapshots are each dated after their parent, as Pivot dates every
//! one it commits, the second condition follows from the first: it decides
//! only where the clocks of a table's writers disagreed. Deleting what the
//! expired snapshots retired ([`expired_objects`](super::expired_objects))
//! relies on the same linear history. A table whose history is not linear,
//! because it has a branch or a tag besides `main` or a snapshot that is
//! not an ancestor of the current one, is refused on every round, and
//! nothing of it expires: what its expired snapshots retired could not be
//! told from what the rest of it still reads. It keeps its previous
//! metadata files and every entry of its metadata log for as long as it is
//! refused. Reading it and committing to it are not affected. Branches and
//! tags are tracked in <https://github.com/pivotlake/pivot/issues/101>.
//!
//! A previous metadata file is kept by the window and by a count, whichever
//! keeps it longer. The metadata log names it until the file that replaced
//! it is older than the window, and no count of newer files drops it
//! sooner: a writer that loaded a version inside the window therefore finds
//! the file after it still in place, which is how it learns that it lost.
//! Past the window the log still names it while it is among the newest
//! files the table's `write.metadata.previous-versions-max` property counts,
//! 100 when unset, so a table committed to less often than that in a window
//! keeps as many previous files as a writer that caps its log by the
//! property alone.
//!
//! The log names every previous metadata file still in storage. What an
//! expiry leaves to delete is found from the table's metadata, with no
//! listing of its directory, so a file whose entry left the log in a commit
//! that deleted nothing would never be deleted. Entries are therefore
//! dropped by an expiry's commit only, which hands them back to be deleted.
//!
//! That commit adds the file of the version it is built on to the log. One
//! that dropped a single entry would leave the log as long as it found it,
//! and the entry it added would be the next to outlive the window: a table
//! nobody writes to would commit a version every window. The log alone is
//! therefore a reason to commit only when the commit leaves it shorter,
//! which is when it drops two entries or more. A commit that drops a
//! snapshot drops with it whatever entries have outlived the window and the
//! count, be it one.

use std::collections::HashSet;
use std::time::Duration;

use iceberg::spec::{MAIN_BRANCH, SnapshotRef, TableMetadata, TableProperties};

use crate::table::Table;
use crate::{Error, Result};

/// The table property holding the retention window in milliseconds, under
/// the name Iceberg's own expiry reads.
pub const SNAPSHOT_RETENTION_PROPERTY: &str = "history.expire.max-snapshot-age-ms";
/// The retention window of a table that sets none: how long a reader may
/// keep reading a snapshot after a later commit retired its files.
pub const DEFAULT_SNAPSHOT_RETENTION: Duration = Duration::from_secs(4 * 60 * 60);

impl Table {
    /// The table's retention window: its own property, or the default.
    pub fn snapshot_retention(&self) -> Result<Duration> {
        snapshot_retention(self.metadata())
    }

    /// The snapshots that have expired as of `now_ms`, oldest first: the
    /// oldest snapshots of the table's linear history, each one's successor
    /// older than the retention window. Successors are taken in the
    /// history's order, whatever clocks dated them, and the history gives
    /// up snapshots from its oldest only: the first snapshot still inside
    /// the window keeps every snapshot after it. What expires is therefore
    /// the nearest ancestors of the oldest snapshot kept, none of them kept
    /// itself, which is what
    /// [`collect_expired_objects`](Self::collect_expired_objects) finds the
    /// retired files of. The current snapshot never expires, and nothing
    /// expires in a table that turned `gc.enabled` off.
    ///
    /// A table whose history is not linear is refused
    /// ([`Error::NonLinearHistory`]): it has a branch or a tag besides
    /// `main`, or a snapshot that is not an ancestor of the current one.
    pub fn expired_snapshot_ids(&self, now_ms: i64) -> Result<Vec<i64>> {
        let metadata = self.metadata();
        if !self.is_gc_enabled()? {
            return Ok(Vec::new());
        }
        let snapshots = list_sorted_snapshots(&self.name().to_string(), metadata)?;
        let retention_ms =
            i64::try_from(snapshot_retention(metadata)?.as_millis()).unwrap_or(i64::MAX);
        let mut expired = Vec::new();
        for (snapshot, successor) in snapshots.iter().zip(snapshots.iter().skip(1)) {
            let past_window = successor.timestamp_ms().saturating_add(retention_ms) <= now_ms;
            if !past_window {
                break;
            }
            expired.push(snapshot.snapshot_id());
        }
        Ok(expired)
    }

    /// The previous metadata files an expiry as of `now_ms` drops from the
    /// metadata log, as the log names them, oldest first: the entries that
    /// have outlived both the window and the count.
    ///
    /// An entry has outlived the window when its successor, the file of the
    /// next entry or, for the newest entry, this version's own metadata
    /// file, was written longer ago than the retention window. Successors
    /// are taken in the log's order, whatever clocks dated them, and the log
    /// gives up entries from its oldest only: the first entry still inside
    /// the window keeps every entry after it.
    ///
    /// The count is the table's `write.metadata.previous-versions-max`
    /// property. The version an expiry commits names this version's file
    /// too, so the newest entries, one fewer than the count, are kept
    /// whatever their age: that version's log then names as many files as
    /// the property counts, and beyond them only files still inside the
    /// window.
    ///
    /// One file alone is no reason to commit an expiry
    /// ([`expire_snapshots`](Self::expire_snapshots)), which drops it with
    /// a snapshot or once a second file joins it. Nothing is dropped in a
    /// table that turned `gc.enabled` off.
    ///
    /// A table whose history is not linear is refused as its snapshots
    /// are ([`expired_snapshot_ids`](Self::expired_snapshot_ids)): nothing
    /// of such a table is deleted, so its log gives up no file either.
    pub fn expired_metadata_files(&self, now_ms: i64) -> Result<Vec<String>> {
        let metadata = self.metadata();
        if !self.is_gc_enabled()? {
            return Ok(Vec::new());
        }
        list_sorted_snapshots(&self.name().to_string(), metadata)?;
        let retention_ms =
            i64::try_from(snapshot_retention(metadata)?.as_millis()).unwrap_or(i64::MAX);
        let log = metadata.metadata_log();
        let newest_kept_whatever_their_age = read_previous_versions_max(metadata)? - 1;
        let oldest_past_the_count = log.len().saturating_sub(newest_kept_whatever_their_age);
        let successor_timestamps_ms = log
            .iter()
            .skip(1)
            .map(|entry| entry.timestamp_ms)
            .chain(std::iter::once(metadata.last_updated_ms()));
        let mut expired = Vec::new();
        for (entry, successor_timestamp_ms) in log
            .iter()
            .zip(successor_timestamps_ms)
            .take(oldest_past_the_count)
        {
            let past_window = successor_timestamp_ms.saturating_add(retention_ms) <= now_ms;
            if !past_window {
                break;
            }
            expired.push(entry.metadata_file.clone());
        }
        Ok(expired)
    }

    /// Whether the table lets its snapshots expire and its unused files be
    /// deleted: its `gc.enabled` property, `true` when unset.
    pub fn is_gc_enabled(&self) -> Result<bool> {
        match self
            .metadata()
            .properties()
            .get(TableProperties::PROPERTY_GC_ENABLED)
        {
            None => Ok(TableProperties::PROPERTY_GC_ENABLED_DEFAULT),
            Some(raw) => raw.parse::<bool>().map_err(|_| Error::MalformedProperty {
                property: TableProperties::PROPERTY_GC_ENABLED.to_string(),
                message: format!("`{raw}` is neither `true` nor `false`"),
            }),
        }
    }
}

/// The retention window of the table `metadata` describes: its own property,
/// or the default. Asked of a metadata document alone by a catalog judging
/// the age of a commit's base, which holds no [`Table`].
pub fn snapshot_retention(metadata: &TableMetadata) -> Result<Duration> {
    match metadata.properties().get(SNAPSHOT_RETENTION_PROPERTY) {
        None => Ok(DEFAULT_SNAPSHOT_RETENTION),
        Some(raw) => {
            raw.parse::<u64>()
                .map(Duration::from_millis)
                .map_err(|_| Error::MalformedProperty {
                    property: SNAPSHOT_RETENTION_PROPERTY.to_string(),
                    message: format!("`{raw}` is not a number of milliseconds"),
                })
        }
    }
}

/// How many previous metadata files the table `metadata` describes keeps in
/// its log whatever their age: its `write.metadata.previous-versions-max`
/// property, or Iceberg's default of 100. A count below one is one, as
/// Iceberg's writers read it: a version names at least the file it replaced.
fn read_previous_versions_max(metadata: &TableMetadata) -> Result<usize> {
    let property = TableProperties::PROPERTY_METADATA_PREVIOUS_VERSIONS_MAX;
    match metadata.properties().get(property) {
        None => Ok(TableProperties::PROPERTY_METADATA_PREVIOUS_VERSIONS_MAX_DEFAULT),
        Some(raw) => {
            let count = raw.parse::<i64>().map_err(|_| Error::MalformedProperty {
                property: property.to_string(),
                message: format!("`{raw}` is not a whole number"),
            })?;
            Ok(usize::try_from(count.max(1)).unwrap_or(usize::MAX))
        }
    }
}

/// The snapshots of the table `metadata` describes, which errors name
/// `table`, oldest first: every snapshot from the oldest to the current
/// one, each the parent of the next, and none for a table without a
/// snapshot. They are told from the metadata alone, with nothing read. The
/// table is refused ([`Error::NonLinearHistory`]) when it has a branch or a
/// tag besides `main`, or a snapshot that is neither the current one nor an
/// ancestor of it: one that following parents from the current snapshot
/// does not reach, which is one whose parent the metadata no longer holds
/// as much as one written beside the current snapshot's ancestors.
pub(crate) fn list_sorted_snapshots<'m>(
    table: &str,
    metadata: &'m TableMetadata,
) -> Result<Vec<&'m SnapshotRef>> {
    let refuse = |reason: String| Error::NonLinearHistory {
        table: table.to_string(),
        reason,
    };
    let mut other_references: Vec<(&str, bool)> = metadata
        .refs()
        .iter()
        .filter(|(name, _)| name.as_str() != MAIN_BRANCH)
        .map(|(name, reference)| (name.as_str(), reference.is_branch()))
        .collect();
    other_references.sort_unstable();
    if let Some((name, is_branch)) = other_references.first() {
        let kind = if *is_branch { "branch" } else { "tag" };
        return Err(refuse(format!(
            "it has the {kind} `{name}` besides `{MAIN_BRANCH}`"
        )));
    }

    let snapshot_count = metadata.snapshots().len();
    let mut snapshots: Vec<&SnapshotRef> = Vec::with_capacity(snapshot_count);
    let mut next = metadata.current_snapshot();
    while let Some(snapshot) = next {
        if snapshots.len() == snapshot_count {
            return Err(refuse(
                "the parents of its snapshots form a cycle".to_string(),
            ));
        }
        snapshots.push(snapshot);
        next = snapshot
            .parent_snapshot_id()
            .and_then(|parent_id| metadata.snapshot_by_id(parent_id));
    }
    if snapshots.len() < snapshot_count {
        let reached_snapshot_ids: HashSet<i64> = snapshots
            .iter()
            .map(|snapshot| snapshot.snapshot_id())
            .collect();
        let unreached_snapshot_id = metadata
            .snapshots()
            .map(|snapshot| snapshot.snapshot_id())
            .filter(|snapshot_id| !reached_snapshot_ids.contains(snapshot_id))
            .min()
            .expect("following parents reached fewer snapshots than the table has");
        return Err(refuse(format!(
            "its snapshot {unreached_snapshot_id} is neither the current snapshot nor an ancestor of it"
        )));
    }
    snapshots.reverse();
    Ok(snapshots)
}
