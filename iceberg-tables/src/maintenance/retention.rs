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
//! metadata files for as long as it is refused. Reading it and committing
//! to it are not affected. Branches and
//! tags are tracked in <https://github.com/pivotlake/pivot/issues/101>.
//!
//! A previous metadata file is kept by the same window: it stays in the
//! table's store until the file that replaced it is older than the window,
//! and no count of newer files deletes it sooner. A writer that loaded a
//! version inside the window therefore finds the file after it still in
//! place, which is how it learns that it lost.
//!
//! The metadata log does not decide what is kept. A commit caps it at the
//! table's `write.metadata.previous-versions-max` property, 100 when unset,
//! and deletes nothing for an entry it gives up, so a table committed to
//! more often than that in a window has files in place that its current
//! log does not name, and a table left alone names files that are gone.
//! The files are found by following the logs back
//! ([`Table::collect_expired_metadata_files`]): each metadata file names
//! the ones before it, so the oldest entry of one log leads to the log
//! before it. They are deleted oldest first, which leaves the files in
//! place one unbroken run up to the current one whenever a round stops,
//! and the next round finds the oldest of them the same way. No version is
//! committed for it.

use std::collections::HashSet;
use std::time::Duration;

use iceberg::spec::{MAIN_BRANCH, MetadataLog, SnapshotRef, TableMetadata, TableProperties};
use object_storage::ObjectPath;
use serde::Deserialize;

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

    /// The previous metadata files to delete as of `now_ms`, oldest first:
    /// every one still in the table's store whose successor was written
    /// longer ago than the retention window, whether or not this version's
    /// metadata log names it. Each is named as the table names a file.
    ///
    /// They are found by following the metadata logs back from this
    /// version's. The successor of a log's entry is the file of the next
    /// entry or, for the newest entry, the file that holds the log.
    /// Successors are taken in the logs' order, whatever clocks dated them,
    /// and files are given up from the oldest only: the first file still
    /// inside the window keeps every file after it. The oldest entry of a
    /// log is read for the log before it, until a file has no log or is not
    /// in the store, which is where an earlier round stopped deleting: the
    /// files in place are taken to be one unbroken run up to the current
    /// one, so the oldest of them is searched for among the entries of the
    /// last log read, with nothing of them read.
    ///
    /// Deleting them in the order given keeps that run unbroken, so a round
    /// that stops part way leaves nothing a later one does not find.
    /// Nothing is deleted here, and nothing is committed.
    ///
    /// Nothing expires in a table that turned `gc.enabled` off. A table
    /// whose history is not linear is refused as its snapshots are
    /// ([`expired_snapshot_ids`](Self::expired_snapshot_ids)): nothing of
    /// such a table is deleted.
    pub fn collect_expired_metadata_files(&self, now_ms: i64) -> Result<Vec<ObjectPath>> {
        let metadata = self.metadata();
        if !self.is_gc_enabled()? {
            return Ok(Vec::new());
        }
        list_sorted_snapshots(&self.name().to_string(), metadata)?;
        let retention_ms =
            i64::try_from(snapshot_retention(metadata)?.as_millis()).unwrap_or(i64::MAX);
        let location = self.location();

        // Newest first, as the logs are followed back.
        let mut expired: Vec<String> = Vec::new();
        let mut log = metadata.metadata_log().to_vec();
        let mut log_written_ms = metadata.last_updated_ms();
        while let Some(oldest) = log.first() {
            // How many of this log's entries end `expired`: its oldest ones.
            let mut expired_in_log = 0;
            let mut successor_timestamp_ms = log_written_ms;
            for entry in log.iter().rev() {
                let past_window = successor_timestamp_ms.saturating_add(retention_ms) <= now_ms;
                successor_timestamp_ms = entry.timestamp_ms;
                if past_window {
                    expired.push(entry.metadata_file.clone());
                    expired_in_log += 1;
                } else {
                    expired.clear();
                    expired_in_log = 0;
                }
            }
            let Some(bytes) = location.find_object_at_uri(&oldest.metadata_file)? else {
                // The oldest file in place is one of this log's expired
                // entries or a file after them: the entries before it are
                // gone, and the ones from it on are in place.
                let mut missing = usize::from(expired_in_log > 0);
                let mut in_place = expired_in_log;
                while missing < in_place {
                    let middle = missing + (in_place - missing) / 2;
                    if location.has_object_at_uri(&log[middle].metadata_file)? {
                        in_place = middle;
                    } else {
                        missing = middle + 1;
                    }
                }
                expired.truncate(expired.len() - missing);
                break;
            };
            let older: LoggedMetadataFiles = serde_json::from_slice(&bytes)?;
            log_written_ms = oldest.timestamp_ms;
            log = older.metadata_log;
        }
        expired
            .iter()
            .rev()
            .map(|uri| location.find_path_for_uri(uri))
            .collect()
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

/// What a walk back through a table's metadata files reads of one: its
/// metadata log, oldest entry first.
#[derive(Deserialize)]
struct LoggedMetadataFiles {
    #[serde(rename = "metadata-log", default)]
    metadata_log: Vec<MetadataLog>,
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
