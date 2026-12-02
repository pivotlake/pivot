//! Physical cleanup of what a table's current version no longer needs.
//!
//! Compaction (and, in time, DELETE) retires a file by committing a version
//! without it, but leaves the object in place: a query that loaded the prior
//! version is still reading it. A write can also leave a file behind with no
//! metadata record at all, an upload a writer crashed before committing.
//! Either way the table's storage grows without bound, and the [`Vacuumer`]
//! is the back half.
//!
//! One round ([`Vacuumer::vacuum_all`]) is what the datastore's timer runs
//! and what the SQL `VACUUM` command runs. What it deletes is the format's
//! to say: an Iceberg table expires the snapshots its retention allows and
//! deletes what they retired
//! ([`Table::expire_snapshots`](crate::table_format::Table::expire_snapshots),
//! then
//! [`Table::delete_snapshot_objects`](crate::table_format::Table::delete_snapshot_objects)),
//! then deletes the previous metadata files past that retention, oldest
//! first and with no version committed for them, which it finds by
//! following each metadata file's log to the files before it
//! ([`Table::delete_expired_objects`](crate::table_format::Table::delete_expired_objects)).
//! All of it is found from the table's own metadata with no listing of its
//! directory, so a file no metadata ever named is not reclaimed, and an Iceberg table
//! whose history is not linear (it has a branch or a tag besides `main`)
//! is refused: its round fails with nothing expired and nothing deleted; a
//! Delta table lists
//! its directory, dates a retired file by its `Remove` tombstone and an
//! orphan by its storage mtime, deletes each past the table's deleted-file
//! retention and deletes the log files a checkpoint superseded
//! ([`Table::delete_expired_objects`](crate::table_format::Table::delete_expired_objects)).
//! A dropped table follows the same shape one level up: `DROP TABLE` removes
//! only the catalog entries and leaves a manifest tombstone, and the round
//! deletes the whole table's storage once the tombstone is older than the
//! table's retention.
//!
//! Like the compacter it is **location-agnostic** and **deployment-agnostic**:
//! it holds nothing but a datastore handle and deletes through the table's
//! store, so a table under an `s3://` root is cleaned up through the exact
//! same code as a local one. It is self-managed by the [`PivotlakeDatastore`]
//! alongside the compacter.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::time::MissedTickBehavior;
use tracing::{info, warn};

use iceberg_tables::maintenance::expired_objects::ExpiredSnapshots;
use planner::catalog::SchemaQualifiedTableName;
use uuid::Uuid;

use crate::maintenance::StopSignal;

use crate::{CatalogTable, Error, PivotlakeDatastore, Result};

/// Default cadence of the vacuum round. Objects expire on the retention
/// timescale (hours, by the default retention), so hourly polling is ample.
pub const DEFAULT_VACUUM_POLL: Duration = Duration::from_secs(60 * 60);

/// Tuning for a datastore's self-managed vacuum loop. The deletion window is
/// not configured here: each table's own retention (4 hours by default)
/// governs how long what it retired is kept.
#[derive(Clone)]
pub struct VacuumConfig {
    /// How often to run a round.
    pub poll_interval: Duration,
}

pub(crate) fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Deletes every datastore table's expired objects. Holds nothing but a
/// datastore handle, so it is a deployment detail: the datastore bundles one
/// when maintenance enables it, and a dedicated process could run another
/// over the same database root.
pub struct Vacuumer {
    /// How often the loop runs a round.
    poll_interval: Duration,
    datastore: Arc<PivotlakeDatastore>,
}

impl Vacuumer {
    pub fn new(poll_interval: Duration, datastore: Arc<PivotlakeDatastore>) -> Self {
        Self {
            poll_interval,
            datastore,
        }
    }

    /// The vacuum loop: every `poll_interval`, run one round over the
    /// datastore's tables, until `stop` is raised. The first tick fires
    /// immediately, so a backlog from a previous run is handled at startup.
    pub(crate) async fn run(self: Arc<Self>, mut stop: StopSignal) {
        let mut tick = tokio::time::interval(self.poll_interval);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                _ = stop.wait_until_raised() => return,
                _ = tick.tick() => {}
            }
            // The round runs as a task of its own, so a panic in it ends
            // the round and not the loop, and it is awaited to its end.
            let vacuumer = Arc::clone(&self);
            let round = tokio::spawn(async move { vacuumer.vacuum_all(now_unix_ms()).await });
            match round.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => warn!(error = %error, "vacuum sweep failed"),
                Err(error) => warn!(error = %error, "vacuum sweep panicked"),
            }
        }
    }

    /// One round over every table the datastore knows, evaluated against
    /// `now_ms` (threaded in so tests are deterministic -- there is no
    /// mockable clock): each table's own deletions, then the storage of
    /// dropped tables past their retention. What the loop runs and what the
    /// SQL `VACUUM` command runs; public so tests and a standalone binary
    /// can drive one round without the loop. Continues after individual
    /// failures and returns the first error, so a manual round can report
    /// incomplete cleanup.
    ///
    /// Store list/get/delete and the metadata reads are synchronous
    /// (blocking HTTP for S3), so each step runs on the blocking pool; the
    /// wait for a table's commit turn holds no thread.
    pub async fn vacuum_all(&self, now_ms: u64) -> Result<()> {
        let mut first_error = None;
        for (name, table) in self.datastore.tables() {
            if let Err(error) = self.vacuum_table(&name, table.id(), now_ms).await {
                warn!(table = %name, error = %error, "vacuum: table cleanup failed");
                first_error.get_or_insert(error);
            }
        }
        // Dropped tables are no longer in the live set above; their storage is
        // reclaimed off the manifest's tombstones once each retention window
        // has passed.
        let datastore = Arc::clone(&self.datastore);
        match run_on_blocking_pool(move || datastore.reclaim_dropped_tables(now_ms)).await {
            Ok(reclaimed) if reclaimed > 0 => {
                info!(tables = reclaimed, "reclaimed dropped tables' storage");
            }
            Ok(_) => {}
            Err(error) => {
                warn!(error = %error, "vacuum: reclaiming dropped tables failed");
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// One round over the table `id`: have the datastore refresh it to its
    /// latest version and publish it (so a vacuumer on a shared remote store
    /// sees commits another process wrote), expire its snapshots and publish
    /// the version that wrote, then delete what the expired snapshots left
    /// unused and whatever else the format retires. A table its format
    /// refuses to expire fails here before anything is committed or deleted.
    async fn vacuum_table(
        &self,
        name: &SchemaQualifiedTableName,
        id: Uuid,
        now_ms: u64,
    ) -> Result<()> {
        let datastore = Arc::clone(&self.datastore);
        run_on_blocking_pool(move || datastore.refresh_table_from_store(&id)).await?;
        let (table, expired) = self.expire_table_snapshots(id, now_ms).await?;
        let name = name.clone();
        run_on_blocking_pool(move || {
            if let Some(expired) = expired {
                // The deletions read manifests and delete objects, which no
                // writer should wait for: the commit turn has ended, and
                // `table` is at the version the expiry committed.
                table.delete_snapshot_objects(&expired);
            }
            table.delete_expired_objects(&name, now_ms)
        })
        .await
    }

    /// Expire the snapshots of the table `id` in a commit turn of its own,
    /// publish the version that wrote, and hand back the table at the
    /// version the turn left it at with what the expiry dropped; `None`
    /// when no expiry committed.
    ///
    /// The turn is taken every round, in the queue's order with every INSERT
    /// and merge. Most rounds find nothing expired, which the metadata of the
    /// version the datastore holds says with nothing read: such a round holds
    /// the turn for that look alone.
    ///
    /// An expiry is a commit like any other in-process write. In its turn it
    /// works from the version the datastore holds then, which an INSERT may
    /// have advanced while the turn was waited for; the format retries a
    /// race lost to another process inside.
    ///
    /// The expiry runs on the blocking pool and owns the turn there, so the
    /// turn ends when the expiry does, whether or not anything still waits
    /// for it.
    async fn expire_table_snapshots(
        &self,
        id: Uuid,
        now_ms: u64,
    ) -> Result<(CatalogTable, Option<ExpiredSnapshots>)> {
        let find_table = move |datastore: &PivotlakeDatastore| {
            datastore
                .table_handle_by_id(&id)
                .ok_or_else(|| Error::TableNotFound(id.to_string()))
        };
        let turn = find_table(&self.datastore)?
            .commit_queue()
            .acquire_turn()
            .await?;
        let datastore = Arc::clone(&self.datastore);
        run_on_blocking_pool(move || {
            let _committing = turn;
            let mut latest = find_table(&datastore)?;
            let expired = latest.expire_snapshots(now_ms)?;
            if expired.is_some() {
                datastore.publish_table(latest.clone());
            }
            Ok((latest, expired))
        })
        .await
    }
}

/// Run `step`, blocking store I/O of a round, on the blocking pool. A panic
/// of the step is this future's.
async fn run_on_blocking_pool<T: Send + 'static>(
    step: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(step)
        .await
        .unwrap_or_else(|panicked| std::panic::resume_unwind(panicked.into_panic()))
}
