//! A DELETE fixes its set of files and its affected-row count on the
//! statement's snapshot. A retry can move to a newer snapshot, but cannot
//! widen that set or silently drop a file that has changed.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use iceberg::spec::FormatVersion;
use iceberg::transaction::ApplyTransactionAction;
use object_storage::ObjectPath;
use planner::catalog::PreparedDelete;
use planner::expression::Expression;
use uuid::Uuid;

use crate::files::delete_filter::{DeleteFilter, LegacyBoundary};
use crate::files::deletes::{DeletionVectorMetadata, locate_deletion_vectors};
use crate::files::manifest_list::ListedManifest;
use crate::table::manifest_reader::WantedPartitions;
use crate::table::{FileSelector, ManifestReader};
use crate::{Error, Partition, Result, Table};

/// The removal of whole files selected on one version of a table.
pub struct DeletePlan {
    table_uuid: Uuid,
    snapshot_id: Option<i64>,
    files: HashMap<String, Target>,
    rows: i64,
}

/// Manifest merging can change which manifest lists a file without changing
/// the file itself.
struct Target {
    manifest: Arc<str>,
    identity: FileIdentity,
}

#[derive(PartialEq, Eq)]
struct FileIdentity {
    partition: Arc<Partition>,
    sequence: u64,
    size: u64,
    records: u64,
    vector: Option<DeletionVectorMetadata>,
}

impl DeletePlan {
    /// A no-match statement emits zero without staging an empty snapshot.
    pub fn prepare(self, stage: impl FnOnce(Arc<Self>) + Send + 'static) -> PreparedDelete {
        PreparedDelete {
            rows: self.rows,
            stage: Box::new(move || {
                if !self.files.is_empty() {
                    stage(Arc::new(self));
                }
            }),
        }
    }
}

impl Table {
    /// Validate alignment even on an empty table. An older spec still in
    /// use by live files must admit the same exact predicate.
    pub fn plan_delete(&self, conditions: &[Expression]) -> Result<DeletePlan> {
        let metadata = self.metadata();
        if metadata.format_version() < FormatVersion::V2 {
            return Err(Error::UnsupportedFormatVersion {
                table: self.name().to_string(),
                version: metadata.format_version() as u8,
            });
        }
        let list = self.manifest_list();
        let live_specs = list
            .data_manifests()
            .filter(|m| m.has_added_files() || m.has_existing_files())
            .map(|m| m.partition_spec_id);
        let mut filters = HashMap::new();
        let mut boundaries = Vec::new();
        for id in std::iter::once(metadata.default_partition_spec_id()).chain(live_specs) {
            if let std::collections::hash_map::Entry::Vacant(entry) = filters.entry(id) {
                let spec = metadata
                    .partition_spec_by_id(id)
                    .ok_or(Error::InvalidDeletePartition)?;
                entry.insert(DeleteFilter::bind(
                    metadata.current_schema(),
                    spec,
                    conditions,
                    &mut boundaries,
                )?);
            }
        }

        self.validate_legacy_boundaries(&boundaries)?;
        // Scan pruning can only rule out manifests. Only the exact filter
        // above can authorize removing the files of a partition.
        let selector = FileSelector::new(metadata, conditions).map_err(Error::spec)?;
        let manifests = selector.select_manifests(list.list_data_manifests());
        let files = self.list_delete_targets(&manifests, |partition| {
            filters
                .get(&partition.spec_id())
                .ok_or(Error::InvalidDeletePartition)?
                .matches(partition.tuple())
        })?;
        let mut rows = 0_i64;
        for (uri, target) in &files {
            let file = &target.identity;
            let deleted = file.vector.as_ref().map_or(0, |v| v.deleted_row_count);
            let live = file
                .records
                .checked_sub(deleted)
                .ok_or_else(|| Error::DeletionVector {
                    file: uri.clone(),
                    message: "more deleted rows than records".into(),
                })?;
            rows = i64::try_from(live)
                .ok()
                .and_then(|live| rows.checked_add(live))
                .ok_or_else(|| Error::DeleteRowCountOverflow {
                    table: self.name().to_string(),
                })?;
        }
        Ok(DeletePlan {
            table_uuid: self.uuid(),
            snapshot_id: metadata.current_snapshot_id(),
            files,
            rows,
        })
    }

    /// The later partition must be checked even when it falls just outside
    /// the DELETE. Otherwise an old writer's mislabelled rows could be missed.
    fn validate_legacy_boundaries(&self, boundaries: &[LegacyBoundary]) -> Result<()> {
        if boundaries.is_empty() {
            return Ok(());
        }
        let fields = boundaries.iter().map(|b| b.source_id).collect();
        let manifests: Vec<_> = self
            .manifest_list()
            .list_data_manifests()
            .iter()
            .filter(|m| {
                boundaries
                    .iter()
                    .any(|b| b.spec_id == m.file().partition_spec_id)
            })
            .collect();
        let mut reader = ManifestReader::new(self, fields);
        let wanted = reader.match_partitions(
            &manifests,
            WantedPartitions::Matching(&mut |p| Ok(boundaries.iter().any(|b| b.includes(p)))),
        )?;
        for slice in reader.load_slices(&wanted)?.iter().flatten() {
            for boundary in boundaries.iter().filter(|b| b.includes(&slice.partition)) {
                boundary.validate(slice)?;
            }
        }
        Ok(())
    }

    /// Read partition tuples and file identities through the manifest cache.
    /// Deletion vectors contribute their manifest cardinality. No Parquet
    /// objects, footers or Puffin blobs are opened.
    fn list_delete_targets(
        &self,
        manifests: &[&ListedManifest],
        mut keep: impl FnMut(&Arc<Partition>) -> Result<bool>,
    ) -> Result<HashMap<String, Target>> {
        let manifests: Vec<_> = manifests
            .iter()
            .copied()
            .filter(|m| m.file().has_added_files() || m.file().has_existing_files())
            .collect();
        let mut reader = ManifestReader::new(self, Vec::new());
        let wanted = reader.match_partitions(&manifests, WantedPartitions::Matching(&mut keep))?;
        let slices = reader.load_slices(&wanted)?;
        let mut targets = HashMap::new();
        if slices.is_empty() {
            return Ok(targets);
        }
        let deletes = self.read_manifests(self.manifest_list().delete_manifests())?;
        let mut vectors = locate_deletion_vectors(deletes)?;
        for slice in slices.iter().flatten() {
            let files = &slice.files;
            for i in 0..files.count_files() {
                let uri = self
                    .location()
                    .build_uri_for_path(&ObjectPath::new(files.path(i)))?;
                let target = Target {
                    manifest: Arc::clone(&slice.manifest_path),
                    identity: FileIdentity {
                        partition: Arc::clone(&slice.partition),
                        sequence: files.commit_sequence(i),
                        size: files.size(i),
                        records: files.record_count(i),
                        vector: vectors.remove(&uri),
                    },
                };
                if targets.insert(uri, target).is_some() {
                    return Err(Error::InvalidDataFile {
                        file: files.path(i).to_string(),
                        message: "multiple live entries for the same file".into(),
                    });
                }
            }
        }
        Ok(targets)
    }

    fn revalidate_delete(&self, plan: &DeletePlan) -> Result<HashMap<String, Target>> {
        let partitions: HashSet<_> = plan.files.values().map(|f| &f.identity.partition).collect();
        let manifests: Vec<_> = self.manifest_list().list_data_manifests().iter().collect();
        let current = self.list_delete_targets(&manifests, |p| Ok(partitions.contains(p)))?;
        for (uri, original) in &plan.files {
            if current
                .get(uri)
                .is_none_or(|file| file.identity != original.identity)
            {
                return Err(Error::DeleteConflict { file: uri.clone() });
            }
        }
        Ok(current)
    }

    /// Commit exactly the planned files. A catalog conflict returns None so
    /// the caller can refresh and retry this plan on the latest version.
    pub async fn commit_delete(self: &Arc<Self>, plan: &Arc<DeletePlan>) -> Result<Option<Table>> {
        if self.uuid() != plan.table_uuid {
            return Err(Error::TableRecreated {
                table: self.name().to_string(),
            });
        }
        let refreshed;
        let current = if self.metadata().current_snapshot_id() == plan.snapshot_id {
            &plan.files
        } else {
            let table = Arc::clone(self);
            let plan = Arc::clone(plan);
            refreshed = tokio::task::spawn_blocking(move || table.revalidate_delete(&plan))
                .await
                .map_err(Error::RefreshTask)??;
            &refreshed
        };
        let mut files = Vec::with_capacity(plan.files.len());
        for uri in plan.files.keys() {
            let target = &current[uri];
            let file = &target.identity;
            let named = super::name_removal(uri, &file.partition, file.records, file.size)?;
            files.push((named, &*target.manifest));
        }
        self.commit_transaction(|transaction| {
            let mut delete = transaction
                .delete_files()
                .with_starting_manifest_list(self.manifest_list().list_carried_manifests());
            for (file, manifest) in files {
                delete = delete.delete_file_listed_in(file, manifest);
            }
            delete.apply(transaction)
        })
        .await
    }
}
