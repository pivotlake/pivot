//! The catalog's in-memory handle to one table at one committed version,
//! whichever format keeps it: what every reader, writer and maintenance sweep
//! holds and evolves, over the format's own [`Table`].

use std::sync::Arc;
use std::time::Duration;

use crate::Error;
use crate::commit_queue::{TableCommitQueue, share_result};
use crate::file_entry::{FileEntry, PartitionValues};
use crate::table_format::{
    CommitOutcome, ManifestId, PartitionFiles, PartitionHandle, PartitionScheme, RemovedFile, Table,
};
use arrow_array::RecordBatch;
use catalog::datastore::DatastoreTableMetadata;
use dispatch::{DataFlowDispatcher, Projection};
use iceberg_tables::maintenance::expired_objects::ExpiredSnapshots;
use object_storage::{FileRef, ObjectPath, ObjectStore};
use parquet_engine::writing::upload::UploadedFiles;
use parquet_engine::{ParquetTable, RowGroupMetadata, ScanSelection};
use planner::catalog::{Column, SchemaQualifiedTableName};
use planner::expression::Expression;
use uuid::Uuid;

/// One data file of a table, materialized: its metadata entry ([`FileEntry`]:
/// identity, partition tuple, stats) paired with the row groups read from its
/// footer (file-local order). What a writer hands a commit: the entry is the
/// metadata the commit records, the row groups the content the next scan
/// reads.
#[derive(Clone)]
pub(crate) struct TableFile {
    pub(crate) entry: FileEntry,
    pub(crate) row_groups: Vec<Arc<RowGroupMetadata>>,
}

impl TableFile {
    /// Pair a file's entry with the row groups read from its footer.
    ///
    /// Derive the file's stats from its footers when the entry carries none, so
    /// file-level range pruning always has min/max bounds. Usually the entry
    /// already has them (a fresh INSERT records them, and a reload reads the
    /// persisted stats), so this covers only a file with neither: one adopted
    /// at CREATE, or whose metadata recorded no stats.
    pub(crate) fn new(mut entry: FileEntry, row_groups: Vec<Arc<RowGroupMetadata>>) -> Self {
        if entry.stats.is_none() && !row_groups.is_empty() {
            entry.stats = Some(Arc::new(parquet_engine::aggregate_file_stats(&row_groups)));
        }
        Self { entry, row_groups }
    }

    /// The file's store identity (path and size), for a caller that names the
    /// file outside the table's own module (reporting a merge's outputs,
    /// deleting one whose commit failed).
    pub(crate) fn file_ref(&self) -> &FileRef {
        &self.entry.file
    }
}

/// The files one writer appends to a table, with the partition scheme of the
/// version it cut them for.
pub(crate) struct StagedAppend {
    pub(crate) files: Vec<TableFile>,
    pub(crate) partition_scheme: PartitionScheme,
}

/// A table's own storage: the directory under the database root its data and
/// metadata live in, and the store it is read and deleted through. The one
/// place a table's objects are listed and deleted, so a deletion never reaches
/// outside the directory the table owns.
#[derive(Clone)]
pub(crate) struct TableStorage {
    store: Arc<dyn ObjectStore>,
    location: ObjectPath,
}

impl TableStorage {
    pub(crate) fn new(store: Arc<dyn ObjectStore>, location: ObjectPath) -> Self {
        Self { store, location }
    }

    /// The Parquet data objects physically present under the table location,
    /// each with its storage modification time (Unix ms): what a vacuum sweep
    /// lists to find files no metadata references. Data files are flat under
    /// the location (partition values live in the metadata, not the path), so a
    /// one-level listing is complete; non-`.parquet` objects (the metadata) are
    /// excluded. Paths are relative to the location, matching the table's
    /// [`FileRef`]s and what [`delete_data_file`](Self::delete_data_file)
    /// expects.
    pub(crate) fn list_data_files(&self) -> crate::Result<Vec<(ObjectPath, u64)>> {
        Ok(self
            .store
            .list(&self.location)?
            .objects
            .into_iter()
            .filter(|object| object.file.path.as_str().ends_with(".parquet"))
            .map(|object| (object.file.path, object.modified_unix_ms))
            .collect())
    }

    /// Delete a data file. `path` resolves against the table's location like
    /// any [`FileRef`] path, and must land inside it: that directory is the
    /// only storage the table owns.
    ///
    /// A file the table *adopted* (`with_pre_existing_parquets`) lives wherever
    /// its owner put it, so it is never the table's to delete: compaction may
    /// copy its rows into the table's own storage and drop it from the
    /// metadata, but the object itself stays. The test is where the file lands
    /// rather than how the path is spelled, so a path that names the table's
    /// own directory outright is still the table's to delete.
    pub(crate) fn delete_data_file(&self, path: &ObjectPath) -> crate::Result<()> {
        let resolved = self.location.resolve(path);
        if !self.is_in_own_storage(&resolved)? {
            return Err(Error::DeletingOutsideStorage {
                location: self.location.as_str().to_string(),
                file: path.as_str().to_string(),
            });
        }
        self.store.delete(&resolved)?;
        Ok(())
    }

    /// Whether `key` names an object under the table's own location. Both sides
    /// are taken to their store-root-absolute form first, so a key that resolves
    /// into the table's directory counts however it was written.
    pub(crate) fn is_in_own_storage(&self, key: &ObjectPath) -> crate::Result<bool> {
        let owned = self.store.absolute_key(&self.location)?;
        let owned = format!("{}/", owned.as_str().trim_end_matches('/'));
        Ok(self
            .store
            .absolute_key(key)?
            .as_str()
            .starts_with(owned.as_str()))
    }
}

/// A table at one committed version: its durable identity and storage, the
/// format's own view of that version, and the queue in-process writers join to
/// commit on top of it.
///
/// A copy handed out for reading drifts as soon as anything commits; it is
/// never a commit base, since writes go through the datastore, which commits
/// on the live copy during their turn and publishes the result.
#[derive(Clone)]
pub struct CatalogTable {
    /// The table's durable identity from the database index, minted once at
    /// creation and stable across renames and every commit. The catalog
    /// indexes by this; the format's own metadata independently owns whatever
    /// id it mints.
    id: Uuid,
    storage: TableStorage,
    /// The version this copy is at, as its format holds it. Replaced whole by
    /// a refresh or a commit.
    pub(crate) table: Arc<dyn Table>,
    /// The pool a merge decodes on, so the mutators need no dispatcher passed
    /// in.
    pub(crate) dispatcher: DataFlowDispatcher,
    /// Serializes writers and metadata operations, merging consecutive appends.
    commit_queue: Arc<TableCommitQueue>,
}

impl CatalogTable {
    pub(super) fn new(
        id: Uuid,
        storage: TableStorage,
        table: Arc<dyn Table>,
        dispatcher: DataFlowDispatcher,
    ) -> Self {
        Self {
            id,
            storage,
            table,
            dispatcher,
            commit_queue: Arc::default(),
        }
    }

    /// The queue shared by every version of this table.
    pub(super) fn commit_queue(&self) -> Arc<TableCommitQueue> {
        self.commit_queue.clone()
    }

    /// Advance this copy to the latest committed version. Returns whether it
    /// advanced; `Ok(false)` means this copy was already current.
    pub fn refresh(&mut self) -> crate::Result<bool> {
        let Some(table) = self.table.refresh()? else {
            return Ok(false);
        };
        self.table = table;
        Ok(true)
    }

    /// Commit file changes against this copy's version: the removal of
    /// `removed` and the addition of `added`, files cut for a version whose
    /// partition scheme was `written_under`. An attempt whose
    /// version no longer holds one of the `removed` paths commits nothing
    /// and returns [`Error::CommitConflict`]: another commit removed the
    /// file. One whose version has another partition scheme commits nothing
    /// either ([`Error::PartitionSchemeChanged`]). After a
    /// successful commit, the already-loaded `added` files fold directly into
    /// this copy. A version conflict refreshes the copy and retries, the
    /// files prepared again for the version it is then at. A commit
    /// whose version is current but could not be loaded has succeeded: the
    /// copy is refreshed onto it, or stays where it was for the next refresh.
    ///
    /// In-process callers hold a turn of the table's commit queue, so this
    /// retry path normally handles contention from another process on a
    /// shared remote store.
    ///
    /// Runs off the dispatch workers: the retry's `refresh` may drive a
    /// dataflow that reads the table's metadata, and every commit path
    /// commits from a blocking
    /// thread, never a pinned worker (which would deadlock driving a dataflow
    /// from inside one).
    pub(crate) fn commit_files(
        &mut self,
        removed: &[RemovedFile<'_>],
        added: Vec<TableFile>,
        written_under: &PartitionScheme,
        data_change: bool,
    ) -> crate::Result<()> {
        let added: Vec<&TableFile> = added.iter().collect();
        loop {
            self.check_partition_scheme(written_under)?;
            let prepared = self.table.prepare_added_files(&added)?;
            let committed = prepared.commit(removed, data_change);
            if self.advance_to_committed(committed)? {
                return Ok(());
            }
        }
    }

    /// Commit `appends`, the appends of one turn of the commit queue, as one
    /// version, and answer each in order. An append this copy's version
    /// cannot take, because its files were cut under another partition
    /// scheme or because the format cannot record one of them, is refused
    /// alone and the others commit without it. The files are prepared once
    /// for the version they are committed on: again only after a version
    /// conflict moved the copy to another, or after an append was refused.
    pub(crate) fn commit_appends(&mut self, appends: Vec<StagedAppend>) -> Vec<crate::Result<()>> {
        let mut results: Vec<_> = (0..appends.len()).map(|_| Ok(())).collect();
        let mut pending: Vec<(usize, StagedAppend)> = appends.into_iter().enumerate().collect();
        loop {
            pending.retain(|(position, append)| {
                match self.check_partition_scheme(&append.partition_scheme) {
                    Ok(()) => true,
                    Err(error) => {
                        results[*position] = Err(error);
                        false
                    }
                }
            });
            if pending.is_empty() {
                return results;
            }
            let added: Vec<&TableFile> = pending
                .iter()
                .flat_map(|(_, append)| &append.files)
                .collect();
            let attempted = self
                .table
                .prepare_added_files(&added)
                .map(|prepared| prepared.commit(&[], true));
            let outcome = match attempted {
                Ok(committed) => match self.advance_to_committed(committed) {
                    Ok(false) => continue,
                    Ok(true) => Ok(()),
                    Err(error) => Err(error),
                },
                Err(error) => {
                    // Some append holds a file the version cannot record.
                    // Each is prepared alone to find which, and those that
                    // can be recorded go on without it.
                    let appends_before = pending.len();
                    pending.retain(|(position, append)| {
                        let files: Vec<&TableFile> = append.files.iter().collect();
                        match self.table.prepare_added_files(&files) {
                            Ok(_) => true,
                            Err(error) => {
                                results[*position] = Err(error);
                                false
                            }
                        }
                    });
                    if pending.len() < appends_before {
                        continue;
                    }
                    Err(error)
                }
            };
            for ((position, _), result) in pending.iter().zip(share_result(outcome, pending.len()))
            {
                results[*position] = result;
            }
            return results;
        }
    }

    /// Refuse files cut for a version whose partition scheme was
    /// `written_under` when this copy's version has another: the partition
    /// values they were written with are not ones it can record.
    fn check_partition_scheme(&self, written_under: &PartitionScheme) -> crate::Result<()> {
        let current = self.table.partition_scheme();
        if *written_under == current {
            return Ok(());
        }
        Err(Error::PartitionSchemeChanged {
            location: self.storage.location.as_str().to_string(),
            written_under: written_under.to_string(),
            current: current.to_string(),
        })
    }

    /// What this copy's version cuts a new file into partitions by: what a
    /// writer keeps with the files it cuts for it.
    pub(crate) fn partition_scheme(&self) -> PartitionScheme {
        self.table.partition_scheme()
    }

    /// Take in what one attempt to commit on this copy's version came to:
    /// advance to the version committed, or refresh after a version conflict
    /// and return false for the caller to try again.
    fn advance_to_committed(
        &mut self,
        committed: crate::Result<CommitOutcome>,
    ) -> crate::Result<bool> {
        match committed {
            Ok(CommitOutcome::Committed(committed)) => {
                self.table = committed;
                Ok(true)
            }
            Ok(CommitOutcome::OutOfDate) => {
                self.refresh()?;
                Ok(false)
            }
            Ok(CommitOutcome::MissingFile(path)) => Err(self.conflict_at(&path)),
            Err(Error::Iceberg(error @ iceberg_tables::Error::CommittedTableUnloaded { .. })) => {
                tracing::warn!(error = %error, "a commit succeeded without its version loading; refreshing onto it");
                if let Err(refresh_error) = self.refresh() {
                    tracing::warn!(
                        error = %refresh_error,
                        "refreshing onto a committed version failed; the next refresh loads it"
                    );
                }
                Ok(true)
            }
            Err(error) => Err(error),
        }
    }

    /// [`Error::CommitConflict`] naming `path`, a file this version no
    /// longer holds.
    pub(crate) fn conflict_at(&self, path: &ObjectPath) -> Error {
        Error::CommitConflict {
            location: self.storage.location.as_str().to_string(),
            file: path.to_string(),
        }
    }

    /// Expire the snapshots the table's retention allows as of `now_ms`, under
    /// the exclusive commit turn the caller holds. When that committed a version, this
    /// copy advances to it and what the expiry dropped is handed back, for
    /// the caller to [delete the objects of](Self::delete_snapshot_objects)
    /// once it has released the lock.
    pub(crate) fn expire_snapshots(
        &mut self,
        now_ms: u64,
    ) -> crate::Result<Option<ExpiredSnapshots>> {
        let Some(expiry) = self.table.expire_snapshots(now_ms)? else {
            return Ok(None);
        };
        self.table = expiry.table;
        Ok(Some(expiry.expired))
    }

    /// Delete what the snapshots `expired` left unused in this copy's
    /// version, the one their expiry committed, logging what could not be
    /// deleted; see `Table::delete_snapshot_objects`.
    pub(crate) fn delete_snapshot_objects(&self, expired: &ExpiredSnapshots) {
        self.table.delete_snapshot_objects(&self.storage, expired)
    }

    /// Delete what this version retired longer ago than the retention window,
    /// as of `now_ms`.
    pub(crate) fn delete_expired_objects(
        &self,
        name: &SchemaQualifiedTableName,
        now_ms: u64,
    ) -> crate::Result<()> {
        self.table
            .delete_expired_objects(name, &self.storage, now_ms)
    }

    /// The table's durable identity from the database index, stable across
    /// renames and commits. The catalog indexes by this.
    pub fn id(&self) -> Uuid {
        self.id
    }

    /// The table's sort columns, in order (empty = unsorted). A writer sorts each
    /// file's rows by these before encoding.
    pub fn sort_by(&self) -> &[String] {
        self.table.sort_by()
    }

    /// What names the manifests the live files of this version come in; see
    /// `Table::list_manifest_ids`.
    pub(crate) fn list_manifest_ids(&self) -> Vec<ManifestId> {
        self.table.list_manifest_ids()
    }

    /// The live files each of `manifests` lists, a partition at a time; see
    /// `Table::load_manifest_files`.
    pub(crate) fn load_manifest_files(
        &self,
        manifests: &[ManifestId],
    ) -> crate::Result<Vec<Vec<PartitionFiles>>> {
        self.table.load_manifest_files(manifests)
    }

    /// The row groups of each of `files` (live files of this very version),
    /// in the order given: what a merge and a layout measurement read.
    pub(crate) fn row_groups(
        &self,
        files: &[FileRef],
    ) -> crate::Result<Vec<Vec<Arc<RowGroupMetadata>>>> {
        self.table.row_groups(files)
    }

    /// This table as the cross-datastore catalog describes it, under the `name`
    /// it is currently indexed by and its durable id: the columns it declares
    /// with what they cost, and the files it holds.
    pub(crate) fn metadata(
        &self,
        name: SchemaQualifiedTableName,
    ) -> crate::Result<DatastoreTableMetadata> {
        self.table.describe(name, self.id.to_string())
    }

    /// Delete a data file (a compaction input swapped out of the metadata, or a
    /// merge output whose commit failed). See
    /// `TableStorage::delete_data_file`.
    pub fn delete_data_file(&self, path: &ObjectPath) -> crate::Result<()> {
        self.storage.delete_data_file(path)
    }

    /// How long a file this table no longer references is kept before vacuum may
    /// delete it. Vacuum ages unreferenced files against this window.
    pub fn deleted_file_retention(&self) -> crate::Result<Duration> {
        self.table.deleted_file_retention()
    }

    /// The committed version this copy is at. Monotonic per table; used to
    /// decide whether a published copy is newer than the catalog's.
    pub fn version(&self) -> u64 {
        self.table.version()
    }

    /// Whether each column (in [`columns`](Self::columns) order) may hold a
    /// NULL in a file, as the table's metadata declares it with nothing
    /// read.
    pub(crate) fn declared_nullability(&self) -> Vec<bool> {
        self.table.declared_nullability()
    }

    /// A flat scan view of the files a query's pushed-down predicates cannot
    /// rule out: every surviving file's row groups concatenated in metadata
    /// order, where a row group's global index is simply its position. Empty
    /// `filters` keep every file. A scan and its materialize must build the
    /// view from the same filters (they do: both go through the binding's
    /// predicates) to address the same groups. See `Table::select_scan`.
    ///
    /// With it, whether each column (in [`columns`](Self::columns) order)
    /// can hold SQL NULLs in the files the scan reads, as the data shows it
    /// rather than as the schema declares it: the planner uses the flags to
    /// route between the branch-free and the null-aware execution paths.
    pub(crate) fn load_scan_selection(
        &self,
        filters: &[Expression],
    ) -> crate::Result<ScanSelection> {
        self.table.select_scan(filters)
    }

    /// The table's columns (schema), as the planner's [`Column`]s.
    pub fn columns(&self) -> Vec<Column> {
        self.table.columns().to_vec()
    }

    /// The stored rows: those of every live data file at this version,
    /// deleted ones included, with no file's metadata read.
    pub fn count_stored_rows(&self) -> crate::Result<u64> {
        self.table.count_stored_rows()
    }

    /// The live rows: those a scan of the whole table returns, deleted ones
    /// excluded, when this version's metadata counts them exactly; `None`
    /// when only a scan can.
    pub fn count_live_rows(&self) -> Option<u64> {
        self.table.count_live_rows()
    }

    /// The field id each column is written under in new files, for a format
    /// that resolves columns by id.
    pub(crate) fn field_ids(&self) -> Option<Vec<i32>> {
        self.table.field_ids()
    }

    /// Where the table's data lives, relative to the database root (an absolute
    /// path escapes to the store root). Combine with the store's own root to
    /// know the physical location.
    pub fn location(&self) -> &str {
        self.storage.location.as_str()
    }

    pub(crate) fn store(&self) -> Arc<dyn ObjectStore> {
        self.storage.store.clone()
    }

    /// Re-encode `inputs`' rows into fresh target-sized files and return them,
    /// uploaded but not yet part of the table: the read half of a compaction,
    /// which a round's merge then swaps in for the inputs. The merged files
    /// are written over the
    /// shared io_uring ring by the same upload operators an INSERT uses, and
    /// their row groups come straight from the writer's own footer metadata, so
    /// no footer is re-read.
    ///
    /// Nothing here touches the metadata, so it runs off any read copy that
    /// holds the inputs, and a merge of a large batch never stalls another
    /// writer's commit. An input the copy no longer lists is a commit conflict:
    /// another writer swapped it out first.
    /// `inputs` are files of `partition`: the caller batches them so.
    pub(crate) fn merge_files(
        &self,
        partition: &PartitionHandle,
        inputs: &[FileRef],
        max_output_file_size: u64,
    ) -> crate::Result<Vec<TableFile>> {
        let input_paths: Vec<ObjectPath> = inputs.iter().map(|input| input.path.clone()).collect();
        let input_entries = input_paths
            .iter()
            .zip(self.table.find_file_entries(partition, &input_paths)?)
            .map(|(path, entry)| entry.ok_or_else(|| self.conflict_at(path)))
            .collect::<crate::Result<Vec<FileEntry>>>()?;
        let row_groups = self
            .table
            .row_groups(inputs)?
            .into_iter()
            .flatten()
            .collect();
        let parquet = Arc::new(ParquetTable::new(row_groups));
        let columns = parquet.schema().fields().len();
        let scan = parquet_engine::table_input(
            &self.dispatcher,
            &parquet,
            Projection::all(columns),
            false,
        );
        // The selector guarantees that all inputs share one partition, whose
        // tuple the table records for each of them.
        let input_partition = input_entries
            .first()
            .and_then(|first| first.partition.clone());
        let partition_keys = self.table.plan_partition_keys()?;
        // The keys the rows carry as columns are read off each output's
        // rows; the inputs' tuple keys every decoded batch by them without
        // repartitioning it.
        let column_keys: Arc<[String]> = partition_keys.list_column_keys().into();
        let row_partition = input_partition.clone().filter(|_| !column_keys.is_empty());
        // A key computed from a row (a transform of a column) is in no row.
        // The outputs hold the inputs' rows and no other, so they sit in the
        // inputs' partition: its value of each such key is theirs.
        let derived_partition_values = partition_keys
            .list_derived_keys()
            .into_iter()
            .map(|key| {
                let value = input_partition
                    .as_ref()
                    .and_then(|tuple| tuple.get(&key))
                    .cloned()
                    .ok_or_else(|| Error::PartitionValueMissing {
                        location: self.storage.location.as_str().to_string(),
                        field: key.clone(),
                    })?;
                Ok::<_, Error>((key, value))
            })
            .collect::<crate::Result<PartitionValues>>()?;
        // The merge keeps each input's rows in the order the input had them,
        // so its outputs are in the table's sort order only when every input
        // is recorded as written in it: a file adopted as it lay is not.
        let sort_by = self.sort_by();
        let inputs_are_sorted = !sort_by.is_empty()
            && input_entries
                .iter()
                .all(|input| input.sorted_by.as_ref() == sort_by);
        // A format that resolves columns by field id gets its outputs stamped
        // with the declared schema: the inputs are reassembled to the declared
        // shape (an adopted file may carry no field ids, and a variant column
        // is re-shredded for the file it lands in) and encoded under it.
        // Otherwise the outputs keep the inputs' own schema.
        let (scan, output_schema) = match self.table.field_ids() {
            None => (scan, parquet.schema().clone()),
            Some(field_ids) => {
                let schema = iceberg_tables::io::sink::write_schema(
                    self.table.columns(),
                    &self.schema_nullability(),
                    Some(&field_ids),
                );
                let projected = parquet_engine::writing::unshred_batches_spec(scan).project({
                    let schema = schema.clone();
                    move || {
                        let schema = schema.clone();
                        move |batch: RecordBatch| {
                            Ok(RecordBatch::try_new(
                                schema.clone(),
                                batch.columns().to_vec(),
                            )?)
                        }
                    }
                });
                (projected, schema)
            }
        };
        let max_output_file_size = usize::try_from(max_output_file_size).unwrap_or(usize::MAX);
        // Merged files sit flat in the table's directory.
        let uploaded_files = UploadedFiles::new();
        let encoded = parquet_engine::writing::encode_compaction_batches_spec(
            scan,
            output_schema,
            row_partition,
            column_keys,
            Arc::from(sort_by),
            inputs_are_sorted,
            crate::compact::ROW_GROUP_ROWS,
            max_output_file_size,
        );
        let spec = parquet_engine::writing::upload::upload_files_spec(
            uploaded_files.clone(),
            self.store(),
            self.storage.location.clone(),
            self.columns().into(),
            None,
            encoded,
        );
        // Drive encode → upload to completion; the emitted row-count batch is
        // ignored, and the uploaded files arrive on `uploaded_files`.
        let outcome = spec.collect().map(|_| ()).map_err(crate::Error::Merge);

        // The files were written into the table's directory, so the path
        // each is reported by is the one the table names it by.
        let added: Vec<TableFile> = uploaded_files
            .take()
            .into_iter()
            .map(|uploaded| {
                let parquet_engine::writing::upload::UploadedFile {
                    file,
                    partition,
                    row_groups,
                    sorted_by,
                    ..
                } = uploaded;
                let stats = Some(std::sync::Arc::new(parquet_engine::aggregate_file_stats(
                    &row_groups,
                )));
                // What the writer read off the rows, with the keys no row
                // carries.
                let partition = if derived_partition_values.is_empty() {
                    partition
                } else {
                    let mut tuple = partition.unwrap_or_default();
                    tuple.extend(derived_partition_values.clone());
                    Some(tuple)
                };
                let entry = FileEntry {
                    file,
                    partition,
                    stats,
                    sorted_by,
                };
                TableFile::new(entry, row_groups)
            })
            .collect();

        // A merge that failed part way has uploaded some of its outputs. They
        // will never be committed, so delete them rather than leave orphans.
        if let Err(error) = outcome {
            for file in &added {
                if let Err(cleanup_error) = self.delete_data_file(&file.entry.file.path) {
                    tracing::warn!(
                        merge_error = %error,
                        cleanup_error = %cleanup_error,
                        file = %file.entry.file.path,
                        "compaction: deleting an output of a merge that will not commit failed (orphan left)"
                    );
                }
            }
            return Err(error);
        }
        Ok(added)
    }

    /// Whether each column (in [`columns`](Self::columns) order) may be
    /// written a NULL: every one, as this datastore declares every column
    /// optional whatever the files written so far hold.
    fn schema_nullability(&self) -> Vec<bool> {
        vec![true; self.table.columns().len()]
    }

    /// What an INSERT into this table writes: files directly in the table's
    /// directory, in the declared columns, with the field ids the format
    /// assigns when it resolves columns by id, cut by the keys of the
    /// table's partition terms; or why the table's format cannot compute
    /// one of those keys.
    pub(crate) fn plan_insert_target(
        &self,
    ) -> crate::Result<iceberg_tables::io::sink::InsertTarget> {
        Ok(iceberg_tables::io::sink::InsertTarget {
            uploaded_files: UploadedFiles::new(),
            store: self.store(),
            directory: self.storage.location.clone(),
            columns: self.columns(),
            nullability: self.schema_nullability(),
            field_ids: self.field_ids(),
            partition_keys: self.table.plan_partition_keys()?,
            sort_by: self.sort_by().to_vec(),
        })
    }
}
