//! A REST catalog commits an INSERT or DELETE against the snapshot the
//! statement was bound to. A DELETE removes the original set of files
//! even on a retry, with no new data files to write or clean up.
//!
//! The data files are written by the shared table crate's sink, through
//! Pivot's own store with the credentials the catalog vended. The commit is
//! the shared table crate's: the files are recorded against the version of
//! the table the INSERT was bound to, and the snapshot that appends them is
//! built on it and committed through the catalog
//! ([`crate::rest_metadata_store`]), which makes it current only while that
//! version's snapshot still is. The catalog is not asked for the table
//! first. A commit that lost to another writer's is built again on the
//! version the catalog then has current.

use std::collections::HashMap;
use std::sync::Arc;

use catalog::{CommitAction, CommitQueue};
use dispatch::RecordBatchOperatorSpec;
use iceberg::spec::{FormatVersion, Schema};
use iceberg_tables::Table;
use iceberg_tables::commit::{COMMIT_RETRIES, DeletePlan};
use iceberg_tables::files::data_files::AddedDataFile;
use iceberg_tables::io::sink::InsertTarget;
use iceberg_tables::metadata::layout::DATA_PATH_PROPERTY;
use object_storage::FileRef;
use parquet_engine::FileStats;
use parquet_engine::writing::upload::{UploadedFile, UploadedFiles};
use planner::catalog::Result as CatalogResult;

use crate::{Error, IcebergDatastore, Result, TableEntry};

/// Where and how an INSERT writes into `table`, or why it cannot: a partition
/// field whose key cannot be computed, a format version whose manifests this
/// writer does not write. Files go into the table's data directory.
fn plan_insert_target(table: &Table) -> Result<InsertTarget> {
    let metadata = table.metadata();
    if metadata.format_version() < FormatVersion::V2 {
        return Err(iceberg_tables::Error::UnsupportedFormatVersion {
            table: table.name().to_string(),
            version: metadata.format_version() as u8,
        }
        .into());
    }
    let schema = metadata.current_schema();
    let columns = table.columns().to_vec();
    let partition_keys = table.plan_partition_keys()?;
    let data_directory = table.location().data_directory_for(
        metadata
            .properties()
            .get(DATA_PATH_PROPERTY)
            .map(String::as_str),
    )?;
    // The table's columns are its schema's top-level fields, in order.
    let field_ids = schema.as_struct().fields().iter().map(|field| field.id);
    Ok(InsertTarget {
        uploaded_files: UploadedFiles::new(),
        store: table.location().store().clone(),
        directory: data_directory,
        columns,
        nullability: table.schema_nullability(),
        field_ids: Some(field_ids.collect()),
        partition_keys,
        sort_by: table.sort_by().to_vec(),
    })
}

/// Build the dataflow that writes `input`'s rows into `table` as Parquet
/// files and emits the inserted-row count, or refuse the INSERT before any
/// file is written when the table cannot be written. Each finished file is
/// pushed onto the target's uploaded files for the statement's transaction
/// to commit.
pub(crate) fn build_insert_spec(
    table: &Arc<Table>,
    commit_actions: CommitQueue<IcebergDatastore>,
    input: RecordBatchOperatorSpec,
) -> Result<RecordBatchOperatorSpec> {
    let target = plan_insert_target(table)?;
    // The pending insert this statement commits with. Staged before any file
    // can land, so whatever lands is owned by a staged action the transaction
    // can commit or discard.
    let pending_insert: Box<dyn CommitAction<IcebergDatastore>> = Box::new(PendingInsert {
        table: Arc::clone(table),
        uploaded_files: target.uploaded_files.clone(),
    });
    let stage_pending_insert = Box::new(move || commit_actions.push(pending_insert));
    Ok(target.build_insert_spec(stage_pending_insert, input)?)
}

/// The files one INSERT uploaded, waiting for its transaction to append them
/// to the table in one snapshot. Staged by the statement's upload stage as
/// the dataflow starts; the files arrive on `uploaded_files` as it runs, so a
/// sink that wrote no rows appends nothing.
pub(crate) struct PendingInsert {
    /// The table as the query's index had it when the INSERT was bound: its
    /// name in the catalog, which the commit is addressed to, what the
    /// files were written by, and the version the commit is first built on.
    pub table: Arc<Table>,
    /// The files as they land, each with the store and the directory it
    /// was written into.
    pub uploaded_files: UploadedFiles,
}

#[async_trait::async_trait]
impl CommitAction<IcebergDatastore> for PendingInsert {
    /// Commit the files as one append snapshot and publish the table at the
    /// committed version into the datastore's index, so the next query sees the
    /// rows before the background refresh does. A commit that did not succeed
    /// removes the files it wrote, as a discard does: nothing names them. A
    /// commit whose outcome is unknown may have succeeded, so its files stay.
    /// Once the commit has succeeded so has the statement: a version
    /// that cannot be entered now is seen at the next refresh.
    async fn apply(self: Box<Self>, datastore: Arc<IcebergDatastore>) -> CatalogResult<()> {
        let uploads = self.uploaded_files.take();
        if uploads.is_empty() {
            return Ok(());
        }
        if let Err(error) = commit_write(&datastore, &self.table, Write::Append(&uploads)).await {
            if !error.may_have_committed() {
                tokio::task::spawn_blocking(move || uploads.iter().for_each(UploadedFile::delete))
                    .await
                    .expect("deleting uncommitted files panicked");
            }
            return Err(error.into());
        }
        Ok(())
    }

    /// Delete every file the INSERT uploaded: none is in a snapshot, so no
    /// reader can be holding one.
    fn discard(self: Box<Self>) {
        self.uploaded_files.delete_all();
    }
}

pub(crate) struct PendingDelete {
    pub table: Arc<Table>,
    pub plan: Arc<DeletePlan>,
}

#[async_trait::async_trait]
impl CommitAction<IcebergDatastore> for PendingDelete {
    async fn apply(self: Box<Self>, datastore: Arc<IcebergDatastore>) -> CatalogResult<()> {
        Ok(commit_write(&datastore, &self.table, Write::Delete(&self.plan)).await?)
    }

    fn discard(self: Box<Self>) {}
}

enum Write<'a> {
    Append(&'a [UploadedFile]),
    Delete(&'a Arc<DeletePlan>),
}

/// Attempt the write on the bound version first. On a catalog conflict,
/// refresh (which checks the table UUID) and revalidate the original inputs.
/// Once the commit is durable a failure to load its result is not a failed
/// statement. The background refresh will pick it up.
async fn commit_write(
    datastore: &IcebergDatastore,
    bound: &Arc<Table>,
    write: Write<'_>,
) -> Result<()> {
    let mut held = Arc::clone(bound);
    for _ in 0..COMMIT_RETRIES {
        let result = match write {
            Write::Append(files) => {
                held.commit(Vec::new(), build_entries(bound, &held, files)?)
                    .await
            }
            Write::Delete(plan) => held.commit_delete(plan).await,
        };
        match result {
            Ok(Some(committed)) => {
                datastore.publish_entry(bound.name(), TableEntry::of_version(&committed));
                return Ok(());
            }
            Ok(None) => {
                if let Some(latest) = held.refresh().await? {
                    held = Arc::new(latest);
                }
            }
            Err(error @ iceberg_tables::Error::CommittedTableUnloaded { .. }) => {
                tracing::warn!(table = %bound.name(), error = %error,
                    "the write committed but its version could not be loaded, awaiting refresh");
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        }
    }
    Err(iceberg_tables::Error::CommitRacesExhausted {
        attempts: COMMIT_RETRIES,
    }
    .into())
}

/// `files`, written by the bound table into the directory they were
/// uploaded to, as `current`, the version the commit is built on,
/// records them: each under the path the table names it by. The files
/// are recorded as they were written: by the field ids and the
/// partition spec of the bound table. A field id outlives a rename and is
/// retired, never reused, by a drop, so a schema that changed since is no
/// obstacle: a renamed column's bounds go under the name it has now, a
/// dropped column's are left out. Nor is a default sort order that
/// changed: a file's entry names the order the bound table had, by its
/// id, when the writer reports the rows in it, and the unsorted order
/// when the bound table's order is one the writer does not produce. A
/// default partition spec that differs from the bound table's is, since
/// the tuple's layout is the spec's and a file is recorded under the
/// default spec of the version the commit is built on.
fn build_entries(
    bound: &Table,
    current: &Table,
    files: &[UploadedFile],
) -> Result<Vec<AddedDataFile>> {
    let bound_spec_id = bound.metadata().default_partition_spec_id();
    let current_spec_id = current.metadata().default_partition_spec_id();
    if current_spec_id != bound_spec_id {
        return Err(Error::PartitionSpecChanged {
            table: bound.name().to_string(),
            bound: bound_spec_id,
            current: current_spec_id,
        });
    }
    let bound_schema = bound.metadata().current_schema();
    let current_schema = current.metadata().current_schema();
    files
        .iter()
        .map(|file| {
            Ok(AddedDataFile {
                file: FileRef {
                    path: bound
                        .location()
                        .find_path_under(file.directory(), &file.file.path)?,
                    size: file.file.size,
                },
                partition: file.partition.clone(),
                stats: Some(Arc::new(file_stats_under_current_names(
                    parquet_engine::aggregate_file_stats(&file.row_groups),
                    bound_schema,
                    current_schema,
                ))),
                sort_order_id: Some(bound.find_sort_order_id_of_rows_sorted_by(&file.sorted_by)),
            })
        })
        .collect()
}

/// `stats` of a file whose columns are `bound_schema`'s top-level fields,
/// keyed by their names there, re-keyed by the names the same field ids have
/// in `current_schema`; a column `current_schema` no longer has is left out.
fn file_stats_under_current_names(
    stats: FileStats,
    bound_schema: &Schema,
    current_schema: &Schema,
) -> FileStats {
    let current_names: HashMap<&str, &str> = bound_schema
        .as_struct()
        .fields()
        .iter()
        .filter_map(|field| {
            Some((
                field.name.as_str(),
                current_schema.name_by_field_id(field.id)?,
            ))
        })
        .collect();
    fn rekey<V>(values: HashMap<String, V>, names: &HashMap<&str, &str>) -> HashMap<String, V> {
        values
            .into_iter()
            .filter_map(|(name, value)| Some((names.get(name.as_str())?.to_string(), value)))
            .collect()
    }
    FileStats {
        num_records: stats.num_records,
        min_values: rekey(stats.min_values, &current_names),
        max_values: rekey(stats.max_values, &current_names),
        null_counts: rekey(stats.null_counts, &current_names),
    }
}
