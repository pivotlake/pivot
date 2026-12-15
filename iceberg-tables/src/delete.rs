//! Deleting the rows a statement's conditions pick, a whole file at a time:
//! the commit drops from the table the files whose every row the conditions
//! are true of, and reads and writes no data file.
//!
//! Each live file is judged by its metadata, its partition values and the
//! bounds and NULL counts of its columns. One that cannot hold a row the
//! conditions are true of stays, one that cannot hold any other row goes,
//! and one that may hold both refuses the statement.
//!
//! The files are selected in the version the commit is built on. A writer
//! that lost the race to another refreshes and selects again, so the files
//! deleted are those the table has when the delete takes effect.

use std::sync::Arc;

use arrow_buffer::BooleanBuffer;
use iceberg::spec::{DataFile, FormatVersion};
use iceberg::transaction::ApplyTransactionAction;
use planner::expression::{Expression, Ref};

use crate::commit::RemovedEntry;
use crate::table::manifest_reader::ManifestReader;
use crate::table::{FileSelector, ListedFile, Table};
use crate::{Error, Result};

/// What a deletion from a version came to.
pub enum DeleteOutcome {
    /// The version holds no file to delete, so nothing was committed.
    NothingToDelete,
    /// The deletion committed a version without the files it selected, which
    /// held `deleted_rows` rows.
    Committed {
        /// The version, or why it could not be loaded
        /// ([`Error::CommittedTableUnloaded`]): the rows are deleted either
        /// way.
        table: Result<Arc<Table>>,
        deleted_rows: u64,
    },
    /// Another writer committed the next version first, and nothing was
    /// deleted: the caller refreshes and deletes again.
    OutOfDate,
}

/// The files a deletion removes from the version they were selected in.
struct SelectedDeletion {
    /// Each file as the transaction is handed it, with the path of the
    /// manifest that lists it.
    files: Vec<(DataFile, Arc<str>)>,
    /// The rows the files hold.
    row_count: u64,
}

impl Table {
    /// Commit, on top of this version, the removal of its files whose every
    /// row `conditions` are all true of, every live file when there are none, as
    /// one new version. `planned_field_ids` are the
    /// [field ids](Self::field_ids) of the version the conditions were planned
    /// on.
    ///
    /// Refused, with nothing committed, when a file may hold both rows they
    /// are all true of and others ([`Error::PartlyMatchingFiles`]); when they
    /// read a column another writer replaced or changed the type of
    /// ([`Error::ConditionColumnChanged`]); in a table that carries delete
    /// files, whose deleted rows would be counted again
    /// ([`Error::DeleteFromTableWithDeleteFiles`]); and in one of format
    /// version 1 ([`Error::UnsupportedFormatVersion`]).
    pub async fn delete_rows(
        self: &Arc<Self>,
        conditions: &Arc<[Expression]>,
        planned_field_ids: &[i32],
    ) -> Result<DeleteOutcome> {
        self.check_condition_columns(conditions, planned_field_ids)?;
        let table = Arc::clone(self);
        let conditions = Arc::clone(conditions);
        let deletion = tokio::task::spawn_blocking(move || table.select_deletion(&conditions))
            .await
            .expect("selecting the files to delete panicked")?;
        if deletion.files.is_empty() {
            return Ok(DeleteOutcome::NothingToDelete);
        }
        let deleted_rows = deletion.row_count;
        let table = match self.commit_deletion(deletion).await {
            Ok(Some(committed)) => Ok(Arc::new(committed)),
            Ok(None) => return Ok(DeleteOutcome::OutOfDate),
            Err(error @ Error::CommittedTableUnloaded { .. }) => Err(error),
            Err(error) => return Err(error),
        };
        Ok(DeleteOutcome::Committed {
            table,
            deleted_rows,
        })
    }

    /// The files [`delete_rows`](Self::delete_rows) removes, or why it is
    /// refused. Reads manifests, so it runs where blocking is allowed.
    fn select_deletion(&self, conditions: &[Expression]) -> Result<SelectedDeletion> {
        self.check_deletion_support()?;
        let invalid_partition_metadata = |source| Error::InvalidPartitionMetadata {
            table: self.name().to_string(),
            source: Box::new(source),
        };
        let matching =
            FileSelector::new(self.metadata(), conditions).map_err(invalid_partition_metadata)?;
        let not_matching = FileSelector::new_not_matching(self.metadata(), conditions)
            .map_err(invalid_partition_metadata)?;
        let read_fields = matching
            .compared_field_ids()
            .chain(not_matching.compared_field_ids());
        let mut reader = ManifestReader::new(self, read_fields.collect());
        let slices = self.load_matching_slices(&matching, &mut reader)?;

        let mut deletion = SelectedDeletion {
            files: Vec::new(),
            row_count: 0,
        };
        let mut split_files = Vec::new();
        let mut tuple_values = Vec::new();
        for slice in slices.iter().flatten() {
            let may_match = matching.select_files(slice);
            // The partition's values may say the conditions are true of its
            // every row where the bounds of its files do not.
            let may_hold_rows_to_keep = if not_matching
                .may_partition_match(&slice.partition, &mut tuple_values)
                .map_err(invalid_partition_metadata)?
            {
                not_matching.select_files(slice)
            } else {
                BooleanBuffer::new_unset(may_match.len())
            };
            let whole = &may_match & &!&may_hold_rows_to_keep;
            let split = &may_match & &may_hold_rows_to_keep;
            split_files.extend(
                split
                    .set_indices()
                    .map(|position| slice.files.path(position)),
            );
            for position in whole.set_indices() {
                let entry = RemovedEntry {
                    partition: &slice.partition,
                    listed: ListedFile::of_slice(slice, position),
                };
                deletion.row_count += entry.listed.record_count;
                let file = entry.name_for_transaction(self.location())?;
                deletion.files.push(file);
            }
        }
        match split_files.first() {
            Some(file) => Err(Error::PartlyMatchingFiles {
                table: self.name().to_string(),
                file: file.to_string(),
                other_count: split_files.len() - 1,
            }),
            None => Ok(deletion),
        }
    }

    /// Refuse `conditions` that read a column this version does not have in
    /// its place, under the field id and the type it was planned with: another
    /// writer changed the schema since. A column that was only renamed is
    /// still the one the conditions are about.
    fn check_condition_columns(
        &self,
        conditions: &[Expression],
        planned_field_ids: &[i32],
    ) -> Result<()> {
        let mut read_columns: Vec<Ref> = Vec::new();
        for condition in conditions {
            condition
                .clone()
                .visit_column_refs_mut(&mut |read| read_columns.push(read.clone()));
        }
        let field_ids = self.field_ids();
        let changed = read_columns.into_iter().find(|read| {
            let position = read.column_idx;
            field_ids.get(position) != Some(&planned_field_ids[position])
                || self.columns()[position].col_type != read.return_type
        });
        match changed {
            Some(read) => Err(Error::ConditionColumnChanged {
                table: self.name().to_string(),
                column: read.name.unwrap_or_else(|| read.column_idx.to_string()),
            }),
            None => Ok(()),
        }
    }

    /// Refuse a deletion from a version whose files cannot be removed by
    /// what its metadata says of them, whatever the conditions. No manifest
    /// is read.
    fn check_deletion_support(&self) -> Result<()> {
        let format_version = self.metadata().format_version();
        if format_version < FormatVersion::V2 {
            return Err(Error::UnsupportedFormatVersion {
                table: self.name().to_string(),
                version: format_version as u8,
            });
        }
        match self.manifest_list().delete_manifests().next() {
            Some(manifest) => Err(Error::DeleteFromTableWithDeleteFiles {
                table: self.name().to_string(),
                manifest: manifest.manifest_path.clone(),
            }),
            None => Ok(()),
        }
    }

    /// Commit, on top of this version, the removal of the files `deletion`
    /// selected in it, one at the least, as one new version. `None` means
    /// another writer committed a version first.
    async fn commit_deletion(&self, deletion: SelectedDeletion) -> Result<Option<Table>> {
        let manifest_list = self.manifest_list();
        self.commit_transaction(move |transaction| {
            let mut delete = transaction
                .delete_files()
                .with_starting_manifest_list(manifest_list.list_carried_manifests())
                .with_manifest_merge(true);
            for (file, manifest_path) in deletion.files {
                delete = delete.delete_file_listed_in(file, &*manifest_path);
            }
            delete.apply(transaction)
        })
        .await
    }
}
