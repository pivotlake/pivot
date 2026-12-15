//! The per-query binding of one loaded table: the snapshot the query bound
//! plus the filters pushed into it for a scan. INSERT and DELETE stage
//! writes against that snapshot for the transaction to commit.

use std::sync::Arc;

use catalog::CommitQueue;
use dispatch::RecordBatchOperatorSpec;
use iceberg_tables::Table;
use parquet_engine::{ParquetBackedTable, ScanSelection};
use planner::catalog::{Column, PreparedDelete, Result as CatalogResult, TableRevision};
use planner::expression::Expression;

use crate::IcebergDatastore;
use crate::write::{PendingDelete, build_insert_spec};

/// What a [`ParquetTableBinding`](parquet_engine::ParquetTableBinding) of
/// this datastore is bound to: the table as the query's snapshot of the
/// catalog loaded it, and the queue of the transaction that resolved it.
pub(crate) struct BoundIcebergTable {
    table: Arc<Table>,
    /// Writes land here when the statement runs.
    commit_actions: CommitQueue<IcebergDatastore>,
}

impl BoundIcebergTable {
    pub(crate) fn new(table: Arc<Table>, commit_actions: CommitQueue<IcebergDatastore>) -> Self {
        Self {
            table,
            commit_actions,
        }
    }
}

impl std::fmt::Debug for BoundIcebergTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BoundIcebergTable")
            .field("metadata_location", &self.table.metadata_location())
            .finish_non_exhaustive()
    }
}

impl ParquetBackedTable for BoundIcebergTable {
    fn revision(&self) -> TableRevision {
        self.table.revision()
    }

    fn columns(&self) -> Vec<Column> {
        self.table.columns().to_vec()
    }

    fn declared_nullability(&self) -> Vec<bool> {
        self.table.declared_nullability()
    }

    fn select_scan(&self, filters: &[Expression]) -> CatalogResult<ScanSelection> {
        Ok(self
            .table
            .select_scan(filters)
            .map_err(crate::Error::from)?)
    }

    /// The data files' rows less those their deletion vectors delete, read
    /// from the manifests.
    fn count_rows(&self) -> Option<i64> {
        self.table.count_live_rows()
    }

    /// The manifest list's count, less what its delete manifests count.
    fn estimate_row_count(&self) -> Option<u64> {
        self.table.estimated_row_count().map(|rows| rows as u64)
    }

    /// The write takes the table's shape and store from the snapshot this
    /// query bound. The files land on a queue of this statement's own as the
    /// dataflow runs; the append staged here hands that queue to the
    /// transaction's commit.
    fn compile_insert(
        &self,
        input: RecordBatchOperatorSpec,
    ) -> CatalogResult<RecordBatchOperatorSpec> {
        Ok(build_insert_spec(
            &self.table,
            self.commit_actions.clone(),
            input,
        )?)
    }

    fn prepare_delete(&self, conditions: &[Expression]) -> CatalogResult<PreparedDelete> {
        let table = Arc::clone(&self.table);
        let queue = self.commit_actions.clone();
        Ok(table
            .plan_delete(conditions)
            .map_err(crate::Error::from)?
            .prepare(move |plan| {
                queue.push(Box::new(PendingDelete { table, plan }));
            }))
    }
}
