//! Controlled storage failures and transactions for commit integration tests.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::JoinHandle;

use catalog::datastore::DatastoreTransaction;
use datastore_pivotlake::{CatalogTable, PivotlakeDatastore};
use object_storage::{
    DataFileLocation, DirectoryListing, ObjectPath, ObjectStore, StoreConnection, StoreError,
};
use planner::catalog::SchemaQualifiedTableName;

use crate::iceberg_support::{int_batch, shared_dispatcher};

pub fn hold_table(datastore: &PivotlakeDatastore) -> CatalogTable {
    datastore
        .table_handle(&SchemaQualifiedTableName::in_default_schema("events"))
        .unwrap()
}

pub fn stage_insert(
    datastore: &Arc<PivotlakeDatastore>,
    value: i64,
) -> Arc<dyn DatastoreTransaction> {
    let transaction = Arc::clone(datastore).begin_transaction();
    let table = transaction
        .bind_table(
            planner::DEFAULT_DATASTORE_NAME,
            &SchemaQualifiedTableName::in_default_schema("events"),
        )
        .unwrap()
        .unwrap();
    let dispatcher = shared_dispatcher();
    let rows = dispatch::values_input(&dispatcher, vec![int_batch(&[value])]).record_batches();
    table
        .compile_insert(rows, &dispatcher)
        .unwrap()
        .collect()
        .unwrap();
    transaction
}

pub fn start_commit(
    transaction: Arc<dyn DatastoreTransaction>,
) -> JoinHandle<planner::catalog::Result<()>> {
    std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(transaction.commit())
    })
}

pub fn commit_together(
    datastore: &Arc<PivotlakeDatastore>,
    transactions: Vec<Arc<dyn DatastoreTransaction>>,
) -> Vec<planner::catalog::Result<()>> {
    let table = hold_table(datastore);
    let commits = table.with_commit_lock(|| {
        let commits: Vec<_> = transactions.into_iter().map(start_commit).collect();
        table.wait_for_queued_commits(commits.len());
        commits
    });
    commits
        .into_iter()
        .map(|commit| commit.join().unwrap())
        .collect()
}

/// Refuse manifest writes before a table version can reference them, or
/// panic when asked for a listing.
#[derive(Debug)]
pub struct RejectingStore {
    pub inner: Arc<dyn ObjectStore>,
    pub reject_manifests: AtomicBool,
    pub rejected_writes: AtomicUsize,
    pub panic_on_listing: AtomicBool,
}

impl ObjectStore for RejectingStore {
    fn source(&self, key: &ObjectPath) -> object_storage::Result<DataFileLocation> {
        self.inner.source(key)
    }

    fn get(&self, key: &ObjectPath) -> object_storage::Result<Option<Vec<u8>>> {
        self.inner.get(key)
    }

    fn put(&self, key: &ObjectPath, data: &[u8]) -> object_storage::Result<()> {
        if key.as_str().ends_with(".avro") && self.reject_manifests.load(Ordering::SeqCst) {
            self.rejected_writes.fetch_add(1, Ordering::SeqCst);
            return Err(StoreError::Io {
                key: key.to_string(),
                source: std::io::Error::other("manifest write refused"),
            });
        }
        self.inner.put(key, data)
    }

    fn put_if_absent(&self, key: &ObjectPath, data: &[u8]) -> object_storage::Result<()> {
        self.inner.put_if_absent(key, data)
    }

    fn update(
        &self,
        key: &ObjectPath,
        apply: &mut dyn FnMut(Option<Vec<u8>>) -> Option<Vec<u8>>,
    ) -> object_storage::Result<()> {
        self.inner.update(key, apply)
    }

    fn delete(&self, key: &ObjectPath) -> object_storage::Result<()> {
        self.inner.delete(key)
    }

    fn list_filtered(
        &self,
        directory: &ObjectPath,
        name_prefix: &str,
        after: Option<&str>,
    ) -> object_storage::Result<DirectoryListing> {
        assert!(
            !self.panic_on_listing.load(Ordering::SeqCst),
            "the listing panicked"
        );
        self.inner.list_filtered(directory, name_prefix, after)
    }

    fn sink(&self, key: &ObjectPath) -> object_storage::Result<DataFileLocation> {
        self.inner.sink(key)
    }

    fn create_dir(&self, prefix: &ObjectPath) -> object_storage::Result<()> {
        self.inner.create_dir(prefix)
    }

    fn absolute_key(&self, key: &ObjectPath) -> object_storage::Result<ObjectPath> {
        self.inner.absolute_key(key)
    }

    fn location_uri(&self) -> String {
        self.inner.location_uri()
    }

    fn connection(&self) -> StoreConnection {
        self.inner.connection()
    }
}
