//! An object store's blocking calls, awaited from async code.

use std::sync::Arc;

use crate::{DirectoryListing, ObjectPath, ObjectStore, Result, StoreError};

/// An [`ObjectStore`] whose calls are awaited: each one runs the store's
/// blocking call on the runtime's blocking pool, so the task awaiting it
/// holds no thread while the store answers. Clones share the store.
#[derive(Debug, Clone)]
pub struct AsyncObjectStore {
    store: Arc<dyn ObjectStore>,
}

impl AsyncObjectStore {
    pub fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self { store }
    }

    /// The store the calls run against.
    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    /// Run `call` against the store on the blocking pool. A call that
    /// panics is answered with [`StoreError::CallPanicked`].
    pub async fn run_blocking<T: Send + 'static>(
        &self,
        call: impl FnOnce(&dyn ObjectStore) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let store = Arc::clone(&self.store);
        tokio::task::spawn_blocking(move || call(store.as_ref()))
            .await
            .map_err(|panicked| StoreError::CallPanicked(panicked.to_string()))?
    }

    /// [`ObjectStore::get`].
    pub async fn get(&self, key: ObjectPath) -> Result<Option<Vec<u8>>> {
        self.run_blocking(move |store| store.get(&key)).await
    }

    /// [`ObjectStore::object_size`].
    pub async fn object_size(&self, key: ObjectPath) -> Result<Option<u64>> {
        self.run_blocking(move |store| store.object_size(&key))
            .await
    }

    /// [`ObjectStore::put`].
    pub async fn put(&self, key: ObjectPath, data: Vec<u8>) -> Result<()> {
        self.run_blocking(move |store| store.put(&key, &data)).await
    }

    /// [`ObjectStore::put_if_absent`].
    pub async fn put_if_absent(&self, key: ObjectPath, data: Vec<u8>) -> Result<()> {
        self.run_blocking(move |store| store.put_if_absent(&key, &data))
            .await
    }

    /// [`ObjectStore::delete`].
    pub async fn delete(&self, key: ObjectPath) -> Result<()> {
        self.run_blocking(move |store| store.delete(&key)).await
    }

    /// [`ObjectStore::list`].
    pub async fn list(&self, directory: ObjectPath) -> Result<DirectoryListing> {
        self.run_blocking(move |store| store.list(&directory)).await
    }

    /// [`ObjectStore::list_filtered`].
    pub async fn list_filtered(
        &self,
        directory: ObjectPath,
        name_prefix: String,
        after: Option<String>,
    ) -> Result<DirectoryListing> {
        self.run_blocking(move |store| {
            store.list_filtered(&directory, &name_prefix, after.as_deref())
        })
        .await
    }
}
