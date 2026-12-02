//! A store's calls awaited through its async face.

use std::sync::Arc;

use object_storage::{
    AsyncObjectStore, DataFileLocation, DirectoryListing, LocalStore, ObjectPath, ObjectStore,
    StoreConnection, StoreError,
};

fn block_on<T>(future: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(future)
}

#[test]
fn awaited_calls_write_read_list_and_delete_an_object() {
    let directory = tempfile::tempdir().unwrap();
    let store = AsyncObjectStore::new(Arc::new(LocalStore::new(directory.path()).unwrap()));
    let key = ObjectPath::new("t/v1");

    let (created, second, read, size, listed, after_delete) = block_on(async {
        let created = store.put_if_absent(key.clone(), b"first".to_vec()).await;
        let second = store.put_if_absent(key.clone(), b"second".to_vec()).await;
        let read = store.get(key.clone()).await;
        let size = store.object_size(key.clone()).await;
        let listed = store.list(ObjectPath::new("t")).await;
        store.delete(key.clone()).await.unwrap();
        (created, second, read, size, listed, store.get(key).await)
    });

    created.unwrap();
    assert!(matches!(second, Err(StoreError::VersionConflict { .. })));
    assert_eq!(read.unwrap().unwrap(), b"first");
    assert_eq!(size.unwrap(), Some(5));
    assert_eq!(listed.unwrap().objects[0].file.path.as_str(), "v1");
    assert_eq!(after_delete.unwrap(), None);
}

#[test]
fn a_call_that_panics_is_answered_with_an_error() {
    let store = AsyncObjectStore::new(Arc::new(PanickingStore));

    let read = block_on(store.get(ObjectPath::new("k")));

    assert!(matches!(read, Err(StoreError::CallPanicked(_))), "{read:?}");
}

/// A store whose every call panics.
#[derive(Debug)]
struct PanickingStore;

impl ObjectStore for PanickingStore {
    fn get(&self, _key: &ObjectPath) -> object_storage::Result<Option<Vec<u8>>> {
        panic!("the store is gone")
    }

    fn put(&self, _key: &ObjectPath, _data: &[u8]) -> object_storage::Result<()> {
        panic!("the store is gone")
    }

    fn put_if_absent(&self, _key: &ObjectPath, _data: &[u8]) -> object_storage::Result<()> {
        panic!("the store is gone")
    }

    fn update(
        &self,
        _key: &ObjectPath,
        _apply: &mut dyn FnMut(Option<Vec<u8>>) -> Option<Vec<u8>>,
    ) -> object_storage::Result<()> {
        panic!("the store is gone")
    }

    fn delete(&self, _key: &ObjectPath) -> object_storage::Result<()> {
        panic!("the store is gone")
    }

    fn list_filtered(
        &self,
        _directory: &ObjectPath,
        _name_prefix: &str,
        _after: Option<&str>,
    ) -> object_storage::Result<DirectoryListing> {
        panic!("the store is gone")
    }

    fn source(&self, _key: &ObjectPath) -> object_storage::Result<DataFileLocation> {
        panic!("the store is gone")
    }

    fn sink(&self, _key: &ObjectPath) -> object_storage::Result<DataFileLocation> {
        panic!("the store is gone")
    }

    fn create_dir(&self, _prefix: &ObjectPath) -> object_storage::Result<()> {
        panic!("the store is gone")
    }

    fn absolute_key(&self, _key: &ObjectPath) -> object_storage::Result<ObjectPath> {
        panic!("the store is gone")
    }

    fn location_uri(&self) -> String {
        panic!("the store is gone")
    }

    fn connection(&self) -> StoreConnection {
        panic!("the store is gone")
    }
}
