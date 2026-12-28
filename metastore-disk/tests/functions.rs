//! The functions that users create are kept in the metastore file.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use catalog::metastore::{Metastore, SavedFunction};
use metastore_disk::{DiskMetastore, MetastoreConfig};
use tempfile::TempDir;

const DATASTORES: &str =
    "datastores: {hot: {kind: pivotlake, location: /tmp/hot, default: true}}\n";

fn open_metastore(file: Option<&Path>) -> DiskMetastore {
    let config: MetastoreConfig = serde_yaml_ng::from_str(DATASTORES).unwrap();
    DiskMetastore::open(config, file, Duration::from_secs(60)).unwrap()
}

fn create_empty_file(directory: &TempDir) -> PathBuf {
    let file = directory.path().join("metastore.yaml");
    std::fs::write(&file, "{}").unwrap();
    file
}

fn create_function(statement: &str) -> SavedFunction {
    SavedFunction {
        statement: statement.to_string(),
        files: BTreeMap::from([(
            "answer_plan.rs".to_string(),
            "//! It has \"quotes\",\n\n\ttabs: and\\backslashes\\n".to_string(),
        )]),
    }
}

#[test]
fn saved_functions_are_there_after_a_restart() {
    let directory = tempfile::tempdir().unwrap();
    let file = create_empty_file(&directory);
    let (first, second) = (create_function("first"), create_function("second"));

    let metastore = open_metastore(Some(&file));
    metastore.save_function("Find", first.clone()).unwrap();
    metastore.save_function("find", second.clone()).unwrap();
    metastore.save_function("count", first.clone()).unwrap();
    metastore.save_function("dropped", first.clone()).unwrap();
    metastore.remove_function("dropped").unwrap();

    let expected = BTreeMap::from([("find".to_string(), second), ("count".to_string(), first)]);
    assert_eq!(open_metastore(Some(&file)).functions(), expected);
}

#[test]
fn functions_that_cannot_be_written_are_not_there() {
    let directory = tempfile::tempdir().unwrap();
    let file = create_empty_file(&directory);
    let metastore = open_metastore(Some(&file));
    directory.close().unwrap();

    let unwritable = metastore.save_function("find", create_function("first"));
    let without_file = open_metastore(None).save_function("find", create_function("first"));

    assert!(unwritable.is_err());
    assert!(metastore.functions().is_empty());
    assert!(without_file.unwrap_err().to_string().contains("metastore"));
}
