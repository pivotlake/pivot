//! A catalog AWS serves takes only signed requests, sent only over https, so
//! a datastore over one is refused before anything is sent when there is
//! nothing to sign with, or when its URI is not https.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use datastore_iceberg::{Error, IcebergCatalogAuth, IcebergCatalogConfig, IcebergDatastore};
use dispatch::Dispatch;
use iceberg_tables::table_metadata_cache::{
    DEFAULT_TABLE_METADATA_CACHE_BYTES, TableMetadataCache,
};
use object_storage::{
    AwsCredentialChain, ExternalStoreFactory, ObjectStore, S3Auth, S3Keys, StoreError,
};

const S3_TABLES_URI: &str = "https://s3tables.us-east-1.amazonaws.com/iceberg";

#[derive(Debug)]
struct NoStoreFactory;

impl ExternalStoreFactory for NoStoreFactory {
    fn open(&self, root_uri: &str) -> object_storage::Result<Arc<dyn ObjectStore>> {
        Err(StoreError::Config(format!("no store for `{root_uri}`")))
    }
}

/// Open a datastore over the S3 Tables catalog at `uri` whose requests the
/// keys `auth` gives would sign, and return why it was refused.
fn open_refused_datastore(uri: &str, auth: S3Auth) -> Error {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _runtime = runtime.enter();
    let dispatch = Dispatch::spin_up(1, 64, None);
    let config = IcebergCatalogConfig {
        uri: uri.to_string(),
        auth: IcebergCatalogAuth::detect_aws_signing(uri, auth),
        ..IcebergCatalogConfig::default()
    };
    let opened = IcebergDatastore::open(
        &config,
        Arc::new(NoStoreFactory),
        dispatch.dispatcher(),
        Duration::from_secs(3600),
        TableMetadataCache::new(DEFAULT_TABLE_METADATA_CACHE_BYTES),
    );
    let Err(error) = opened else {
        panic!("a catalog nothing can sign for was opened");
    };
    error
}

#[test]
fn an_aws_catalog_is_refused_when_the_process_has_no_aws_identity() {
    let no_identity = AwsCredentialChain::new(HashMap::from([(
        "AWS_EC2_METADATA_DISABLED".to_string(),
        "true".to_string(),
    )]));

    let error = open_refused_datastore(S3_TABLES_URI, S3Auth::Chain(no_identity));

    let message = error.to_string();
    assert!(matches!(error, Error::UnsignableAwsCatalog { .. }));
    assert!(
        message.contains(S3_TABLES_URI) && message.contains("no AWS credentials were found"),
        "{message}"
    );
}

#[test]
fn an_aws_catalog_is_refused_when_its_requests_would_go_unsigned() {
    let error = open_refused_datastore(S3_TABLES_URI, S3Auth::Anonymous);

    assert!(matches!(error, Error::UnsignableAwsCatalog { .. }));
}

#[test]
fn an_aws_catalog_over_plain_http_is_refused() {
    let keys = S3Keys {
        access_key: "AKIDEXAMPLE".to_string(),
        secret_key: "example-secret".to_string(),
        session_token: Some("example-token".to_string()),
    };
    let uri = "http://s3tables.us-east-1.amazonaws.com/iceberg";

    let error = open_refused_datastore(uri, S3Auth::Keys(keys));

    assert!(
        matches!(&error, Error::InsecureAwsCatalog { uri: refused } if refused == uri),
        "{error}"
    );
}
