//! The AWS identity a process runs as: where an S3 store's signing keys come
//! from when nobody handed it any.
//!
//! An [`AwsCredentialChain`] signs with the keys of the one source its
//! environment configures, as the `object_store` crate picks and reads it:
//!
//! 1. the environment: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and, for a
//!    session's keys, `AWS_SESSION_TOKEN`;
//! 2. a web identity token: `AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN`,
//!    as an EKS service account's IAM role sets them;
//! 3. the container credentials endpoint: `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`
//!    as an ECS task sets it, or `AWS_CONTAINER_CREDENTIALS_FULL_URI` with
//!    `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE` as EKS Pod Identity sets them;
//! 4. with none of those, the EC2 instance metadata service: the keys of the
//!    IAM role attached to the instance.
//!
//! A configured source that fails is an error. The instance metadata service
//! is nothing anyone configured, so when it gives no keys the process has no
//! AWS identity and its requests go unsigned, with what the service answered
//! kept for the error of a request S3 then denies.
//!
//! The keys are kept current in the background ([`RefreshedCredentials`]), so
//! neither the control thread nor a worker on the ring ever asks a source
//! itself. Opening the first store waits for the source's first answer.
//!
//! [`AwsCredentialChain::ambient`] is the chain over the process's own
//! environment, shared so that every store signs with the same keys and the
//! source is asked once for all of them.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use object_store::aws::{AmazonS3Builder, AwsCredentialProvider};

use crate::refreshed_credentials::{
    Asked, REFRESH_INTERVAL, RefreshedCredentials, ask_provider, retry_briefly,
};
use crate::s3::S3Keys;
use crate::{Result, StoreError};

/// The variables that configure a source, each under the name `object_store`
/// takes it by once lowercased.
const SOURCE_VARIABLES: [&str; 10] = [
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_REGION",
    "AWS_DEFAULT_REGION",
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    "AWS_ROLE_ARN",
    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
    "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
];

/// Where a chain looks for keys, as an error about finding none names them.
pub(crate) const KEY_SOURCES: &str = "the AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY variables, \
     a web identity token, a container credentials endpoint, and the role of the EC2 instance";

/// The keys of the identity one environment gives a process. One cell is
/// shared by every store opened with the chain, so keys replaced before they
/// expire reach all of them.
pub struct AwsCredentialChain {
    keys: RefreshedCredentials<Arc<S3Keys>>,
}

/// Without the keys held.
impl std::fmt::Debug for AwsCredentialChain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AwsCredentialChain").finish_non_exhaustive()
    }
}

impl AwsCredentialChain {
    /// The chain over this process's own environment, shared by every caller.
    pub fn ambient() -> Arc<Self> {
        static AMBIENT: LazyLock<Arc<AwsCredentialChain>> = LazyLock::new(|| {
            let variables = std::env::vars_os().filter_map(|(name, value)| {
                Some((name.into_string().ok()?, value.into_string().ok()?))
            });
            AwsCredentialChain::new(variables.collect())
        });
        Arc::clone(&AMBIENT)
    }

    /// The chain over exactly the environment `variables`, whatever the
    /// process's own are. Nothing is looked up until a store is opened with
    /// it.
    pub fn new(variables: HashMap<String, String>) -> Arc<Self> {
        Self::with_refresh_interval(variables, REFRESH_INTERVAL)
    }

    /// The chain over `variables` whose source is asked every `interval`.
    pub fn with_refresh_interval(
        variables: HashMap<String, String>,
        interval: Duration,
    ) -> Arc<Self> {
        let mut source = None;
        let ask_source = move |runtime: &tokio::runtime::Runtime| {
            if source.is_none() {
                match find_source(&variables) {
                    Ok(found) => source = Some(found),
                    Err(reason) => return Asked::Failed(reason),
                }
            }
            let (provider, is_named) = match source.as_ref().expect("the source was just found") {
                KeySource::None(reason) => return Asked::NoIdentity(reason.to_string()),
                KeySource::Provider { provider, is_named } => (provider, *is_named),
            };
            match ask_provider(runtime, provider.as_ref()) {
                Ok(credential) => Asked::Credentials(Arc::new(S3Keys {
                    access_key: credential.key_id.clone(),
                    secret_key: credential.secret_key.clone(),
                    session_token: credential.token.clone(),
                })),
                Err(reason) if is_named => {
                    Asked::Failed(format!("reading AWS credentials: {reason}"))
                }
                Err(reason) => Asked::NoIdentity(format!(
                    "the EC2 instance metadata service gave no role's keys: {reason}"
                )),
            }
        };
        Arc::new(Self {
            keys: RefreshedCredentials::new("aws-credentials", interval, Box::new(ask_source)),
        })
    }

    /// Blocks until the source's first answer, then gives the keys held, or
    /// `None` when the process has no AWS identity. Only the first call
    /// waits; the keys are renewed in the background, never here.
    pub(crate) fn wait_for_keys(&self) -> Result<Option<Arc<S3Keys>>> {
        self.keys.wait().map_err(StoreError::Config)
    }

    /// The keys held; `None` when the process has no AWS identity, or the
    /// source was not asked yet. The read-only path for workers: it never
    /// asks a source and never waits on one.
    pub(crate) fn current_keys(&self) -> Result<Option<Arc<S3Keys>>> {
        self.keys.read().map_err(StoreError::Config)
    }

    /// Why the process is taken to have no AWS identity, when it is.
    pub(crate) fn explain_no_identity(&self) -> Option<String> {
        self.keys.explain_no_identity()
    }
}

/// Where one environment's keys come from.
enum KeySource {
    /// Nowhere, and why.
    None(&'static str),
    Provider {
        provider: AwsCredentialProvider,
        /// Whether the environment names this source. The instance metadata
        /// service is the one nothing names.
        is_named: bool,
    },
}

/// The source the environment `variables` configure. A variable set to
/// nothing counts as not set, as it does to the AWS SDKs.
fn find_source(variables: &HashMap<String, String>) -> std::result::Result<KeySource, String> {
    let read_variable = |name: &str| variables.get(name).filter(|value| !value.trim().is_empty());
    let is_set = |name: &str| read_variable(name).is_some();
    if is_set("AWS_ACCESS_KEY_ID") != is_set("AWS_SECRET_ACCESS_KEY") {
        return Err("AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be set together".to_string());
    }
    let names_a_source = is_set("AWS_ACCESS_KEY_ID")
        || is_set("AWS_SECRET_ACCESS_KEY")
        || (is_set("AWS_WEB_IDENTITY_TOKEN_FILE") && is_set("AWS_ROLE_ARN"))
        || is_set("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
        || (is_set("AWS_CONTAINER_CREDENTIALS_FULL_URI")
            && is_set("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE"));
    let is_metadata_disabled = read_variable("AWS_EC2_METADATA_DISABLED")
        .is_some_and(|value| value.eq_ignore_ascii_case("true"));
    if !names_a_source && is_metadata_disabled {
        return Ok(KeySource::None(
            "AWS_EC2_METADATA_DISABLED turns the EC2 instance metadata service off",
        ));
    }

    // Only the provider is used, so the bucket is never addressed.
    let mut builder = AmazonS3Builder::new()
        .with_bucket_name("unaddressed")
        .with_retry(retry_briefly());
    for name in SOURCE_VARIABLES {
        if let Some(value) = read_variable(name) {
            let key = name
                .to_ascii_lowercase()
                .parse()
                .expect("a source variable is an object_store configuration key");
            builder = builder.with_config(key, value);
        }
    }
    if let Some(endpoint) = read_variable("AWS_EC2_METADATA_SERVICE_ENDPOINT") {
        builder = builder.with_metadata_endpoint(endpoint.trim_end_matches('/'));
    }
    let store = builder
        .build()
        .map_err(|error| format!("reading the AWS credentials the environment names: {error}"))?;
    Ok(KeySource::Provider {
        provider: Arc::clone(store.credentials()),
        is_named: names_a_source,
    })
}
