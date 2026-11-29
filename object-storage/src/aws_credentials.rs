//! The AWS identity a process runs as: where an S3 store's signing keys come
//! from when nobody handed it any.
//!
//! An [`AwsCredentialChain`] looks where the AWS SDKs look, and signs with the
//! keys of the first source its environment configures:
//!
//! 1. the environment: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and, for a
//!    session's keys, `AWS_SESSION_TOKEN`;
//! 2. the container credentials endpoint:
//!    `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` or
//!    `AWS_CONTAINER_CREDENTIALS_FULL_URI`, as an ECS task or EKS Pod Identity
//!    sets them;
//! 3. with neither, the EC2 instance metadata service: the keys of the IAM
//!    role attached to the instance.
//!
//! A configured source that fails is an error rather than a reason to try the
//! next one, which would sign as someone else. The instance metadata service
//! is nothing anyone configured, so when it does not answer or names no role
//! the process has no AWS identity and its requests go unsigned, with the
//! reason kept for the error of a request S3 then denies.
//!
//! The keys of the last two sources are a session's and expire within hours.
//! They are kept current in the background ([`RefreshedCredentials`]) and
//! fetched again once they are within [`KEYS_RENEWAL_MARGIN`] seconds of
//! expiring, so neither the control thread nor a worker on the ring ever asks
//! a source itself. Opening the first store waits for the source's first
//! answer.
//!
//! [`AwsCredentialChain::ambient`] is the chain over the process's own
//! environment, shared so that every store signs with the same keys and the
//! source is asked once for all of them.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use crate::instance_bandwidth::{
    INSTANCE_METADATA_ENDPOINT, METADATA_CONNECT_TIMEOUT, METADATA_TIMEOUT,
};
use crate::refreshed_credentials::{
    Asked, Fetched, REFRESH_INTERVAL, RefreshedCredentials, fetch_when_due,
};
use crate::s3::S3Keys;
use crate::{Result, StoreError, parse_iso8601_millis};

/// Fetch a session's keys again once they are within this many seconds of
/// expiry. The instance metadata service publishes the next keys at least
/// this long before the current ones expire.
const KEYS_RENEWAL_MARGIN: u64 = 300;

/// How long a container's credentials endpoint gets to answer.
const CONTAINER_ENDPOINT_TIMEOUT: Duration = Duration::from_secs(10);

/// Where the ECS agent answers from inside a task.
const ECS_AGENT_ENDPOINT: &str = "http://169.254.170.2";

/// Where the instance metadata service lists the role attached to the
/// instance, and under which it serves that role's keys.
const INSTANCE_ROLE_KEYS_PATH: &str = "/latest/meta-data/iam/security-credentials/";

/// Where a chain looks for keys, as an error about finding none names them.
pub(crate) const KEY_SOURCES: &str = "the AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY variables, \
     a container credentials endpoint, and the role of the EC2 instance";

type FetchedKeys = Fetched<Arc<S3Keys>>;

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
        let ask_source = fetch_when_due(KEYS_RENEWAL_MARGIN, move || find_keys(&variables));
        Arc::new(Self {
            keys: RefreshedCredentials::new("aws-credentials", interval, ask_source),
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

/// Look for keys where the AWS SDKs look, in their order: the environment, a
/// container's credentials endpoint, then the role of the EC2 instance.
fn find_keys(variables: &HashMap<String, String>) -> Asked<FetchedKeys> {
    let configured = read_environment_keys(variables)
        .transpose()
        .or_else(|| fetch_container_keys(variables).transpose());
    match configured {
        Some(Ok(fetched)) => Asked::Credentials(fetched),
        Some(Err(reason)) => Asked::Failed(reason),
        None => fetch_instance_role_keys(variables),
    }
}

/// The value of the environment variable `name`. One set to nothing counts as
/// not set, as it does to the AWS SDKs.
fn read_variable<'a>(variables: &'a HashMap<String, String>, name: &str) -> Option<&'a str> {
    variables
        .get(name)
        .map(String::as_str)
        .filter(|value| !value.trim().is_empty())
}

/// The keys handed over in the environment, which never expire here: a
/// session's keys set this way last until the session does. A key without its
/// pair is an error rather than no keys at all, which would quietly sign as
/// whoever the next source names.
fn read_environment_keys(
    variables: &HashMap<String, String>,
) -> std::result::Result<Option<FetchedKeys>, String> {
    let access_key = read_variable(variables, "AWS_ACCESS_KEY_ID");
    let secret_key = read_variable(variables, "AWS_SECRET_ACCESS_KEY");
    match (access_key, secret_key) {
        (Some(access_key), Some(secret_key)) => Ok(Some(Fetched {
            credentials: Arc::new(S3Keys {
                access_key: access_key.to_string(),
                secret_key: secret_key.to_string(),
                session_token: read_variable(variables, "AWS_SESSION_TOKEN").map(str::to_string),
            }),
            expires_at: None,
        })),
        (None, None) => Ok(None),
        _ => Err("AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be set together".to_string()),
    }
}

/// The keys of the role a container platform gives its workload: an ECS
/// task's, or the one EKS Pod Identity associates with a pod. The platform
/// names the endpoint as `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`, a path on
/// the ECS agent's address, or as `AWS_CONTAINER_CREDENTIALS_FULL_URI`. A
/// request presents the token in the file
/// `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE` names, read every time because the
/// platform rotates it, else the one in `AWS_CONTAINER_AUTHORIZATION_TOKEN`.
fn fetch_container_keys(
    variables: &HashMap<String, String>,
) -> std::result::Result<Option<FetchedKeys>, String> {
    let relative_uri = read_variable(variables, "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI");
    let full_uri = read_variable(variables, "AWS_CONTAINER_CREDENTIALS_FULL_URI");
    let url = match (relative_uri, full_uri) {
        (Some(relative_uri), _) => format!("{ECS_AGENT_ENDPOINT}{relative_uri}"),
        (None, Some(full_uri)) => full_uri.to_string(),
        (None, None) => return Ok(None),
    };
    let issuer = format!("the container credentials endpoint {url}");

    let mut request = ureq::get(&url).timeout(CONTAINER_ENDPOINT_TIMEOUT);
    if let Some(path) = read_variable(variables, "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE") {
        let token = std::fs::read_to_string(path).map_err(|error| {
            format!("reading the container authorization token {path}: {error}")
        })?;
        request = request.set("Authorization", token.trim());
    } else if let Some(token) = read_variable(variables, "AWS_CONTAINER_AUTHORIZATION_TOKEN") {
        request = request.set("Authorization", token);
    }
    let document: SessionKeysDocument = request
        .call()
        .map_err(|error| format!("asking {issuer} for keys: {error}"))?
        .into_json()
        .map_err(|error| format!("{issuer} answered with no keys: {error}"))?;
    document.into_fetched_keys(&issuer).map(Some)
}

/// The keys of the IAM role attached to the EC2 instance the process runs on,
/// which the instance metadata service hands out and rotates.
/// `AWS_EC2_METADATA_SERVICE_ENDPOINT` names another endpoint than the
/// link-local default, and `AWS_EC2_METADATA_DISABLED=true` skips the service
/// altogether.
///
/// A service that hands out no session token is no identity rather than an
/// error: off EC2 nothing is there to answer, or something else is. An
/// instance without a role has no identity either. Once the service names a
/// role, failing to read its keys is an error.
fn fetch_instance_role_keys(variables: &HashMap<String, String>) -> Asked<FetchedKeys> {
    let is_disabled = read_variable(variables, "AWS_EC2_METADATA_DISABLED")
        .is_some_and(|value| value.eq_ignore_ascii_case("true"));
    if is_disabled {
        return Asked::NoIdentity(
            "AWS_EC2_METADATA_DISABLED turns the EC2 instance metadata service off".to_string(),
        );
    }
    let endpoint = read_variable(variables, "AWS_EC2_METADATA_SERVICE_ENDPOINT")
        .unwrap_or(INSTANCE_METADATA_ENDPOINT)
        .trim_end_matches('/');
    let agent = ureq::AgentBuilder::new()
        .timeout_connect(METADATA_CONNECT_TIMEOUT)
        .timeout(METADATA_TIMEOUT)
        .build();

    // The service hands out a session token first and answers only requests
    // that carry it.
    let session_token = agent
        .put(&format!("{endpoint}/latest/api/token"))
        .set("X-aws-ec2-metadata-token-ttl-seconds", "60")
        .call()
        .map_err(|error| error.to_string())
        .and_then(|response| response.into_string().map_err(|error| error.to_string()));
    let session_token = match session_token {
        Ok(session_token) => session_token,
        Err(reason) => {
            return Asked::NoIdentity(format!(
                "the EC2 instance metadata service at {endpoint} did not answer: {reason}"
            ));
        }
    };
    let roles_url = format!("{endpoint}{INSTANCE_ROLE_KEYS_PATH}");
    let roles = agent
        .get(&roles_url)
        .set("X-aws-ec2-metadata-token", &session_token)
        .call();
    let roles = match roles.map(ureq::Response::into_string) {
        Ok(Ok(roles)) => roles,
        Err(ureq::Error::Status(404, _)) => String::new(),
        Ok(Err(error)) => {
            return Asked::Failed(format!(
                "reading the instance's role from {roles_url}: {error}"
            ));
        }
        Err(error) => {
            return Asked::Failed(format!(
                "asking the instance metadata service for the instance's role: {error}"
            ));
        }
    };
    let Some(role) = roles.lines().map(str::trim).find(|line| !line.is_empty()) else {
        return Asked::NoIdentity("the EC2 instance has no IAM role attached".to_string());
    };

    let issuer = format!("the instance role `{role}`");
    let fetched = agent
        .get(&format!("{roles_url}{role}"))
        .set("X-aws-ec2-metadata-token", &session_token)
        .call()
        .map_err(|error| {
            format!("asking the instance metadata service for the keys of {issuer}: {error}")
        })
        .and_then(|response| {
            response
                .into_json::<SessionKeysDocument>()
                .map_err(|error| {
                    format!(
                        "the instance metadata service answered for {issuer} with no keys: {error}"
                    )
                })
        })
        .and_then(|document| document.into_fetched_keys(&issuer));
    match fetched {
        Ok(fetched) => Asked::Credentials(fetched),
        Err(reason) => Asked::Failed(reason),
    }
}

/// A session's keys as the container endpoint and the instance metadata
/// service both spell them.
#[derive(serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
struct SessionKeysDocument {
    access_key_id: String,
    secret_access_key: String,
    token: String,
    expiration: String,
}

impl SessionKeysDocument {
    /// The keys of this document, which `issuer` issued.
    fn into_fetched_keys(self, issuer: &str) -> std::result::Result<FetchedKeys, String> {
        let expires_at_millis = parse_iso8601_millis(&self.expiration).ok_or_else(|| {
            format!(
                "{issuer} issued keys with an unparseable expiration `{}`",
                self.expiration
            )
        })?;
        Ok(Fetched {
            credentials: Arc::new(S3Keys {
                access_key: self.access_key_id,
                secret_key: self.secret_access_key,
                session_token: Some(self.token),
            }),
            expires_at: Some(expires_at_millis / 1000),
        })
    }
}
