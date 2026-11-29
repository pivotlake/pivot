//! The AWS identity a process runs as: where an S3 store's signing keys come
//! from when nobody handed it any.
//!
//! An [`AwsCredentialChain`] finds keys with the AWS SDK's own default
//! credential chain (`aws-config`), and signs with the keys of the first
//! source that has some:
//!
//! 1. the environment: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and, for a
//!    session's keys, `AWS_SESSION_TOKEN`;
//! 2. the shared configuration and credentials files, with the profile
//!    `AWS_PROFILE` names: static keys, an assumed role, a credential process
//!    or an SSO session;
//! 3. a web identity token: `AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN`,
//!    as an EKS service account's IAM role sets them;
//! 4. the container credentials endpoint:
//!    `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` or
//!    `AWS_CONTAINER_CREDENTIALS_FULL_URI`, as an ECS task or EKS Pod Identity
//!    sets them;
//! 5. the EC2 instance metadata service: the keys of the IAM role attached to
//!    the instance.
//!
//! A source that is configured and broken (a key variable without its pair, an
//! endpoint that refuses) is an error rather than a reason to try the next
//! one, which would sign as someone else.
//!
//! Most of these keys are a session's and expire within hours. A background
//! thread keeps them current ([`RefreshedCredentials`]): it asks the sources
//! again [`KEYS_REFRESH_MARGIN`] seconds before the keys held expire, so
//! neither the control thread nor a worker on the ring ever asks a source
//! itself. Opening the first store waits for the sources' first answer.
//!
//! [`AwsCredentialChain::ambient`] is the chain over the process's own
//! environment, shared so that every store signs with the same keys and the
//! sources are asked once for all of them.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, UNIX_EPOCH};

use aws_config::BehaviorVersion;
use aws_credential_types::provider::error::CredentialsError;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
use aws_types::os_shim_internal::Env;

use crate::credential_refresher::{
    CredentialSource, IssuedCredentials, RefreshPolicy, RefreshedCredentials, describe_error_chain,
};
use crate::s3::S3Keys;
use crate::{Result, StoreError};

/// Ask for a session's next keys once the ones held are within this many
/// seconds of expiry. The instance metadata service publishes the next keys
/// at least this long before the current ones expire.
const KEYS_REFRESH_MARGIN: u64 = 300;

/// How long the sources get to answer one ask for keys before it counts as
/// failed. The library bounds its own HTTP calls, but not a profile's
/// credential process, which can hang for good. An unreachable instance
/// metadata service alone takes about four seconds to give up on, and an STS
/// or SSO exchange behind a slow network longer, so the deadline leaves both
/// room.
const KEYS_FETCH_DEADLINE: Duration = Duration::from_secs(30);

/// Where a chain looks for keys, as an error about finding none names them.
pub(crate) const KEY_SOURCES: &str = "the AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY variables, \
     a shared credentials profile, a web identity token, a container credentials endpoint, \
     and the role of the EC2 instance";

/// The keys of the identity one environment gives a process, whichever source
/// of the AWS default credential chain has some first. One cell is shared by
/// every store opened with the chain, so keys replaced before they expire
/// reach all of them.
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
            AwsCredentialChain::open(ProcessEnvironment::Ambient, KEYS_FETCH_DEADLINE)
        });
        Arc::clone(&AMBIENT)
    }

    /// The chain over exactly the environment `variables`, whatever the
    /// process's own are. Nothing is looked up until a store is opened with
    /// it.
    pub fn new(variables: HashMap<String, String>) -> Arc<Self> {
        Self::with_fetch_deadline(variables, KEYS_FETCH_DEADLINE)
    }

    /// The chain over exactly the environment `variables`, whose sources get
    /// `fetch_deadline` to answer one ask for keys before it counts as
    /// failed.
    pub fn with_fetch_deadline(
        variables: HashMap<String, String>,
        fetch_deadline: Duration,
    ) -> Arc<Self> {
        Self::open(ProcessEnvironment::Variables(variables), fetch_deadline)
    }

    fn open(environment: ProcessEnvironment, fetch_deadline: Duration) -> Arc<Self> {
        let policy = RefreshPolicy {
            credentials_name: "the AWS credentials requests are signed with",
            thread_name: "aws-credentials",
            refresh_margin: KEYS_REFRESH_MARGIN,
            fetch_deadline,
        };
        let source = DefaultChainSource {
            environment,
            provider: None,
        };
        Arc::new(Self {
            keys: RefreshedCredentials::new(policy, source),
        })
    }

    /// The keys to sign with now, or `None` when no source has any. The first
    /// call starts the thread that keeps them current and blocks until the
    /// sources have answered; every later one only reads the keys held.
    pub(crate) fn wait_for_keys(&self) -> Result<Option<Arc<S3Keys>>> {
        self.keys.wait_for_credentials().map_err(StoreError::Config)
    }

    /// The keys held; `None` when the sources had none, or were not asked
    /// yet. The read-only path for workers: it never asks a source and never
    /// waits on one.
    pub(crate) fn current_keys(&self) -> Result<Option<Arc<S3Keys>>> {
        self.keys.read().map_err(StoreError::Config)
    }
}

/// The environment variables a chain's sources are configured by.
enum ProcessEnvironment {
    /// The process's own.
    Ambient,
    Variables(HashMap<String, String>),
}

impl ProcessEnvironment {
    /// The value of the variable `name`. One set to nothing counts as not
    /// set, as it does to the AWS SDKs.
    fn read_variable(&self, name: &str) -> Option<String> {
        let value = match self {
            Self::Ambient => std::env::var(name).ok(),
            Self::Variables(variables) => variables.get(name).cloned(),
        };
        value.filter(|value| !value.trim().is_empty())
    }
}

/// The AWS default credential chain over one environment.
struct DefaultChainSource {
    environment: ProcessEnvironment,
    /// The chain, built when it is first asked: building it reads the shared
    /// configuration files.
    provider: Option<SharedCredentialsProvider>,
}

impl DefaultChainSource {
    /// A key in the environment without its pair is an error rather than no
    /// keys at all, which would quietly sign as whoever the next source
    /// names.
    fn check_environment_keys(&self) -> std::result::Result<(), String> {
        let access_key = self.environment.read_variable("AWS_ACCESS_KEY_ID");
        let secret_key = self.environment.read_variable("AWS_SECRET_ACCESS_KEY");
        if access_key.is_some() == secret_key.is_some() {
            Ok(())
        } else {
            Err("AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be set together".to_string())
        }
    }

    async fn build_provider(&self) -> std::result::Result<SharedCredentialsProvider, String> {
        let mut loader = aws_config::defaults(BehaviorVersion::latest());
        if let ProcessEnvironment::Variables(variables) = &self.environment {
            loader = loader.env(Env::from(variables.clone()));
        }
        loader
            .load()
            .await
            .credentials_provider()
            .ok_or_else(|| "the AWS configuration names no credentials provider".to_string())
    }
}

impl CredentialSource for DefaultChainSource {
    type Credentials = Arc<S3Keys>;

    async fn fetch(
        &mut self,
    ) -> std::result::Result<Option<IssuedCredentials<Arc<S3Keys>>>, String> {
        self.check_environment_keys()?;
        let provider = match &self.provider {
            Some(provider) => provider.clone(),
            None => {
                let provider = self.build_provider().await?;
                self.provider.insert(provider).clone()
            }
        };
        let credentials = match provider.provide_credentials().await {
            Ok(credentials) => credentials,
            Err(CredentialsError::CredentialsNotLoaded(_)) => return Ok(None),
            Err(error) => {
                return Err(format!(
                    "reading AWS credentials: {}",
                    describe_error_chain(&error)
                ));
            }
        };
        let expires_at = credentials.expiry().map(|expiry| {
            expiry
                .duration_since(UNIX_EPOCH)
                .map_or(0, |since_epoch| since_epoch.as_secs())
        });
        Ok(Some(IssuedCredentials {
            credentials: Arc::new(S3Keys {
                access_key: credentials.access_key_id().to_string(),
                secret_key: credentials.secret_access_key().to_string(),
                session_token: credentials.session_token().map(str::to_string),
            }),
            expires_at,
        }))
    }
}
