//! Credentials a background task keeps current, for the identities a store
//! authenticates as on its own: the keys of the process's AWS identity, the
//! token of its Google one.
//!
//! The `object_store` crate finds and renews the credentials: each of its
//! providers caches what it fetched and fetches again shortly before that
//! expires. Its providers are async, so one task per identity asks the
//! provider every [`REFRESH_INTERVAL`] and writes the answer into a cell.
//! Nothing else is async: [`start`](RefreshedCredentials::start) spawns the
//! task and blocks until it has answered once, and every reader after that,
//! on the control thread or a worker on the ring, only reads the cell.
//!
//! The task runs on the runtime it was started in, the server's or the
//! shell's, and lives as long as that runtime does: for those two, the
//! process. A runtime dropped earlier takes renewal with it, and the cell
//! keeps its last answer.

use std::future::Future;
use std::sync::{Arc, LazyLock, RwLock, Weak, mpsc};
use std::time::{Duration, Instant};

use object_store::{CredentialProvider, RetryConfig};

/// How often a provider is asked. It answers from its cache until the
/// credentials are minutes from expiring, so most asks cost nothing.
pub(crate) const REFRESH_INTERVAL: Duration = Duration::from_secs(30);

/// How long a provider gets to answer one ask before it counts as failed.
const ASK_DEADLINE: Duration = Duration::from_secs(30);

/// How long credentials stay in use while their renewal fails. A provider
/// renews credentials asked for within four minutes of their expiry, so the
/// first ask that fails comes at least three and a half minutes before it:
/// within this they are still valid; past it they may not be, and reading
/// them is an error that says why they were not renewed.
const RENEWAL_GRACE: Duration = Duration::from_secs(180);

/// The runtime a refresher task runs on when it is started in no multi-thread
/// runtime: a sync test, a standalone tool, or a single-thread test runtime.
/// Under the server the task runs on the server's runtime and this is never
/// built. A `static` so it is never dropped. One worker: the tasks are few
/// and mostly asleep.
static FALLBACK_RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("credentials")
        .enable_all()
        .build()
        .expect("build the credentials runtime")
});

/// Where an identity's credentials come from.
pub(crate) trait CredentialSource: Send + 'static {
    type Credentials: Clone + Send + Sync + 'static;

    /// The credentials the source gives now, fetched or renewed when due.
    fn ask(&mut self) -> impl Future<Output = Asked<Self::Credentials>> + Send;
}

/// What one ask of a source came to, and what the cell holds: the last answer
/// that stands.
pub(crate) enum Asked<C> {
    Credentials(C),
    /// The process has no such identity, and why it is taken to have none.
    NoIdentity(String),
    Failed(String),
}

/// An identity's credentials, kept current by the task
/// [`start`](Self::start) spawned. A clone reads the same cell, and the task
/// ends once every clone is dropped.
#[derive(Clone)]
pub(crate) struct RefreshedCredentials<C> {
    held: Arc<RwLock<Asked<C>>>,
}

/// Without the credentials held.
impl<C> std::fmt::Debug for RefreshedCredentials<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RefreshedCredentials")
            .finish_non_exhaustive()
    }
}

impl<C: Clone + Send + Sync + 'static> RefreshedCredentials<C> {
    /// Spawn the task that asks `source` every `interval`, and block until it
    /// has answered once.
    pub(crate) fn start(
        source: impl CredentialSource<Credentials = C>,
        interval: Duration,
    ) -> Self {
        let unanswered = "the credentials task ended before it answered".to_string();
        let held = Arc::new(RwLock::new(Asked::Failed(unanswered)));
        let (announce_first_answer, first_answer) = mpsc::channel();
        let refreshing = refresh_until_dropped(
            source,
            Arc::downgrade(&held),
            interval,
            announce_first_answer,
        );
        // Inside a multi-thread runtime the task shares its workers with this
        // thread, which gives its place up while it blocks. A task that ends
        // unanswered closes the channel, and the cell says so.
        let _ = match find_multi_thread_runtime() {
            Some(runtime) => {
                runtime.spawn(refreshing);
                tokio::task::block_in_place(|| first_answer.recv())
            }
            None => {
                FALLBACK_RUNTIME.spawn(refreshing);
                first_answer.recv()
            }
        };
        Self { held }
    }

    /// The credentials held, or `None` when the process has no such identity.
    /// Never asks the source and never waits on it. An error when the source
    /// failed, or stopped renewing credentials that may have expired since.
    pub(crate) fn read(&self) -> Result<Option<C>, String> {
        match &*self.held.read().unwrap() {
            Asked::Credentials(credentials) => Ok(Some(credentials.clone())),
            Asked::NoIdentity(_) => Ok(None),
            Asked::Failed(reason) => Err(reason.clone()),
        }
    }

    /// Why the process is taken to have no such identity, when it is.
    pub(crate) fn explain_no_identity(&self) -> Option<String> {
        match &*self.held.read().unwrap() {
            Asked::NoIdentity(reason) => Some(reason.clone()),
            _ => None,
        }
    }
}

/// The multi-thread runtime the calling thread is in, when it is in one.
fn find_multi_thread_runtime() -> Option<tokio::runtime::Handle> {
    tokio::runtime::Handle::try_current()
        .ok()
        .filter(|runtime| runtime.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
}

/// Ask `source` every `interval` and write what stands into the cell, until
/// every [`RefreshedCredentials`] reading the cell is dropped. Credentials
/// whose renewal fails stand for [`RENEWAL_GRACE`]; after it the failure
/// does, whichever kind it is, so that an identity once held never turns
/// into unsigned requests.
async fn refresh_until_dropped<S: CredentialSource>(
    mut source: S,
    held: Weak<RwLock<Asked<S::Credentials>>>,
    interval: Duration,
    announce_first_answer: mpsc::Sender<()>,
) {
    let mut renewal_failing_since = None;
    loop {
        let asked = source.ask().await;
        {
            let Some(held) = held.upgrade() else {
                return;
            };
            let mut held = held.write().unwrap();
            let is_renewal =
                renewal_failing_since.is_some() || matches!(*held, Asked::Credentials(_));
            match asked {
                Asked::Credentials(_) => {
                    renewal_failing_since = None;
                    *held = asked;
                }
                Asked::NoIdentity(reason) | Asked::Failed(reason) if is_renewal => {
                    let failing_since = renewal_failing_since.get_or_insert_with(Instant::now);
                    if failing_since.elapsed() > RENEWAL_GRACE {
                        *held = Asked::Failed(reason);
                    }
                }
                first_refusal => *held = first_refusal,
            }
        }
        // Nobody is waiting after the first answer, which is fine.
        let _ = announce_first_answer.send(());
        tokio::time::sleep(interval).await;
    }
}

/// The credential `provider` holds now, fetched or renewed by it when due.
pub(crate) async fn ask_provider<P>(
    provider: &dyn CredentialProvider<Credential = P>,
) -> Result<Arc<P>, String> {
    match tokio::time::timeout(ASK_DEADLINE, provider.get_credential()).await {
        Ok(Ok(credential)) => Ok(credential),
        Ok(Err(error)) => Err(error.to_string()),
        Err(_) => Err(format!("no answer within {ASK_DEADLINE:?}")),
    }
}

/// How a provider retries one ask. The refresher asks again on its own
/// schedule, so a single ask gives up quickly.
pub(crate) fn retry_briefly() -> RetryConfig {
    RetryConfig {
        max_retries: 1,
        retry_timeout: Duration::from_secs(10),
        ..RetryConfig::default()
    }
}
