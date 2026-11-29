//! Credentials a background thread keeps current, for the identities a store
//! authenticates as on its own: the keys of the process's AWS identity, the
//! token of its Google one.
//!
//! The `object_store` crate finds and renews the credentials: each of its
//! providers caches what it fetched and fetches again shortly before that
//! expires. Its providers are async, so one thread per identity owns a
//! current-thread tokio runtime and asks the provider every
//! [`REFRESH_INTERVAL`], writing the answer into a cell. Nothing else is
//! async: the first [`wait`](RefreshedCredentials::wait) starts the thread and
//! blocks until it has answered, and every later reader, on the control thread
//! or a worker on the ring, only reads the cell.

use std::sync::{Arc, Mutex, RwLock, Weak, mpsc};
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

/// What one ask of an identity's source came to.
pub(crate) enum Asked<C> {
    Credentials(C),
    /// The process has no such identity, and why it is taken to have none.
    NoIdentity(String),
    Failed(String),
}

/// Asks an identity's source, on the refresher thread and inside its runtime.
pub(crate) type AskSource<C> = Box<dyn FnMut(&tokio::runtime::Runtime) -> Asked<C> + Send>;

/// What the cell holds: the last answer that stands.
enum Held<C> {
    NotAskedYet,
    Credentials(C),
    NoIdentity(String),
    Failed(String),
}

pub(crate) struct RefreshedCredentials<C> {
    held: Arc<RwLock<Held<C>>>,
    /// The source, until the first wait hands it to the refresher thread.
    unstarted: Mutex<Option<AskSource<C>>>,
    thread_name: &'static str,
    interval: Duration,
}

impl<C: Clone + Send + Sync + 'static> RefreshedCredentials<C> {
    /// Credentials `ask_source` finds, asked for again every `interval` once
    /// they are first waited for.
    pub(crate) fn new(
        thread_name: &'static str,
        interval: Duration,
        ask_source: AskSource<C>,
    ) -> Self {
        Self {
            held: Arc::new(RwLock::new(Held::NotAskedYet)),
            unstarted: Mutex::new(Some(ask_source)),
            thread_name,
            interval,
        }
    }

    /// The credentials held, or `None` when the process has no such identity.
    /// The first call starts the refresher thread and blocks until the source
    /// has answered; every later one only reads.
    pub(crate) fn wait(&self) -> Result<Option<C>, String> {
        let mut unstarted = self.unstarted.lock().unwrap();
        if let Some(ask_source) = unstarted.take() {
            let (announce_first_answer, first_answer) = mpsc::channel();
            let held = Arc::downgrade(&self.held);
            let interval = self.interval;
            std::thread::Builder::new()
                .name(self.thread_name.to_string())
                .spawn(move || {
                    refresh_until_dropped(ask_source, held, interval, announce_first_answer)
                })
                .map_err(|error| format!("starting the {} thread: {error}", self.thread_name))?;
            first_answer
                .recv()
                .map_err(|_| format!("the {} thread ended before it answered", self.thread_name))?;
        }
        drop(unstarted);
        self.read()
    }

    /// The credentials held; `None` when the process has no such identity, or
    /// its source was not asked yet. Never asks the source and never waits on
    /// it.
    pub(crate) fn read(&self) -> Result<Option<C>, String> {
        match &*self.held.read().unwrap() {
            Held::Credentials(credentials) => Ok(Some(credentials.clone())),
            Held::NotAskedYet | Held::NoIdentity(_) => Ok(None),
            Held::Failed(reason) => Err(reason.clone()),
        }
    }

    /// Why the process is taken to have no such identity, when it is.
    pub(crate) fn explain_no_identity(&self) -> Option<String> {
        match &*self.held.read().unwrap() {
            Held::NoIdentity(reason) => Some(reason.clone()),
            _ => None,
        }
    }
}

/// Ask the source every `interval` and write what stands into the cell, until
/// the [`RefreshedCredentials`] holding the cell is dropped.
fn refresh_until_dropped<C>(
    mut ask_source: AskSource<C>,
    held: Weak<RwLock<Held<C>>>,
    interval: Duration,
    announce_first_answer: mpsc::Sender<()>,
) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a current-thread tokio runtime");
    let _runtime_context = runtime.enter();
    let mut held_before = false;
    let mut failing_since = None;
    loop {
        let asked = ask_source(&runtime);
        {
            let Some(held) = held.upgrade() else {
                return;
            };
            let mut held = held.write().unwrap();
            match asked {
                Asked::Credentials(credentials) => {
                    held_before = true;
                    failing_since = None;
                    *held = Held::Credentials(credentials);
                }
                Asked::NoIdentity(reason) if !held_before => *held = Held::NoIdentity(reason),
                Asked::NoIdentity(reason) | Asked::Failed(reason) => {
                    let holds_credentials = matches!(*held, Held::Credentials(_));
                    let failing_for = failing_since.get_or_insert_with(Instant::now).elapsed();
                    if !holds_credentials || failing_for > RENEWAL_GRACE {
                        *held = Held::Failed(reason);
                    }
                }
            }
        }
        // Nobody is waiting after the first answer, which is fine.
        let _ = announce_first_answer.send(());
        std::thread::sleep(interval);
    }
}

/// The credential `provider` holds now, fetched or renewed by it when due.
pub(crate) fn ask_provider<P>(
    runtime: &tokio::runtime::Runtime,
    provider: &dyn CredentialProvider<Credential = P>,
) -> Result<Arc<P>, String> {
    runtime.block_on(async {
        match tokio::time::timeout(ASK_DEADLINE, provider.get_credential()).await {
            Ok(Ok(credential)) => Ok(credential),
            Ok(Err(error)) => Err(error.to_string()),
            Err(_) => Err(format!("no answer within {ASK_DEADLINE:?}")),
        }
    })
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
