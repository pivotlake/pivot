//! Credentials a background thread keeps current, for the identities a store
//! authenticates as on its own: the keys of the process's AWS identity, the
//! token of its Google one.
//!
//! A [`RefreshedCredentials`] holds one cell and one thread. The thread asks a
//! [`CredentialSource`] for credentials, writes them into the cell, sleeps
//! until they are within the source's margin of expiring, and asks again. The
//! sources are async libraries, so the thread owns a current-thread tokio
//! runtime, and nothing outside it is async: everyone else reads the cell.
//!
//! - The thread starts the first time credentials are waited for
//!   ([`RefreshedCredentials::wait_for_credentials`]), which returns once the
//!   source has answered. Every later call only reads the cell.
//! - A worker on the ring reads the cell ([`RefreshedCredentials::read`]) and
//!   never waits.
//! - An ask the source does not answer within the policy's deadline counts
//!   as failed, so a source that hangs fails the first wait instead of
//!   blocking it, and a renewal is tried again.
//! - A renewal that fails leaves the credentials held in place and is tried
//!   again. Once those have expired, reading them is an error that says why
//!   they could not be renewed.
//! - Credentials without an expiry are never asked for again, and the thread
//!   ends. It also ends when the [`RefreshedCredentials`] is dropped.

use std::future::Future;
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::Duration;

use crate::unix_now;

/// How many seconds an answer that calls for another look stands before the
/// source is asked again: that it has no credentials, or credentials it has
/// not replaced yet although they are inside the margin.
const SOURCE_RECHECK_INTERVAL: u64 = 60;

/// How many seconds after a failed ask the source is asked again.
const RENEWAL_RETRY_INTERVAL: u64 = 10;

/// The longest the thread sleeps before it looks at the clock again, so a
/// clock that jumps (a suspended machine) delays a renewal by no more.
const LONGEST_NAP: Duration = Duration::from_secs(30);

/// Where a refresher's credentials come from.
pub(crate) trait CredentialSource: Send + 'static {
    type Credentials: Clone + Send + Sync + 'static;

    /// The source's credentials now, or `None` when it has none to give. An
    /// error is a source that is configured and cannot answer.
    fn fetch(
        &mut self,
    ) -> impl Future<Output = Result<Option<IssuedCredentials<Self::Credentials>>, String>>;
}

/// Credentials a source handed over.
pub(crate) struct IssuedCredentials<C> {
    pub(crate) credentials: C,
    /// The Unix second the credentials expire at; `None` for long-lived ones.
    pub(crate) expires_at: Option<u64>,
}

/// How one kind of credentials is refreshed and spoken of.
#[derive(Clone, Copy)]
pub(crate) struct RefreshPolicy {
    /// The credentials as an error names them, e.g. `the AWS credentials`.
    pub(crate) credentials_name: &'static str,
    /// The name of the refresher's thread.
    pub(crate) thread_name: &'static str,
    /// Ask for new credentials once the ones held are within this many
    /// seconds of expiring.
    pub(crate) refresh_margin: u64,
    /// How long the source gets to answer one ask before the ask counts as
    /// failed. Without it a source that hangs would block the first wait for
    /// good, and later stall every renewal until the credentials held expire.
    pub(crate) fetch_deadline: Duration,
}

/// Credentials of type `C`, kept current by a background thread.
pub(crate) struct RefreshedCredentials<C> {
    cell: Arc<CredentialCell<C>>,
    /// Starts the refresher's thread; taken by the first wait.
    start_refresher: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

/// What the refresher's thread and the readers share.
struct CredentialCell<C> {
    policy: RefreshPolicy,
    /// What the source last answered; `None` until it first has. Readers take
    /// the lock for read and never wait on the source: the thread asks
    /// outside it.
    answer: RwLock<Option<SourceAnswer<C>>>,
    lifecycle: Mutex<Lifecycle>,
    /// Signalled when the first answer is in, and when the cell is closed.
    lifecycle_changed: Condvar,
}

#[derive(Default)]
struct Lifecycle {
    has_first_answer: bool,
    /// Set when the [`RefreshedCredentials`] is dropped: the thread ends.
    is_closed: bool,
}

enum SourceAnswer<C> {
    Held(HeldCredentials<C>),
    /// The source has no credentials.
    Nothing,
    /// The source could not answer, and nothing is held from before.
    Failed(String),
}

struct HeldCredentials<C> {
    credentials: C,
    expires_at: Option<u64>,
    /// Why the last ask for their replacement failed, if it did.
    renewal_failure: Option<String>,
}

impl<C: Clone + Send + Sync + 'static> RefreshedCredentials<C> {
    /// Credentials from `source`. Nothing is asked of it until they are first
    /// waited for.
    pub(crate) fn new<S>(policy: RefreshPolicy, source: S) -> Self
    where
        S: CredentialSource<Credentials = C>,
    {
        let cell = Arc::new(CredentialCell {
            policy,
            answer: RwLock::new(None),
            lifecycle: Mutex::new(Lifecycle::default()),
            lifecycle_changed: Condvar::new(),
        });
        let refresher_cell = Arc::clone(&cell);
        let start_refresher = move || {
            let failed_cell = Arc::clone(&refresher_cell);
            let spawned = std::thread::Builder::new()
                .name(policy.thread_name.to_string())
                .spawn(move || run_refresher(refresher_cell, source));
            if let Err(error) = spawned {
                failed_cell.publish_first_answer_if_missing(format!(
                    "starting the thread that reads {}: {error}",
                    policy.credentials_name
                ));
            }
        };
        Self {
            cell,
            start_refresher: Mutex::new(Some(Box::new(start_refresher))),
        }
    }

    /// The credentials held, or `None` when the source has none, once the
    /// source has answered for the first time. The first call starts the
    /// refresher and blocks until that answer; every later one only reads.
    pub(crate) fn wait_for_credentials(&self) -> Result<Option<C>, String> {
        if self.cell.answer.read().unwrap().is_none() {
            if let Some(start_refresher) = self.start_refresher.lock().unwrap().take() {
                start_refresher();
            }
            let lifecycle = self.cell.lifecycle.lock().unwrap();
            let _first_answer = self
                .cell
                .lifecycle_changed
                .wait_while(lifecycle, |lifecycle| !lifecycle.has_first_answer)
                .unwrap();
        }
        self.read()
    }

    /// The credentials held; `None` when the source has none, or was not
    /// asked yet. Never asks the source and never waits on it. Credentials
    /// held past their expiry are an error that says why they were not
    /// replaced.
    pub(crate) fn read(&self) -> Result<Option<C>, String> {
        match self.cell.answer.read().unwrap().as_ref() {
            None | Some(SourceAnswer::Nothing) => Ok(None),
            Some(SourceAnswer::Failed(reason)) => Err(reason.clone()),
            Some(SourceAnswer::Held(held)) => {
                let has_expired = held
                    .expires_at
                    .is_some_and(|expires_at| expires_at <= unix_now());
                if !has_expired {
                    return Ok(Some(held.credentials.clone()));
                }
                let reason = held
                    .renewal_failure
                    .as_deref()
                    .unwrap_or("their source has issued no replacement");
                Err(format!(
                    "{} have expired and were not renewed: {reason}",
                    self.cell.policy.credentials_name
                ))
            }
        }
    }
}

impl<C> Drop for RefreshedCredentials<C> {
    fn drop(&mut self) {
        self.cell.lifecycle.lock().unwrap().is_closed = true;
        self.cell.lifecycle_changed.notify_all();
    }
}

impl<C> CredentialCell<C> {
    /// Record what the source answered at `now`, and return the Unix second
    /// to ask it again at; `None` when what it gave never expires.
    fn record_answer(
        &self,
        outcome: Result<Option<IssuedCredentials<C>>, String>,
        now: u64,
    ) -> Option<u64> {
        let mut answer = self.answer.write().unwrap();
        let held_before = match answer.as_mut() {
            Some(SourceAnswer::Held(held)) => Some(held),
            _ => None,
        };
        let ask_again_at = match (outcome, held_before) {
            (Ok(Some(issued)), _) => {
                let ask_again_at = issued
                    .expires_at
                    .map(|expires_at| self.choose_next_ask(expires_at, now));
                *answer = Some(SourceAnswer::Held(HeldCredentials {
                    credentials: issued.credentials,
                    expires_at: issued.expires_at,
                    renewal_failure: None,
                }));
                ask_again_at
            }
            (Ok(None), None) => {
                *answer = Some(SourceAnswer::Nothing);
                Some(now + SOURCE_RECHECK_INTERVAL)
            }
            (Ok(None), Some(held)) => {
                held.renewal_failure = Some("no source has any left".to_string());
                Some(now + RENEWAL_RETRY_INTERVAL)
            }
            (Err(reason), None) => {
                *answer = Some(SourceAnswer::Failed(reason));
                Some(now + RENEWAL_RETRY_INTERVAL)
            }
            (Err(reason), Some(held)) => {
                held.renewal_failure = Some(reason);
                Some(now + RENEWAL_RETRY_INTERVAL)
            }
        };
        drop(answer);
        self.announce_first_answer();
        ask_again_at
    }

    /// The Unix second to ask for the replacement of credentials that expire
    /// at `expires_at`: the policy's margin before that. Credentials issued
    /// already inside the margin are ones their source has not replaced yet
    /// (a metadata service hands out the same ones until it rotates them), so
    /// asking again at once would only return them again; those wait
    /// [`SOURCE_RECHECK_INTERVAL`], or half of what they have left if that is
    /// sooner.
    fn choose_next_ask(&self, expires_at: u64, now: u64) -> u64 {
        let refresh_at = expires_at.saturating_sub(self.policy.refresh_margin);
        if refresh_at > now {
            return refresh_at;
        }
        let seconds_left = expires_at.saturating_sub(now);
        now + SOURCE_RECHECK_INTERVAL.min(seconds_left / 2).max(1)
    }

    fn announce_first_answer(&self) {
        self.lifecycle.lock().unwrap().has_first_answer = true;
        self.lifecycle_changed.notify_all();
    }

    /// Answer `reason` as a failure when the source never answered, so that
    /// whoever waits for the first answer is told instead of left waiting.
    fn publish_first_answer_if_missing(&self, reason: String) {
        let mut answer = self.answer.write().unwrap();
        if answer.is_none() {
            *answer = Some(SourceAnswer::Failed(reason));
        }
        drop(answer);
        self.announce_first_answer();
    }

    /// Sleep until the Unix second `wake_at`, and say whether the cell was
    /// closed meanwhile.
    fn sleep_until(&self, wake_at: u64) -> bool {
        let mut lifecycle = self.lifecycle.lock().unwrap();
        loop {
            if lifecycle.is_closed {
                return true;
            }
            let now = unix_now();
            if now >= wake_at {
                return false;
            }
            let nap = Duration::from_secs(wake_at - now).min(LONGEST_NAP);
            lifecycle = self
                .lifecycle_changed
                .wait_timeout(lifecycle, nap)
                .unwrap()
                .0;
        }
    }
}

/// Tells whoever waits for the first answer that the refresher's thread ended
/// without giving one, which only a panic in the source does.
struct FirstAnswerGuard<C>(Arc<CredentialCell<C>>);

impl<C> Drop for FirstAnswerGuard<C> {
    fn drop(&mut self) {
        self.0.publish_first_answer_if_missing(format!(
            "the thread that reads {} stopped before it found any",
            self.0.policy.credentials_name
        ));
    }
}

/// The refresher's thread: ask `source`, record its answer in `cell`, sleep
/// until the answer is due to be replaced, and ask again.
fn run_refresher<S: CredentialSource>(cell: Arc<CredentialCell<S::Credentials>>, mut source: S) {
    let _first_answer_guard = FirstAnswerGuard(Arc::clone(&cell));
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            cell.publish_first_answer_if_missing(format!(
                "starting the runtime that reads {}: {error}",
                cell.policy.credentials_name
            ));
            return;
        }
    };
    loop {
        let fetch_deadline = cell.policy.fetch_deadline;
        let outcome = runtime
            .block_on(async { tokio::time::timeout(fetch_deadline, source.fetch()).await })
            .unwrap_or_else(|_| {
                Err(format!(
                    "reading {} took longer than {fetch_deadline:?}",
                    cell.policy.credentials_name
                ))
            });
        let Some(ask_again_at) = cell.record_answer(outcome, unix_now()) else {
            return;
        };
        if cell.sleep_until(ask_again_at) {
            return;
        }
    }
}

/// `error` followed by each error that caused it, as one line.
pub(crate) fn describe_error_chain(error: &dyn std::error::Error) -> String {
    let mut description = error.to_string();
    let mut cause = error.source();
    while let Some(error) = cause {
        description.push_str(": ");
        description.push_str(&error.to_string());
        cause = error.source();
    }
    description
}
