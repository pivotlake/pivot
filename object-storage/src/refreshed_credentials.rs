//! Credentials a background thread keeps current, for the identities a store
//! authenticates as on its own: the keys of the process's AWS identity, the
//! token of its Google one.
//!
//! One thread per identity asks the identity's source every
//! [`REFRESH_INTERVAL`] and writes the answer into a cell. A source answers
//! with the credentials it already fetched until they are minutes from
//! expiring, and only then makes its blocking round trip. The first
//! [`wait`](RefreshedCredentials::wait) starts the thread and blocks until it
//! has answered, and every later reader, on the control thread or a worker on
//! the ring, only reads the cell.

use std::sync::{Arc, Mutex, RwLock, Weak, mpsc};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// How often a source is asked. It answers from what it holds until the
/// credentials are minutes from expiring, so most asks cost nothing.
pub(crate) const REFRESH_INTERVAL: Duration = Duration::from_secs(30);

/// How long credentials stay in use while their renewal fails. A source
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

/// Asks an identity's source, on the refresher thread.
pub(crate) type AskSource<C> = Box<dyn FnMut() -> Asked<C> + Send>;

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
    let mut held_before = false;
    let mut failing_since = None;
    loop {
        let asked = ask_source();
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

/// Credentials a source fetched, and the Unix second they expire at; `None`
/// for ones that never do.
pub(crate) struct Fetched<C> {
    pub(crate) credentials: C,
    pub(crate) expires_at: Option<u64>,
}

/// A source that answers with what `fetch` last fetched until that is within
/// `margin` seconds of expiring, and only then fetches again. Credentials that
/// never expire are fetched once.
pub(crate) fn fetch_when_due<C: Clone + Send + 'static>(
    margin: u64,
    mut fetch: impl FnMut() -> Asked<Fetched<C>> + Send + 'static,
) -> AskSource<C> {
    let mut held: Option<Fetched<C>> = None;
    Box::new(move || {
        let is_due = held.as_ref().is_none_or(|held| {
            held.expires_at
                .is_some_and(|expires_at| expires_at <= unix_now() + margin)
        });
        if is_due {
            match fetch() {
                Asked::Credentials(fetched) => held = Some(fetched),
                Asked::NoIdentity(reason) => return Asked::NoIdentity(reason),
                Asked::Failed(reason) => return Asked::Failed(reason),
            }
        }
        let held = held.as_ref().expect("credentials were just fetched");
        Asked::Credentials(held.credentials.clone())
    })
}

pub(crate) fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_secs()
}
