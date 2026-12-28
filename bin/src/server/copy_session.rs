//! The pgwire side of `COPY FROM STDIN`: per-session lifecycle around the
//! executor's running ingest (see [`crate::execution::CopyIngest`]). The source of
//! a `CREATE FUNCTION` arrives the same way (see
//! [`crate::execution::FunctionUpload`]).
//!
//! The running copy lives in the pgwire session's typed extensions, so its
//! lifetime is the connection's: dropping an unfinished session (client
//! disconnect, error teardown) drops its [`CopyIngest`], which cancels the
//! dataflow and rolls back the statement's transaction. The session layer owns
//! only protocol policy: one copy at a time, and errors deferred to
//! `CopyDone` (the protocol offers no clean earlier exit from copy-in mode).

use std::sync::Arc;

use crate::execution::{Command, CopyIngest, FunctionUpload};
use catalog::connections::RunningStatement;
use pgwire::api::ClientInfo;
use pgwire::error::{ErrorInfo, PgWireError};
use thiserror::Error;
use tokio::sync::Mutex;

#[derive(Debug, Error)]
pub(crate) enum Error {
    #[error("{0}")]
    InvalidData(String),
    #[error(transparent)]
    Executor(#[from] crate::execution::Error),
    #[error("no COPY FROM STDIN in progress")]
    NoActiveCopy,
    #[error("COPY FROM STDIN is already in progress")]
    AlreadyActive,
    #[error("COPY FROM STDIN aborted by the client: {0}")]
    ClientAbort(String),
}

impl Error {
    pub(crate) fn into_pgwire(self) -> PgWireError {
        let info = ErrorInfo::new("ERROR".to_string(), "XX000".to_string(), self.to_string());
        PgWireError::UserError(Box::new(info))
    }
}

/// Who takes the bytes that a client sends.
pub(crate) enum CopyTarget {
    Table(Box<CopyIngest>),
    Function(Box<FunctionUpload>),
}

/// What a finished copy has done.
pub(crate) enum CopyOutcome {
    Rows(usize),
    Command(Command),
}

/// One connection's running copy: who takes its bytes, plus the first decode
/// failure. After a failure, later frames are discarded and the error is
/// reported at `CopyDone`.
struct ActiveCopy {
    target: CopyTarget,
    error: Option<String>,
    /// Keeps the connection reported as copying, and counts the bytes it
    /// receives, until the copy ends however it ends.
    statement: RunningStatement,
}

#[derive(Default)]
struct CopySessionSlot {
    active: Mutex<Option<ActiveCopy>>,
}

fn get_slot<C: ClientInfo>(client: &C) -> Result<Arc<CopySessionSlot>, Error> {
    client
        .session_extensions()
        .get::<CopySessionSlot>()
        .ok_or(Error::NoActiveCopy)
}

/// Install a running copy on this pgwire session. Refusing a second copy drops
/// the new target, which aborts it. `statement` is the statement the connection
/// is reported as running.
pub(crate) async fn begin_copy<C: ClientInfo>(
    client: &C,
    target: CopyTarget,
    statement: RunningStatement,
) -> Result<(), Error> {
    let slot = client
        .session_extensions()
        .get_or_insert_with(CopySessionSlot::default);
    let mut active = slot.active.lock().await;
    if active.is_some() {
        return Err(Error::AlreadyActive);
    }
    statement.receive_copy();
    *active = Some(ActiveCopy {
        target,
        error: None,
        statement,
    });
    Ok(())
}

/// Feed one pgwire `CopyData` payload to this session's active copy. The
/// payload stays refcounted end to end; nothing copies it.
pub(crate) async fn push_copy<C: ClientInfo>(client: &C, data: bytes::Bytes) -> Result<(), Error> {
    let slot = get_slot(client)?;
    let mut guard = slot.active.lock().await;
    let active = guard.as_mut().ok_or(Error::NoActiveCopy)?;
    active.statement.add_copy_bytes(data.len());
    if active.error.is_some() {
        return Ok(());
    }
    let result = match &mut active.target {
        CopyTarget::Table(ingest) => ingest.push(data).await,
        CopyTarget::Function(upload) => upload.push(data),
    };
    if let Err(error) = result {
        active.error = Some(error.to_string());
    }
    Ok(())
}

/// Remove and finish this session's active copy, which commits it, unless a
/// decode error was recorded, in which case the target drops (aborting the
/// dataflow and rolling back) and the error is reported.
pub(crate) async fn finish_copy<C: ClientInfo>(client: &C) -> Result<CopyOutcome, Error> {
    let slot = get_slot(client)?;
    let active = slot.active.lock().await.take().ok_or(Error::NoActiveCopy)?;
    if let Some(message) = active.error {
        return Err(Error::InvalidData(message));
    }
    Ok(match active.target {
        CopyTarget::Table(ingest) => CopyOutcome::Rows(ingest.finish().await?),
        CopyTarget::Function(upload) => {
            upload.finish().await?;
            CopyOutcome::Command(Command::CreateFunction)
        }
    })
}

/// Remove this session's active copy; dropping it cancels the dataflow and
/// rolls back. A missing session is harmless when handling a client abort.
pub(crate) async fn abort_copy<C: ClientInfo>(client: &C) {
    let Some(slot) = client.session_extensions().get::<CopySessionSlot>() else {
        return;
    };
    let active = slot.active.lock().await.take();
    drop(active);
}
