//! Driving the spec crate's async writers and a catalog client's calls from
//! blocking code.

use std::future::Future;
use std::sync::LazyLock;

/// Synchronous callers can themselves occupy every blocking thread on
/// the caller's runtime. Drive nested storage work on an independent pool.
pub fn block_on<F: Future>(future: F) -> F::Output {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| OWN_RUNTIME.block_on(future))
        }
        _ => OWN_RUNTIME.block_on(future),
    }
}

/// Shared by synchronous callers across all tables.
static OWN_RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("build the Iceberg runtime")
});
