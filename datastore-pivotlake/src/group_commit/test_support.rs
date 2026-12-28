//! Coordinate concurrent writers in integration tests.

use std::time::{Duration, Instant};

use super::Pending;
use crate::CatalogTable;

/// Hold an exclusive turn until the test releases the guard.
pub async fn hold_commit_lock(table: &CatalogTable) -> impl Drop {
    table.commit_lock().acquire_exclusive().await
}

/// Wait until at least `count` writers are queued behind the current turn.
pub fn wait_for_queued_commits(table: &CatalogTable, count: usize) {
    let commits = table.commit_lock();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let queued: usize = commits
            .queue
            .lock()
            .unwrap()
            .pending
            .iter()
            .map(|request| match request {
                Pending::Exclusive(_) => 1,
                Pending::Appends(group, _) => 1 + group.waiters.len(),
            })
            .sum();
        if queued >= count {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "only {queued} of {count} writers queued"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}
