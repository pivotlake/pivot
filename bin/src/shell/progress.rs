//! Terminal feedback while the shell opens its datastore.

use std::io::{self, IsTerminal, Write};
use std::time::{Duration, Instant};

const FRAMES: [char; 4] = ['|', '/', '-', '\\'];
const TICK_INTERVAL: Duration = Duration::from_millis(100);

pub(super) async fn show_opening_progress<T>(open: impl Future<Output = T>) -> T {
    if !io::stderr().is_terminal() || std::env::var_os("TERM").is_some_and(|term| term == "dumb") {
        return open.await;
    }

    let started = Instant::now();
    let mut ticks = tokio::time::interval(TICK_INTERVAL);
    let mut frames = FRAMES.into_iter().cycle();
    tokio::pin!(open);
    let result = loop {
        tokio::select! {
            result = &mut open => break result,
            _ = ticks.tick() => draw_frame(frames.next().unwrap(), started.elapsed()),
        }
    };
    let mut stderr = io::stderr().lock();
    let _ = write!(stderr, "\r\x1b[2K");
    let _ = stderr.flush();
    result
}

fn draw_frame(frame: char, elapsed: Duration) {
    let mut stderr = io::stderr().lock();
    // Cosmetic output must not turn a successful datastore open into an error.
    let _ = write!(
        stderr,
        "\r\x1b[2K{frame} Loading datastore... ({}s)",
        elapsed.as_secs()
    );
    let _ = stderr.flush();
}
