//! The body of the answer to an analyzed statement: its events, one line of
//! JSON each, gzipped as they are sent.
//!
//! A statement's events run to megabytes within seconds: every worker
//! reports on every operator ten times a second, and a scan reports each row
//! group it touches. Sent as they are, a page on a slow connection is still
//! receiving them long after the statement finished. They are repetitive
//! text, so gzip makes them several times smaller.

use std::convert::Infallible;
use std::io::Write;

use axum::body::Body;
use flate2::Compression;
use flate2::write::GzEncoder;
use futures_util::stream;
use tokio::sync::mpsc;

use crate::pivot::AnalysisEvent;

/// An analyzed statement's events on their way to the page.
pub struct EventLines {
    received_events: mpsc::Receiver<AnalysisEvent>,
    /// Compresses the lines into the bytes that are sent next. `None` once
    /// the last event has been sent and the gzip stream ended.
    gzip: Option<GzEncoder<Vec<u8>>>,
}

impl EventLines {
    pub fn new(received_events: mpsc::Receiver<AnalysisEvent>) -> Self {
        Self {
            received_events,
            gzip: Some(GzEncoder::new(Vec::new(), Compression::default())),
        }
    }

    /// The events as a response body, which is to be sent with
    /// `Content-Encoding: gzip`. Each piece of it holds every event that had
    /// happened by the time it was made, and ends where a reader can
    /// decompress all of it, so an event reaches the page without waiting
    /// for the events after it.
    pub fn into_body(self) -> Body {
        Body::from_stream(stream::unfold(self, |mut lines| async {
            let piece = lines.compress_next_piece().await?;
            Some((Ok::<_, Infallible>(piece), lines))
        }))
    }

    /// Wait for the next event, and compress it together with the events
    /// that are already waiting behind it. After the last event the piece is
    /// the end of the gzip stream, and after that there is none.
    async fn compress_next_piece(&mut self) -> Option<Vec<u8>> {
        let gzip = self.gzip.as_mut()?;
        let Some(event) = self.received_events.recv().await else {
            let gzip = self.gzip.take()?;
            return Some(gzip.finish().expect("writing to memory does not fail"));
        };
        Self::write_line(gzip, &event);
        while let Ok(event) = self.received_events.try_recv() {
            Self::write_line(gzip, &event);
        }
        // Flushing ends the compressed bytes where they can be decompressed.
        gzip.flush().expect("writing to memory does not fail");
        Some(std::mem::take(gzip.get_mut()))
    }

    fn write_line(gzip: &mut GzEncoder<Vec<u8>>, event: &AnalysisEvent) {
        serde_json::to_writer(&mut *gzip, event).expect("an analysis event is plain JSON data");
        gzip.write_all(b"\n")
            .expect("writing to memory does not fail");
    }
}
