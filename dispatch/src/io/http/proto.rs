//! Object-store range-read **policy** over the sans-IO HTTP/1.1 helpers
//! ([`super::http1`]).
//!
//! `http1` parses a response head and tracks an identity body; this layer adds
//! the range-read policy on top: build the `Range` GET, and accept only a `206
//! Partial Content` response whose `Content-Length` body fits the requested slot.
//! Keeping the policy here (rather than in `http1`) means both platform backends
//! share identical, socket-free, unit-testable logic.

use super::http1;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ProtoError {
    #[error("{0}")]
    Http1(#[from] http1::Http1Error),
    #[error("unexpected http status {0} (expected 206 Partial Content)")]
    UnexpectedStatus(u16),
    #[error("range response missing Content-Length")]
    MissingContentLength,
    #[error("range response body ({got} bytes) does not match the expected {want} bytes")]
    BodyLengthMismatch { got: u64, want: usize },
    #[error("unexpected upload status {0} (expected a 2xx response)")]
    UnexpectedUploadStatus(u16),
    #[error("invalid HTTP response framing")]
    InvalidFraming,
    #[error("HTTP control response exceeds the size limit")]
    ResponseTooLarge,
}

/// Build a PUT, POST or DELETE with the headers signed for that method.
pub fn build_upload(
    method: &str,
    host: &str,
    target: &str,
    len: usize,
    auth: &[(String, String)],
) -> Vec<u8> {
    let auth = format_header_lines(auth);
    format!(
        "{method} {target} HTTP/1.1\r\n\
         Host: {host}\r\n\
         {auth}\
         Content-Type: application/octet-stream\r\n\
         Content-Length: {len}\r\n\
         Connection: keep-alive\r\n\
         User-Agent: pivotdb-dispatch/0.1\r\n\
         \r\n"
    )
    .into_bytes()
}

/// Build an origin-form HTTP/1.1 `Range` GET for `[offset, offset + len)`.
///
/// `Connection: keep-alive` so the connection can be returned to the pool, and
/// `Accept-Encoding: identity` so the body length matches the requested range
/// exactly (no transfer/content encoding to undo). `auth` holds the headers
/// that authenticate the request (a bearer token, a signature), none for a URL
/// that needs no header.
pub fn build_range_get(
    host: &str,
    target: &str,
    offset: u64,
    len: usize,
    auth: &[(String, String)],
) -> Vec<u8> {
    let end = offset + len as u64 - 1;
    let auth = format_header_lines(auth);
    format!(
        "GET {target} HTTP/1.1\r\n\
         Host: {host}\r\n\
         Range: bytes={offset}-{end}\r\n\
         {auth}\
         Accept-Encoding: identity\r\n\
         Connection: keep-alive\r\n\
         User-Agent: pivotdb-dispatch/0.1\r\n\
         \r\n"
    )
    .into_bytes()
}

/// `headers` as request lines, each terminated, ready to splice into a head.
fn format_header_lines(headers: &[(String, String)]) -> String {
    headers
        .iter()
        .map(|(name, value)| format!("{name}: {value}\r\n"))
        .collect()
}

/// A parsed (and validated `206`) response head.
#[derive(Debug, Clone, Copy)]
pub struct ResponseHead {
    /// Length of the header section, including the terminating `\r\n\r\n`. The
    /// body begins at this offset in the buffer that was parsed.
    pub head_len: usize,
    /// Body length from `Content-Length`.
    pub content_length: u64,
    /// Whether the connection can go back to the keep-alive pool once
    /// `content_length` body bytes are drained. False when the response body's
    /// framing is unknown (no `Content-Length`, so possibly chunked or
    /// close-delimited): pooling it would leave unread bytes that corrupt the
    /// next response read on that connection.
    pub reuse_connection: bool,
}

/// Outcome of trying to parse a (possibly incomplete) response head.
pub enum HeadParse {
    /// Need more bytes before the head is complete.
    Incomplete,
    Complete(ResponseHead),
}

/// Try to parse the response head from `buf`. Returns [`HeadParse::Incomplete`]
/// if the header section hasn't fully arrived yet.
///
/// Validates that the status is `206 Partial Content` and that a `Content-Length`
/// is present and equals `expected_len` - the requested range clamped to the
/// object's size. A shorter body (a truncating proxy, a replaced object) would
/// leave part of the destination slot region unwritten, and a longer one would
/// overflow it; both are rejected here, before any body byte lands.
pub fn parse_get_response_head(buf: &[u8], expected_len: usize) -> Result<HeadParse, ProtoError> {
    let head = match http1::parse_response_head(buf)? {
        http1::HeadStatus::Incomplete => return Ok(HeadParse::Incomplete),
        http1::HeadStatus::Complete(head) => head,
    };

    if head.status != 206 {
        return Err(ProtoError::UnexpectedStatus(head.status));
    }

    // A range response is always identity-framed (we send `Accept-Encoding:
    // identity` and don't request multipart), so it must carry a Content-Length
    // — the body size we land in the slot.
    let content_length = head
        .content_length
        .ok_or(ProtoError::MissingContentLength)?;

    if content_length != expected_len as u64 {
        return Err(ProtoError::BodyLengthMismatch {
            got: content_length,
            want: expected_len,
        });
    }

    Ok(HeadParse::Complete(ResponseHead {
        head_len: head.head_len,
        content_length,
        reuse_connection: true,
    }))
}

/// A complete XML reply is normally a few hundred bytes. Bound both
/// headers and body before buffering them, including chunk framing.
const MAX_CONTROL_RESPONSE_BYTES: usize = 1024 * 1024;

pub fn parse_write_response(
    buf: &[u8],
    write: &crate::io::HttpWrite,
) -> Result<HeadParse, ProtoError> {
    use crate::io::HttpWrite;
    let reply = match write {
        HttpWrite::Put(_) => return parse_upload_response_head(buf),
        HttpWrite::Post(reply) | HttpWrite::Delete(reply) => reply,
    };
    if buf.len() > MAX_CONTROL_RESPONSE_BYTES {
        return Err(ProtoError::ResponseTooLarge);
    }
    let http1::HeadStatus::Complete(head) = http1::parse_response_head(buf)? else {
        return Ok(HeadParse::Incomplete);
    };
    if !(200..300).contains(&head.status) {
        return Err(ProtoError::UnexpectedUploadStatus(head.status));
    }
    let bytes = &buf[head.head_len..];
    let body = if head.status == 204 {
        Vec::new()
    } else if head.chunked {
        let Some(body) = decode_chunks(bytes)? else {
            return Ok(HeadParse::Incomplete);
        };
        body
    } else {
        let length = head.content_length.ok_or(ProtoError::InvalidFraming)?;
        if length > MAX_CONTROL_RESPONSE_BYTES as u64 {
            return Err(ProtoError::ResponseTooLarge);
        }
        if bytes.len() < length as usize {
            return Ok(HeadParse::Incomplete);
        }
        if bytes.len() != length as usize {
            return Err(ProtoError::InvalidFraming);
        }
        bytes.to_vec()
    };
    // A cancelled dataflow can have dropped its receiver already.
    let _ = reply.try_send(body);
    Ok(HeadParse::Complete(ResponseHead {
        head_len: buf.len(),
        content_length: 0,
        reuse_connection: true,
    }))
}

/// A storage service may send whitespace chunks while committing a file,
/// followed by the actual XML result. Wait for the final chunk and trailers.
fn decode_chunks(mut bytes: &[u8]) -> Result<Option<Vec<u8>>, ProtoError> {
    let mut body = Vec::new();
    loop {
        let httparse::Status::Complete((header_len, size)) =
            httparse::parse_chunk_size(bytes).map_err(|_| ProtoError::InvalidFraming)?
        else {
            return Ok(None);
        };
        bytes = &bytes[header_len..];
        if size == 0 {
            let mut trailers = [httparse::EMPTY_HEADER; http1::MAX_HEADERS];
            return match httparse::parse_headers(bytes, &mut trailers)
                .map_err(|_| ProtoError::InvalidFraming)?
            {
                httparse::Status::Complete((consumed, _)) if consumed == bytes.len() => {
                    Ok(Some(body))
                }
                httparse::Status::Complete(_) => Err(ProtoError::InvalidFraming),
                httparse::Status::Partial => Ok(None),
            };
        }
        if size > MAX_CONTROL_RESPONSE_BYTES as u64 {
            return Err(ProtoError::ResponseTooLarge);
        }
        let size = size as usize;
        if bytes.len() < size + 2 {
            return Ok(None);
        }
        body.extend_from_slice(&bytes[..size]);
        bytes = bytes[size..]
            .strip_prefix(b"\r\n")
            .ok_or(ProtoError::InvalidFraming)?;
    }
}

/// A truncated PUT response may be retried with the same request. Only
/// publish the ETag from the attempt that finished draining its response.
pub(super) fn record_put_etag(buf: &[u8], write: &crate::io::HttpWrite) {
    if let crate::io::HttpWrite::Put(etag) = write
        && let Ok(http1::HeadStatus::Complete(head)) = http1::parse_response_head(buf)
        && let Some(value) = head.etag
    {
        etag.get_or_init(|| value.to_owned());
    }
}

/// Parse a successful upload response. Upload APIs commonly return either an
/// empty body or a small JSON description; a `Content-Length`-framed body is
/// drained before pooling the connection. A 2xx response *without* a
/// `Content-Length` (e.g. a chunked body) still completes the upload, but its
/// body cannot be tracked by the identity decoder, so the head is marked
/// non-reusable and the transport closes the connection instead of pooling it.
fn parse_upload_response_head(buf: &[u8]) -> Result<HeadParse, ProtoError> {
    let head = match http1::parse_response_head(buf)? {
        http1::HeadStatus::Incomplete => return Ok(HeadParse::Incomplete),
        http1::HeadStatus::Complete(head) => head,
    };
    if !(200..300).contains(&head.status) {
        return Err(ProtoError::UnexpectedUploadStatus(head.status));
    }
    Ok(HeadParse::Complete(ResponseHead {
        head_len: head.head_len,
        content_length: head.content_length.unwrap_or(0),
        reuse_connection: head.content_length.is_some(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_get_has_expected_request_line_and_headers() {
        let req = build_range_get("example.com", "/data.parquet", 4096, 8192, &[]);
        let text = String::from_utf8(req).unwrap();
        assert!(text.starts_with("GET /data.parquet HTTP/1.1\r\n"));
        assert!(text.contains("Host: example.com\r\n"));
        // [4096, 4096+8192) -> bytes=4096-12287
        assert!(text.contains("Range: bytes=4096-12287\r\n"));
        assert!(!text.contains("Authorization"));
        assert!(text.ends_with("\r\n\r\n"));
    }

    #[test]
    fn range_get_emits_every_authenticating_header() {
        let auth = [
            (
                "Authorization".to_string(),
                "AWS4-HMAC-SHA256 sig".to_string(),
            ),
            ("x-amz-date".to_string(), "20260101T000000Z".to_string()),
        ];

        let req = build_range_get("example.com", "/data.parquet", 0, 1, &auth);

        let text = String::from_utf8(req).unwrap();
        assert!(text.contains("Authorization: AWS4-HMAC-SHA256 sig\r\n"));
        assert!(text.contains("x-amz-date: 20260101T000000Z\r\n"));
    }

    #[test]
    fn parses_complete_206_head() {
        let raw = b"HTTP/1.1 206 Partial Content\r\nContent-Length: 10\r\nContent-Range: bytes 0-9/100\r\n\r\nXXXXXXXXXX";
        match parse_get_response_head(raw, 10).unwrap() {
            HeadParse::Complete(h) => {
                assert_eq!(h.content_length, 10);
                // head_len points at the first body byte.
                assert_eq!(&raw[h.head_len..], b"XXXXXXXXXX");
            }
            HeadParse::Incomplete => panic!("expected complete head"),
        }
    }

    #[test]
    fn reports_incomplete_when_terminator_missing() {
        let raw = b"HTTP/1.1 206 Partial Content\r\nContent-Length: 10\r\n";
        assert!(matches!(
            parse_get_response_head(raw, 4096).unwrap(),
            HeadParse::Incomplete
        ));
    }

    #[test]
    fn rejects_non_206_status() {
        let raw = b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n";
        assert!(matches!(
            parse_get_response_head(raw, 4096),
            Err(ProtoError::UnexpectedStatus(200))
        ));
    }

    #[test]
    fn upload_response_with_content_length_is_reusable() {
        let raw = b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n{}\r\n";

        let HeadParse::Complete(head) = parse_upload_response_head(raw).unwrap() else {
            panic!("expected complete head");
        };

        assert_eq!(head.content_length, 4);
        assert!(head.reuse_connection);
    }

    #[test]
    fn upload_response_without_content_length_is_not_reusable() {
        let raw = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nok\r\n0\r\n\r\n";

        let HeadParse::Complete(head) = parse_upload_response_head(raw).unwrap() else {
            panic!("expected complete head");
        };

        assert!(!head.reuse_connection, "unknown body framing must not pool");
    }

    #[test]
    fn rejects_body_larger_than_expected() {
        let raw = b"HTTP/1.1 206 Partial Content\r\nContent-Length: 9000\r\n\r\n";
        assert!(matches!(
            parse_get_response_head(raw, 4096),
            Err(ProtoError::BodyLengthMismatch { .. })
        ));
    }

    #[test]
    fn rejects_body_shorter_than_expected() {
        let raw = b"HTTP/1.1 206 Partial Content\r\nContent-Length: 2048\r\n\r\n";

        let result = parse_get_response_head(raw, 4096);

        assert!(matches!(
            result,
            Err(ProtoError::BodyLengthMismatch {
                got: 2048,
                want: 4096
            })
        ));
    }
}
