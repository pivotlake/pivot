//! Exercise small HTTP control requests through a real dispatch worker.
mod common;

use dispatch::io::{HttpResponseBody, HttpUploadRequest, RemoteFile};
use dispatch::memory::FileBytes;
use dispatch::{DefaultUnaryFactory, OperatorIO, Sender, Unary, UnaryResult, values_input};
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;

#[derive(Default)]
struct Request {
    response: Option<HttpResponseBody>,
}

impl Unary<(RemoteFile, &'static str), Vec<u8>> for Request {
    fn consume(
        &mut self,
        (remote, method): (RemoteFile, &'static str),
        _: &mut dyn Sender<Vec<u8>>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        self.response = Some(match method {
            "POST" => io.post(remote, FileBytes::new())?,
            "DELETE" => io.delete(remote)?,
            _ => unreachable!(),
        });
        Ok(())
    }

    fn process_http_upload_response(
        &mut self,
        output: &mut dyn Sender<Vec<u8>>,
        _: HttpUploadRequest,
    ) -> UnaryResult<()> {
        output.send(self.response.take().unwrap().try_recv().unwrap())?;
        Ok(())
    }

    fn has_pending_work(&self) -> bool {
        self.response.is_some()
    }
}

fn request(method: &'static str, response: &'static str) -> Result<Vec<u8>, String> {
    let dispatcher = common::dispatch(1);
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/file?uploads=", server.local_addr().unwrap());
    let remote = RemoteFile::open(url.parse().unwrap(), None, 0).unwrap();
    let responder = std::thread::spawn(move || {
        let (mut stream, _) = server.accept().unwrap();
        let mut headers = BufReader::new(&stream).lines().map(Result::unwrap);
        let line = headers.next().unwrap();
        for header in headers {
            if header.is_empty() {
                break;
            }
        }
        stream.write_all(response.as_bytes()).unwrap();
        line
    });
    let result = values_input(&dispatcher, vec![(remote, method)])
        .chain_on_single_worker(0, DefaultUnaryFactory::<Request>::new())
        .collect();
    assert_eq!(
        responder.join().unwrap(),
        format!("{method} /file?uploads= HTTP/1.1")
    );
    result
        .map(|mut replies| replies.pop().unwrap())
        .map_err(|error| error.to_string())
}

#[test]
fn post_returns_a_fixed_length_response() {
    let response = "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello";

    let body = request("POST", response).unwrap();

    assert_eq!(body, b"hello");
}

#[test]
fn post_returns_all_chunks_and_omits_trailers() {
    let response = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\n \r\n4\r\n<ok>\r\n0\r\nResult: done\r\n\r\n";

    let body = request("POST", response).unwrap();

    assert_eq!(body, b" <ok>");
}

#[test]
fn a_truncated_post_fails_without_replaying_it() {
    let response = "HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nshort";

    let result = request("POST", response);

    assert!(result.is_err());
}

#[test]
fn delete_accepts_no_content() {
    let response = "HTTP/1.1 204 No Content\r\n\r\n";

    let body = request("DELETE", response).unwrap();

    assert!(body.is_empty());
}
