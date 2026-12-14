//! S3 and GCS both expose the XML multipart API on their normal PUT URL.
//! Keep the provider's signing or token callback attached to every request.

use crate::{DataFileLocation, ObjectPath, ObjectStore, Result, StoreError, percent_encode};
use dispatch::io::{RemoteFile, RequestAuth};
use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::Arc;
use url::Url;

pub struct MultipartUpload {
    url: Url,
    auth: Option<Arc<dyn RequestAuth>>,
}

impl MultipartUpload {
    pub fn new(store: &dyn ObjectStore, key: &ObjectPath) -> Result<Self> {
        let DataFileLocation::Remote { url, auth } = store.sink(key)? else {
            return Err(StoreError::Config(
                "multipart uploads require a remote store".into(),
            ));
        };
        Ok(Self { url, auth })
    }

    fn request(&self, query: &str, size: u64) -> Result<RemoteFile> {
        let mut url = self.url.clone();
        url.set_query(Some(query));
        RemoteFile::open(url, self.auth.clone(), size)
            .map_err(|error| StoreError::Http(format!("opening multipart request: {error}")))
    }

    pub fn create(&self) -> Result<RemoteFile> {
        self.request("uploads=", 0)
    }

    pub fn upload_id(response: &[u8]) -> Result<String> {
        #[derive(serde::Deserialize)]
        struct CreatedUpload {
            #[serde(rename = "UploadId")]
            upload_id: String,
        }
        let created: CreatedUpload = quick_xml::de::from_reader(response)
            .map_err(|error| StoreError::Http(format!("CreateMultipartUpload: {error}")))?;
        if created.upload_id.is_empty() {
            return Err(StoreError::Http("empty multipart upload ID".into()));
        }
        Ok(created.upload_id)
    }

    pub fn part(&self, upload_id: &str, number: usize, size: u64) -> Result<RemoteFile> {
        self.request(
            &format!("partNumber={number}&uploadId={}", percent_encode(upload_id)),
            size,
        )
    }

    /// Completion lists the part numbers in final file order, regardless of
    /// which worker finished first.
    pub fn complete(
        &self,
        upload_id: &str,
        parts: &BTreeMap<usize, String>,
    ) -> Result<(RemoteFile, String)> {
        let mut body = String::from("<CompleteMultipartUpload>");
        for (number, etag) in parts {
            write!(
                body,
                "<Part><PartNumber>{number}</PartNumber><ETag>{}</ETag></Part>",
                quick_xml::escape::escape(etag.as_str())
            )
            .unwrap();
        }
        body.push_str("</CompleteMultipartUpload>");
        let remote = self.request(
            &format!("uploadId={}", percent_encode(upload_id)),
            body.len() as u64,
        )?;
        Ok((remote, body))
    }

    /// A service may return HTTP 200 before committing the object and
    /// report an error in the XML body instead of returning an ETag.
    pub fn check_completion(response: &[u8]) -> Result<()> {
        #[derive(serde::Deserialize)]
        struct CompletedUpload {
            #[serde(rename = "ETag")]
            etag: String,
        }
        let completed: CompletedUpload = quick_xml::de::from_reader(response).map_err(|error| {
            StoreError::Http(format!(
                "CompleteMultipartUpload: {error}: {}",
                String::from_utf8_lossy(response)
            ))
        })?;
        if completed.etag.is_empty() {
            return Err(StoreError::Http("missing completed object ETag".into()));
        }
        Ok(())
    }

    pub fn abort(&self, upload_id: &str) -> Result<RemoteFile> {
        self.request(&format!("uploadId={}", percent_encode(upload_id)), 0)
    }
}

#[cfg(test)]
mod tests {
    use super::MultipartUpload;

    #[test]
    fn an_error_inside_http_success_fails_completion() {
        let body = b"<Error><Code>InvalidPart</Code></Error>";

        let result = MultipartUpload::check_completion(body);

        assert!(result.unwrap_err().to_string().contains("InvalidPart"));
    }

    #[test]
    fn completion_accepts_keepalive_whitespace_before_the_result() {
        let body = br#"  <CompleteMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><ETag>"abc"</ETag></CompleteMultipartUploadResult>"#;

        let result = MultipartUpload::check_completion(body);

        assert!(result.is_ok());
    }
}
