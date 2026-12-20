//! Google Cloud Storage backend: blocking HTTP via [`ureq`] over the GCS JSON
//! API, authenticated with an OAuth2 bearer token — for both the control-plane
//! metadata ops here *and* the io_uring range reads, which carry a fresh
//! `Authorization: Bearer` header rather than a presigned URL (a presigned URL
//! expires after an hour, stranding files cached across queries).
//!
//! The token is minted by the `object_store` crate, from the first of the
//! Application Default Credentials sources that is there: the file
//! [`GcsStore::with_credentials_file`] was opened with, else the file at
//! `GOOGLE_APPLICATION_CREDENTIALS`, else the well-known file that
//! `gcloud auth application-default login` writes (so a developer with gcloud
//! needs no extra config), else the **GCE metadata server** (workload identity
//! on Google compute). A credentials file is either a **service-account** key
//! or an **authorized_user** file. The token is kept current in the
//! background ([`RefreshedCredentials`]), one per credentials file whatever
//! the number of stores, so neither the control thread nor a worker ever
//! mints: opening the first store with given credentials waits for their
//! first token, and everything after reads the one held.
//!
//! A store opened with a token handed to it ([`GcsStore::with_token`]) mints
//! none: it authenticates with that token until its owner hands it another
//! ([`ObjectStore::renew_credentials`]), which a file opened before the
//! renewal is then read on with.
//!
//! Dispatch reads through the JSON media URL and writes through the XML
//! endpoint, which accepts both whole objects and multipart uploads.

use super::{
    DataFileLocation, DirectoryListing, FileRef, ListedObject, ObjectPath, ObjectStore,
    ObjectVersion, Result, StoreConnection, StoreCredentials, StoreError, absolute_object_key,
    encode_child_key, object_key, parse_iso8601_millis, percent_encode,
};
use crate::refreshed_credentials::{
    Asked, CredentialSource, REFRESH_INTERVAL, RefreshedCredentials, ask_provider, retry_briefly,
};
use dispatch::io::RequestAuth;
use object_store::gcp::{GcpCredentialProvider, GoogleCloudStorageBuilder};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock, Mutex, OnceLock, RwLock};

/// The real GCS API origin. Tests point at an emulator instead via
/// `STORAGE_EMULATOR_HOST` (the convention `fake-gcs-server` and the Google
/// client libraries share).
const DEFAULT_ENDPOINT: &str = "https://storage.googleapis.com";

#[derive(Debug)]
pub struct GcsStore {
    /// The `gs://bucket/prefix` URI this store was opened with, kept verbatim
    /// as its addressable root (see [`ObjectStore::location_uri`]).
    uri: String,
    bucket: String,
    /// In-bucket prefix under which this datastore's keys live.
    prefix: String,
    /// API origin (scheme + `host[:port]`, no trailing slash). The real service
    /// by default; an emulator when `STORAGE_EMULATOR_HOST` is set.
    endpoint: String,
    /// Shared token state. An `Arc` so [`source`](Self::source) can hand workers
    /// a closure that reads the same cell this store re-mints.
    auth: Arc<GcsAuth>,
}

/// Shared OAuth2 token state. The token outlives any one query and is identical
/// for every file and worker, so a single cell is shared store-wide. Reads (the
/// worker hot path) take a lock for read, never block each other and never wait
/// on a mint.
#[derive(Debug)]
struct GcsAuth {
    agent: ureq::Agent,
    token: TokenHolder,
    /// An explicitly configured credentials file, which takes precedence over
    /// the rest of the Application Default Credentials chain.
    credentials_file: Option<String>,
    /// Whether the endpoint is an emulator: it ignores credentials, so reads
    /// need no `Authorization` header.
    emulated: bool,
}

/// Where a store's `Authorization` header value (`Bearer <token>`) is held, by
/// who replaces it.
enum TokenHolder {
    /// A token handed to the store, which holds one from the moment it is
    /// opened, never mints one, and takes the next from its owner. An
    /// emulator ignores credentials, so a store on one that was handed no
    /// token holds a placeholder for one.
    Handed(RwLock<Arc<str>>),
    /// A token the store's own identity mints, kept current in the background.
    Minted(RefreshedCredentials<Arc<str>>),
}

/// Without the token held.
impl std::fmt::Debug for TokenHolder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Handed(_) => "Handed(redacted)",
            Self::Minted(_) => "Minted(redacted)",
        })
    }
}

/// The header value that sends `token`.
fn format_bearer_header(token: &str) -> Arc<str> {
    Arc::from(format!("Bearer {token}"))
}

/// An OAuth2 access token handed to a store, as a catalog vends one for a
/// table.
#[derive(Clone)]
pub struct GcsToken {
    pub token: String,
}

/// Redacted: the token must not leak into a log through a `{:?}` of whatever
/// holds it.
impl std::fmt::Debug for GcsToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("GcsToken(redacted)")
    }
}

impl GcsStore {
    /// Open `gs://bucket/prefix` with credentials resolved from the Application
    /// Default Credentials chain, so a location can authenticate with nothing
    /// configured at all (a gcloud login, or workload identity on Google
    /// compute). Honors `STORAGE_EMULATOR_HOST` (e.g. `http://localhost:4443`)
    /// to target a `fake-gcs-server` emulator instead of the real service: the
    /// scheme is optional and defaults to `http`.
    pub fn with_default_credentials(uri: &str) -> Result<Self> {
        Self::build(uri, None, None)
    }

    /// Open `gs://bucket/prefix` authenticating with `token` and nothing else:
    /// the store mints no token of its own, and sends this one until it is
    /// handed another through [`ObjectStore::renew_credentials`].
    pub fn with_token(uri: &str, token: GcsToken) -> Result<Self> {
        Self::build(uri, None, Some(token))
    }

    /// Parse `gs://bucket/prefix` but mint tokens from the service-account (or
    /// authorized-user) JSON at `credentials_file` instead of consulting the
    /// environment, the path a metastore uses to open a datastore with its own
    /// configured credentials.
    pub fn with_credentials_file(uri: &str, credentials_file: &str) -> Result<Self> {
        Self::build(uri, Some(credentials_file.to_string()), None)
    }

    fn build(
        uri: &str,
        credentials_file: Option<String>,
        handed_token: Option<GcsToken>,
    ) -> Result<Self> {
        let rest = uri
            .strip_prefix("gs://")
            .ok_or_else(|| StoreError::UnsupportedUri(uri.to_string()))?;
        let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
        let (endpoint, emulated) = match std::env::var("STORAGE_EMULATOR_HOST") {
            Ok(host) if !host.is_empty() => {
                let host = host.trim_end_matches('/');
                let endpoint = if host.contains("://") {
                    host.to_string()
                } else {
                    format!("http://{host}")
                };
                (endpoint, true)
            }
            _ => (DEFAULT_ENDPOINT.to_string(), false),
        };
        Ok(Self {
            uri: uri.to_string(),
            bucket: bucket.to_string(),
            prefix: prefix.to_string(),
            endpoint,
            auth: Arc::new(GcsAuth {
                agent: ureq::AgentBuilder::new().build(),
                token: match handed_token {
                    Some(handed) => {
                        TokenHolder::Handed(RwLock::new(format_bearer_header(&handed.token)))
                    }
                    None if emulated => {
                        TokenHolder::Handed(RwLock::new(Arc::from("Bearer emulator")))
                    }
                    None => TokenHolder::Minted(get_shared_token(credentials_file.clone())),
                },
                credentials_file,
                emulated,
            }),
        })
    }

    /// JSON API object name for a store key, escaped as one path segment (`/`
    /// included, since the whole key is a single `{object}` parameter).
    fn object_segment(&self, key: &ObjectPath) -> String {
        percent_encode(&object_key(&self.prefix, key))
    }

    /// The JSON API media URL a read GETs: stable (no embedded signature to
    /// expire), with auth riding in a per-request `Authorization` header.
    fn media_url(&self, key: &ObjectPath) -> String {
        format!(
            "{}/storage/v1/b/{}/o/{}?alt=media",
            self.endpoint,
            self.bucket,
            self.object_segment(key)
        )
    }

    /// The XML API object URL an upload PUTs. Each key component is escaped
    /// separately so the key's `/`s stay path separators.
    fn upload_url(&self, key: &ObjectPath) -> String {
        let object = object_key(&self.prefix, key)
            .split('/')
            .map(percent_encode)
            .collect::<Vec<_>>()
            .join("/");
        format!("{}/{}/{}", self.endpoint, self.bucket, object)
    }
}

impl GcsAuth {
    /// The `Authorization` header to send now. Only reads the token held: it
    /// never mints and never waits on a mint. An error when the store's own
    /// token could not be minted, or expired without being renewed.
    fn header(&self) -> Result<Arc<str>> {
        match &self.token {
            TokenHolder::Handed(header) => Ok(Arc::clone(&header.read().unwrap())),
            TokenHolder::Minted(token) => token
                .read()
                .map_err(StoreError::Config)?
                .ok_or_else(|| StoreError::Config("no GCS token has been minted".to_string())),
        }
    }
}

/// The token minted from `credentials_file`, or from the rest of the
/// Application Default Credentials chain without one: a single token and a
/// single refresher for every store opened with the same credentials. The
/// first call for them blocks until the mint has answered, holding up only
/// the other stores being opened with those same credentials.
fn get_shared_token(credentials_file: Option<String>) -> RefreshedCredentials<Arc<str>> {
    type SharedToken = Arc<OnceLock<RefreshedCredentials<Arc<str>>>>;
    static SHARED_TOKENS: LazyLock<Mutex<HashMap<Option<String>, SharedToken>>> =
        LazyLock::new(Mutex::default);

    let mut shared_tokens = SHARED_TOKENS.lock().unwrap();
    let token = Arc::clone(shared_tokens.entry(credentials_file.clone()).or_default());
    drop(shared_tokens);
    token
        .get_or_init(|| {
            let source = TokenSource {
                credentials_file,
                found: None,
            };
            RefreshedCredentials::start(source, REFRESH_INTERVAL)
        })
        .clone()
}

/// The Application Default Credentials source that mints a token, and its
/// description, found when it is first asked.
struct TokenSource {
    credentials_file: Option<String>,
    found: Option<(GcpCredentialProvider, String)>,
}

impl CredentialSource for TokenSource {
    type Credentials = Arc<str>;

    async fn ask(&mut self) -> Asked<Arc<str>> {
        let (provider, source) = match &mut self.found {
            Some(found) => found,
            unfound => match find_token_provider(self.credentials_file.as_deref()) {
                Ok(found) => unfound.insert(found),
                Err(reason) => return Asked::Failed(reason),
            },
        };
        match ask_provider(provider.as_ref()).await {
            Ok(credential) => Asked::Credentials(format_bearer_header(&credential.bearer)),
            Err(reason) => Asked::Failed(format!("minting a GCS token from {source}: {reason}")),
        }
    }
}

/// The provider of the first Application Default Credentials source that is
/// there, and that source's description: the configured credentials file, else
/// the one `GOOGLE_APPLICATION_CREDENTIALS` names, else the file
/// `gcloud auth application-default login` writes, else the metadata server.
fn find_token_provider(
    credentials_file: Option<&str>,
) -> std::result::Result<(GcpCredentialProvider, String), String> {
    let credentials_file = credentials_file
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("GOOGLE_APPLICATION_CREDENTIALS").map(PathBuf::from))
        .or_else(|| well_known_credentials_path().filter(|path| path.is_file()));
    // Only the provider is used, so the bucket is never addressed.
    let mut builder = GoogleCloudStorageBuilder::new()
        .with_bucket_name("unaddressed")
        .with_retry(retry_briefly());
    let source = match &credentials_file {
        Some(path) => {
            builder = builder.with_application_credentials(path.to_string_lossy());
            format!("the credentials file {}", path.display())
        }
        None => "the metadata server, as there is no configured credentials file, no \
                 GOOGLE_APPLICATION_CREDENTIALS and no gcloud application-default credentials"
            .to_string(),
    };
    let store = builder
        .build()
        .map_err(|error| format!("reading {source}: {error}"))?;
    Ok((Arc::clone(store.credentials()), source))
}

impl ObjectStore for GcsStore {
    fn describe(&self) -> String {
        format!("gs://{}/{}", self.bucket, self.prefix)
    }

    fn location_uri(&self) -> String {
        self.uri.clone()
    }

    /// A no-op: GCS has no directories. A key is a flat string, and an object at
    /// `prefix/name` exists the moment it is written, with no parent to create.
    fn create_dir(&self, _prefix: &ObjectPath) -> Result<()> {
        Ok(())
    }

    fn connection(&self) -> StoreConnection {
        StoreConnection::Gcs {
            uri: self.uri.clone(),
            credentials_file: self.auth.credentials_file.clone(),
            emulator_endpoint: self.auth.emulated.then(|| self.endpoint.clone()),
        }
    }

    fn get(&self, key: &ObjectPath) -> Result<Option<Vec<u8>>> {
        Ok(self.fetch(key)?.map(|(bytes, _)| bytes))
    }

    fn put(&self, key: &ObjectPath, data: &[u8]) -> Result<()> {
        let header = self.auth.header()?;
        let url = format!(
            "{}/upload/storage/v1/b/{}/o?uploadType=media&name={}",
            self.endpoint,
            self.bucket,
            self.object_segment(key)
        );
        match self
            .auth
            .agent
            .post(&url)
            .set("Authorization", &header)
            .set("Content-Type", "application/octet-stream")
            .send_bytes(data)
        {
            Ok(_) => Ok(()),
            Err(e) => Err(StoreError::Http(format!("GCS PUT {key}: {e}"))),
        }
    }

    fn update(
        &self,
        key: &ObjectPath,
        apply: &mut dyn FnMut(Option<Vec<u8>>) -> Option<Vec<u8>>,
    ) -> Result<()> {
        super::update_by_version_swap(
            || self.read_versioned(key),
            |data, expected| self.put_if_generation(key, data, expected),
            apply,
        )
    }

    fn delete(&self, key: &ObjectPath) -> Result<()> {
        let header = self.auth.header()?;
        let url = format!(
            "{}/storage/v1/b/{}/o/{}",
            self.endpoint,
            self.bucket,
            self.object_segment(key)
        );
        match self
            .auth
            .agent
            .delete(&url)
            .set("Authorization", &header)
            .call()
        {
            // DELETE is idempotent; a missing key is the goal state.
            Ok(_) | Err(ureq::Error::Status(404, _)) => Ok(()),
            Err(e) => Err(StoreError::Http(format!("GCS DELETE {key}: {e}"))),
        }
    }

    fn put_if_absent(&self, key: &ObjectPath, data: &[u8]) -> Result<()> {
        self.put_if_generation(key, data, None)
    }

    /// The entries directly under `directory`, one level deep. The name
    /// prefix goes into the request's `prefix` parameter, so the service
    /// never returns (or pages through) entries outside it, and the cursor
    /// into `startOffset`, which is inclusive: an entry named exactly
    /// `after` is dropped here.
    fn list_filtered(
        &self,
        directory: &ObjectPath,
        name_prefix: &str,
        after: Option<&str>,
    ) -> Result<DirectoryListing> {
        let object_prefix = object_key(&self.prefix, directory);
        let encoded_prefix = encode_child_key(&object_prefix, name_prefix);
        let mut base_url = format!(
            "{}/storage/v1/b/{}/o?prefix={encoded_prefix}&delimiter=%2F",
            self.endpoint, self.bucket
        );
        if let Some(after) = after {
            base_url.push_str("&startOffset=");
            base_url.push_str(&encode_child_key(&object_prefix, after));
        }
        let mut page_token: Option<String> = None;
        let mut objects = Vec::new();
        let mut prefixes = Vec::new();
        loop {
            let url = match &page_token {
                Some(token) => format!("{base_url}&pageToken={}", percent_encode(token)),
                None => base_url.clone(),
            };
            let header = self.auth.header()?;
            let response = self
                .auth
                .agent
                .get(&url)
                .set("Authorization", &header)
                .call()
                .map_err(|error| StoreError::Http(format!("GCS LIST {object_prefix}: {error}")))?;
            let body: ListResponse = response
                .into_json()
                .map_err(|error| StoreError::Http(format!("GCS LIST parse: {error}")))?;

            prefixes.extend(body.prefixes.into_iter().filter_map(|prefix| {
                let relative = super::relative_key(&object_prefix, &prefix);
                let relative = relative.trim_end_matches('/');
                (!relative.is_empty()).then(|| ObjectPath::new(relative))
            }));
            objects.extend(
                body.items
                    .into_iter()
                    .filter(|item| after.is_none_or(|after| super::key_name(&item.name) != after))
                    .map(|item| {
                        let size = item.size.parse().map_err(|_| {
                            StoreError::Http(format!(
                                "GCS LIST: bad size `{}` for {}",
                                item.size, item.name
                            ))
                        })?;
                        let modified_unix_ms =
                            parse_iso8601_millis(&item.updated).ok_or_else(|| {
                                StoreError::Http(format!(
                                    "GCS LIST object `{}` has an unparseable updated `{}`",
                                    item.name, item.updated
                                ))
                            })?;
                        Ok(ListedObject {
                            file: FileRef {
                                path: ObjectPath::new(super::key_name(&item.name)),
                                size,
                            },
                            modified_unix_ms,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?,
            );
            page_token = body.next_page_token;
            if page_token.is_none() {
                break;
            }
        }
        Ok(DirectoryListing { objects, prefixes })
    }

    fn absolute_key(&self, key: &ObjectPath) -> Result<ObjectPath> {
        Ok(absolute_object_key(&self.prefix, key))
    }

    fn source(&self, key: &ObjectPath) -> Result<DataFileLocation> {
        self.remote_location(self.media_url(key))
    }

    fn sink(&self, key: &ObjectPath) -> Result<DataFileLocation> {
        self.remote_location(self.upload_url(key))
    }

    fn prepare_write(&self) -> Result<()> {
        self.auth.header()?;
        Ok(())
    }

    /// Takes a GCS token when this store was opened with one handed to it. A
    /// store that mints its own keeps doing so and takes none.
    fn renew_credentials(&self, credentials: &StoreCredentials) -> bool {
        let StoreCredentials::Gcs(token) = credentials else {
            return false;
        };
        match &self.auth.token {
            TokenHolder::Handed(header) => {
                *header.write().unwrap() = format_bearer_header(&token.token);
                true
            }
            TokenHolder::Minted(_) => false,
        }
    }
}

impl GcsStore {
    /// GET an object's media, returning its bytes and the `x-goog-generation`
    /// header when the service sent one; `None` if the object does not exist.
    fn fetch(&self, key: &ObjectPath) -> Result<Option<(Vec<u8>, Option<String>)>> {
        let header = self.auth.header()?;
        match self
            .auth
            .agent
            .get(&self.media_url(key))
            .set("Authorization", &header)
            .call()
        {
            Ok(response) => {
                let generation = response.header("x-goog-generation").map(str::to_string);
                let mut buf = Vec::new();
                std::io::Read::read_to_end(&mut response.into_reader(), &mut buf).map_err(
                    |source| StoreError::Io {
                        key: key.to_string(),
                        source,
                    },
                )?;
                Ok(Some((buf, generation)))
            }
            Err(ureq::Error::Status(404, _)) => Ok(None),
            Err(e) => Err(StoreError::Http(format!("GCS GET {key}: {e}"))),
        }
    }

    /// The object's bytes with the [`ObjectVersion`] a conditional replace
    /// presents back. An object served without a generation cannot anchor a
    /// compare-and-swap, so that is an error rather than an unguarded write.
    fn read_versioned(&self, key: &ObjectPath) -> Result<Option<(Vec<u8>, ObjectVersion)>> {
        match self.fetch(key)? {
            None => Ok(None),
            Some((bytes, Some(generation))) => Ok(Some((bytes, ObjectVersion(generation)))),
            Some((_, None)) => Err(StoreError::Http(format!(
                "GCS GET {key}: response carries no x-goog-generation to condition a replace on"
            ))),
        }
    }

    /// Upload that succeeds only while the stored object is still at `expected`
    /// (`None`: the object must not exist yet). GCS speaks this as
    /// `ifGenerationMatch` — generation `0` means "no live object" — and answers
    /// a lost race with 412, mapped to [`StoreError::VersionConflict`] so the
    /// caller retries. Goes through the JSON API's *multipart* upload (the
    /// object name rides in a metadata part) rather than the plain media one:
    /// the emulator the tests run against enforces upload preconditions only on
    /// that path, and real GCS enforces both alike.
    fn put_if_generation(
        &self,
        key: &ObjectPath,
        data: &[u8],
        expected: Option<&ObjectVersion>,
    ) -> Result<()> {
        let header = self.auth.header()?;
        let generation = expected.map(|version| version.0.as_str()).unwrap_or("0");
        let url = format!(
            "{}/upload/storage/v1/b/{}/o?uploadType=multipart&ifGenerationMatch={}",
            self.endpoint, self.bucket, generation
        );
        let metadata = serde_json::json!({"name": object_key(&self.prefix, key)}).to_string();
        // A separator provably absent from both parts, grown until it is.
        let mut boundary = "pivot-object-update".to_string();
        while data
            .windows(boundary.len())
            .any(|window| window == boundary.as_bytes())
            || metadata.contains(&boundary)
        {
            boundary.push('x');
        }
        let mut body = Vec::new();
        body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n{metadata}\r\n--{boundary}\r\nContent-Type: application/octet-stream\r\n\r\n"
            )
            .as_bytes(),
        );
        body.extend_from_slice(data);
        body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        match self
            .auth
            .agent
            .post(&url)
            .set("Authorization", &header)
            .set(
                "Content-Type",
                &format!("multipart/related; boundary={boundary}"),
            )
            .send_bytes(&body)
        {
            Ok(_) => Ok(()),
            Err(ureq::Error::Status(412 | 409, _)) => Err(StoreError::VersionConflict {
                key: key.to_string(),
            }),
            Err(e) => Err(StoreError::Http(format!("GCS PUT {key}: {e}"))),
        }
    }

    /// Pair a stable object URL with the token closure workers read per request.
    /// A store whose token could not be minted, or expired unrenewed, refuses
    /// the location here, before a worker is handed it.
    fn remote_location(&self, url: String) -> Result<DataFileLocation> {
        let url = url::Url::parse(&url)
            .map_err(|e| StoreError::Config(format!("building gcs url: {e}")))?;
        // An emulator ignores `Authorization`, so its requests need no header.
        if self.auth.emulated {
            return Ok(DataFileLocation::Remote { url, auth: None });
        }
        self.auth.header()?;
        Ok(DataFileLocation::Remote {
            url,
            auth: Some(Arc::new(BearerToken(Arc::clone(&self.auth)))),
        })
    }
}

/// The token the store holds, as each request's `Authorization` header. Never
/// mints, and a request without a token is an error rather than an
/// unauthenticated one.
struct BearerToken(Arc<GcsAuth>);

impl RequestAuth for BearerToken {
    fn authenticate(
        &self,
        _method: &str,
        _request_target: &str,
    ) -> std::io::Result<Vec<(String, String)>> {
        let header = self.0.header().map_err(std::io::Error::other)?;
        Ok(vec![("Authorization".to_string(), header.to_string())])
    }
}

#[derive(serde::Deserialize)]
struct ListResponse {
    #[serde(default)]
    items: Vec<ObjectItem>,
    #[serde(default)]
    prefixes: Vec<String>,
    #[serde(rename = "nextPageToken")]
    next_page_token: Option<String>,
}

#[derive(serde::Deserialize)]
struct ObjectItem {
    name: String,
    /// GCS reports object size as a decimal string in the JSON API.
    #[serde(default)]
    size: String,
    /// RFC 3339 last-modification time, parsed by [`parse_iso8601_millis`] for
    /// vacuum's orphan sweep.
    #[serde(default)]
    updated: String,
}

/// The path `gcloud auth application-default login` writes its credentials to:
/// `$CLOUDSDK_CONFIG/application_default_credentials.json` when that env var is
/// set, else the per-user gcloud config dir (`%APPDATA%\gcloud` on Windows,
/// `~/.config/gcloud` elsewhere, including macOS). `None` if the home/config dir
/// can't be resolved.
fn well_known_credentials_path() -> Option<PathBuf> {
    const FILE: &str = "application_default_credentials.json";
    if let Some(dir) = std::env::var_os("CLOUDSDK_CONFIG") {
        return Some(PathBuf::from(dir).join(FILE));
    }
    #[cfg(windows)]
    {
        std::env::var_os("APPDATA").map(|dir| PathBuf::from(dir).join("gcloud").join(FILE))
    }
    #[cfg(not(windows))]
    {
        std::env::var_os("HOME").map(|home| {
            PathBuf::from(home)
                .join(".config")
                .join("gcloud")
                .join(FILE)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn handed_token(token: &str) -> GcsToken {
        GcsToken {
            token: token.to_string(),
        }
    }

    #[test]
    fn multipart_requests_use_the_current_token_and_xml_object_path() {
        let store = GcsStore::with_token("gs://lake/root", handed_token("first")).unwrap();
        let DataFileLocation::Remote { url, auth } =
            store.sink(&ObjectPath::new("a b/file")).unwrap()
        else {
            panic!("GCS should provide a remote sink");
        };
        let upload = crate::MultipartUpload::new(url, auth);

        store.renew_credentials(&StoreCredentials::Gcs(handed_token("second")));
        let request = upload.part("a+b/c=", 2, 42).unwrap();

        assert_eq!(
            request.request_target(),
            "/lake/root/a%20b/file?partNumber=2&uploadId=a%2Bb%2Fc%3D"
        );
        assert_eq!(
            request.authenticate("PUT").unwrap(),
            [("Authorization".to_string(), "Bearer second".to_string())]
        );
    }

    #[test]
    fn a_renewed_token_authenticates_the_next_request_of_a_file_opened_before() {
        let store = GcsStore::with_token("gs://lake/root", handed_token("first")).unwrap();
        let DataFileLocation::Remote {
            auth: Some(auth), ..
        } = store.source(&ObjectPath::new("part.parquet")).unwrap()
        else {
            panic!("a store with a token authenticates its requests");
        };

        let renewed = store.renew_credentials(&StoreCredentials::Gcs(handed_token("second")));

        let headers = auth.authenticate("GET", "/part.parquet").unwrap();
        assert!(renewed);
        assert_eq!(
            headers,
            vec![("Authorization".to_string(), "Bearer second".to_string())]
        );
    }

    #[test]
    fn a_store_that_mints_its_own_token_takes_none() {
        let store = GcsStore::with_credentials_file("gs://lake/root", "no-such-key.json").unwrap();

        let renewed = store.renew_credentials(&StoreCredentials::Gcs(handed_token("second")));

        assert!(!renewed);
    }

    #[test]
    fn list_response_parses_names_string_sizes_and_timestamps() {
        // GCS reports object size as a decimal string; the reader parses it to
        // the byte size it needs to locate a Parquet footer.
        let json = r#"{"items":[
            {"name":"db/events/a.parquet","size":"123","updated":"2026-01-02T03:04:05.678Z"},
            {"name":"db/events/b.parquet","size":"4096","updated":"2026-01-02T03:04:06Z"}
        ],"prefixes":["db/events/2026/"],"nextPageToken":"next-page"}"#;

        let parsed: ListResponse = serde_json::from_str(json).unwrap();

        let objects: Vec<_> = parsed
            .items
            .iter()
            .map(|item| {
                (
                    item.name.clone(),
                    item.size.parse::<u64>().unwrap(),
                    parse_iso8601_millis(&item.updated).unwrap(),
                )
            })
            .collect();
        assert_eq!(
            objects,
            vec![
                ("db/events/a.parquet".to_string(), 123, 1767323045678),
                ("db/events/b.parquet".to_string(), 4096, 1767323046000),
            ]
        );
        assert_eq!(parsed.next_page_token.as_deref(), Some("next-page"));
        assert_eq!(parsed.prefixes, ["db/events/2026/"]);
    }

    #[test]
    fn a_token_that_cannot_be_minted_is_an_error_naming_its_source() {
        let store = GcsStore::with_credentials_file("gs://lake/root", "no-such-key.json").unwrap();

        let error = store.prepare_write().unwrap_err();

        assert!(error.to_string().contains("no-such-key.json"), "{error}");
    }

    #[test]
    fn read_and_write_urls_address_the_same_object() {
        let store = GcsStore::with_token("gs://bucket/db", handed_token("token")).unwrap();
        let key = ObjectPath::new("events/a b.parquet");

        let media = store.media_url(&key);
        let upload = store.upload_url(&key);

        // A read goes through the JSON API, where the whole key is one escaped
        // `{object}` parameter.
        assert_eq!(
            media,
            "https://storage.googleapis.com/storage/v1/b/bucket/o/db%2Fevents%2Fa%20b.parquet?alt=media"
        );
        // A write goes through the XML API, where the key's separators stay
        // path separators.
        assert_eq!(
            upload,
            "https://storage.googleapis.com/bucket/db/events/a%20b.parquet"
        );
    }
}
