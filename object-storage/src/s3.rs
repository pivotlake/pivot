//! S3 (and S3-compatible) backend: blocking HTTP via [`ureq`], with
//! authenticated requests signed through `aws_sigv4::http_request::sign` (a
//! pure function — no runtime).
//!
//! What a store signs with is its [`S3Auth`]: keys handed over directly (a
//! metastore's secret, the keys a catalog vended), the keys an
//! [`AwsCredentialChain`] finds for the identity the process runs as, or
//! nothing at all. A chain that finds no keys leaves the store's requests
//! unsigned as well, which is what reads a public bucket on a machine without
//! an AWS identity; a request S3 then denies says that no keys were found. The
//! chain keeps asking its source, so the store's requests are signed from the
//! moment the chain holds keys.
//!
//! Every request is signed as it is sent, with the keys the store holds at
//! that moment ([`S3SigningKeys`]): the control-plane requests issued here,
//! and the ring's range reads and uploads, through the [`RequestAuth`] a
//! [`DataFileLocation`] carries. A session's keys expire, and are replaced
//! under the store in one of two ways. Keys handed over live in a cell the
//! store's owner renews ([`ObjectStore::renew_credentials`]). A chain's keys
//! the chain keeps current in the background, so the store and a worker on
//! the ring only ever read the keys held ([`S3SigningKeys::current`]). Either
//! way a file opened before its keys were replaced is read on with the new
//! ones, and nothing is signed ahead of time that a long query could hold
//! past its expiry.
//!
//! [`S3Store::with_default_credentials`] opens a store the way a command-line
//! tool does: authenticated by the process's own chain, with the region from
//! `AWS_REGION`/`AWS_DEFAULT_REGION` and an optional `AWS_ENDPOINT_URL`
//! selecting a path-style S3-compatible endpoint like MinIO.
//! [`S3Store::with_access`] takes all three explicitly, so a metastore can
//! supply what its secret for a location says, and
//! [`S3Store::with_credentials`] takes keys handed over, as a catalog vends
//! them.
//!
//! When no region is supplied, the store sends an unsigned `HeadBucket` request
//! and takes the region from S3's `x-amz-bucket-region` response header.
//! Either way the resolved parameters are kept on the store and exposed through
//! [`ObjectStore::connection`] so another client can address the same bucket
//! and sign with the same keys.

use super::{
    DataFileLocation, DirectoryListing, FileRef, ListedObject, ObjectPath, ObjectStore,
    ObjectVersion, Result, StoreConnection, StoreCredentials, StoreError, absolute_object_key,
    encode_child_key, object_key, parse_iso8601_millis, percent_encode,
};
use crate::aws_credentials::{AwsCredentialChain, KEY_SOURCES};
use crate::refreshed_credentials::RefreshedCredentials;
use aws_credential_types::Credentials;
use aws_sigv4::http_request::{
    PayloadChecksumKind, PercentEncodingMode, SignableBody, SignableRequest, SigningSettings,
    UriPathNormalizationMode, sign,
};
use aws_sigv4::sign::v4;
use dispatch::io::RequestAuth;
use std::io::Read;
use std::sync::{Arc, RwLock};
use std::time::SystemTime;

#[derive(Clone, Debug)]
pub struct S3Store {
    /// The `s3://bucket/prefix` URI this store was opened with, kept verbatim
    /// as its addressable root (see [`ObjectStore::location_uri`]).
    uri: String,
    /// In-bucket prefix under which this datastore's keys live.
    prefix: String,
    region: String,
    /// What requests are signed with; `None` for a store opened for anonymous
    /// access. Shared with the signers of the files opened through this
    /// store, so keys renewed, or replaced or newly found by a chain, reach
    /// their next request.
    keys: Option<S3SigningKeys>,
    /// The path-style endpoint override this store was opened with, if any.
    endpoint: Option<String>,
    /// What every object's URL begins with, e.g.
    /// `https://bucket.s3.us-east-1.amazonaws.com` (virtual hosted) or
    /// `http://localhost:9000/bucket` (path-style endpoint override), after
    /// any path the endpoint itself sits under.
    base: String,
    /// Scheme and authority alone (`https://bucket.s3.us-east-1.amazonaws.com`,
    /// `http://localhost:9000`), without the path of an endpoint that sits
    /// under one. A request target the ring sends already carries the whole
    /// path, so the two together are the URL the request goes to, which is
    /// the one its signature covers.
    origin: String,
    /// `Host` header value for signing.
    host: String,
    agent: ureq::Agent,
}

/// Explicit S3 keys and connection parameters: what
/// [`S3Store::with_credentials`] opens a store with, as a catalog vends them
/// for a table, and what [`ObjectStore::renew_credentials`] replaces its keys
/// with.
#[derive(Clone)]
pub struct S3Credentials {
    /// Optional signing region. When not set, it is discovered with an
    /// unsigned `HeadBucket` request before the store is opened.
    pub region: Option<String>,
    pub keys: S3Keys,
    /// A path-style S3-compatible endpoint (e.g. MinIO). `None` uses AWS
    /// virtual-hosted style.
    pub endpoint: Option<String>,
}

/// Where an S3 location is and how requests to it are authenticated, for
/// [`S3Store::with_access`], as a metastore holds them per location.
#[derive(Clone, Debug)]
pub struct S3Access {
    /// Optional signing region. When not set, it is discovered with an
    /// unsigned `HeadBucket` request before the store is opened.
    pub region: Option<String>,
    pub auth: S3Auth,
    /// A path-style S3-compatible endpoint (e.g. MinIO). `None` uses AWS
    /// virtual-hosted style.
    pub endpoint: Option<String>,
}

/// How a store's requests are authenticated.
#[derive(Clone, Debug)]
pub enum S3Auth {
    /// Signed with keys handed over directly.
    Keys(S3Keys),
    /// Signed with the keys the chain finds and keeps current. Unsigned when
    /// the chain finds none.
    Chain(Arc<AwsCredentialChain>),
    /// Unsigned: a public bucket, or an endpoint that requires no
    /// authentication.
    Anonymous,
}

/// The keys a store signs with: a long-lived pair, or an STS session's pair
/// with the token every request signed by it must carry.
#[derive(Clone)]
pub struct S3Keys {
    pub access_key: String,
    pub secret_key: String,
    /// The session token that accompanies an STS session's keys (temporary
    /// credentials from an assumed role, or vended by a catalog). `None` for
    /// long-lived keys.
    pub session_token: Option<String>,
}

/// Redacted: the keys must not leak into a log through a `{:?}` of the store
/// or the connection that holds them.
impl std::fmt::Debug for S3Keys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("S3Keys(redacted)")
    }
}

impl S3Keys {
    /// The credentials the SigV4 signer signs as. `Static` is the SDK's own name
    /// for keys handed over directly rather than resolved by a credentials
    /// provider; a session token rides along as `x-amz-security-token`.
    pub fn credentials(&self) -> Credentials {
        Credentials::new(
            &self.access_key,
            &self.secret_key,
            self.session_token.clone(),
            None,
            "Static",
        )
    }
}

/// The keys a store signs with at any moment. A clone shares them, so every
/// holder signs with the keys the store last took or read. A credential
/// chain's may be none at all, while no source of the chain has any: a request
/// is then sent unsigned.
#[derive(Clone, Debug)]
pub struct S3SigningKeys(Arc<KeySource>);

/// Where a store's keys are held, by who replaces them.
#[derive(Debug)]
enum KeySource {
    /// Keys handed over, renewable in place. Every request reads them (reads
    /// never block each other); only a renewal takes the lock for write.
    Handed(RwLock<Arc<S3Keys>>),
    /// The keys a credential chain finds and keeps current.
    Chain(RefreshedCredentials<Arc<S3Keys>>),
}

impl S3SigningKeys {
    /// The keys `auth` signs with, for a signer that has no store to open:
    /// handed over, or found and kept current by a chain, whose source is
    /// asked here and waited on when nothing asked it before. `None` for
    /// anonymous access. A chain whose source is configured and broken is an
    /// error.
    pub fn open(auth: S3Auth) -> Result<Option<Self>> {
        match auth {
            S3Auth::Keys(keys) => {
                let handed = KeySource::Handed(RwLock::new(Arc::new(keys)));
                Ok(Some(Self(Arc::new(handed))))
            }
            S3Auth::Chain(chain) => {
                let keys = Self(Arc::new(KeySource::Chain(chain.keep_keys_current())));
                keys.current()?;
                Ok(Some(keys))
            }
            S3Auth::Anonymous => Ok(None),
        }
    }

    /// Why no keys are held: where a chain looked for them, and why the
    /// process is taken to have no AWS identity when the chain says.
    pub fn explain_missing_keys(&self) -> String {
        let mut explanation = format!("no AWS credentials were found in {KEY_SOURCES}");
        if let Some(reason) = self.explain_no_identity() {
            explanation.push_str(&format!(" ({reason})"));
        }
        explanation
    }

    /// The keys held; `None` when a chain found none. Never asks their source
    /// and never blocks on one. An error when a chain's keys expired without
    /// their source renewing them.
    pub fn current(&self) -> Result<Option<Arc<S3Keys>>> {
        match self.0.as_ref() {
            KeySource::Handed(keys) => Ok(Some(Arc::clone(&keys.read().unwrap()))),
            KeySource::Chain(keys) => keys.read().map_err(StoreError::Config),
        }
    }

    /// Why a chain's process is taken to have no AWS identity, when it is.
    fn explain_no_identity(&self) -> Option<String> {
        match self.0.as_ref() {
            KeySource::Handed(_) => None,
            KeySource::Chain(keys) => keys.explain_no_identity(),
        }
    }

    /// Sign with `keys` from now on, and say whether they were taken. Keys a
    /// chain finds are the chain's to replace, so none are taken in their
    /// place.
    fn renew(&self, keys: S3Keys) -> bool {
        match self.0.as_ref() {
            KeySource::Handed(held) => {
                *held.write().unwrap() = Arc::new(keys);
                true
            }
            KeySource::Chain(_) => false,
        }
    }
}

impl S3Store {
    /// Open `s3://bucket/prefix` as the identity the process runs as: signed
    /// with the keys the ambient credential chain finds, unsigned when it finds
    /// none. The region and endpoint are the ones the environment names.
    pub fn with_default_credentials(uri: &str) -> Result<Self> {
        Self::with_access(
            uri,
            S3Access {
                region: env_any(&["AWS_REGION", "AWS_DEFAULT_REGION"]),
                auth: S3Auth::Chain(AwsCredentialChain::ambient()),
                endpoint: std::env::var("AWS_ENDPOINT_URL").ok(),
            },
        )
    }

    /// Open anonymously with explicit connection parameters. Useful for an
    /// S3-compatible service whose endpoint is not AWS's standard endpoint.
    pub fn anonymous_with_options(
        uri: &str,
        region: impl Into<String>,
        endpoint: Option<String>,
    ) -> Result<Self> {
        Self::with_access(
            uri,
            S3Access {
                region: Some(region.into()),
                auth: S3Auth::Anonymous,
                endpoint,
            },
        )
    }

    /// Whether this store sends S3 requests without SigV4 authentication now:
    /// it was opened for anonymous access, or its credential chain holds no
    /// keys.
    pub fn is_anonymous(&self) -> bool {
        self.find_held_keys().is_none()
    }

    /// The keys this store's requests are signed with now, without asking
    /// their source.
    fn find_held_keys(&self) -> Option<Arc<S3Keys>> {
        self.keys
            .as_ref()
            .and_then(|keys| keys.current().ok().flatten())
    }

    /// Open `s3://bucket/prefix` signing with the keys in `credentials`, at
    /// the region and endpoint they name, the path a catalog's vended keys
    /// take. The store's owner renews them through
    /// [`ObjectStore::renew_credentials`].
    pub fn with_credentials(uri: &str, credentials: S3Credentials) -> Result<Self> {
        Self::with_access(
            uri,
            S3Access {
                region: credentials.region,
                auth: S3Auth::Keys(credentials.keys),
                endpoint: credentials.endpoint,
            },
        )
    }

    /// Parse `s3://bucket/prefix` but take the region, the endpoint and how
    /// requests are authenticated from `access` instead of the environment,
    /// the path a metastore uses to open a location with what its secret
    /// says.
    pub fn with_access(uri: &str, access: S3Access) -> Result<Self> {
        let (bucket, prefix) = parse_s3_uri(uri)?;
        Self::build(
            uri,
            bucket,
            prefix,
            access.region,
            access.auth,
            access.endpoint,
        )
    }

    /// Assemble the store from a parsed bucket/prefix and resolved connection
    /// parameters, computing the signing origin and `Host` from the optional
    /// endpoint.
    fn build(
        uri: &str,
        bucket: &str,
        prefix: &str,
        region: Option<String>,
        auth: S3Auth,
        endpoint: Option<String>,
    ) -> Result<Self> {
        // The first store opened with a chain waits for its source's answer.
        // A chain whose source is configured and broken refuses the store
        // here.
        let keys = S3SigningKeys::open(auth)?;
        let agent = ureq::AgentBuilder::new().build();
        let region = match region.filter(|region| !region.trim().is_empty()) {
            Some(region) => region,
            None => discover_bucket_region(&agent, bucket, endpoint.as_deref())?,
        };
        let (base, origin, host) = match endpoint.as_deref() {
            // Path-style against a custom endpoint (MinIO etc.). The endpoint
            // may sit under a path of its own (`https://host/gateway`), which
            // is part of every object's URL but not of the origin.
            Some(ep) => {
                let ep = ep.trim_end_matches('/');
                let authority_start = ep.find("://").map_or(0, |scheme_end| scheme_end + 3);
                let authority_end = ep[authority_start..]
                    .find('/')
                    .map_or(ep.len(), |slash| authority_start + slash);
                let host = ep[authority_start..authority_end].to_string();
                let origin = ep[..authority_end].to_string();
                (format!("{ep}/{bucket}"), origin, host)
            }
            // Virtual-hosted style on AWS.
            None => {
                let host = format!("{bucket}.s3.{region}.amazonaws.com");
                let origin = format!("https://{host}");
                (origin.clone(), origin, host)
            }
        };

        Ok(Self {
            uri: uri.to_string(),
            prefix: prefix.to_string(),
            region,
            keys,
            endpoint,
            base,
            origin,
            host,
            agent,
        })
    }

    /// Full request URL for an in-bucket object name (already prefixed). The
    /// name is percent-encoded the way SigV4 spells a path, so the path sent
    /// is the one signed whatever characters the name holds.
    fn url_for(&self, object: &str) -> String {
        format!("{}/{}", self.base, encode_object_path(object))
    }

    /// The SigV4 headers for a blocking request with `body`, signed with the
    /// keys held now; none for a store opened for anonymous access, or one
    /// whose credential chain has no keys.
    fn sign(
        &self,
        method: &str,
        url: &str,
        extra_headers: &[(&str, &str)],
        body: &[u8],
    ) -> Result<Vec<(String, String)>> {
        let Some(keys) = &self.keys else {
            return Ok(Vec::new());
        };
        let Some(keys) = keys.current()? else {
            return Ok(Vec::new());
        };
        sign_request(
            &keys,
            &self.region,
            &self.host,
            method,
            url,
            extra_headers,
            SignableBody::Bytes(body),
        )
    }

    /// The object at `key` as the ring addresses it: its URL, with a signer
    /// for each request's headers, bare when this store is opened for
    /// anonymous access. Reads and uploads differ only in method, which the
    /// signer is told per request. A chain whose keys expired without being
    /// renewed refuses the file here, before a worker is handed it.
    fn remote_location(&self, key: &ObjectPath) -> Result<DataFileLocation> {
        let object = object_key(&self.prefix, key);
        let url = url::Url::parse(&self.url_for(&object))
            .map_err(|e| StoreError::Http(format!("parsing S3 url: {e}")))?;
        let Some(keys) = &self.keys else {
            return Ok(DataFileLocation::Remote { url, auth: None });
        };
        keys.current()?;
        Ok(DataFileLocation::Remote {
            url,
            auth: Some(Arc::new(RequestSigner {
                keys: keys.clone(),
                region: self.region.clone(),
                host: self.host.clone(),
                origin: self.origin.clone(),
            })),
        })
    }

    /// Apply signed + extra headers to a ureq request builder.
    fn apply(req: ureq::Request, headers: &[(String, String)]) -> ureq::Request {
        headers.iter().fold(req, |r, (k, v)| r.set(k, v))
    }

    /// The error for a `verb` request about `target` that failed. A refusal is
    /// reported with the code and message of S3's error document. One that
    /// turns on who is asking also says what the request was signed with,
    /// since S3 words a denial the same whether the keys were wrong or never
    /// sent. So does a bad request a chain without keys left unsigned: a
    /// bucket that serves no anonymous request at all, as an S3 table's does,
    /// refuses an unsigned one as malformed rather than as denied.
    fn explain_failure(&self, verb: &str, target: &str, error: ureq::Error) -> StoreError {
        let ureq::Error::Status(status, response) = error else {
            return StoreError::Http(format!("{verb} {target}: {error}"));
        };
        let mut explanation = format!(
            "{verb} {target}: {}: status code {status}",
            response.get_url()
        );
        let refusal = response
            .into_string()
            .ok()
            .and_then(|body| quick_xml::de::from_str::<ErrorDocument>(&body).ok());
        if let Some(refusal) = &refusal {
            explanation.push_str(&format!(" ({}: {})", refusal.code, refusal.message));
        }
        let was_left_unsigned = self.keys.is_some() && self.find_held_keys().is_none();
        let turns_on_identity = matches!(status, 401 | 403)
            || (status == 400 && was_left_unsigned)
            || refusal.is_some_and(|refusal| REFUSED_TOKEN_CODES.contains(&refusal.code.as_str()));
        if turns_on_identity {
            explanation.push_str("; ");
            explanation.push_str(&self.describe_signature());
        }
        StoreError::Http(explanation)
    }

    /// What this store's requests are signed with, or why they are not.
    fn describe_signature(&self) -> String {
        match (&self.keys, self.find_held_keys()) {
            (_, Some(keys)) => format!(
                "the request was signed with the access key `{}`",
                keys.access_key
            ),
            (Some(keys), None) => format!(
                "the request was sent unsigned because {}",
                keys.explain_missing_keys()
            ),
            (None, None) => {
                "the request was sent unsigned, as the store is opened for anonymous access"
                    .to_string()
            }
        }
    }

    /// The error for a redirect `ureq` handed back as a success it did not
    /// follow. S3 answers a request addressed to another region's endpoint with
    /// a 301 `PermanentRedirect` that has no `Location` and names the bucket's
    /// region in `x-amz-bucket-region`; taken as a success, its error document
    /// would parse as an empty listing or be read back as an object's bytes.
    fn explain_redirect(&self, verb: &str, response: &ureq::Response) -> StoreError {
        let Some(actual) = response.header("x-amz-bucket-region") else {
            return StoreError::Http(format!(
                "{verb}: S3 redirected the request (HTTP {}) without naming the bucket's region",
                response.status()
            ));
        };
        let (bucket, _) = parse_s3_uri(&self.uri).expect("the store was opened from this URI");
        StoreError::WrongRegion {
            bucket: bucket.to_string(),
            configured: self.region.clone(),
            actual: actual.to_string(),
        }
    }
}

/// Whether `ureq` returned a redirect it did not follow as a success.
fn is_redirect(response: &ureq::Response) -> bool {
    (300..400).contains(&response.status())
}

impl ObjectStore for S3Store {
    fn as_s3(&self) -> Option<&S3Store> {
        Some(self)
    }

    fn describe(&self) -> String {
        let auth = if self.is_anonymous() {
            ", anonymous"
        } else {
            ""
        };
        format!("{} (prefix `{}`{auth})", self.base, self.prefix)
    }

    /// A no-op: S3 has no directories. A key is a flat string, and an object at
    /// `prefix/name` exists the moment it is PUT, with no parent to create first.
    fn create_dir(&self, _prefix: &ObjectPath) -> Result<()> {
        Ok(())
    }

    fn location_uri(&self) -> String {
        self.uri.clone()
    }

    fn connection(&self) -> StoreConnection {
        StoreConnection::S3 {
            uri: self.uri.clone(),
            region: self.region.clone(),
            signing_keys: self
                .keys
                .clone()
                .filter(|keys| matches!(keys.current(), Ok(Some(_)))),
            endpoint: self.endpoint.clone(),
        }
    }

    /// Takes S3 keys for the endpoint and region this store signs for. An
    /// anonymous store has no keys to renew and takes none, rather than
    /// silently turning into a signing one, and neither does one that signs
    /// as the identity the process runs as, whose keys its credential chain
    /// replaces. Credentials that name no region are for the region the store
    /// found its bucket in when it was opened.
    fn renew_credentials(&self, credentials: &StoreCredentials) -> bool {
        let StoreCredentials::S3(credentials) = credentials else {
            return false;
        };
        let Some(keys) = &self.keys else {
            return false;
        };
        let is_for_this_region = credentials
            .region
            .as_deref()
            .filter(|region| !region.trim().is_empty())
            .is_none_or(|region| region == self.region);
        if credentials.endpoint != self.endpoint || !is_for_this_region {
            return false;
        }
        keys.renew(credentials.keys.clone())
    }

    fn get(&self, key: &ObjectPath) -> Result<Option<Vec<u8>>> {
        Ok(self.fetch(key)?.map(|(bytes, _)| bytes))
    }

    /// One `HEAD` of the object, signed as a `GET` is, read for its
    /// `Content-Length`.
    fn object_size(&self, key: &ObjectPath) -> Result<Option<u64>> {
        let object = object_key(&self.prefix, key);
        let url = self.url_for(&object);
        let signed = self.sign("HEAD", &url, &[], &[])?;
        let req = Self::apply(self.agent.head(&url), &signed);
        match req.call() {
            Ok(response) if is_redirect(&response) => Err(self.explain_redirect("HEAD", &response)),
            Ok(response) => response
                .header("content-length")
                .and_then(|length| length.parse().ok())
                .map(Some)
                .ok_or_else(|| {
                    StoreError::Http(format!("HEAD {object}: response names no Content-Length"))
                }),
            Err(ureq::Error::Status(404, _)) => Ok(None),
            Err(e) => Err(self.explain_failure("HEAD", &object, e)),
        }
    }

    fn put(&self, key: &ObjectPath, data: &[u8]) -> Result<()> {
        let object = object_key(&self.prefix, key);
        let url = self.url_for(&object);
        let signed = self.sign("PUT", &url, &[], data)?;
        let req = Self::apply(self.agent.put(&url), &signed);
        match req.send_bytes(data) {
            Ok(response) if is_redirect(&response) => Err(self.explain_redirect("PUT", &response)),
            Ok(_) => Ok(()),
            Err(e) => Err(self.explain_failure("PUT", &object, e)),
        }
    }

    fn update(
        &self,
        key: &ObjectPath,
        apply: &mut dyn FnMut(Option<Vec<u8>>) -> Option<Vec<u8>>,
    ) -> Result<()> {
        super::update_by_version_swap(
            || self.read_versioned(key),
            |data, expected| self.put_if_version(key, data, expected),
            apply,
        )
    }

    fn delete(&self, key: &ObjectPath) -> Result<()> {
        let object = object_key(&self.prefix, key);
        let url = self.url_for(&object);
        let signed = self.sign("DELETE", &url, &[], &[])?;
        let req = Self::apply(self.agent.delete(&url), &signed);
        match req.call() {
            Ok(response) if is_redirect(&response) => {
                Err(self.explain_redirect("DELETE", &response))
            }
            // DELETE is idempotent; a missing key is the goal state.
            Ok(_) | Err(ureq::Error::Status(404, _)) => Ok(()),
            Err(e) => Err(self.explain_failure("DELETE", &object, e)),
        }
    }

    fn put_if_absent(&self, key: &ObjectPath, data: &[u8]) -> Result<()> {
        self.put_if_version(key, data, None)
    }

    fn list_filtered(
        &self,
        directory: &ObjectPath,
        name_prefix: &str,
        after: Option<&str>,
    ) -> Result<DirectoryListing> {
        let object_prefix = object_key(&self.prefix, directory);
        let encoded_prefix = encode_child_key(&object_prefix, name_prefix);
        let mut continuation: Option<String> = None;
        let mut objects = Vec::new();
        let mut prefixes = Vec::new();
        loop {
            let mut query = format!("list-type=2&prefix={encoded_prefix}&delimiter=%2F");
            if let Some(after) = after {
                query.push_str("&start-after=");
                query.push_str(&encode_child_key(&object_prefix, after));
            }
            if let Some(token) = &continuation {
                query.push_str("&continuation-token=");
                query.push_str(&percent_encode(token));
            }
            let url = format!("{}/?{}", self.base, query);
            let signed = self.sign("GET", &url, &[], &[])?;
            let req = Self::apply(self.agent.get(&url), &signed);
            let body = match req.call() {
                Ok(response) if is_redirect(&response) => {
                    return Err(self.explain_redirect("LIST", &response));
                }
                Ok(response) => response
                    .into_string()
                    .map_err(|error| StoreError::Http(format!("LIST body: {error}")))?,
                Err(error) => return Err(self.explain_failure("LIST", &object_prefix, error)),
            };
            let parsed: ListBucketResult = quick_xml::de::from_str(&body)
                .map_err(|error| StoreError::Http(format!("LIST parse: {error}")))?;

            objects.extend(
                parsed
                    .contents
                    .into_iter()
                    .map(|contents| {
                        let modified_unix_ms = parse_iso8601_millis(&contents.last_modified)
                            .ok_or_else(|| {
                                StoreError::Http(format!(
                                    "LIST object `{}` has an unparseable LastModified `{}`",
                                    contents.key, contents.last_modified
                                ))
                            })?;
                        Ok(ListedObject {
                            file: FileRef {
                                path: ObjectPath::new(super::key_name(&contents.key)),
                                size: contents.size,
                            },
                            modified_unix_ms,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?,
            );
            prefixes.extend(parsed.common_prefixes.into_iter().filter_map(|common| {
                let relative = super::relative_key(&object_prefix, &common.prefix);
                let relative = relative.trim_end_matches('/');
                (!relative.is_empty()).then(|| ObjectPath::new(relative))
            }));
            if !parsed.is_truncated {
                break;
            }
            continuation = Some(parsed.next_continuation_token.ok_or_else(|| {
                StoreError::Http("LIST response is truncated without a continuation token".into())
            })?);
        }
        Ok(DirectoryListing { objects, prefixes })
    }

    fn absolute_key(&self, key: &ObjectPath) -> Result<ObjectPath> {
        Ok(absolute_object_key(&self.prefix, key))
    }

    fn source(&self, key: &ObjectPath) -> Result<DataFileLocation> {
        self.remote_location(key)
    }

    fn sink(&self, key: &ObjectPath) -> Result<DataFileLocation> {
        self.remote_location(key)
    }
}

/// Signs the ring's requests to one store's objects, each with the keys the
/// store holds at that moment, and sends them unsigned while its credential
/// chain holds none. It only reads the keys held and never waits on their
/// source. The signature covers `host` alone and declares the payload
/// unsigned, so the ring's `Range` header and an upload's body take no part in
/// it.
struct RequestSigner {
    keys: S3SigningKeys,
    region: String,
    host: String,
    origin: String,
}

impl RequestAuth for RequestSigner {
    fn authenticate(
        &self,
        method: &str,
        request_target: &str,
    ) -> std::io::Result<Vec<(String, String)>> {
        let url = format!("{}{request_target}", self.origin);
        let Some(keys) = self.keys.current().map_err(std::io::Error::other)? else {
            return Ok(Vec::new());
        };
        sign_request(
            &keys,
            &self.region,
            &self.host,
            method,
            &url,
            &[],
            SignableBody::UnsignedPayload,
        )
        .map_err(std::io::Error::other)
    }
}

/// An in-bucket object name as a URL path: each `/`-separated segment
/// percent-encoded, the separators kept.
fn encode_object_path(object: &str) -> String {
    object
        .split('/')
        .map(percent_encode)
        .collect::<Vec<_>>()
        .join("/")
}

/// The SigV4 headers (`Authorization`, `x-amz-date`, `x-amz-content-sha256`,
/// and `x-amz-security-token` for a session's keys) for a `method` request to
/// `url`, signing `host` and `extra_headers`, with `body` hashed into the
/// signature or declared unsigned.
fn sign_request(
    keys: &S3Keys,
    region: &str,
    host: &str,
    method: &str,
    url: &str,
    extra_headers: &[(&str, &str)],
    body: SignableBody<'_>,
) -> Result<Vec<(String, String)>> {
    let identity = keys.credentials().into();

    let mut settings = SigningSettings::default();
    settings.payload_checksum_kind = PayloadChecksumKind::XAmzSha256;
    // S3 signs the request path exactly as it is sent: encoded once, with no
    // segment removed or merged, since `a//b` and `a/./b` are object names.
    settings.percent_encoding_mode = PercentEncodingMode::Single;
    settings.uri_path_normalization_mode = UriPathNormalizationMode::Disabled;

    let params = v4::SigningParams::builder()
        .identity(&identity)
        .region(region)
        .name("s3")
        .time(SystemTime::now())
        .settings(settings)
        .build()
        .map_err(|e| StoreError::Http(format!("sigv4 params: {e}")))?;

    // Headers that participate in the signature. `host` is mandatory.
    let mut sign_headers: Vec<(&str, &str)> = vec![("host", host)];
    sign_headers.extend_from_slice(extra_headers);

    let signable = SignableRequest::new(method, url, sign_headers.iter().copied(), body)
        .map_err(|e| StoreError::Http(format!("sigv4 signable: {e}")))?;

    let (instructions, _signature) = sign(signable, &params.into())
        .map_err(|e| StoreError::Http(format!("sigv4 sign: {e}")))?
        .into_parts();

    Ok(instructions
        .headers()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect())
}

impl S3Store {
    /// GET an object, returning its bytes and the `ETag` header when the
    /// service sent one; `None` if the object does not exist.
    fn fetch(&self, key: &ObjectPath) -> Result<Option<(Vec<u8>, Option<String>)>> {
        let object = object_key(&self.prefix, key);
        let url = self.url_for(&object);
        let signed = self.sign("GET", &url, &[], &[])?;
        let req = Self::apply(self.agent.get(&url), &signed);
        match req.call() {
            Ok(response) if is_redirect(&response) => Err(self.explain_redirect("GET", &response)),
            Ok(resp) => {
                let etag = resp.header("etag").map(str::to_string);
                let mut buf = Vec::new();
                resp.into_reader()
                    .read_to_end(&mut buf)
                    .map_err(|source| StoreError::Io {
                        key: key.to_string(),
                        source,
                    })?;
                Ok(Some((buf, etag)))
            }
            Err(ureq::Error::Status(404, _)) => Ok(None),
            Err(e) => Err(self.explain_failure("GET", &object, e)),
        }
    }

    /// The object's bytes with the [`ObjectVersion`] a conditional replace
    /// presents back. An object served without an `ETag` cannot anchor a
    /// compare-and-swap, so that is an error rather than an unguarded write.
    fn read_versioned(&self, key: &ObjectPath) -> Result<Option<(Vec<u8>, ObjectVersion)>> {
        match self.fetch(key)? {
            None => Ok(None),
            Some((bytes, Some(etag))) => Ok(Some((bytes, ObjectVersion(etag)))),
            Some((_, None)) => Err(StoreError::Http(format!(
                "GET {key}: response carries no ETag to condition a replace on"
            ))),
        }
    }

    /// PUT that succeeds only while the stored object is still at `expected`
    /// (`None`: the object must not exist yet). S3 speaks this as `If-Match` /
    /// `If-None-Match: *`; a lost race comes back 412 — or 409 while the
    /// concurrent write is still settling — both mapped to
    /// [`StoreError::VersionConflict`] so the caller retries.
    fn put_if_version(
        &self,
        key: &ObjectPath,
        data: &[u8],
        expected: Option<&ObjectVersion>,
    ) -> Result<()> {
        let object = object_key(&self.prefix, key);
        let url = self.url_for(&object);
        let (header, value) = match expected {
            Some(version) => ("if-match", version.0.as_str()),
            None => ("if-none-match", "*"),
        };
        let signed = self.sign("PUT", &url, &[(header, value)], data)?;
        let req = Self::apply(self.agent.put(&url), &signed).set(header, value);
        match req.send_bytes(data) {
            Ok(response) if is_redirect(&response) => Err(self.explain_redirect("PUT", &response)),
            Ok(_) => Ok(()),
            Err(ureq::Error::Status(412 | 409, _)) => Err(StoreError::VersionConflict {
                key: key.to_string(),
            }),
            Err(e) => Err(self.explain_failure("PUT", &object, e)),
        }
    }
}

/// The error codes S3 refuses a session's token with, lapsed or malformed,
/// which it answers as a bad request rather than a denial.
const REFUSED_TOKEN_CODES: [&str; 3] = ["ExpiredToken", "InvalidToken", "TokenRefreshRequired"];

/// The document S3 answers a request it refuses with.
#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ErrorDocument {
    code: String,
    #[serde(default)]
    message: String,
}

/// The object keys and immediate child prefixes from ListObjectsV2.
#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ListBucketResult {
    #[serde(default, rename = "Contents")]
    contents: Vec<Contents>,
    #[serde(default, rename = "CommonPrefixes")]
    common_prefixes: Vec<CommonPrefix>,
    #[serde(default)]
    is_truncated: bool,
    next_continuation_token: Option<String>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
struct CommonPrefix {
    prefix: String,
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Contents {
    key: String,
    #[serde(default)]
    size: u64,
    /// ISO-8601 `LastModified` (e.g. `2009-10-12T17:50:30.000Z`), parsed by
    /// [`parse_iso8601_millis`] for vacuum's orphan sweep.
    #[serde(default)]
    last_modified: String,
}

/// S3 accepts numbered parts in any arrival order. Completion lists the
/// part numbers and their returned entity tags in the final byte order.
impl S3Store {
    pub fn create_multipart_upload(&self, key: &ObjectPath) -> Result<String> {
        let url = format!("{}?uploads=", self.url_for(&object_key(&self.prefix, key)));
        let response = self.multipart_post(&url, &[])?;
        #[derive(serde::Deserialize)]
        struct CreatedUpload {
            #[serde(rename = "UploadId")]
            upload_id: String,
        }
        let created: CreatedUpload = quick_xml::de::from_str(&response)
            .map_err(|error| StoreError::Http(format!("CreateMultipartUpload: {error}")))?;
        Ok(created.upload_id)
    }

    /// The ring signs the full request target, including both query parameters.
    pub fn upload_part(
        &self,
        key: &ObjectPath,
        upload_id: &str,
        part_number: usize,
        size: u64,
    ) -> Result<dispatch::io::RemoteFile> {
        let DataFileLocation::Remote { mut url, auth } = self.remote_location(key)? else {
            unreachable!("S3 locations are remote")
        };
        url.set_query(Some(&format!(
            "partNumber={part_number}&uploadId={}",
            percent_encode(upload_id)
        )));
        dispatch::io::RemoteFile::open(url, auth, size)
            .map_err(|error| StoreError::Http(format!("opening S3 part: {error}")))
    }

    pub fn complete_multipart_upload(
        &self,
        key: &ObjectPath,
        upload_id: &str,
        parts: &std::collections::BTreeMap<usize, String>,
    ) -> Result<()> {
        use std::fmt::Write;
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
        let response = self.multipart_post(&self.multipart_url(key, upload_id), body.as_bytes())?;
        // S3 can report failure in the XML body after sending HTTP 200.
        #[derive(serde::Deserialize)]
        struct CompletedUpload {
            #[serde(rename = "ETag")]
            _etag: String,
        }
        quick_xml::de::from_str::<CompletedUpload>(&response).map_err(|error| {
            StoreError::Http(format!("CompleteMultipartUpload: {error}: {response}"))
        })?;
        Ok(())
    }

    pub fn abort_multipart_upload(&self, key: &ObjectPath, upload_id: &str) -> Result<()> {
        let url = self.multipart_url(key, upload_id);
        let headers = self.sign("DELETE", &url, &[], &[])?;
        match Self::apply(self.agent.delete(&url), &headers).call() {
            Ok(response) if is_redirect(&response) => {
                Err(self.explain_redirect("AbortMultipartUpload", &response))
            }
            Ok(_) | Err(ureq::Error::Status(404, _)) => Ok(()),
            Err(error) => Err(self.explain_failure("DELETE", &url, error)),
        }
    }

    fn multipart_url(&self, key: &ObjectPath, upload_id: &str) -> String {
        format!(
            "{}?uploadId={}",
            self.url_for(&object_key(&self.prefix, key)),
            percent_encode(upload_id)
        )
    }

    fn multipart_post(&self, url: &str, body: &[u8]) -> Result<String> {
        let headers = self.sign("POST", url, &[], body)?;
        let response = Self::apply(self.agent.post(url), &headers)
            .send_bytes(body)
            .map_err(|error| self.explain_failure("POST", url, error))?;
        if is_redirect(&response) {
            return Err(self.explain_redirect("POST", &response));
        }
        response
            .into_string()
            .map_err(|error| StoreError::Http(format!("reading S3 response: {error}")))
    }
}

/// Split an `s3://bucket/prefix` (or `s3a://…`) URI into its bucket and
/// in-bucket prefix (empty when the URI names only a bucket).
fn parse_s3_uri(uri: &str) -> Result<(&str, &str)> {
    let rest = uri
        .strip_prefix("s3://")
        .or_else(|| uri.strip_prefix("s3a://"))
        .ok_or_else(|| StoreError::UnsupportedUri(uri.to_string()))?;
    Ok(rest.split_once('/').unwrap_or((rest, "")))
}

/// Ask the bucket which region owns it. AWS returns `x-amz-bucket-region` from
/// `HeadBucket` even when the unsigned request is denied, so a private bucket
/// can be located before credentials are signed for its region. A custom
/// endpoint gets the same path-style probe; compatible services that do not
/// implement the header need an explicit region instead.
fn discover_bucket_region(
    agent: &ureq::Agent,
    bucket: &str,
    endpoint: Option<&str>,
) -> Result<String> {
    let url = match endpoint {
        Some(endpoint) => format!("{}/{bucket}", endpoint.trim_end_matches('/')),
        None => format!("https://{bucket}.s3.amazonaws.com"),
    };
    let response = match agent.head(&url).call() {
        Ok(response) | Err(ureq::Error::Status(_, response)) => response,
        Err(error) => {
            return Err(StoreError::Http(format!(
                "discovering region for S3 bucket `{bucket}` with HEAD {url}: {error}"
            )));
        }
    };
    let status = response.status();
    response
        .header("x-amz-bucket-region")
        .filter(|region| !region.trim().is_empty())
        .map(str::to_string)
        .ok_or_else(|| {
            StoreError::Config(format!(
                "HEAD {url} returned {status} without x-amz-bucket-region; set the S3 region explicitly"
            ))
        })
}

fn env_any(keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|k| std::env::var(k).ok())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write as _;
    use std::net::TcpListener;
    use std::thread::JoinHandle;

    /// Serve one response to the region-discovery HEAD request.
    fn region_server(region: Option<&str>) -> (String, JoinHandle<String>) {
        let region_header = region
            .map(|region| format!("x-amz-bucket-region: {region}\r\n"))
            .unwrap_or_default();
        serve_once(format!(
            "HTTP/1.1 403 Forbidden\r\n{region_header}Content-Length: 0\r\nConnection: close\r\n\r\n"
        ))
    }

    /// Answer the first request with `response`, handing back the request text.
    fn serve_once(response: String) -> (String, JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let handle = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0; 1024];
            let read = stream.read(&mut request).unwrap();
            let request = String::from_utf8_lossy(&request[..read]).into_owned();
            stream.write_all(response.as_bytes()).unwrap();
            request
        });
        (endpoint, handle)
    }

    #[test]
    fn a_multipart_error_inside_http_success_fails_completion() {
        let body = "<Error><Code>InvalidPart</Code></Error>";
        let (endpoint, request) = serve_once(format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ));
        let store =
            S3Store::anonymous_with_options("s3://bucket", "us-east-1", Some(endpoint)).unwrap();
        let parts = [(1, "tag".to_string())].into();

        let result = store.complete_multipart_upload(&ObjectPath::new("file"), "upload", &parts);

        assert!(result.unwrap_err().to_string().contains("InvalidPart"));
        assert!(
            request
                .join()
                .unwrap()
                .starts_with("POST /bucket/file?uploadId=upload ")
        );
    }

    #[test]
    fn a_listing_redirected_to_the_buckets_region_names_both_regions() {
        let (endpoint, request) = serve_once(
            "HTTP/1.1 301 Moved Permanently\r\nx-amz-bucket-region: us-east-1\r\n\
             Content-Length: 0\r\nConnection: close\r\n\r\n"
                .to_string(),
        );
        let store =
            S3Store::anonymous_with_options("s3://moved-bucket/root", "eu-west-1", Some(endpoint))
                .unwrap();

        let error = store
            .list_filtered(&ObjectPath::default(), "part", None)
            .unwrap_err();

        assert!(
            matches!(
                &error,
                StoreError::WrongRegion { bucket, configured, actual }
                    if bucket == "moved-bucket" && configured == "eu-west-1" && actual == "us-east-1"
            ),
            "{error}"
        );
        assert!(
            request
                .join()
                .unwrap()
                .starts_with("GET /moved-bucket/?list-type=2")
        );
    }

    #[test]
    fn an_objects_size_is_read_from_the_content_length_of_a_head_request() {
        let (endpoint, request) = serve_once(
            "HTTP/1.1 200 OK\r\nContent-Length: 4096\r\nETag: \"abc\"\r\nConnection: close\r\n\r\n"
                .to_string(),
        );
        let store =
            S3Store::anonymous_with_options("s3://sized-bucket/root", "us-east-1", Some(endpoint))
                .unwrap();

        let size = store
            .object_size(&ObjectPath::new("metadata/snap-1.avro"))
            .unwrap();

        assert_eq!(size, Some(4096));
        assert!(
            request
                .join()
                .unwrap()
                .starts_with("HEAD /sized-bucket/root/metadata/snap-1.avro ")
        );
    }

    #[test]
    fn a_head_request_answered_not_found_sizes_a_missing_object_as_none() {
        let (endpoint, _request) = serve_once(
            "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string(),
        );
        let store =
            S3Store::anonymous_with_options("s3://sized-bucket/root", "us-east-1", Some(endpoint))
                .unwrap();

        let size = store
            .object_size(&ObjectPath::new("metadata/none.avro"))
            .unwrap();

        assert_eq!(size, None);
    }

    #[test]
    fn anonymous_requests_have_no_signature() {
        let store = S3Store::anonymous_with_options(
            "s3://public-bucket/root",
            "us-east-1",
            Some("http://objects.example".to_string()),
        )
        .unwrap();

        assert!(
            store
                .sign("GET", "http://objects.example", &[], &[])
                .unwrap()
                .is_empty()
        );
        let DataFileLocation::Remote { url, auth } =
            store.source(&ObjectPath::new("part.parquet")).unwrap()
        else {
            panic!("S3 source must be remote");
        };
        assert_eq!(
            url.as_str(),
            "http://objects.example/public-bucket/root/part.parquet"
        );
        assert!(url.query().is_none());
        assert!(auth.is_none());
        assert!(matches!(
            store.connection(),
            StoreConnection::S3 {
                signing_keys: None,
                ..
            }
        ));
    }

    #[test]
    fn a_missing_region_is_discovered_from_a_denied_head_bucket_request() {
        let (endpoint, request) = region_server(Some("eu-west-2"));

        let store = S3Store::with_credentials(
            "s3://private-bucket/root",
            S3Credentials {
                region: None,
                keys: S3Keys {
                    access_key: "access".to_string(),
                    secret_key: "secret".to_string(),
                    session_token: None,
                },
                endpoint: Some(endpoint),
            },
        )
        .unwrap();

        assert!(matches!(
            store.connection(),
            StoreConnection::S3 { region, .. } if region == "eu-west-2"
        ));
        let request = request.join().unwrap();
        assert!(request.starts_with("HEAD /private-bucket "));
        assert!(!request.to_ascii_lowercase().contains("authorization:"));
    }

    #[test]
    fn missing_region_header_asks_for_an_explicit_region() {
        let (endpoint, request) = region_server(None);

        let error = discover_bucket_region(
            &ureq::AgentBuilder::new().build(),
            "compatible-bucket",
            Some(&endpoint),
        )
        .unwrap_err();

        assert!(error.to_string().contains("set the S3 region explicitly"));
        request.join().unwrap();
    }

    #[test]
    fn configured_credentials_still_sign_requests() {
        let store = S3Store::with_credentials(
            "s3://private-bucket/root",
            S3Credentials {
                region: Some("us-east-1".to_string()),
                keys: S3Keys {
                    access_key: "access".to_string(),
                    secret_key: "secret".to_string(),
                    session_token: None,
                },
                endpoint: Some("http://objects.example".to_string()),
            },
        )
        .unwrap();

        let headers = store
            .sign(
                "GET",
                "http://objects.example/private-bucket/root/part.parquet",
                &[],
                &[],
            )
            .unwrap();
        assert!(
            headers
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case("authorization"))
        );
        let DataFileLocation::Remote { url, auth } =
            store.source(&ObjectPath::new("part.parquet")).unwrap()
        else {
            panic!("S3 source must be remote");
        };
        assert_eq!(
            url.as_str(),
            "http://objects.example/private-bucket/root/part.parquet"
        );
        let signed = auth
            .expect("a signing store authenticates the ring's requests")
            .authenticate("GET", "/private-bucket/root/part.parquet")
            .unwrap();
        assert!(
            header(&signed, "authorization").starts_with("AWS4-HMAC-SHA256 Credential=access/")
        );
        assert_eq!(header(&signed, "x-amz-content-sha256"), "UNSIGNED-PAYLOAD");
        assert!(matches!(
            store.connection(),
            StoreConnection::S3 {
                signing_keys: Some(_),
                ..
            }
        ));
    }

    /// The value of the header `name` among `headers`, case-insensitively.
    fn header<'a>(headers: &'a [(String, String)], name: &str) -> &'a str {
        headers
            .iter()
            .find(|(header, _)| header.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
            .unwrap_or_else(|| panic!("no `{name}` header among {headers:?}"))
    }

    #[test]
    fn a_ring_request_to_an_endpoint_under_a_path_is_signed_for_the_url_it_goes_to() {
        let keys = S3Keys {
            access_key: "access".to_string(),
            secret_key: "secret".to_string(),
            session_token: None,
        };
        let store = S3Store::with_credentials(
            "s3://private-bucket/root",
            S3Credentials {
                region: Some("us-east-1".to_string()),
                keys: keys.clone(),
                endpoint: Some("http://objects.example:9000/gateway".to_string()),
            },
        )
        .unwrap();
        let DataFileLocation::Remote {
            url,
            auth: Some(auth),
        } = store.source(&ObjectPath::new("part.parquet")).unwrap()
        else {
            panic!("a signing store's source carries a signer");
        };
        let sign_url = || {
            sign_request(
                &keys,
                "us-east-1",
                "objects.example:9000",
                "GET",
                url.as_str(),
                &[],
                SignableBody::UnsignedPayload,
            )
            .unwrap()
        };

        // A signature covers the second it was made in, so the URL is signed
        // on both sides of the ring's request: one of the two shares its second.
        let before = sign_url();
        let signed = auth.authenticate("GET", url.path()).unwrap();
        let after = sign_url();

        assert_eq!(
            url.as_str(),
            "http://objects.example:9000/gateway/private-bucket/root/part.parquet"
        );
        let authorization = header(&signed, "authorization");
        assert!(
            authorization == header(&before, "authorization")
                || authorization == header(&after, "authorization"),
            "{authorization}"
        );
    }

    #[test]
    fn renewed_keys_sign_the_next_request_of_a_file_opened_before() {
        let store = S3Store::with_credentials(
            "s3://private-bucket/root",
            S3Credentials {
                region: Some("us-east-1".to_string()),
                keys: S3Keys {
                    access_key: "first".to_string(),
                    secret_key: "secret".to_string(),
                    session_token: Some("first-token".to_string()),
                },
                endpoint: Some("http://objects.example".to_string()),
            },
        )
        .unwrap();
        let DataFileLocation::Remote {
            auth: Some(auth), ..
        } = store.source(&ObjectPath::new("part.parquet")).unwrap()
        else {
            panic!("a signing store's source carries a signer");
        };

        let renewed = store.renew_credentials(&StoreCredentials::S3(S3Credentials {
            region: None,
            keys: S3Keys {
                access_key: "second".to_string(),
                secret_key: "secret".to_string(),
                session_token: Some("second-token".to_string()),
            },
            endpoint: Some("http://objects.example".to_string()),
        }));

        let signed = auth
            .authenticate("PUT", "/private-bucket/root/part.parquet")
            .unwrap();
        assert!(renewed);
        assert!(
            header(&signed, "authorization").starts_with("AWS4-HMAC-SHA256 Credential=second/")
        );
        assert_eq!(header(&signed, "x-amz-security-token"), "second-token");
        assert!(matches!(
            store.connection(),
            StoreConnection::S3 { signing_keys: Some(keys), .. }
                if keys.current().unwrap().unwrap().access_key == "second"
        ));
    }

    #[test]
    fn credentials_for_another_endpoint_or_region_are_not_taken() {
        let credentials = |region: &str, endpoint: &str| S3Credentials {
            region: Some(region.to_string()),
            keys: S3Keys {
                access_key: format!("{region}-{endpoint}"),
                secret_key: "secret".to_string(),
                session_token: None,
            },
            endpoint: Some(endpoint.to_string()),
        };
        let store = S3Store::with_credentials(
            "s3://private-bucket/root",
            credentials("us-east-1", "http://objects.example"),
        )
        .unwrap();

        let renewed_for_another_endpoint = store.renew_credentials(&StoreCredentials::S3(
            credentials("us-east-1", "http://elsewhere.example"),
        ));
        let renewed_for_another_region = store.renew_credentials(&StoreCredentials::S3(
            credentials("eu-west-1", "http://objects.example"),
        ));

        assert!(!renewed_for_another_endpoint);
        assert!(!renewed_for_another_region);
        assert!(matches!(
            store.connection(),
            StoreConnection::S3 { signing_keys: Some(keys), .. }
                if keys.current().unwrap().unwrap().access_key == "us-east-1-http://objects.example"
        ));
    }

    #[test]
    fn an_anonymous_store_takes_no_credentials() {
        let store = S3Store::anonymous_with_options(
            "s3://public-bucket/root",
            "us-east-1",
            Some("http://objects.example".to_string()),
        )
        .unwrap();

        let renewed = store.renew_credentials(&StoreCredentials::S3(S3Credentials {
            region: Some("us-east-1".to_string()),
            keys: S3Keys {
                access_key: "access".to_string(),
                secret_key: "secret".to_string(),
                session_token: None,
            },
            endpoint: Some("http://objects.example".to_string()),
        }));

        assert!(!renewed);
        assert!(store.is_anonymous());
    }

    #[test]
    fn session_credentials_carry_their_token_in_signatures_and_ring_requests() {
        let store = S3Store::with_credentials(
            "s3://private-bucket/root",
            S3Credentials {
                region: Some("us-east-1".to_string()),
                keys: S3Keys {
                    access_key: "access".to_string(),
                    secret_key: "secret".to_string(),
                    session_token: Some("session-token".to_string()),
                },
                endpoint: Some("http://objects.example".to_string()),
            },
        )
        .unwrap();

        let headers = store
            .sign(
                "GET",
                "http://objects.example/private-bucket/root/part.parquet",
                &[],
                &[],
            )
            .unwrap();
        let DataFileLocation::Remote {
            auth: Some(auth), ..
        } = store.source(&ObjectPath::new("part.parquet")).unwrap()
        else {
            panic!("a signing store's source carries a signer");
        };
        let ring_headers = auth
            .authenticate("GET", "/private-bucket/root/part.parquet")
            .unwrap();

        assert_eq!(header(&headers, "x-amz-security-token"), "session-token");
        assert_eq!(
            header(&ring_headers, "x-amz-security-token"),
            "session-token"
        );
    }

    /// The response S3 denies a request with.
    fn access_denied() -> String {
        let body = "<?xml version=\"1.0\"?><Error><Code>AccessDenied</Code>\
                    <Message>Access Denied</Message></Error>";
        format!(
            "HTTP/1.1 403 Forbidden\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    #[test]
    fn a_denied_request_of_an_anonymous_store_says_it_was_sent_unsigned() {
        let (endpoint, request) = serve_once(access_denied());
        let store = S3Store::anonymous_with_options(
            "s3://private-bucket/root",
            "us-east-1",
            Some(endpoint),
        )
        .unwrap();

        let error = store.get(&ObjectPath::new("manifest.json")).unwrap_err();

        let message = error.to_string();
        assert!(
            message.contains("status code 403 (AccessDenied: Access Denied)"),
            "{message}"
        );
        assert!(
            message.contains("sent unsigned, as the store is opened for anonymous access"),
            "{message}"
        );
        request.join().unwrap();
    }

    #[test]
    fn a_denied_signed_request_names_the_access_key_it_was_signed_with() {
        let (endpoint, request) = serve_once(access_denied());
        let store = S3Store::with_credentials(
            "s3://private-bucket/root",
            S3Credentials {
                region: Some("us-east-1".to_string()),
                keys: S3Keys {
                    access_key: "AKIAEXAMPLE".to_string(),
                    secret_key: "secret".to_string(),
                    session_token: None,
                },
                endpoint: Some(endpoint),
            },
        )
        .unwrap();

        let error = store.get(&ObjectPath::new("manifest.json")).unwrap_err();

        let message = error.to_string();
        assert!(
            message.contains("signed with the access key `AKIAEXAMPLE`"),
            "{message}"
        );
        assert!(!message.contains("secret"), "{message}");
        request.join().unwrap();
    }

    #[test]
    fn list_response_parses_keys_and_sizes() {
        // A trimmed ListObjectsV2 response: each object carries its byte size,
        // which the remote reader needs to locate a Parquet footer.
        let xml = r#"<?xml version="1.0"?>
            <ListBucketResult>
              <Contents><Key>db/events/a.parquet</Key><Size>123</Size></Contents>
              <Contents><Key>db/events/b.parquet</Key><Size>4096</Size></Contents>
              <CommonPrefixes><Prefix>db/events/2026/</Prefix></CommonPrefixes>
              <IsTruncated>true</IsTruncated>
              <NextContinuationToken>next-page</NextContinuationToken>
            </ListBucketResult>"#;
        let parsed: ListBucketResult = quick_xml::de::from_str(xml).unwrap();
        let objects: Vec<_> = parsed.contents.iter().map(|c| (&c.key, c.size)).collect();
        assert_eq!(
            objects,
            vec![
                (&"db/events/a.parquet".to_string(), 123),
                (&"db/events/b.parquet".to_string(), 4096),
            ]
        );
        assert_eq!(parsed.common_prefixes[0].prefix, "db/events/2026/");
        assert!(parsed.is_truncated);
        assert_eq!(parsed.next_continuation_token.as_deref(), Some("next-page"));
    }
}
