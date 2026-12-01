//! The Iceberg REST catalogs AWS serves: Amazon S3 Tables' endpoint (service
//! `s3tables`) and AWS Glue's (service `glue`). Such a catalog authenticates
//! its callers the way AWS services do: every request carries an AWS
//! Signature Version 4 made with the caller's AWS keys, for the service and
//! region the catalog is. This module holds what reaching one takes:
//!
//! - telling such a catalog by its host ([`AwsSigningScope::of_catalog`],
//!   [`IcebergCatalogAuth::detect_aws_signing`]), so nothing about the
//!   signature is configured;
//! - signing its requests ([`SigV4Signer`]);
//! - the HTTP client they go out on ([`build_signed_request_client`]), which
//!   speaks https alone and follows no redirect.
//!
//! Each request is signed as it is sent, with the keys held at that moment:
//! the keys an S3 secret carries, or the keys of the identity the process
//! runs as, which its credential chain keeps current in the background.
//! Signing never asks a source for keys, so it never waits on one. Such a
//! catalog takes no unsigned request, so holding no keys is an error, both
//! when the signer is opened and when a request is signed
//! ([`require_current_keys`]).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::SystemTime;

use async_trait::async_trait;
use aws_sigv4::http_request::{SignableBody, SignableRequest, SigningSettings, sign};
use aws_sigv4::sign::v4;
use iceberg::ErrorKind;
use iceberg_catalog_rest::{AuthManager, AuthSession, HttpClient, HttpRequest};
use object_storage::{S3Auth, S3Keys, S3SigningKeys, StoreError};
use reqwest::header::{HeaderName, HeaderValue};
use reqwest::redirect::Policy;
use reqwest::{Client, Url};

use crate::{Error, IcebergCatalogAuth, Result};

/// What an AWS signature is scoped to: the service a request is for and the
/// region it is served in, as the host of a catalog AWS serves names them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AwsSigningScope {
    /// The service's signing name, such as `s3tables`.
    service: &'static str,
    region: String,
}

/// The services whose Iceberg REST endpoint is a catalog: the first label of
/// the endpoint's host is the name requests to it are signed for.
const CATALOG_SERVICES: [&str; 2] = ["s3tables", "glue"];

/// What an AWS endpoint's host ends with, after the service and the region:
/// the standard partition, its dual-stack endpoints, and the China partition.
const AWS_ENDPOINT_SUFFIXES: [&str; 3] = ["amazonaws.com", "api.aws", "amazonaws.com.cn"];

impl AwsSigningScope {
    /// The scope the requests to the catalog at `uri` are signed within, when
    /// AWS serves it: its host is `<service>.<region>.<suffix>`, the service
    /// one of [`CATALOG_SERVICES`], spelled `<service>-fips` at a FIPS
    /// endpoint, and the suffix one of [`AWS_ENDPOINT_SUFFIXES`]. `None` for
    /// any other catalog, which takes no AWS signature.
    fn of_catalog(uri: &str) -> Option<Self> {
        let uri = Url::parse(uri).ok()?;
        let (endpoint, after_endpoint) = uri.host_str()?.split_once('.')?;
        let (region, suffix) = after_endpoint.split_once('.')?;
        let named = endpoint.strip_suffix("-fips").unwrap_or(endpoint);
        let service = CATALOG_SERVICES
            .into_iter()
            .find(|service| *service == named)?;
        (!region.is_empty() && AWS_ENDPOINT_SUFFIXES.contains(&suffix)).then(|| Self {
            service,
            region: region.to_string(),
        })
    }
}

impl IcebergCatalogAuth {
    /// The AWS signatures the catalog at `uri` takes, made with the keys
    /// `auth` gives, when AWS serves it (Amazon S3 Tables, AWS Glue): its
    /// host names the service and region they are scoped to. `None` for any
    /// other catalog.
    pub fn detect_aws_signing(uri: &str, auth: S3Auth) -> Option<Self> {
        let scope = AwsSigningScope::of_catalog(uri)?;
        Some(Self::SigV4 { scope, auth })
    }
}

/// The HTTP client the requests to the catalog at `uri` go out on when it
/// takes AWS signatures, the configuration handshake's included. It speaks
/// https alone, since a signed request carries its session token in a header,
/// and follows no redirect, which would carry that token to another host or
/// send a signature made for one URL to another. Otherwise it is reqwest's
/// default client, the one the catalog builds when handed none. An error for
/// a `uri` that is not https.
pub(crate) fn build_signed_request_client(uri: &str) -> Result<Client> {
    if !Url::parse(uri).is_ok_and(|uri| uri.scheme() == "https") {
        return Err(Error::InsecureAwsCatalog {
            uri: uri.to_string(),
        });
    }
    let client = Client::builder()
        .https_only(true)
        .redirect(Policy::none())
        .build()
        .map_err(|error| {
            iceberg::Error::new(ErrorKind::Unexpected, "building the catalog's HTTP client")
                .with_source(error)
        })
        .map_err(Box::new)?;
    Ok(client)
}

/// Signs every request to the catalog within one scope. The same signer
/// serves the client's configuration handshake and the catalog's requests
/// after it.
#[derive(Clone, Debug)]
pub(crate) struct SigV4Signer {
    scope: AwsSigningScope,
    keys: S3SigningKeys,
}

impl SigV4Signer {
    /// The signer of the requests to the catalog at `uri` within `scope`,
    /// holding the keys `auth` gives. An error when it holds none.
    pub(crate) fn open(uri: &str, scope: &AwsSigningScope, auth: &S3Auth) -> Result<Self> {
        let unsignable = |reason: String| Error::UnsignableAwsCatalog {
            uri: uri.to_string(),
            reason,
        };
        let keys = S3SigningKeys::open(auth.clone())
            .map_err(|error| unsignable(error.to_string()))?
            .ok_or_else(|| {
                unsignable("the S3 secret that covers it sends requests unsigned".to_string())
            })?;
        require_current_keys(&keys).map_err(|error| unsignable(error.to_string()))?;
        Ok(Self {
            scope: scope.clone(),
            keys,
        })
    }

    /// Add to `request` the headers that sign it as sent at `time`:
    /// `Authorization`, `x-amz-date` and, for a session's keys,
    /// `x-amz-security-token`. The signature covers the method, the URL, the
    /// host and the body.
    fn sign_request(&self, request: &mut HttpRequest, time: SystemTime) -> iceberg::Result<()> {
        let keys = require_current_keys(&self.keys).map_err(|error| {
            iceberg::Error::new(
                ErrorKind::Unexpected,
                "the catalog's requests are signed with AWS keys, and none are held",
            )
            .with_source(error)
        })?;
        let identity = keys.credentials().into();
        let unsignable = |step: &str, error: &dyn std::error::Error| {
            iceberg::Error::new(
                ErrorKind::Unexpected,
                format!("signing a catalog request ({step}): {error}"),
            )
        };
        let params = v4::SigningParams::builder()
            .identity(&identity)
            .region(&self.scope.region)
            .name(self.scope.service)
            .time(time)
            .settings(SigningSettings::default())
            .build()
            .map_err(|error| unsignable("parameters", &error))?;
        let Some(body) = request.body().as_bytes() else {
            return Err(iceberg::Error::new(
                ErrorKind::FeatureUnsupported,
                "a catalog request with a streaming body cannot be signed",
            ));
        };
        // The signer takes the host from the URL. No other header is signed:
        // the HTTP client adds its own after this, and a signature over a
        // header that then changed would be refused.
        let signable = SignableRequest::new(
            request.method().as_str(),
            request.url_str(),
            std::iter::empty(),
            SignableBody::Bytes(body),
        )
        .map_err(|error| unsignable("request", &error))?;
        let (instructions, _signature) = sign(signable, &params.into())
            .map_err(|error| unsignable("signature", &error))?
            .into_parts();

        for (name, value) in instructions.headers() {
            let name = HeaderName::from_bytes(name.as_bytes())
                .map_err(|error| unsignable("header name", &error))?;
            let mut value =
                HeaderValue::from_str(value).map_err(|error| unsignable("header value", &error))?;
            value.set_sensitive(true);
            request.headers_mut().insert(name, value);
        }
        Ok(())
    }
}

/// The keys `keys` holds now. A catalog AWS serves takes no unsigned request,
/// so holding none is an error, which says where keys were looked for.
fn require_current_keys(keys: &S3SigningKeys) -> object_storage::Result<Arc<S3Keys>> {
    keys.current()?
        .ok_or_else(|| StoreError::Config(keys.explain_missing_keys()))
}

#[async_trait]
impl AuthManager for SigV4Signer {
    async fn init_session(
        &self,
        _client: &HttpClient,
        _props: &HashMap<String, String>,
    ) -> iceberg::Result<Box<dyn AuthSession>> {
        Ok(Box::new(self.clone()))
    }

    async fn catalog_session(
        &self,
        _client: &HttpClient,
        _props: &HashMap<String, String>,
    ) -> iceberg::Result<Arc<dyn AuthSession>> {
        Ok(Arc::new(self.clone()))
    }
}

#[async_trait]
impl AuthSession for SigV4Signer {
    async fn authenticate(&self, request: &mut HttpRequest) -> iceberg::Result<()> {
        self.sign_request(request, SystemTime::now())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use reqwest::{Method, Request};

    use super::*;

    /// A signer for the `service` service in us-east-1, holding the example
    /// keys of the AWS signature test suite.
    fn build_signer(service: &'static str, session_token: Option<&str>) -> SigV4Signer {
        let keys = S3Keys {
            access_key: "AKIDEXAMPLE".to_string(),
            secret_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".to_string(),
            session_token: session_token.map(str::to_string),
        };
        let scope = AwsSigningScope {
            service,
            region: "us-east-1".to_string(),
        };
        SigV4Signer::open(
            "https://example.amazonaws.com/",
            &scope,
            &S3Auth::Keys(keys),
        )
        .unwrap()
    }

    fn scope(service: &'static str, region: &str) -> Option<AwsSigningScope> {
        Some(AwsSigningScope {
            service,
            region: region.to_string(),
        })
    }

    #[test]
    fn an_s3_tables_or_glue_endpoint_names_its_service_and_region() {
        let s3_tables =
            AwsSigningScope::of_catalog("https://s3tables.us-east-1.amazonaws.com/iceberg");
        let glue = AwsSigningScope::of_catalog("https://glue.eu-west-3.amazonaws.com/iceberg");

        assert_eq!(s3_tables, scope("s3tables", "us-east-1"));
        assert_eq!(glue, scope("glue", "eu-west-3"));
    }

    #[test]
    fn a_fips_dual_stack_or_china_endpoint_is_signed_for_the_same_service() {
        let fips = AwsSigningScope::of_catalog("https://glue-fips.us-west-2.amazonaws.com/iceberg");
        let dual_stack = AwsSigningScope::of_catalog("https://s3tables.us-east-2.api.aws/iceberg");
        let china =
            AwsSigningScope::of_catalog("https://s3tables.cn-north-1.amazonaws.com.cn/iceberg");

        assert_eq!(fips, scope("glue", "us-west-2"));
        assert_eq!(dual_stack, scope("s3tables", "us-east-2"));
        assert_eq!(china, scope("s3tables", "cn-north-1"));
    }

    #[test]
    fn a_catalog_aws_does_not_serve_takes_no_signature() {
        let elsewhere = AwsSigningScope::of_catalog("https://catalog.example.com/api");
        let local = AwsSigningScope::of_catalog("http://localhost:8181");
        let another_service =
            AwsSigningScope::of_catalog("https://lake.s3.us-east-1.amazonaws.com/iceberg");
        let look_alike =
            AwsSigningScope::of_catalog("https://s3tables.us-east-1.amazonaws.com.example.org");

        assert_eq!(elsewhere, None);
        assert_eq!(local, None);
        assert_eq!(another_service, None);
        assert_eq!(look_alike, None);
    }

    /// 2015-08-30T12:36:00Z, the moment the AWS signature test suite signs at.
    fn suite_time() -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(1_440_938_160)
    }

    fn read_header<'a>(request: &'a HttpRequest, name: &str) -> &'a str {
        request.headers()[name].to_str().unwrap()
    }

    #[test]
    fn a_request_is_signed_as_the_aws_signature_test_suite_signs_it() {
        let signer = build_signer("service", None);
        let url = Url::parse("https://example.amazonaws.com/").unwrap();
        let mut request = HttpRequest::new(Request::new(Method::GET, url));

        signer.sign_request(&mut request, suite_time()).unwrap();

        assert_eq!(read_header(&request, "x-amz-date"), "20150830T123600Z");
        assert_eq!(
            read_header(&request, "authorization"),
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, \
             SignedHeaders=host;x-amz-date, \
             Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"
        );
    }

    #[test]
    fn a_signature_is_scoped_to_the_catalogs_service_and_covers_the_body() {
        let signer = build_signer("s3tables", None);
        let url =
            "https://s3tables.us-east-1.amazonaws.com/iceberg/v1/arn%3Aaws%3As3tables/namespaces";
        let build_request = |body: &'static str| {
            let mut request = Request::new(Method::POST, Url::parse(url).unwrap());
            *request.body_mut() = Some(body.into());
            HttpRequest::new(request)
        };
        let mut request = build_request(r#"{"namespace":["a"]}"#);
        let mut request_with_another_body = build_request(r#"{"namespace":["b"]}"#);

        signer.sign_request(&mut request, suite_time()).unwrap();
        signer
            .sign_request(&mut request_with_another_body, suite_time())
            .unwrap();

        let authorization = read_header(&request, "authorization");
        assert!(authorization.contains("/us-east-1/s3tables/aws4_request"));
        assert_ne!(
            authorization,
            read_header(&request_with_another_body, "authorization")
        );
    }

    #[test]
    fn a_sessions_keys_send_their_token_with_the_signature() {
        let signer = build_signer("glue", Some("session-token"));
        let url = Url::parse("https://glue.us-east-1.amazonaws.com/iceberg/v1/config").unwrap();
        let mut request = HttpRequest::new(Request::new(Method::GET, url));

        signer.sign_request(&mut request, suite_time()).unwrap();

        assert_eq!(
            read_header(&request, "x-amz-security-token"),
            "session-token"
        );
        assert!(read_header(&request, "authorization").contains("x-amz-security-token"));
    }
}
