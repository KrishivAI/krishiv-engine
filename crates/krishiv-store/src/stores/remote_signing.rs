// SPDX-License-Identifier: Apache-2.0
//! S3 requests signed by a remote service (Iceberg's REST signer): the client holds no storage key.
//! The store is built with signing off; each attempt of each request is sent to the signer first.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::SystemTime;

use async_trait::async_trait;
use object_store::ClientOptions;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
};

use crate::error::Result;

const PAYLOAD_HEADER: &str = "x-amz-content-sha256";
const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";
const DATE_HEADER: &str = "x-amz-date";
/// What the algorithm of a Signature Version 4 starts with (`AWS4-HMAC-SHA256`).
const ALGORITHM_PREFIX: &str = "AWS4-";

/// The headers a signer may add: those that authenticate a request. Any other `x-amz-*` header
/// changes what the request does (`x-amz-acl` opens the object to others).
const AUTH_HEADERS: [&str; 4] = [
    "authorization",
    DATE_HEADER,
    PAYLOAD_HEADER,
    "x-amz-security-token",
];

/// The query parameters a signer may add, lower case: those of a presigned URI.
const AUTH_PARAMS: [&str; 8] = [
    "x-amz-algorithm",
    PAYLOAD_HEADER,
    "x-amz-credential",
    DATE_HEADER,
    "x-amz-expires",
    "x-amz-security-token",
    "x-amz-signature",
    "x-amz-signedheaders",
];

/// The fields an `Authorization` header must have to sign a request.
const SIGNATURE_FIELDS: [&str; 3] = ["Credential", "SignedHeaders", "Signature"];

/// The query parameters a presigned URI must have, as S3 spells them, besides the algorithm.
const SIGNATURE_PARAMS: [&str; 5] = [
    "X-Amz-Credential",
    "X-Amz-Date",
    "X-Amz-Expires",
    "X-Amz-SignedHeaders",
    "X-Amz-Signature",
];

/// One S3 request to sign, in the shape of the Iceberg REST signer's request body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignRequest {
    /// The bucket's region.
    pub region: String,
    /// The HTTP method.
    pub method: String,
    /// The request URI.
    pub uri: String,
    /// The request headers.
    pub headers: BTreeMap<String, Vec<String>>,
    /// The body, sent only for a `DeleteObjects` request (the signer authorises each key).
    pub body: Option<String>,
}

/// The signer's answer: the URI to call and the headers to add.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignedRequest {
    /// The URI to send the request to: the request's own, at most with the query parameters of
    /// a presigned URI added. Any other answer refuses the request.
    pub uri: String,
    /// The signature headers. A header the request already carries keeps its own value, except
    /// `x-amz-date`: the signature covers the date the signer answers with. Only
    /// `authorization`, `x-amz-date`, `x-amz-content-sha256` and `x-amz-security-token` are added;
    /// an echoed `host` of the request and `cache-control` are dropped, and any other header refuses
    /// the request. So does an answer without a complete Signature Version 4, here or in the URI.
    pub headers: BTreeMap<String, Vec<String>>,
}

/// Signs S3 requests on the client's behalf.
#[async_trait]
pub trait RemoteSigner: Send + Sync + std::fmt::Debug {
    /// Signs `request`.
    ///
    /// # Errors
    /// The signer refused the request or could not be reached. The message carries no secret.
    async fn sign(&self, request: SignRequest) -> Result<SignedRequest>;
}

/// Wraps `inner` so that every request is signed by `signer`.
#[derive(Debug)]
pub(super) struct SigningConnector {
    pub(super) inner: Arc<dyn HttpConnector>,
    pub(super) signer: Arc<dyn RemoteSigner>,
    pub(super) region: String,
}

impl HttpConnector for SigningConnector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(SigningClient {
            inner: self.inner.connect(options)?,
            signer: Arc::clone(&self.signer),
            region: self.region.clone(),
        }))
    }
}

#[derive(Debug)]
struct SigningClient {
    inner: HttpClient,
    signer: Arc<dyn RemoteSigner>,
    region: String,
}

#[async_trait]
impl HttpService for SigningClient {
    async fn call(&self, req: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
        let req = sign(self.signer.as_ref(), &self.region, req).await?;
        self.inner.execute(req).await
    }
}

fn failed(message: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> HttpError {
    HttpError::new(HttpErrorKind::Unknown, std::io::Error::other(message))
}

/// `now` as an `x-amz-date` value (`yyyyMMddTHHmmssZ`).
fn amz_date(now: SystemTime) -> String {
    humantime::format_rfc3339_seconds(now)
        .to_string()
        .replace(['-', ':'], "")
}

/// The `&`-separated parameters of a URI's query.
fn query_params(uri: &http::Uri) -> Vec<&str> {
    let query = uri.query().unwrap_or_default().split('&');
    query.filter(|p| !p.is_empty()).collect()
}

/// Whether every one of `names` has a value in `fields`.
fn has_all(fields: &[(&str, &str)], names: &[&str]) -> bool {
    let has = |name: &str| fields.iter().any(|(n, v)| *n == name && !v.is_empty());
    names.iter().all(|name| has(name))
}

/// Whether an `Authorization` value is a complete Signature Version 4. A store may ignore any other
/// one and take the request as anonymous.
fn is_signature(value: &str) -> bool {
    let Some((algorithm, fields)) = value.trim().split_once(' ') else {
        return false;
    };
    let fields: Vec<_> = fields
        .split(',')
        .filter_map(|field| field.trim().split_once('='))
        .collect();
    algorithm.starts_with(ALGORITHM_PREFIX) && has_all(&fields, &SIGNATURE_FIELDS)
}

/// The URI the signer answered with, if it is `original` with at most [`AUTH_PARAMS`] added (a
/// presigned form), and whether it holds a complete signature: the signature and the body go nowhere else,
/// and a list or delete keeps its parameters. Errors do not quote the answer: it holds a signature.
fn signed_uri(
    original: &http::Uri,
    signed: &str,
) -> std::result::Result<(http::Uri, bool), HttpError> {
    let signed: http::Uri = signed.parse().map_err(failed)?;
    if signed.scheme() != original.scheme()
        || signed.authority() != original.authority()
        || signed.path() != original.path()
    {
        return Err(failed("the answer is for another host or path"));
    }
    let mut added = query_params(&signed);
    for param in query_params(original) {
        let at = added.iter().position(|p| *p == param);
        let at = at.ok_or_else(|| failed("the answer changes the query"))?;
        added.remove(at);
    }
    let added: Vec<_> = added
        .into_iter()
        .map(|param| param.split_once('=').unwrap_or((param, "")))
        .collect();
    for (name, _) in &added {
        if !AUTH_PARAMS.contains(&name.to_ascii_lowercase().as_str()) {
            return Err(failed("the answer changes the query"));
        }
    }
    let has_signature = has_all(&added, &SIGNATURE_PARAMS)
        && added
            .iter()
            .any(|(n, v)| *n == "X-Amz-Algorithm" && v.starts_with(ALGORITHM_PREFIX));
    Ok((signed, has_signature))
}

async fn sign(
    signer: &dyn RemoteSigner,
    region: &str,
    req: HttpRequest,
) -> std::result::Result<HttpRequest, HttpError> {
    let (mut parts, body) = req.into_parts();
    // With signing off the client adds neither header, and the signer signs both.
    let date = amz_date(SystemTime::now());
    for (name, value) in [
        (DATE_HEADER, date.as_str()),
        (PAYLOAD_HEADER, UNSIGNED_PAYLOAD),
    ] {
        let value = http::HeaderValue::from_str(value).map_err(failed)?;
        parts.headers.insert(name, value);
    }
    let mut headers: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (name, value) in &parts.headers {
        let value = value.to_str().map_err(failed)?;
        headers
            .entry(name.as_str().to_owned())
            .or_default()
            .push(value.to_owned());
    }
    let deletes = parts.method == http::Method::POST
        && parts.uri.query().is_some_and(|query| {
            url::form_urlencoded::parse(query.as_bytes()).any(|(key, _)| key == "delete")
        });
    let text = match body.as_bytes() {
        Some(bytes) if deletes => Some(std::str::from_utf8(bytes).map_err(failed)?.to_owned()),
        None if deletes => return Err(failed("a DeleteObjects body that cannot be read")),
        _ => None,
    };
    let signed = signer
        .sign(SignRequest {
            region: region.to_owned(),
            method: parts.method.as_str().to_owned(),
            uri: parts.uri.to_string(),
            headers,
            body: text,
        })
        .await
        .map_err(failed)?;
    let (uri, mut has_signature) = signed_uri(&parts.uri, &signed.uri)?;
    parts.uri = uri;
    for (name, values) in &signed.headers {
        let name: http::HeaderName = name.parse().map_err(failed)?;
        // The host is the request's own: an answer may only repeat it.
        if name == http::header::HOST {
            let authority = parts.uri.authority().map_or("", |a| a.as_str());
            if values.iter().all(|v| v == authority) {
                continue;
            }
            return Err(failed("the answer names another host"));
        }
        if name == http::header::CACHE_CONTROL
            || (name != DATE_HEADER && parts.headers.contains_key(&name))
        {
            continue;
        }
        // The answer may add what signs the request, nothing that changes it otherwise.
        if !AUTH_HEADERS.contains(&name.as_str()) {
            return Err(failed(
                "the answer has a header that does not sign the request",
            ));
        }
        has_signature |=
            name == http::header::AUTHORIZATION && matches!(&values[..], [v] if is_signature(v));
        parts.headers.remove(&name);
        for value in values {
            let mut value = http::HeaderValue::from_str(value).map_err(failed)?;
            value.set_sensitive(true);
            parts.headers.append(name.clone(), value);
        }
    }
    // Nothing else signs the request, and a store open to anonymous writes would take it.
    if !has_signature {
        return Err(failed("the answer has no complete signature"));
    }
    Ok(HttpRequest::from_parts(parts, body))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn authorization(region: &str) -> String {
        format!("AWS4-HMAC-SHA256 Credential=AKID/{region}, SignedHeaders=host, Signature=0")
    }

    #[derive(Debug)]
    struct Stub;

    #[async_trait]
    impl RemoteSigner for Stub {
        async fn sign(&self, request: SignRequest) -> Result<SignedRequest> {
            let header = |value: &str| vec![value.to_owned()];
            Ok(SignedRequest {
                uri: format!("{}&X-Amz-Expires=60", request.uri),
                headers: BTreeMap::from([
                    (
                        "authorization".to_owned(),
                        header(&authorization(&request.region)),
                    ),
                    (
                        "x-amz-security-token".to_owned(),
                        header(request.body.as_deref().unwrap_or("-")),
                    ),
                    (PAYLOAD_HEADER.to_owned(), header("replaced")),
                    (DATE_HEADER.to_owned(), header("20150830T123600Z")),
                ]),
            })
        }
    }

    #[test]
    fn date_is_the_compact_form() {
        let time = SystemTime::UNIX_EPOCH + Duration::from_secs(1_440_938_160);
        assert_eq!(amz_date(time), "20150830T123600Z");
    }

    #[tokio::test]
    async fn the_request_takes_the_signature_and_keeps_its_own_headers() {
        for (query, body) in [("delete", "<Delete/>"), ("uploads", "-")] {
            let req = http::Request::builder()
                .method("POST")
                .uri(format!("http://s3.test/b?{query}"))
                .body(object_store::client::HttpRequestBody::from(
                    b"<Delete/>".to_vec(),
                ))
                .unwrap();
            let signed = sign(&Stub, "eu-west-1", req).await.unwrap();
            assert_eq!(
                signed.uri().to_string(),
                format!("http://s3.test/b?{query}&X-Amz-Expires=60")
            );
            assert_eq!(
                signed.headers()["authorization"],
                authorization("eu-west-1")
            );
            assert_eq!(signed.headers()["x-amz-security-token"], body);
            assert_eq!(signed.headers()[PAYLOAD_HEADER], UNSIGNED_PAYLOAD);
            let dates: Vec<_> = signed.headers().get_all(DATE_HEADER).iter().collect();
            assert_eq!(dates, ["20150830T123600Z"]);
        }
    }

    #[derive(Debug)]
    struct Fixed(&'static str, Option<(&'static str, &'static str)>);

    #[async_trait]
    impl RemoteSigner for Fixed {
        async fn sign(&self, _: SignRequest) -> Result<SignedRequest> {
            Ok(SignedRequest {
                uri: self.0.to_owned(),
                headers: self
                    .1
                    .into_iter()
                    .map(|(name, value)| (name.to_owned(), vec![value.to_owned()]))
                    .collect(),
            })
        }
    }

    const SAME: &str = "http://s3.test/b?prefix=a";
    const PRESIGNED: &str = "http://s3.test/b?prefix=a&X-Amz-Algorithm=AWS4-HMAC-SHA256\
        &X-Amz-Credential=AKID&X-Amz-Date=20150830T123600Z&X-Amz-Expires=60\
        &X-Amz-SignedHeaders=host&X-Amz-Signature=1";
    const SIGNED: &str = "AWS4-HMAC-SHA256 Credential=AKID/x, SignedHeaders=host, Signature=0";

    async fn answered(signer: Fixed) -> bool {
        let req = http::Request::builder()
            .uri("http://s3.test/b?prefix=a")
            .header("host", "s3.test")
            .body(object_store::client::HttpRequestBody::empty())
            .unwrap();
        sign(&signer, "eu-west-1", req).await.is_ok()
    }

    #[tokio::test]
    async fn an_answer_that_changes_more_than_the_signature_is_refused() {
        for uri in [
            "http://other.test/b?prefix=a",
            "http://s3.test/c?prefix=a",
            "https://s3.test/b?prefix=a",
            "http://s3.test/b?prefix=z",
            "http://s3.test/b",
            "http://s3.test/b?prefix=a&acl",
            "http://s3.test/b?prefix=a&X-Amz-Signature=1&x-amz-acl=public-read",
            "http://s3.test/b?prefix=a&X-Amz-Signature=1&X-Amz-%41cl=public-read",
        ] {
            let signed = Some(("authorization", SIGNED));
            assert!(!answered(Fixed(uri, signed)).await, "{uri}");
        }
        for header in [
            ("host", "other.test"),
            ("x-forwarded-host", "s3.test"),
            ("x-amz-acl", "public-read"),
            ("x-amz-tagging", "a=b"),
        ] {
            assert!(
                !answered(Fixed(PRESIGNED, Some(header))).await,
                "{header:?}"
            );
        }
        assert!(answered(Fixed(PRESIGNED, Some(("host", "s3.test")))).await);
        assert!(answered(Fixed(SAME, Some(("Authorization", SIGNED)))).await);
    }

    #[tokio::test]
    async fn an_answer_without_a_signature_is_refused() {
        for (uri, header) in [
            (SAME, None),
            (SAME, Some(("authorization", ""))),
            (SAME, Some(("authorization", "s"))),
            (SAME, Some(("authorization", "Bearer s"))),
            (SAME, Some((DATE_HEADER, "20150830T123600Z"))),
            ("http://s3.test/b?prefix=a&X-Amz-Signature=1", None),
        ] {
            assert!(!answered(Fixed(uri, header)).await, "{uri} {header:?}");
        }
        assert!(answered(Fixed(PRESIGNED, None)).await);
    }

    /// Each part is needed, in a header and in a presigned URI.
    #[test]
    fn a_signature_without_one_of_its_parts_is_none() {
        assert!(is_signature(SIGNED));
        assert!(is_signature(&SIGNED.replace(", ", ",")));
        for part in [
            "AWS4-HMAC-SHA256 ",
            "AKID/x",
            "SignedHeaders=host,",
            "Signature=0",
        ] {
            assert!(!is_signature(&SIGNED.replace(part, "")), "{part}");
        }
        let original: http::Uri = SAME.parse().unwrap();
        let signed = |uri: &str| signed_uri(&original, uri).unwrap().1;
        assert!(signed(PRESIGNED));
        let (_, added) = PRESIGNED.split_once("prefix=a&").unwrap();
        for param in added.split('&') {
            let (name, _) = param.split_once('=').unwrap();
            let without = PRESIGNED.replace(&format!("&{param}"), "");
            assert!(!signed(&without), "{without}");
            let empty = PRESIGNED.replace(param, &format!("{name}="));
            assert!(!signed(&empty), "{empty}");
        }
    }
}
