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
    /// The URI to send the request to: the request's own, at most with added `x-amz-*` query
    /// parameters. Any other answer refuses the request.
    pub uri: String,
    /// The signature headers. A header the request already carries keeps its own value, except
    /// `x-amz-date`: the signature covers the date the signer answers with. Only
    /// `authorization` and `x-amz-*` headers are added; an echoed `host` of the request and
    /// `cache-control` are dropped, and any other header refuses the request.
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

/// The URI the signer answered with, if it is `original` with at most `x-amz-*` query
/// parameters added (a presigned form): the signature and the body go nowhere else, and a
/// list or delete keeps its parameters. Errors do not quote the answer: it holds a signature.
fn signed_uri(original: &http::Uri, signed: &str) -> std::result::Result<http::Uri, HttpError> {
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
    if !added
        .iter()
        .all(|p| p.to_ascii_lowercase().starts_with("x-amz-"))
    {
        return Err(failed("the answer changes the query"));
    }
    Ok(signed)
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
    parts.uri = signed_uri(&parts.uri, &signed.uri)?;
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
        if name != http::header::AUTHORIZATION && !name.as_str().starts_with("x-amz-") {
            return Err(failed(
                "the answer has a header that does not sign the request",
            ));
        }
        parts.headers.remove(&name);
        for value in values {
            let mut value = http::HeaderValue::from_str(value).map_err(failed)?;
            value.set_sensitive(true);
            parts.headers.append(name.clone(), value);
        }
    }
    Ok(HttpRequest::from_parts(parts, body))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[derive(Debug)]
    struct Stub;

    #[async_trait]
    impl RemoteSigner for Stub {
        async fn sign(&self, request: SignRequest) -> Result<SignedRequest> {
            let header = |value: &str| vec![value.to_owned()];
            Ok(SignedRequest {
                uri: format!("{}&X-Amz-Signature=1", request.uri),
                headers: BTreeMap::from([
                    ("authorization".to_owned(), header(&request.region)),
                    (
                        "x-amz-meta-body".to_owned(),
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
                format!("http://s3.test/b?{query}&X-Amz-Signature=1")
            );
            assert_eq!(signed.headers()["authorization"], "eu-west-1");
            assert_eq!(signed.headers()["x-amz-meta-body"], body);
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
        const SAME: &str = "http://s3.test/b?prefix=a";
        for uri in [
            "http://other.test/b?prefix=a",
            "http://s3.test/c?prefix=a",
            "https://s3.test/b?prefix=a",
            "http://s3.test/b?prefix=z",
            "http://s3.test/b",
            "http://s3.test/b?prefix=a&acl",
        ] {
            assert!(!answered(Fixed(uri, None)).await, "{uri}");
        }
        for header in [("host", "other.test"), ("x-forwarded-host", "s3.test")] {
            assert!(!answered(Fixed(SAME, Some(header))).await, "{header:?}");
        }
        assert!(answered(Fixed(SAME, Some(("host", "s3.test")))).await);
    }
}
