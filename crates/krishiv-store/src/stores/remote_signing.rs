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
/// The one algorithm of Signature Version 4. `AWS4-ECDSA-P256-SHA256` needs `x-amz-region-set`, which
/// a signer may not add.
const ALGORITHM: &str = "AWS4-HMAC-SHA256";
/// The longest a presigned URI may be valid, in seconds (S3: seven days).
const MAX_EXPIRES: u32 = 604_800;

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
    /// the request. So does an answer without a well-formed Signature Version 4, here or in the URI.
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

/// The value of the field `name`, if it is there exactly once.
fn only<'a>(fields: &'a [(String, String)], name: &str) -> Option<&'a str> {
    let mut values = fields.iter().filter(|(n, _)| n == name);
    match (values.next(), values.next()) {
        (Some((_, value)), None) => Some(value),
        _ => None,
    }
}

fn all_digits(text: &str, len: usize) -> bool {
    text.len() == len && text.bytes().all(|b| b.is_ascii_digit())
}

/// Whether `text` has the form `yyyyMMddTHHmmssZ`.
fn is_amz_date(text: &str) -> bool {
    let parts = text.strip_suffix('Z').and_then(|t| t.split_once('T'));
    parts.is_some_and(|(day, time)| all_digits(day, 8) && all_digits(time, 6))
}

/// Whether the three values have the form Signature Version 4 gives them: the credential is
/// `<key id>/<yyyyMMdd>/<region>/<service>/aws4_request`, the signed headers name the host, and the
/// signature is 64 lower-case hexadecimal digits. Only the store can tell whether it is the right one.
fn well_formed(credential: &str, signed_headers: &str, signature: &str) -> bool {
    // From the end: a key id of another store than S3 may have a slash.
    let scope: Vec<&str> = credential.rsplitn(5, '/').collect();
    let credential = matches!(scope[..], ["aws4_request", service, region, day, key]
        if !service.is_empty() && !region.is_empty() && all_digits(day, 8) && !key.is_empty());
    let header = |name: &str| {
        let allowed = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b"-_.".contains(&b);
        !name.is_empty() && name.bytes().all(allowed)
    };
    let hex = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
    credential
        && signed_headers.split(';').all(header)
        && signed_headers.split(';').any(|name| name == "host")
        && signature.len() == 64
        && signature.bytes().all(hex)
}

/// Whether an `Authorization` value is a well-formed Signature Version 4. A store may ignore any
/// other one and take the request as anonymous.
fn is_signature(value: &str) -> bool {
    let Some((ALGORITHM, fields)) = value.trim().split_once(' ') else {
        return false;
    };
    let fields: Option<Vec<_>> = fields
        .split(',')
        .map(|field| field.trim().split_once('='))
        .map(|field| field.map(|(name, value)| (name.to_owned(), value.to_owned())))
        .collect();
    let fields = fields.unwrap_or_default();
    let field = |name| only(&fields, name);
    matches!(
        (field("Credential"), field("SignedHeaders"), field("Signature")),
        (Some(c), Some(h), Some(s)) if fields.len() == 3 && well_formed(c, h, s)
    )
}

/// Whether the parameters added to a URI presign it: all six, as S3 spells them, and well-formed.
fn is_presigned(added: &[&str]) -> bool {
    let added: Vec<_> = url::form_urlencoded::parse(added.join("&").as_bytes())
        .into_owned()
        .collect();
    let param = |name| only(&added, name);
    let expires = param("X-Amz-Expires").and_then(|e| e.parse::<u32>().ok());
    param("X-Amz-Algorithm") == Some(ALGORITHM)
        && param("X-Amz-Date").is_some_and(is_amz_date)
        && expires.is_some_and(|e| (1..=MAX_EXPIRES).contains(&e))
        && matches!(
            (param("X-Amz-Credential"), param("X-Amz-SignedHeaders"), param("X-Amz-Signature")),
            (Some(c), Some(h), Some(s)) if well_formed(c, h, s)
        )
}

/// The URI the signer answered with, if it is `original` with at most [`AUTH_PARAMS`] added (a
/// presigned form), and whether that form is a well-formed signature: the signature and
/// the body go nowhere else, and a list or delete keeps its parameters. Errors do not quote the answer: it holds a signature.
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
    for param in &added {
        let name = param.split_once('=').map_or(*param, |(name, _)| name);
        if !AUTH_PARAMS.contains(&name.to_ascii_lowercase().as_str()) {
            return Err(failed("the answer changes the query"));
        }
    }
    let presigned = is_presigned(&added);
    Ok((signed, presigned))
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
    let (uri, presigned) = signed_uri(&parts.uri, &signed.uri)?;
    let mut authorized = false;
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
        if name == http::header::AUTHORIZATION {
            authorized = matches!(&values[..], [value] if is_signature(value));
        }
        parts.headers.remove(&name);
        for value in values {
            let mut value = http::HeaderValue::from_str(value).map_err(failed)?;
            value.set_sensitive(true);
            parts.headers.append(name.clone(), value);
        }
    }
    // Nothing else signs the request, and a store open to anonymous writes would take it.
    // The signature in the header covers the date beside it.
    let mut dates = parts.headers.get_all(DATE_HEADER).iter();
    let dated = match (dates.next(), dates.next()) {
        (Some(date), None) => date.to_str().is_ok_and(is_amz_date),
        _ => false,
    };
    if !presigned && !(authorized && dated) {
        return Err(failed("the answer has no well-formed signature"));
    }
    Ok(HttpRequest::from_parts(parts, body))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn authorization(region: &str) -> String {
        SIGNED.replace("us-east-1", region)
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
    /// The examples of S3's documentation of Signature Version 4, in a header and in a query.
    const SIGNED: &str = "AWS4-HMAC-SHA256 \
        Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request,\
        SignedHeaders=host;range;x-amz-content-sha256;x-amz-date,\
        Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41";
    const PRESIGNED: &str = "http://s3.test/b?prefix=a&X-Amz-Algorithm=AWS4-HMAC-SHA256\
        &X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request\
        &X-Amz-Date=20130524T000000Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host\
        &X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404";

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

    /// Each part is needed once and in its form, in a header and in a presigned URI.
    #[test]
    fn a_signature_with_a_missing_or_malformed_part_is_none() {
        assert!(is_signature(SIGNED));
        assert!(is_signature(&SIGNED.replace(',', ", ")));
        assert!(is_signature(&SIGNED.replace("AKIA", "a/b")));
        for (part, other) in [
            ("AWS4-HMAC-SHA256 ", ""),
            ("AWS4-HMAC-SHA256", "AWS4-ECDSA-P256-SHA256"),
            ("AWS4-HMAC-SHA256", "AWS4-OTHER"),
            ("Credential=", "Credentials="),
            ("AKIAIOSFODNN7EXAMPLE/", ""),
            ("AKIAIOSFODNN7EXAMPLE", ""),
            ("20130524", "2013052"),
            ("20130524", "2013-5-4"),
            ("us-east-1", ""),
            ("/s3/", "//"),
            ("aws4_request", "aws4"),
            ("host;", ""),
            ("host;range", "host;;range"),
            ("host;range", "host;Range"),
            ("SignedHeaders=", "Signed="),
            ("Signature=f", "Signature="),
            ("Signature=f", "Signature=F"),
            ("Signature=f", "Signature=g"),
            ("Signature=f", "Signature=ff"),
            ("Signature=", "Signature=0,Signature="),
            ("Signature=", "Other=0,Signature="),
        ] {
            let changed = SIGNED.replace(part, other);
            assert_ne!(changed, SIGNED);
            assert!(!is_signature(&changed), "{changed}");
        }

        let original: http::Uri = SAME.parse().unwrap();
        let signed = |uri: &str| signed_uri(&original, uri).unwrap().1;
        assert!(signed(PRESIGNED));
        assert!(signed(&PRESIGNED.replace("%2F", "/")));
        assert!(signed(&PRESIGNED.replace("=host", "=host%3Brange")));
        let (_, added) = PRESIGNED.split_once("prefix=a&").unwrap();
        for param in added.split('&') {
            let (name, _) = param.split_once('=').unwrap();
            for other in [
                String::new(),
                format!("&{name}="),
                format!("&{name}=0"),
                format!("&{param}&{param}"),
                format!("&{}", param.replace("X-Amz", "x-amz")),
            ] {
                let changed = PRESIGNED.replace(&format!("&{param}"), &other);
                assert!(!signed(&changed), "{changed}");
            }
        }
        for expires in ["604801", "-1", "1h"] {
            let changed = PRESIGNED.replace("86400", expires);
            assert!(!signed(&changed), "{changed}");
        }
    }

    /// The signature in a header covers the date beside it, which the answer may replace.
    #[tokio::test]
    async fn a_signed_answer_without_one_date_is_refused() {
        #[derive(Debug)]
        struct Dated(Vec<&'static str>);
        #[async_trait]
        impl RemoteSigner for Dated {
            async fn sign(&self, request: SignRequest) -> Result<SignedRequest> {
                let dates = self.0.iter().map(|&d| d.to_owned()).collect();
                let headers = [
                    ("authorization".to_owned(), vec![SIGNED.to_owned()]),
                    (DATE_HEADER.to_owned(), dates),
                ];
                Ok(SignedRequest {
                    uri: request.uri,
                    headers: headers.into(),
                })
            }
        }
        const DATE: &str = "20130524T000000Z";
        for (dates, accepted) in [
            (vec![DATE], true),
            (vec![], false),
            (vec![""], false),
            (vec!["20130524"], false),
            (vec![DATE, DATE], false),
        ] {
            let req = http::Request::builder()
                .method("PUT")
                .uri(SAME)
                .body(object_store::client::HttpRequestBody::empty())
                .unwrap();
            let signer = Dated(dates);
            let answer = sign(&signer, "us-east-1", req).await;
            assert_eq!(answer.is_ok(), accepted, "{signer:?}");
        }
    }
}
