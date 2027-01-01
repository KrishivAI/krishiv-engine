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
    /// the request. So does an answer without one well-formed Signature Version 4, here or in the URI,
    /// that is of the day of the request's date and covers every `x-amz-*` header sent
    /// but `x-amz-content-sha256`, which S3 does not ask to be signed.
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

/// What a well-formed signature says it covers.
struct Signature {
    /// The day of the credential's scope, `yyyyMMdd`.
    day: String,
    /// The signed headers, lower case.
    headers: Vec<String>,
}

impl Signature {
    /// The signature of the three values if they have the form Signature Version 4 gives them: the
    /// credential is `<key id>/<yyyyMMdd>/<region>/<service>/aws4_request`, the signed headers name the
    /// host, and the signature is 64 lower-case hexadecimal digits. Only the store can tell whether it
    /// is the right one.
    fn new(credential: &str, signed_headers: &str, signature: &str) -> Option<Self> {
        // From the end: a key id of another store than S3 may have a slash.
        let scope: Vec<&str> = credential.rsplitn(5, '/').collect();
        let ["aws4_request", service, region, day, key] = scope[..] else {
            return None;
        };
        let graphic = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_graphic());
        let header = |name: &String| {
            let allowed =
                |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b"-_.".contains(&b);
            !name.is_empty() && name.bytes().all(allowed)
        };
        let hex = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
        let headers: Vec<String> = signed_headers.split(';').map(str::to_owned).collect();
        let well_formed = [service, region, key].into_iter().all(graphic)
            && all_digits(day, 8)
            && headers.iter().all(header)
            && signature.len() == 64
            && signature.bytes().all(hex);
        let signature = Self {
            day: day.to_owned(),
            headers,
        };
        (well_formed && signature.covers("host")).then_some(signature)
    }

    fn covers(&self, header: &str) -> bool {
        self.headers.iter().any(|name| name == header)
    }

    /// Whether `date` has the form of an `x-amz-date` and is of the scope's day.
    fn is_of(&self, date: &str) -> bool {
        is_amz_date(date) && date.starts_with(&self.day)
    }
}

/// The signature of an `Authorization` value, if it is a well-formed Signature Version 4. A store may
/// ignore any other one and take the request as anonymous, so nothing around it is trimmed.
fn header_signature(value: &str) -> Option<Signature> {
    let fields = value.strip_prefix(ALGORITHM)?.strip_prefix(' ')?;
    let fields: Vec<_> = fields
        .split(',')
        .map(|field| field.trim_start_matches(' ').split_once('='))
        .map(|field| field.map(|(name, value)| (name.to_owned(), value.to_owned())))
        .collect::<Option<_>>()?;
    let field = |name| only(&fields, name);
    let (credential, headers) = (field("Credential")?, field("SignedHeaders")?);
    let signature = Signature::new(credential, headers, field("Signature")?)?;
    (fields.len() == 3).then_some(signature)
}

/// The signature in the parameters added to a URI, if they presign it: all six, as S3 spells them,
/// and well-formed.
fn query_signature(added: &[(String, String)]) -> Option<Signature> {
    let param = |name| only(added, name);
    let (credential, headers) = (param("X-Amz-Credential")?, param("X-Amz-SignedHeaders")?);
    let signature = Signature::new(credential, headers, param("X-Amz-Signature")?)?;
    let expires: u32 = param("X-Amz-Expires")?.parse().ok()?;
    let well_formed = param("X-Amz-Algorithm")? == ALGORITHM
        && signature.is_of(param("X-Amz-Date")?)
        && (1..=MAX_EXPIRES).contains(&expires);
    well_formed.then_some(signature)
}

/// Whether the request is signed as S3 asks, checked on the headers as they are sent: by one
/// signature, in the `Authorization` header or the parameters `added` to the URI, of the day of the
/// request's date and over every `x-amz-*` header but the payload's hash, which S3 uses signed or not.
/// A header and an added parameter of one name have one value: S3 refuses two. A store open to
/// anonymous writes could take any other request.
fn is_signed(headers: &mut http::HeaderMap, added: &[(String, String)]) -> bool {
    let presigned = query_signature(added);
    let one = |headers: &http::HeaderMap, name: &str| {
        let mut values = headers.get_all(name).iter();
        match (values.next(), values.next()) {
            (Some(value), None) => value.to_str().ok().map(str::to_owned),
            _ => None,
        }
    };
    let signature = if headers.contains_key(http::header::AUTHORIZATION) {
        // Two signatures are one too many.
        one(headers, "authorization")
            .filter(|_| presigned.is_none())
            .and_then(|value| header_signature(&value))
            .filter(|s| one(headers, DATE_HEADER).is_some_and(|date| s.is_of(&date)))
    } else {
        // The URI has its own date, and an unsigned payload is its default: the two headers every
        // request starts with go only if they are signed.
        presigned.inspect(|signature| {
            for name in [DATE_HEADER, PAYLOAD_HEADER] {
                if !signature.covers(name) {
                    headers.remove(name);
                }
            }
        })
    };
    let agrees = |(name, value): &(String, String)| {
        let sent = headers.get_all(name.to_ascii_lowercase().as_str());
        sent.iter().all(|sent| sent == value.as_str())
    };
    signature.is_some_and(|signature| {
        let mut names = headers.keys().map(http::HeaderName::as_str);
        names.all(|name| {
            !name.starts_with("x-amz-") || name == PAYLOAD_HEADER || signature.covers(name)
        })
    }) && added.iter().all(agrees)
}

/// The URI the signer answered with, if it is `original` with at most [`AUTH_PARAMS`] added (a
/// presigned form), and those parameters, decoded: the signature and the body go nowhere else, and a
/// list or delete keeps its parameters. Errors do not quote the answer: it holds a signature.
fn signed_uri(
    original: &http::Uri,
    signed: &str,
) -> std::result::Result<(http::Uri, Vec<(String, String)>), HttpError> {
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
    let added = url::form_urlencoded::parse(added.join("&").as_bytes())
        .into_owned()
        .collect();
    Ok((signed, added))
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
    let (uri, added) = signed_uri(&parts.uri, &signed.uri)?;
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
        parts.headers.remove(&name);
        for value in values {
            let mut value = http::HeaderValue::from_str(value).map_err(failed)?;
            value.set_sensitive(true);
            parts.headers.append(name.clone(), value);
        }
    }
    if !is_signed(&mut parts.headers, &added) {
        return Err(failed("the answer has no well-formed signature"));
    }
    Ok(HttpRequest::from_parts(parts, body))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn authorization(region: &str) -> String {
        let signed = SIGNED.replace("us-east-1", region);
        signed.replace("x-amz-date,", "x-amz-date;x-amz-security-token,")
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
                    (DATE_HEADER.to_owned(), header(DATE)),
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
            assert_eq!(dates, [DATE]);
        }
    }

    #[derive(Debug)]
    struct Fixed<'a>(&'a str, &'a [(&'a str, &'a str)]);

    #[async_trait]
    impl RemoteSigner for Fixed<'_> {
        async fn sign(&self, _: SignRequest) -> Result<SignedRequest> {
            Ok(SignedRequest {
                uri: self.0.to_owned(),
                headers: self
                    .1
                    .iter()
                    .map(|&(name, value)| (name.to_owned(), vec![value.to_owned()]))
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

    /// The date of both examples.
    const DATE: &str = "20130524T000000Z";

    async fn answered(signer: Fixed<'_>) -> bool {
        sent(signer).await.is_some()
    }

    /// The headers of the request `signer` signed, if its answer is taken.
    async fn sent(signer: Fixed<'_>) -> Option<http::HeaderMap> {
        let req = http::Request::builder()
            .uri("http://s3.test/b?prefix=a")
            .header("host", "s3.test")
            .body(object_store::client::HttpRequestBody::empty())
            .unwrap();
        let signed = sign(&signer, "eu-west-1", req).await.ok()?;
        Some(signed.headers().clone())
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
            let signed = [("authorization", SIGNED), (DATE_HEADER, DATE)];
            assert!(!answered(Fixed(uri, &signed)).await, "{uri}");
        }
        for header in [
            ("host", "other.test"),
            ("x-forwarded-host", "s3.test"),
            ("x-amz-acl", "public-read"),
            ("x-amz-tagging", "a=b"),
        ] {
            assert!(!answered(Fixed(PRESIGNED, &[header])).await, "{header:?}");
        }
        assert!(answered(Fixed(PRESIGNED, &[("host", "s3.test")])).await);
        let signed = [("Authorization", SIGNED), ("X-Amz-Date", DATE)];
        assert!(answered(Fixed(SAME, &signed)).await);
    }

    #[tokio::test]
    async fn an_answer_without_a_signature_is_refused() {
        for (uri, header) in [
            (SAME, None),
            (SAME, Some("")),
            (SAME, Some("s")),
            (SAME, Some("Bearer s")),
            ("http://s3.test/b?prefix=a&X-Amz-Signature=1", None),
            // Two of them, the second one well-formed or not.
            (PRESIGNED, Some(SIGNED)),
            (PRESIGNED, Some("Bearer s")),
        ] {
            let mut headers = vec![(DATE_HEADER, DATE)];
            headers.extend(header.map(|value| ("authorization", value)));
            assert!(!answered(Fixed(uri, &headers)).await, "{uri} {header:?}");
        }
        assert!(answered(Fixed(PRESIGNED, &[])).await);
    }

    /// The value is sent as it was answered, so nothing around it or in it is overlooked.
    #[tokio::test]
    async fn a_signature_among_other_characters_is_refused() {
        for space in ["\u{a0}", "\u{2003}", "\u{85}", " ", "\t"] {
            for value in [
                format!("{space}{SIGNED}"),
                format!("{SIGNED}{space}"),
                SIGNED.replace(
                    "AWS4-HMAC-SHA256 ",
                    &format!("AWS4-HMAC-SHA256{space}{space}x"),
                ),
                SIGNED.replace("AKIA", &format!("AKIA{space}")),
                SIGNED.replace("/s3/", &format!("/s3{space}/")),
            ] {
                let headers = [("authorization", value.as_str()), (DATE_HEADER, DATE)];
                assert!(!answered(Fixed(SAME, &headers)).await, "{value:?}");
            }
        }
    }

    /// S3 refuses a request with an `x-amz-*` header that is not signed.
    #[tokio::test]
    async fn a_signature_covers_the_x_amz_headers_sent() {
        for (part, other) in [(";x-amz-date", ""), (";x-amz-date", ";x-amz-dates")] {
            let value = SIGNED.replace(part, other);
            assert_ne!(value, SIGNED);
            let headers = [("authorization", value.as_str()), (DATE_HEADER, DATE)];
            assert!(!answered(Fixed(SAME, &headers)).await, "{value}");
        }
        let value = SIGNED.replace(";x-amz-content-sha256", "");
        assert_ne!(value, SIGNED);
        let signed = [("authorization", value.as_str()), (DATE_HEADER, DATE)];
        let headers = sent(Fixed(SAME, &signed)).await.unwrap();
        assert_eq!(headers[PAYLOAD_HEADER], UNSIGNED_PAYLOAD);

        let token = ("x-amz-security-token", "t");
        let mut headers = vec![("authorization", SIGNED), (DATE_HEADER, DATE), token];
        assert!(!answered(Fixed(SAME, &headers)).await);
        let value = authorization("us-east-1");
        headers[0].1 = &value;
        assert!(answered(Fixed(SAME, &headers)).await);
        assert!(!answered(Fixed(PRESIGNED, &[token])).await);
    }

    /// A presigned URI has its own date: the request's own headers go only when they are signed.
    #[tokio::test]
    async fn a_presigned_request_has_no_unsigned_header() {
        let headers = sent(Fixed(PRESIGNED, &[])).await.unwrap();
        assert!(!headers.contains_key(DATE_HEADER) && !headers.contains_key(PAYLOAD_HEADER));
        let both = PRESIGNED.replace("=host", "=host%3Bx-amz-content-sha256%3Bx-amz-date");
        let headers = sent(Fixed(&both, &[(DATE_HEADER, DATE)])).await.unwrap();
        assert_eq!(headers[DATE_HEADER], DATE);
        assert_eq!(headers[PAYLOAD_HEADER], UNSIGNED_PAYLOAD);
    }

    /// S3 refuses a header and a parameter of one name with two values.
    #[tokio::test]
    async fn a_header_and_a_parameter_with_two_values_are_refused() {
        let all = "=host%3Bx-amz-content-sha256%3Bx-amz-date%3Bx-amz-security-token";
        let all = PRESIGNED.replace("=host", all);
        let token = |value: &str| format!("{all}&X-Amz-Security-Token={value}");
        let hash = |value: &str| format!("{all}&X-Amz-Content-Sha256={value}");
        let date = (DATE_HEADER, DATE);
        let sent_token = ("x-amz-security-token", "a/b");
        for (uri, headers, accepted) in [
            (all.clone(), vec![date], true),
            // The request's own date is now, the URI's is in 2013.
            (all.clone(), vec![], false),
            (all.clone(), vec![(DATE_HEADER, "20130524T000001Z")], false),
            (token("a%2Fb"), vec![date, sent_token], true),
            (token("b"), vec![date, sent_token], false),
            (token("b"), vec![date], true),
            (hash(UNSIGNED_PAYLOAD), vec![date], true),
            (hash("0"), vec![date], false),
            // A signature in the header covers the parameters too.
            (
                format!("{SAME}&X-Amz-Date=20130524T000001Z"),
                vec![date, ("authorization", SIGNED)],
                false,
            ),
        ] {
            let taken = answered(Fixed(&uri, &headers)).await;
            assert_eq!(taken, accepted, "{uri} {headers:?}");
        }
    }

    /// Each part is needed once and in its form, in a header and in a presigned URI.
    #[test]
    fn a_signature_with_a_missing_or_malformed_part_is_none() {
        assert!(header_signature(SIGNED).is_some());
        assert!(header_signature(&SIGNED.replace(',', ", ")).is_some());
        assert!(header_signature(&SIGNED.replace("AKIA", "a/b")).is_some());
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
            assert!(header_signature(&changed).is_none(), "{changed}");
        }

        let original: http::Uri = SAME.parse().unwrap();
        let signed = |uri: &str| query_signature(&signed_uri(&original, uri).unwrap().1).is_some();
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
        for (part, other) in [
            ("86400", "604801"),
            ("86400", "-1"),
            ("86400", "1h"),
            ("Date=20130524", "Date=20130525"),
            ("%2F20130524", "%2F20130525"),
            ("AKIA", "AKIA%C2%A0"),
        ] {
            let changed = PRESIGNED.replace(part, other);
            assert_ne!(changed, PRESIGNED);
            assert!(!signed(&changed), "{changed}");
        }
    }

    /// The signature in a header is of the day of the date beside it, which the answer may replace.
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
        for (dates, accepted) in [
            (vec![DATE], true),
            (vec![], false),
            (vec![""], false),
            (vec!["20130524"], false),
            (vec!["20130524T235959Z"], true),
            (vec!["20130525T000000Z"], false),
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
