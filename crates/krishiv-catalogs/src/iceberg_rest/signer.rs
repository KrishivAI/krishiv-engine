// SPDX-License-Identifier: Apache-2.0
//! S3 request signing by the catalog (`s3.remote-signing-enabled`): each storage request is sent to
//! the signer, which answers with the URI and headers to use. Only a `GET` or `HEAD` may reuse an
//! answer: each request that changes the storage, and each attempt of one, has its own signature.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use krishiv_common::secret::SecretString;
use krishiv_store::{RemoteSigner, SignRequest, SignedRequest};
use url::Url;

use super::client::RestClient;
use super::delegated::RestCaller;
use super::error::RestError;
use super::types::RemoteSigningConfig;

/// How long an answer marked `Cache-Control: private` is reused.
const CACHE_TTL: Duration = Duration::from_secs(30);
/// The most answers held.
const CACHE_ENTRIES: usize = 100;

/// The header that dates a signature; it differs between otherwise equal requests.
const DATE_HEADER: &str = "x-amz-date";

/// Headers this client sets on a signing request, lower case: a signing configuration that names one
/// is refused, as it could be sent neither unchanged nor safely.
const OWN_HEADERS: [&str; 11] = [
    "accept",
    "accept-encoding",
    "authorization",
    "connection",
    "content-length",
    "content-type",
    "host",
    "transfer-encoding",
    "x-iceberg-access-delegation",
    super::client::ACT_AS_USER,
    super::client::PIPELINE_RUN,
];

/// Those it sets besides when it signs its requests to the catalog (SigV4).
const SIGV4_HEADERS: [&str; 2] = [DATE_HEADER, "x-amz-security-token"];

/// Method, region, URI and headers (without the date) of a signed request.
type CacheKey = (String, String, String, BTreeMap<String, Vec<String>>);

struct Answer {
    uri: String,
    headers: BTreeMap<String, Vec<String>>,
}

impl Answer {
    /// Reads `{"uri": .., "headers": {name: [value, ..]}}`.
    fn parse(body: &[u8]) -> Option<Self> {
        let json: serde_json::Value = serde_json::from_slice(body).ok()?;
        let text = |v: &serde_json::Value| v.as_str().map(str::to_owned);
        let mut headers = BTreeMap::new();
        for (name, values) in json.get("headers")?.as_object()? {
            let values = values.as_array()?.iter().map(text);
            headers.insert(name.clone(), values.collect::<Option<Vec<_>>>()?);
        }
        Some(Self {
            uri: text(json.get("uri")?)?,
            headers,
        })
    }
}

/// What a `loadTable` answer says about its signer.
#[derive(Debug, Clone, Default)]
pub(crate) struct SignerKeys {
    /// `signer.uri`, else `s3.signer.uri`.
    pub(crate) uri: Option<String>,
    /// `signer.endpoint`, else `s3.signer.endpoint`.
    pub(crate) endpoint: Option<String>,
    /// `remote-signing-config`.
    pub(crate) config: RemoteSigningConfig,
}

impl SignerKeys {
    /// The configured headers, a header's values joined as Iceberg Java sends them, for a client that
    /// signs its own requests (`sigv4`) or not.
    fn headers(&self, sigv4: bool) -> Result<Vec<(String, SecretString)>, RestError> {
        let mut out = Vec::with_capacity(self.config.headers.len());
        for (name, values) in &self.config.headers {
            let lower = name.to_ascii_lowercase();
            if OWN_HEADERS.contains(&lower.as_str())
                || (sigv4 && SIGV4_HEADERS.contains(&lower.as_str()))
            {
                return Err(RestError::Protocol(
                    "the signing configuration names a header of the client's own".to_owned(),
                ));
            }
            let values: Vec<&str> = values.iter().map(SecretString::expose_secret).collect();
            out.push((name.clone(), SecretString::from(values.join(", "))));
        }
        Ok(out)
    }
}

/// Signs the storage requests of one table as one caller.
pub(crate) struct RestSigner {
    inner: Arc<Inner>,
}

struct Inner {
    client: Arc<RestClient>,
    caller: RestCaller,
    relation: String,
    namespace: Vec<String>,
    table: String,
    /// The signer the table names; `None` for the server's own route.
    url: Option<Url>,
    /// The configured headers and properties of every signing request.
    headers: Vec<(String, SecretString)>,
    properties: BTreeMap<String, SecretString>,
    /// The table's own token (`config.token`), the bearer until the signer refuses it.
    table_token: Mutex<Option<SecretString>>,
    cache: Mutex<HashMap<CacheKey, (Instant, Answer)>>,
}

impl fmt::Debug for RestSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestSigner")
            .field("relation", &self.inner.relation)
            .finish_non_exhaustive()
    }
}

impl RestSigner {
    /// A signer for `relation` (`table` in `namespace`), as `keys` say, with the table's own token
    /// when the catalog sent one.
    pub(crate) fn new(
        client: Arc<RestClient>,
        caller: RestCaller,
        relation: String,
        (namespace, table): (&[String], &str),
        keys: &SignerKeys,
        table_token: Option<SecretString>,
    ) -> krishiv_store::Result<Self> {
        let named = keys.uri.is_some() || keys.endpoint.is_some();
        let url = named
            .then(|| client.signer_url(keys.uri.as_deref(), keys.endpoint.as_deref()))
            .transpose();
        let (url, headers) = url
            .and_then(|url| Ok((url, keys.headers(client.signs_requests())?)))
            .map_err(|e| client.signing_error(e, &relation))?;
        Ok(Self {
            inner: Arc::new(Inner {
                client,
                caller,
                relation,
                namespace: namespace.to_vec(),
                table: table.to_owned(),
                url,
                headers,
                properties: keys.config.properties.clone(),
                table_token: Mutex::new(table_token),
                cache: Mutex::default(),
            }),
        })
    }
}

impl Inner {
    fn sign_blocking(&self, request: &SignRequest) -> Result<SignedRequest, RestError> {
        // A request that changes something is never sent with a signature made for another one.
        let reads = matches!(request.method.as_str(), "GET" | "HEAD") && request.body.is_none();
        let key = reads.then(|| {
            let mut headers = request.headers.clone();
            headers.remove(DATE_HEADER);
            (
                request.method.clone(),
                request.region.clone(),
                request.uri.clone(),
                headers,
            )
        });
        if let Some(key) = &key {
            let cache = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some((at, held)) = cache.get(key)
                && at.elapsed() < CACHE_TTL
            {
                return Ok(SignedRequest {
                    uri: held.uri.clone(),
                    headers: held.headers.clone(),
                });
            }
        }
        let mut json = serde_json::json!({
            "region": request.region,
            "method": request.method,
            "uri": request.uri,
            "headers": request.headers,
            "provider": "s3",
        });
        if let Some(object) = json.as_object_mut() {
            if let Some(body) = &request.body {
                object.insert("body".to_owned(), body.clone().into());
            }
            if !self.properties.is_empty() {
                let properties = self.properties.iter();
                let properties = properties.map(|(k, v)| (k.clone(), v.expose_secret().into()));
                object.insert(
                    "properties".to_owned(),
                    serde_json::Value::Object(properties.collect()),
                );
            }
        }
        let url = match &self.url {
            Some(url) => url.clone(),
            None => self
                .client
                .table_signer_url(&self.caller, &self.namespace, &self.table)?,
        };
        let held = self
            .table_token
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let mut table_token = held.as_ref();
        let (body, private) = self.client.sign_storage(
            &self.caller,
            &mut table_token,
            &url,
            &self.headers,
            json.to_string().as_bytes(),
        )?;
        if held.is_some() && table_token.is_none() {
            // Refused once: not offered again by this signer.
            *self
                .table_token
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = None;
        }
        // The error does not quote the answer, which holds a signature.
        let mut answer = Answer::parse(&body)
            .ok_or_else(|| RestError::Protocol("the signer's answer does not parse".to_owned()))?;
        let signed = SignedRequest {
            uri: answer.uri.clone(),
            headers: answer.headers.clone(),
        };
        if let Some(key) = key.filter(|_| private) {
            // A reused signature goes out with the date it was made for.
            let dated = |name: &String| name.eq_ignore_ascii_case(DATE_HEADER);
            if !answer.headers.keys().any(dated)
                && let Some(date) = request.headers.get(DATE_HEADER)
            {
                answer.headers.insert(DATE_HEADER.to_owned(), date.clone());
            }
            let mut cache = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
            cache.retain(|_, (at, _)| at.elapsed() < CACHE_TTL);
            if cache.len() < CACHE_ENTRIES {
                cache.insert(key, (Instant::now(), answer));
            }
        }
        Ok(signed)
    }
}

#[async_trait::async_trait]
impl RemoteSigner for RestSigner {
    async fn sign(&self, request: SignRequest) -> krishiv_store::Result<SignedRequest> {
        let inner = Arc::clone(&self.inner);
        tokio::task::spawn_blocking(move || {
            inner
                .sign_blocking(&request)
                .map_err(|e| inner.client.signing_error(e, &inner.relation))
        })
        .await
        .map_err(|_| {
            self.inner.client.signing_error(
                RestError::Transport("the signing task did not finish".to_owned()),
                &self.inner.relation,
            )
        })?
    }
}
