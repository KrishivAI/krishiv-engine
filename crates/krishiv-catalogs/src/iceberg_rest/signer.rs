// SPDX-License-Identifier: Apache-2.0
//! S3 request signing by the catalog (`s3.remote-signing-enabled`): each storage request is sent to
//! the signer, which answers with the URI and headers to use.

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

/// The signing route when the table names none.
const DEFAULT_ENDPOINT: &str = "v1/aws/s3/sign";
/// How long an answer marked `Cache-Control: private` is reused.
const CACHE_TTL: Duration = Duration::from_secs(30);
/// The most answers held.
const CACHE_ENTRIES: usize = 100;

/// The header that dates a signature; it differs between otherwise equal requests.
const DATE_HEADER: &str = "x-amz-date";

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

/// Signs the storage requests of one table as one caller.
pub(crate) struct RestSigner {
    inner: Arc<Inner>,
}

struct Inner {
    client: Arc<RestClient>,
    caller: RestCaller,
    relation: String,
    url: Url,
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
    /// A signer for `relation`, from the table's `s3.signer.uri` and `s3.signer.endpoint`, with the
    /// table's own token when the catalog sent one.
    pub(crate) fn new(
        client: Arc<RestClient>,
        caller: RestCaller,
        relation: String,
        uri: Option<&str>,
        endpoint: Option<&str>,
        table_token: Option<SecretString>,
    ) -> krishiv_store::Result<Self> {
        let url = client
            .signer_url(uri, endpoint.unwrap_or(DEFAULT_ENDPOINT))
            .map_err(|e| client.signing_error(e, &relation))?;
        Ok(Self {
            inner: Arc::new(Inner {
                client,
                caller,
                relation,
                url,
                table_token: Mutex::new(table_token),
                cache: Mutex::default(),
            }),
        })
    }
}

impl Inner {
    fn sign_blocking(&self, request: &SignRequest) -> Result<SignedRequest, RestError> {
        // A request with a body (a multi-object delete) is signed for that body only.
        let key = request.body.is_none().then(|| {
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
        });
        if let (Some(body), Some(object)) = (&request.body, json.as_object_mut()) {
            object.insert("body".to_owned(), body.clone().into());
        }
        let held = self
            .table_token
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let mut table_token = held.as_ref();
        let (body, private) = self.client.sign_storage(
            &self.caller,
            &mut table_token,
            &self.url,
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
