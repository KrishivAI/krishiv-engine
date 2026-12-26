// SPDX-License-Identifier: Apache-2.0
//! The calls of the Lance Namespace REST protocol (v0.13.0) a catalog needs, under `/v1`: list and describe for
//! reads; declare, register, deregister, drop and the two namespace calls for writes.
//!
//! An object is addressed by its path joined with `$`; the root namespace is `$` alone. A name that would address
//! another object (empty, `.`, `..`, with a `$`, `/`, `\` or control character) never reaches a request.
//!
//! One deadline covers a call, a paged listing included. A response is read within `max_response_bytes`, its nesting
//! depth is pre-scanned before it is parsed, and a listing is bounded in pages and entries. An object is absent only
//! for a 404 with the protocol's own code, so a wrong base URL is a failure, not an empty catalog. Credentials are
//! never requested (`vend_credentials: false`), and a table's schema is not taken from the catalog: the dataset's
//! manifest has it.

use std::collections::{BTreeMap, HashSet};
use std::time::Instant;

use krishiv_common::error::KrishivError;
use krishiv_common::secret::{SecretString, wipe_bytes};
use serde_json::{Value, json};
use url::Url;

use super::config::{
    DELIMITER, NamespaceAuth, NamespaceConfig, NamespaceLimits, RestAuth, is_name,
};
use super::error::{NamespaceError, code, quoted};
use crate::auth::delegated::RestCaller;
use crate::auth::tokens::Tokens;
use crate::http::body::{json_depth_within, parse_limited};
use crate::http::error::{HttpError, HttpLimit};
use crate::http::transport::{Request, Response, Transport};

/// The longest page token Krishiv follows.
const MAX_PAGE_TOKEN: usize = 4096;

/// What the server says about one table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamespaceTable {
    /// Where the dataset is. The server's word: checked against the location rules before anything reads it.
    pub location: String,
    /// The table's properties.
    pub properties: BTreeMap<String, String>,
    /// The name is declared and no dataset is written yet; `None` when the server did not check.
    pub only_declared: Option<bool>,
    /// The table's versions go through the server, not through the dataset's own manifests.
    pub managed_versioning: bool,
}

/// How a write failed.
#[derive(Debug)]
pub enum NamespaceWriteError {
    /// The object is already there.
    AlreadyExists,
    /// The object, or the namespace it belongs to, is not there.
    NotFound,
    /// The namespace still holds something.
    NotEmpty,
    /// Anything else.
    Failed(KrishivError),
}

/// The `x-api-key` value for one request; a key file is read again each time.
fn api_key(auth: &RestAuth) -> Result<SecretString, HttpError> {
    let key = match auth {
        RestAuth::Token(key) => Ok(key.clone()),
        RestAuth::Reread(source) => source.read(),
        _ => Err("an API key is a token or a token file".to_owned()),
    }
    .map_err(HttpError::TokenFile)?;
    if key.expose_secret().trim().is_empty() {
        return Err(HttpError::TokenFile("the token file is empty".to_owned()));
    }
    Ok(key)
}

impl From<KrishivError> for NamespaceWriteError {
    fn from(error: KrishivError) -> Self {
        Self::Failed(error)
    }
}

/// A client for one Lance Namespace REST server.
#[derive(Debug)]
pub struct NamespaceClient {
    name: String,
    config: NamespaceConfig,
    transport: Transport,
    tokens: Tokens,
}

impl NamespaceClient {
    /// A client named `name` (the Krishiv catalog's name, which errors carry) for `config`. Starts the HTTP thread;
    /// nothing connects until the first call.
    ///
    /// # Errors
    /// An invalid declaration, or the client thread could not start.
    pub fn new(name: impl Into<String>, config: NamespaceConfig) -> Result<Self, KrishivError> {
        let name = name.into();
        config.validate()?;
        let bearer = match &config.auth {
            NamespaceAuth::Bearer(auth) => auth,
            NamespaceAuth::ApiKey(_) => &RestAuth::None,
        };
        // The protocol defines no scope, so a grant that names none sends none.
        let mut tokens = Tokens::new(
            &name,
            bearer,
            &|| config.token_endpoint(),
            "",
            config.limits.max_depth,
        )?;
        tokens.set_actor_timeout(config.limits.request_timeout);
        let transport = Transport::start(
            "krishiv-lance-namespace",
            &config.connector(),
            config.allow_http,
            config.limits.request_timeout,
            config.limits.max_response_bytes,
        )
        .map_err(|e| NamespaceError::from(e).into_error(&name, "(namespaces)", &config.limits))?;
        Ok(Self {
            name,
            config,
            transport,
            tokens,
        })
    }

    /// The limits in force.
    #[must_use]
    pub fn limits(&self) -> &NamespaceLimits {
        &self.config.limits
    }

    /// The child namespaces of `namespace` (a path under the declared one; empty is that one), as `caller` sees
    /// them; `None` when the server says `namespace` does not exist.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE`, `KRISHIV_CATALOG_LIMIT_EXCEEDED` or `KRISHIV_CATALOG_DELEGATION_UNAVAILABLE`.
    pub fn list_namespaces(
        &self,
        caller: &RestCaller,
        namespace: &[&str],
    ) -> Result<Option<Vec<String>>, KrishivError> {
        self.find(namespace, |id| {
            self.list(caller, id, &["list"], &[], "namespaces")
        })
    }

    /// The tables of `namespace`, those declared and not written yet included. As [`Self::list_namespaces`].
    ///
    /// # Errors
    /// As [`Self::list_namespaces`].
    pub fn list_tables(
        &self,
        caller: &RestCaller,
        namespace: &[&str],
    ) -> Result<Option<Vec<String>>, KrishivError> {
        self.find(namespace, |id| {
            let query = [("include_declared", "true")];
            self.list(caller, id, &["table", "list"], &query, "tables")
        })
    }

    /// The properties of `namespace`; `None` when the server says it does not exist.
    ///
    /// # Errors
    /// As [`Self::list_namespaces`].
    pub fn describe_namespace(
        &self,
        caller: &RestCaller,
        namespace: &[&str],
    ) -> Result<Option<BTreeMap<String, String>>, KrishivError> {
        self.find(namespace, |id| {
            let url = self.url(&["namespace", id, "describe"], &[])?;
            properties(&self.post(caller, &url, Some(&json!({})), false)?)
        })
    }

    /// The table at `table` (its path under the declared namespace); `None` when the server says it, or its
    /// namespace, does not exist.
    ///
    /// # Errors
    /// As [`Self::list_namespaces`].
    pub fn describe_table(
        &self,
        caller: &RestCaller,
        table: &[&str],
    ) -> Result<Option<NamespaceTable>, KrishivError> {
        if table.is_empty() {
            return Ok(None);
        }
        self.find(table, |id| {
            let url = self.url(&["table", id, "describe"], &[("check_declared", "true")])?;
            let body = json!({"vend_credentials": false});
            parse_table(&self.post(caller, &url, Some(&body), false)?)
        })
    }

    /// Creates `namespace` with `properties`. Sent once, as every write: a 401 to a renewable token resends it
    /// (nothing was applied), a 5xx or a timeout never does (the write may have landed).
    ///
    /// # Errors
    /// [`NamespaceWriteError`].
    pub fn create_namespace(
        &self,
        caller: &RestCaller,
        namespace: &[&str],
        properties: &BTreeMap<String, String>,
    ) -> Result<(), NamespaceWriteError> {
        let body = json!({"mode": "Create", "properties": properties});
        self.write(caller, "namespace", namespace, "create", Some(&body))
    }

    /// Drops `namespace`, with everything in it when `cascade`.
    ///
    /// # Errors
    /// [`NamespaceWriteError`].
    pub fn drop_namespace(
        &self,
        caller: &RestCaller,
        namespace: &[&str],
        cascade: bool,
    ) -> Result<(), NamespaceWriteError> {
        let behavior = if cascade { "Cascade" } else { "Restrict" };
        let body = json!({"mode": "Fail", "behavior": behavior});
        self.write(caller, "namespace", namespace, "drop", Some(&body))
    }

    /// Reserves `table` without writing data; the server picks the location when `location` is `None`. Read it back
    /// with [`Self::describe_table`].
    ///
    /// # Errors
    /// [`NamespaceWriteError`].
    pub fn declare_table(
        &self,
        caller: &RestCaller,
        table: &[&str],
        location: Option<&str>,
        properties: &BTreeMap<String, String>,
    ) -> Result<(), NamespaceWriteError> {
        let mut body = json!({"vend_credentials": false, "properties": properties});
        if let (Some(location), Some(map)) = (location, body.as_object_mut()) {
            map.insert("location".to_owned(), Value::String(location.to_owned()));
        }
        self.write(caller, "table", table, "declare", Some(&body))
    }

    /// Adds the existing dataset at `location` as `table`. `location` is the caller's to check.
    ///
    /// # Errors
    /// [`NamespaceWriteError`].
    pub fn register_table(
        &self,
        caller: &RestCaller,
        table: &[&str],
        location: &str,
        properties: &BTreeMap<String, String>,
    ) -> Result<(), NamespaceWriteError> {
        let body = json!({"location": location, "mode": "Create", "properties": properties});
        self.write(caller, "table", table, "register", Some(&body))
    }

    /// Removes `table` from the namespace; its data stays.
    ///
    /// # Errors
    /// [`NamespaceWriteError`].
    pub fn deregister_table(
        &self,
        caller: &RestCaller,
        table: &[&str],
    ) -> Result<(), NamespaceWriteError> {
        self.write(caller, "table", table, "deregister", Some(&json!({})))
    }

    /// Drops `table` and deletes its data.
    ///
    /// # Errors
    /// [`NamespaceWriteError`].
    pub fn drop_table(
        &self,
        caller: &RestCaller,
        table: &[&str],
    ) -> Result<(), NamespaceWriteError> {
        self.write(caller, "table", table, "drop", None)
    }

    /// The identifier of `path` under the declared namespace; `None` when a part cannot be a name.
    fn id(&self, path: &[&str]) -> Option<String> {
        if !path.iter().all(|part| is_name(part)) {
            return None;
        }
        let parts: Vec<&str> = self
            .config
            .root
            .iter()
            .map(String::as_str)
            .chain(path.iter().copied())
            .collect();
        Some(if parts.is_empty() {
            DELIMITER.to_owned()
        } else {
            parts.join(DELIMITER)
        })
    }

    /// How errors name `path`.
    fn relation(&self, path: &[&str]) -> String {
        let parts: Vec<String> = std::iter::once(self.name.as_str())
            .chain(path.iter().copied())
            .map(quoted)
            .collect();
        parts.join(".")
    }

    /// Runs a read of the object at `path`. An absent object is `None`, and so is one whose name cannot exist.
    fn find<T>(
        &self,
        path: &[&str],
        read: impl FnOnce(&str) -> Result<T, NamespaceError>,
    ) -> Result<Option<T>, KrishivError> {
        let Some(id) = self.id(path) else {
            return Ok(None);
        };
        match read(&id) {
            Ok(found) => Ok(Some(found)),
            Err(e) if e.is_absent() => Ok(None),
            Err(e) => Err(self.fail(e, path)),
        }
    }

    fn write(
        &self,
        caller: &RestCaller,
        kind: &str,
        path: &[&str],
        operation: &str,
        body: Option<&Value>,
    ) -> Result<(), NamespaceWriteError> {
        let run = || {
            // The declared namespace itself is not the catalog's to create or drop.
            let id = self
                .id(path)
                .filter(|_| !path.is_empty())
                .ok_or(NamespaceError::Protocol("an unusable name"))?;
            let url = self.url(&[kind, &id, operation], &[])?;
            self.post(caller, &url, body, true)
        };
        match run() {
            Ok(_) => Ok(()),
            Err(e) => Err(match e.code() {
                Some(code::NAMESPACE_EXISTS | code::TABLE_EXISTS) => {
                    NamespaceWriteError::AlreadyExists
                }
                Some(code::NAMESPACE_NOT_FOUND | code::TABLE_NOT_FOUND) => {
                    NamespaceWriteError::NotFound
                }
                Some(code::NAMESPACE_NOT_EMPTY) => NamespaceWriteError::NotEmpty,
                _ => NamespaceWriteError::Failed(self.fail(e, path)),
            }),
        }
    }

    fn url(&self, segments: &[&str], query: &[(&str, &str)]) -> Result<Url, NamespaceError> {
        let mut url = self.config.uri.clone();
        url.path_segments_mut()
            .map_err(|()| NamespaceError::Protocol("the server URI cannot be a base"))?
            .pop_if_empty()
            .push("v1")
            .extend(segments);
        url.query_pairs_mut()
            .append_pair("delimiter", DELIMITER)
            .extend_pairs(query);
        Ok(url)
    }

    fn post(
        &self,
        caller: &RestCaller,
        url: &Url,
        body: Option<&Value>,
        allow_empty: bool,
    ) -> Result<Value, NamespaceError> {
        let json = body
            .map(serde_json::to_vec)
            .transpose()
            .map_err(|_| NamespaceError::Protocol("a request that cannot be encoded"))?;
        // The response limit is reused as the request limit on purpose: a request is small.
        if json
            .as_ref()
            .is_some_and(|j| j.len() > self.config.limits.max_response_bytes)
        {
            return Err(HttpError::Limit(HttpLimit::Bytes).into());
        }
        let request = || Request {
            post: true,
            json: json.clone(),
            ..Request::get(url.clone())
        };
        let deadline = Instant::now() + self.config.limits.request_timeout;
        self.send(caller, &request, deadline, allow_empty)
    }

    fn send(
        &self,
        caller: &RestCaller,
        request: &dyn Fn() -> Request,
        deadline: Instant,
        allow_empty: bool,
    ) -> Result<Value, NamespaceError> {
        let mut retried = false;
        let Response {
            status, mut body, ..
        } = loop {
            let bearer = self.tokens.token(caller, &self.transport, deadline)?;
            let mut request = request();
            request.bearer.clone_from(&bearer);
            if let NamespaceAuth::ApiKey(auth) = &self.config.auth {
                let key = api_key(auth)?;
                request
                    .headers
                    .push(("x-api-key", key.expose_secret().to_owned()));
            }
            let mut response = self.transport.call(request, deadline)?;
            if response.status == 401
                && !retried
                && self.tokens.refreshable()
                && bearer.as_ref().is_none_or(|b| self.tokens.worth_retry(b))
            {
                if let Some(refused) = &bearer {
                    self.tokens.invalidate(refused);
                }
                wipe_bytes(&mut response.body);
                retried = true;
                continue;
            }
            break response;
        };
        let parsed = if allow_empty && status == 200 {
            // A write's answer repeats the request; what a caller needs is read back with a describe.
            Ok(Value::Null)
        } else {
            self.parse_response(status, &body)
        };
        wipe_bytes(&mut body);
        parsed
    }

    fn parse_response(&self, status: u16, body: &[u8]) -> Result<Value, NamespaceError> {
        let max_depth = self.config.limits.max_depth;
        if status == 200 {
            return Ok(parse_limited(body, max_depth)?);
        }
        // An error body is best-effort; one nested too deeply is not read.
        let parsed = json_depth_within(body, max_depth)
            .then(|| serde_json::from_slice::<Value>(body).ok())
            .flatten();
        let field = |key: &str| parsed.as_ref().and_then(|v| v.get(key));
        Err(NamespaceError::Status {
            status,
            code: field("code").and_then(Value::as_i64),
            message: field("error").and_then(Value::as_str).map(str::to_owned),
        })
    }

    /// A listing under the namespace `id`: `key` names the array of names in each page.
    fn list(
        &self,
        caller: &RestCaller,
        id: &str,
        operation: &[&str],
        query: &[(&str, &str)],
        key: &str,
    ) -> Result<Vec<String>, NamespaceError> {
        let limits = &self.config.limits;
        let deadline = Instant::now() + limits.request_timeout;
        // A server may list full identifiers. No name holds the delimiter, so the prefix is unambiguous.
        let prefix = format!("{id}{DELIMITER}");
        let segments: Vec<&str> = ["namespace", id]
            .into_iter()
            .chain(operation.iter().copied())
            .collect();
        let mut names = Vec::new();
        let mut seen_tokens = HashSet::new();
        let mut token: Option<String> = None;
        for _ in 0..limits.max_pages {
            let mut query = query.to_vec();
            if let Some(t) = token.as_deref() {
                query.push(("page_token", t));
            }
            let url = self.url(&segments, &query)?;
            let page = self.send(caller, &|| Request::get(url.clone()), deadline, false)?;
            let entries = page
                .get(key)
                .and_then(Value::as_array)
                .ok_or(NamespaceError::Protocol("a listing without its array"))?;
            if names.len().saturating_add(entries.len()) > limits.max_list_entries {
                return Err(NamespaceError::Entries);
            }
            for entry in entries {
                let name = entry
                    .as_str()
                    .map(|n| n.strip_prefix(&prefix).unwrap_or(n))
                    .filter(|n| is_name(n))
                    .ok_or(NamespaceError::Protocol(
                        "a listed entry without a usable name",
                    ))?;
                names.push(name.to_owned());
            }
            let next = match page.get("page_token") {
                None | Some(Value::Null) => return Ok(names),
                Some(Value::String(t)) if t.is_empty() => return Ok(names),
                Some(Value::String(t)) => t,
                Some(_) => {
                    return Err(NamespaceError::Protocol(
                        "a page token that is not a string",
                    ));
                }
            };
            if next.len() > MAX_PAGE_TOKEN {
                return Err(NamespaceError::Protocol("a page token over 4 KiB"));
            }
            if !seen_tokens.insert(next.clone()) {
                return Err(NamespaceError::Protocol(
                    "a listing that repeats its page token",
                ));
            }
            token = Some(next.clone());
        }
        Err(NamespaceError::Pages)
    }

    fn fail(&self, e: NamespaceError, path: &[&str]) -> KrishivError {
        e.into_error(&self.name, &self.relation(path), &self.config.limits)
    }
}

/// The `properties` of a description: absent and null are none.
fn properties(v: &Value) -> Result<BTreeMap<String, String>, NamespaceError> {
    match v.get("properties") {
        None | Some(Value::Null) => Ok(BTreeMap::new()),
        Some(Value::Object(map)) => map
            .iter()
            .map(|(k, v)| match v {
                Value::String(v) => Ok((k.clone(), v.clone())),
                _ => Err(NamespaceError::Protocol("a property that is not a string")),
            })
            .collect(),
        Some(_) => Err(NamespaceError::Protocol("properties that are not a map")),
    }
}

fn parse_table(v: &Value) -> Result<NamespaceTable, NamespaceError> {
    let flag = |key: &str| match v.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(_) => Err(NamespaceError::Protocol("a flag that is not a boolean")),
    };
    Ok(NamespaceTable {
        location: v
            .get("location")
            .and_then(Value::as_str)
            .filter(|l| !l.is_empty())
            .ok_or(NamespaceError::Protocol("a table without a location"))?
            .to_owned(),
        properties: properties(v)?,
        only_declared: flag("is_only_declared")?,
        managed_versioning: flag("managed_versioning")?.unwrap_or(false),
    })
}
