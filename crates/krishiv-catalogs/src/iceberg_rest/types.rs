// SPDX-License-Identifier: Apache-2.0
//! The response bodies this client reads, from `rest-catalog-open-api.yaml` at `apache-iceberg-1.12.0`:
//! `CatalogConfig`, `ListNamespacesResponse`, `ListTablesResponse`, `LoadTableResult`, `LoadCredentialsResponse`,
//! `IcebergErrorResponse` (the `OAuthTokenResponse`/`OAuthError` of the token endpoints are `crate::auth::oauth`'s).
//!
//! Parsed by hand from a `serde_json::Value`, as the rest of the workspace does: a required field that is missing or
//! of the wrong type is a protocol error, an unknown field is ignored. Every value of a table's `config` and of a
//! storage credential's `config` becomes a [`SecretString`] when it is moved out of the parsed document (no copy is
//! made), and the caller wipes the body bytes after parsing, so vended keys and tokens are never plain `String`s
//! that outlive the parse (T067 §4.1).

use std::collections::BTreeMap;

use krishiv_common::secret::SecretString;
use serde_json::{Map, Value};

use super::error::RestError;

fn protocol(what: &str) -> RestError {
    RestError::Protocol(what.to_owned())
}

/// The nesting limit for bodies parsed only for an error code (an error body is never refused, only ignored).
const ERROR_BODY_DEPTH: usize = 64;

/// Parses a body nested at most `max_depth` deep (pre-scanned, so the parser never recurses past it).
pub(crate) fn parse_limited(body: &[u8], max_depth: usize) -> Result<Value, RestError> {
    crate::http::body::parse_limited(body, max_depth).map_err(RestError::from)
}

/// An error body as an object, when it is one within [`ERROR_BODY_DEPTH`].
fn error_object(body: &[u8]) -> Option<Map<String, Value>> {
    match parse_limited(body, ERROR_BODY_DEPTH) {
        Ok(Value::Object(m)) => Some(m),
        _ => None,
    }
}

fn object(v: Value, what: &str) -> Result<Map<String, Value>, RestError> {
    match v {
        Value::Object(m) => Ok(m),
        _ => Err(protocol(&format!("{what} is not an object"))),
    }
}

fn take_string(
    m: &mut Map<String, Value>,
    key: &str,
    what: &str,
) -> Result<Option<String>, RestError> {
    match m.remove(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s)),
        Some(_) => Err(protocol(&format!("`{key}` of {what} is not a string"))),
    }
}

fn string_map(v: Option<Value>, what: &str) -> Result<BTreeMap<String, String>, RestError> {
    let Some(v) = v.filter(|v| !v.is_null()) else {
        return Ok(BTreeMap::new());
    };
    object(v, what)?
        .into_iter()
        .map(|(k, v)| match v {
            Value::String(s) => Ok((k, s)),
            _ => Err(protocol(&format!("a value of {what} is not a string"))),
        })
        .collect()
}

fn secret_map(v: Option<Value>, what: &str) -> Result<BTreeMap<String, SecretString>, RestError> {
    Ok(string_map(v, what)?
        .into_iter()
        .map(|(k, v)| (k, SecretString::from(v)))
        .collect())
}

fn string_list(v: Value, what: &str) -> Result<Vec<String>, RestError> {
    match v {
        Value::Array(items) => items
            .into_iter()
            .map(|i| match i {
                Value::String(s) => Ok(s),
                _ => Err(protocol(&format!("an item of {what} is not a string"))),
            })
            .collect(),
        _ => Err(protocol(&format!("{what} is not a list"))),
    }
}

/// `CatalogConfig`. Every value is secret-typed: a server may put a `token`, a `credential` or storage keys in
/// `defaults` or `overrides`, so `Debug` prints the keys only.
#[derive(Default, Clone, PartialEq, Eq)]
pub struct CatalogConfig {
    /// `defaults`.
    pub defaults: BTreeMap<String, SecretString>,
    /// `overrides`.
    pub overrides: BTreeMap<String, SecretString>,
    /// `endpoints`; `None` when the server sent none (the spec's default set then applies).
    pub endpoints: Option<Vec<String>>,
}

impl CatalogConfig {
    pub(crate) fn from_json(v: Value) -> Result<Self, RestError> {
        let mut m = object(v, "the catalog config")?;
        let endpoints = match m.remove("endpoints") {
            None | Some(Value::Null) => None,
            Some(v) => Some(string_list(v, "`endpoints`")?),
        };
        Ok(Self {
            defaults: secret_map(m.remove("defaults"), "`defaults`")?,
            overrides: secret_map(m.remove("overrides"), "`overrides`")?,
            // An empty list means the default set, as in Java (`RESTSessionCatalog`).
            endpoints: endpoints.filter(|e| !e.is_empty()),
        })
    }

    /// A key as the merged configuration has it: an override, else a default. The value is exposed; never log it.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&str> {
        self.overrides
            .get(key)
            .or_else(|| self.defaults.get(key))
            .map(SecretString::expose_secret)
    }

    /// Whether the server supports `endpoint` (`"GET /v1/{prefix}/..."`). Without an `endpoints` list, only the
    /// spec's default set is assumed (it has no `loadCredentials`).
    #[must_use]
    pub fn supports(&self, endpoint: &str) -> bool {
        match &self.endpoints {
            Some(list) => list.iter().any(|e| e == endpoint),
            None => DEFAULT_ENDPOINTS.contains(&endpoint),
        }
    }
}

impl std::fmt::Debug for CatalogConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CatalogConfig")
            .field("defaults", &self.defaults.keys().collect::<Vec<_>>())
            .field("overrides", &self.overrides.keys().collect::<Vec<_>>())
            .field("endpoints", &self.endpoints)
            .finish()
    }
}

/// The endpoints a server that sends no `endpoints` list supports (the read ones of the spec's default set).
const DEFAULT_ENDPOINTS: &[&str] = &[
    "GET /v1/{prefix}/namespaces",
    "GET /v1/{prefix}/namespaces/{namespace}",
    "GET /v1/{prefix}/namespaces/{namespace}/tables",
    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
];

/// One page of a listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Page<T> {
    pub(crate) items: Vec<T>,
    pub(crate) next: Option<String>,
}

fn next_token(m: &mut Map<String, Value>) -> Result<Option<String>, RestError> {
    take_string(m, "next-page-token", "a listing")
}

/// `ListNamespacesResponse`: each namespace is its levels.
pub(crate) fn namespaces_page(v: Value) -> Result<Page<Vec<String>>, RestError> {
    let mut m = object(v, "the namespace listing")?;
    let items = match m.remove("namespaces") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(list)) => list
            .into_iter()
            .map(|ns| string_list(ns, "a namespace"))
            .collect::<Result<_, _>>()?,
        Some(_) => return Err(protocol("`namespaces` is not a list")),
    };
    Ok(Page {
        items,
        next: next_token(&mut m)?,
    })
}

/// A `TableIdentifier`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableIdent {
    /// The namespace levels.
    pub namespace: Vec<String>,
    /// The table name.
    pub name: String,
}

/// `ListTablesResponse`.
pub(crate) fn tables_page(v: Value) -> Result<Page<TableIdent>, RestError> {
    let mut m = object(v, "the table listing")?;
    let items = match m.remove("identifiers") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(list)) => list
            .into_iter()
            .map(|id| {
                let mut id = object(id, "a table identifier")?;
                let namespace = string_list(
                    id.remove("namespace")
                        .ok_or_else(|| protocol("a table identifier has no namespace"))?,
                    "a table namespace",
                )?;
                let name = take_string(&mut id, "name", "a table identifier")?
                    .ok_or_else(|| protocol("a table identifier has no name"))?;
                Ok(TableIdent { namespace, name })
            })
            .collect::<Result<_, RestError>>()?,
        Some(_) => return Err(protocol("`identifiers` is not a list")),
    };
    Ok(Page {
        items,
        next: next_token(&mut m)?,
    })
}

/// A `StorageCredential`: a location prefix and the store configuration for it, every value secret-typed.
#[derive(Debug, Clone)]
pub struct StorageCredential {
    /// The location prefix it applies to (checked like any catalog-supplied location).
    pub prefix: String,
    /// The store configuration (`adls.sas-token.<account>`, `s3.access-key-id`, ...).
    pub config: BTreeMap<String, SecretString>,
}

fn storage_credentials(v: Option<Value>) -> Result<Vec<StorageCredential>, RestError> {
    match v {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(list)) => list
            .into_iter()
            .map(|c| {
                let mut c = object(c, "a storage credential")?;
                let prefix = take_string(&mut c, "prefix", "a storage credential")?
                    .ok_or_else(|| protocol("a storage credential has no prefix"))?;
                let config = secret_map(
                    Some(
                        c.remove("config")
                            .ok_or_else(|| protocol("a storage credential has no config"))?,
                    ),
                    "a storage credential's config",
                )?;
                Ok(StorageCredential { prefix, config })
            })
            .collect(),
        Some(_) => Err(protocol("`storage-credentials` is not a list")),
    }
}

/// `RemoteSigningConfig`: what every signing request of a table carries.
#[derive(Debug, Clone, Default)]
pub struct RemoteSigningConfig {
    /// `properties`, sent unchanged in each request's `properties`.
    pub properties: BTreeMap<String, SecretString>,
    /// `headers`, sent unchanged as headers of each request.
    pub headers: BTreeMap<String, Vec<SecretString>>,
}

fn remote_signing(v: Option<Value>) -> Result<Option<RemoteSigningConfig>, RestError> {
    let Some(v) = v.filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let mut m = object(v, "`remote-signing-config`")?;
    let headers = match m.remove("headers") {
        None | Some(Value::Null) => BTreeMap::new(),
        Some(v) => object(v, "the remote signing headers")?
            .into_iter()
            .map(|(name, values)| {
                let values = string_list(values, "a remote signing header")?;
                Ok((name, values.into_iter().map(SecretString::from).collect()))
            })
            .collect::<Result<_, RestError>>()?,
    };
    Ok(Some(RemoteSigningConfig {
        properties: secret_map(m.remove("properties"), "the remote signing properties")?,
        headers,
    }))
}

/// `LoadTableResult`, as far as Krishiv reads it.
#[derive(Debug, Clone)]
pub struct LoadedTable {
    /// `metadata-location` (absent for a staged table).
    pub metadata_location: Option<String>,
    /// `metadata.location`, the table's root, read here so it is checked before anything uses it.
    pub location: String,
    /// `metadata.format-version`.
    pub format_version: u64,
    /// The full `metadata` document (the table metadata JSON), for the Iceberg metadata parser.
    pub metadata: Value,
    /// The table's `config`, every value secret-typed.
    pub config: BTreeMap<String, SecretString>,
    /// `storage-credentials`.
    pub storage_credentials: Vec<StorageCredential>,
    /// `remote-signing-config`, when the answer has one.
    pub remote_signing: Option<RemoteSigningConfig>,
    /// Whether `read-restrictions` is present and imposes something (a row filter, or column projections).
    pub restricted: bool,
}

/// A `ReadRestrictions` value that imposes something, as the catalog sent it, not checked. `Debug` hides it: it is the catalog's rule, not
/// the reader's to see.
#[derive(Clone)]
pub(crate) struct RawRestrictions(
    #[cfg_attr(
        not(feature = "session"),
        expect(dead_code, reason = "only a declared catalog applies them")
    )]
    pub(crate) Value,
);

impl std::fmt::Debug for RawRestrictions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RawRestrictions(..)")
    }
}

/// Whether a `ReadRestrictions` value imposes anything. Per the spec, a missing or empty object, absent,
/// null or no projections and an absent, null or literal-true row filter impose nothing; anything else does,
/// including a shape or a key this client does not know, whatever its value (it must fail closed).
fn restricts(v: Option<&Value>) -> bool {
    let Some(v) = v else { return false };
    let Value::Object(m) = v else {
        return !v.is_null();
    };
    m.iter().any(|(k, v)| match (k.as_str(), v) {
        ("required-row-filter", Value::Null | Value::Bool(true))
        | ("required-column-projections", Value::Null) => false,
        ("required-column-projections", Value::Array(a)) => !a.is_empty(),
        ("required-row-filter", Value::Object(f)) => {
            !(f.get("type").and_then(Value::as_str) == Some("true") && f.len() == 1)
        }
        _ => true,
    })
}

impl LoadedTable {
    /// Whether the catalog wants to plan this table's scans itself (`scan-planning-mode = server`).
    pub(crate) fn planned_by_server(&self) -> bool {
        self.config
            .get("scan-planning-mode")
            .is_some_and(|m| m.expose_secret().eq_ignore_ascii_case("server"))
    }

    pub(crate) fn from_json(v: Value) -> Result<Self, RestError> {
        Self::with_restrictions(v).map(|(table, _)| table)
    }

    /// The table, and its `read-restrictions` when they impose something (`restricted`): a read applies them or is
    /// refused.
    pub(crate) fn with_restrictions(
        v: Value,
    ) -> Result<(Self, Option<RawRestrictions>), RestError> {
        let mut m = object(v, "the load-table result")?;
        let restrictions = m
            .remove("read-restrictions")
            .filter(|v| restricts(Some(v)))
            .map(RawRestrictions);
        let metadata = m
            .remove("metadata")
            .ok_or_else(|| protocol("the load-table result has no metadata"))?;
        let Value::Object(meta) = &metadata else {
            return Err(protocol("`metadata` is not an object"));
        };
        let location = meta
            .get("location")
            .and_then(Value::as_str)
            .ok_or_else(|| protocol("the table metadata has no location"))?
            .to_owned();
        let format_version = meta
            .get("format-version")
            .and_then(Value::as_u64)
            .ok_or_else(|| protocol("the table metadata has no format-version"))?;
        let table = Self {
            metadata_location: take_string(&mut m, "metadata-location", "the load-table result")?,
            location,
            format_version,
            config: secret_map(m.remove("config"), "the table config")?,
            storage_credentials: storage_credentials(m.remove("storage-credentials"))?,
            remote_signing: remote_signing(m.remove("remote-signing-config"))?,
            metadata,
            restricted: restrictions.is_some(),
        };
        Ok((table, restrictions))
    }
}

/// `LoadViewResult`, as far as Krishiv reads it. Its `config` may hold a token: it is dropped here, unread.
#[derive(Debug, Clone)]
pub struct LoadedView {
    /// `metadata-location`.
    pub metadata_location: Option<String>,
    /// `metadata.location`, the view's root, read here so it is checked before anything uses it.
    pub location: String,
    /// The full `metadata` document (the view metadata JSON), for the Iceberg metadata parser.
    pub metadata: Value,
}

impl LoadedView {
    pub(crate) fn from_json(v: Value) -> Result<Self, RestError> {
        let mut m = object(v, "the load-view result")?;
        let metadata = m
            .remove("metadata")
            .ok_or_else(|| protocol("the load-view result has no metadata"))?;
        let location = metadata
            .get("location")
            .and_then(Value::as_str)
            .ok_or_else(|| protocol("the view metadata has no location"))?
            .to_owned();
        Ok(Self {
            metadata_location: take_string(&mut m, "metadata-location", "the load-view result")?,
            location,
            metadata,
        })
    }
}

/// `LoadCredentialsResponse`.
pub(crate) fn credentials(v: Value) -> Result<Vec<StorageCredential>, RestError> {
    let mut m = object(v, "the credentials response")?;
    let list = m
        .remove("storage-credentials")
        .ok_or_else(|| protocol("the credentials response has no storage-credentials"))?;
    storage_credentials(Some(list))
}

/// The `ErrorModel` of an `IcebergErrorResponse`, when the body is one: `(type, message)`.
pub(crate) fn error_model(body: &[u8]) -> (Option<String>, Option<String>) {
    let Some(mut m) = error_object(body) else {
        return (None, None);
    };
    let Some(Value::Object(mut e)) = m.remove("error") else {
        return (None, None);
    };
    let kind = take_string(&mut e, "type", "an error").ok().flatten();
    let message = take_string(&mut e, "message", "an error").ok().flatten();
    (kind, message)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn config_merges_overrides_over_defaults() {
        let c = CatalogConfig::from_json(json!({
            "defaults": {"prefix": "d", "clients": "4"},
            "overrides": {"prefix": "o"},
        }))
        .unwrap();
        assert_eq!(c.get("prefix"), Some("o"));
        assert_eq!(c.get("clients"), Some("4"));
        assert!(c.supports("GET /v1/{prefix}/namespaces/{namespace}/tables/{table}"));
        assert!(!c.supports("GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials"));
        let c = CatalogConfig::from_json(json!({
            "defaults": {}, "overrides": {},
            "endpoints": ["GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials"],
        }))
        .unwrap();
        assert!(c.supports("GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials"));
        assert!(!c.supports("GET /v1/{prefix}/namespaces"));
        assert!(CatalogConfig::from_json(json!({"defaults": {"a": 1}})).is_err());
        let c = CatalogConfig::from_json(
            json!({"defaults": {"token": "planted-tok"}, "endpoints": []}),
        )
        .unwrap();
        assert!(
            c.supports("GET /v1/{prefix}/namespaces"),
            "an empty list is the default set"
        );
        let shown = format!("{c:?}");
        assert!(
            shown.contains("token") && !shown.contains("planted-tok"),
            "{shown}"
        );
        assert!(CatalogConfig::from_json(json!([])).is_err());
    }

    #[test]
    fn listings_parse_and_refuse_wrong_shapes() {
        let p = namespaces_page(json!({"namespaces": [["a"], ["a", "b"]], "next-page-token": "n"}))
            .unwrap();
        assert_eq!(
            p.items,
            vec![vec!["a".to_owned()], vec!["a".to_owned(), "b".to_owned()]]
        );
        assert_eq!(p.next.as_deref(), Some("n"));
        assert!(namespaces_page(json!({"namespaces": [[1]]})).is_err());
        let p = tables_page(
            json!({"identifiers": [{"namespace": ["a"], "name": "t"}], "next-page-token": null}),
        )
        .unwrap();
        assert_eq!(p.items[0].name, "t");
        assert_eq!(p.next, None);
        assert!(tables_page(json!({"identifiers": [{"namespace": ["a"]}]})).is_err());
        assert!(tables_page(json!({"identifiers": {}})).is_err());
    }

    #[test]
    fn a_remote_signing_config_is_kept_secret_or_refused() {
        let load = |signing: Value| {
            LoadedTable::from_json(json!({
                "metadata": {"format-version": 2, "location": "s3://b/t"},
                "remote-signing-config": signing,
            }))
        };
        let t = load(json!({"properties": {"ref": "PROP"}, "headers": {"x-ref": ["H1", "H2"]}}));
        let t = t.unwrap();
        assert!(!format!("{t:?}").contains("PROP") && !format!("{t:?}").contains("H1"));
        let c = t.remote_signing.unwrap();
        assert_eq!(c.properties["ref"].expose_secret(), "PROP");
        assert_eq!(c.headers["x-ref"][1].expose_secret(), "H2");
        assert!(load(Value::Null).unwrap().remote_signing.is_none());
        assert!(load(json!({})).unwrap().remote_signing.is_some());
        for bad in [
            json!("on"),
            json!({"properties": {"a": 1}}),
            json!({"headers": {"a": "b"}}),
        ] {
            assert!(load(bad.clone()).is_err(), "{bad}");
        }
    }

    #[test]
    fn load_table_keeps_config_credentials_and_restrictions() {
        let t = LoadedTable::from_json(json!({
            "metadata-location": "s3://b/t/metadata/v1.json",
            "metadata": {"format-version": 2, "location": "s3://b/t", "table-uuid": "u"},
            "config": {"token": "tok", "s3.access-key-id": "AK"},
            "storage-credentials": [{"prefix": "s3://b/t", "config": {"s3.secret-access-key": "SK"}}],
        }))
        .unwrap();
        assert_eq!(t.location, "s3://b/t");
        assert_eq!(t.format_version, 2);
        assert_eq!(t.config["token"].expose_secret(), "tok");
        assert_eq!(
            t.storage_credentials[0].config["s3.secret-access-key"].expose_secret(),
            "SK"
        );
        assert!(!format!("{t:?}").contains("SK"));
        assert!(!t.restricted);
        assert!(LoadedTable::from_json(json!({"metadata": {"format-version": 2}})).is_err());
        assert!(LoadedTable::from_json(json!({"metadata-location": "x"})).is_err());
    }

    #[test]
    fn restrictions_fail_closed() {
        for none in [
            json!(null),
            json!({}),
            json!({"required-column-projections": []}),
            json!({"required-row-filter": null}),
            json!({"required-column-projections": null}),
            json!({"required-row-filter": true}),
            json!({"required-row-filter": {"type": "true"}}),
        ] {
            assert!(!restricts(Some(&none)), "{none}");
        }
        for some in [
            json!({"required-column-projections": [{"field-id": 4, "action": "show-last-4"}]}),
            json!({"required-row-filter": {"type": "eq", "left": {}, "right": {}}}),
            json!({"something-new": 1}),
            json!({"something-new": null}),
            json!("x"),
        ] {
            assert!(restricts(Some(&some)), "{some}");
        }
    }

    #[test]
    fn errors_and_tokens() {
        let (k, m) =
            error_model(br#"{"error":{"message":"m","type":"NoSuchTableException","code":404}}"#);
        assert_eq!(
            (k.as_deref(), m.as_deref()),
            (Some("NoSuchTableException"), Some("m"))
        );
        assert_eq!(error_model(b"<html>"), (None, None));
    }
}
