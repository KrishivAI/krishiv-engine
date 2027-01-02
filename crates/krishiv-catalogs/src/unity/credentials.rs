// SPDX-License-Identifier: Apache-2.0
//! `POST /temporary-table-credentials` of the open-source Unity Catalog REST API (v0.7.0, `all.yaml`
//! `GenerateTemporaryTableCredential` / `TemporaryCredentials`; design `0.4-unity.md` §4.1, UC-3): the request body
//! and the answer; and the Delta REST API's table `credentials` answer (`delta.yaml` `DeltaCredentialsResponse`,
//! `parse_delta`), which serves a `MANAGED` table (§0.4, §4.3).
//!
//! The answer carries at most one of `aws_temp_credentials`, `azure_user_delegation_sas` and `gcp_oauth_token`, plus
//! `expiration_time` (epoch milliseconds) and `url` (the normalized storage path the credential covers). A table on
//! `file:` gets an answer with none of them ([`UcCredential::None`]). Every secret is moved out of the parsed document
//! into a [`SecretString`] (no copy is made), every string left in the document when the parse ends (a fault midway
//! included) is wiped as it drops (`Wiped`), and the caller wipes the body bytes, so a vended key is never a plain
//! `String` that outlives the parse; `Debug` shows none of them.

use krishiv_common::secret::SecretString;
use serde_json::{Map, Value};

use super::error::UnityError;

/// The longest `table_id` sent (UC's are UUIDs).
const MAX_TABLE_ID: usize = 256;

/// The operation a temporary table credential is asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum UcOperation {
    /// `READ`: scans. Never used for a write.
    Read,
    /// `READ_WRITE`: writes (UC-6, UC-7). Never served to a read from a cache.
    ReadWrite,
}

impl UcOperation {
    /// The `TableOperation` wire name.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Read => "READ",
            Self::ReadWrite => "READ_WRITE",
        }
    }
}

/// The credential of one answer.
#[derive(Debug)]
pub enum UcCredential {
    /// No credential: the server's answer for a `file:` table (or one with no location scheme).
    None,
    /// `aws_temp_credentials`.
    Aws {
        /// `access_key_id`.
        access_key_id: SecretString,
        /// `secret_access_key`.
        secret_access_key: SecretString,
        /// `session_token`, absent for a long-lived key.
        session_token: Option<SecretString>,
    },
    /// `azure_user_delegation_sas`.
    AzureSas {
        /// `sas_token`.
        sas_token: SecretString,
    },
    /// `gcp_oauth_token`.
    GcpOauth {
        /// `oauth_token`.
        oauth_token: SecretString,
    },
}

/// One `TemporaryCredentials` answer, parsed and not yet checked against the table's location.
#[derive(Debug)]
pub struct UcTemporaryCredentials {
    /// The credential.
    pub credential: UcCredential,
    /// `expiration_time`, epoch milliseconds.
    pub expiration_time_ms: Option<i64>,
    /// `url`, the storage path the credential covers.
    pub url: Option<String>,
    /// The S3 endpoint the server names for the path (v0.8.0), if any.
    pub store_endpoint: Option<UcStoreEndpoint>,
}

/// The S3 endpoint a credential answer names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UcStoreEndpoint {
    /// `external_location_settings.s3_compatible`: the path is on S3-compatible storage, whatever its host is called,
    /// and a key for it must not be sent to AWS. Empty when the server does not name the endpoint.
    Compatible(String),
    /// `s3.endpoint` of a Delta REST answer, which may be AWS's own.
    Named(String),
}

fn protocol(what: &str) -> UnityError {
    UnityError::Protocol(what.to_owned())
}

/// Whether `table_id` may be sent: non-empty, at most 256 bytes, no control character.
pub(crate) fn is_table_id(table_id: &str) -> bool {
    !table_id.is_empty()
        && table_id.len() <= MAX_TABLE_ID
        && !table_id.chars().any(char::is_control)
}

/// The request body.
pub(crate) fn request_body(table_id: &str, op: UcOperation) -> Vec<u8> {
    serde_json::json!({ "table_id": table_id, "operation": op.as_str() })
        .to_string()
        .into_bytes()
}

/// Takes `key` out of `kind` as a secret; a missing, null or empty value is `None`, any other non-string a fault.
fn take_secret(
    kind: &mut Map<String, Value>,
    key: &str,
) -> Result<Option<SecretString>, UnityError> {
    match kind.remove(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) if s.is_empty() => Ok(None),
        Some(Value::String(s)) => Ok(Some(SecretString::from(s))),
        Some(other) => {
            wipe(other);
            Err(protocol("a credential value that is not a string"))
        }
    }
}

/// Drops `v`, wiping every string in it (each becomes a [`SecretString`] that wipes itself as it drops).
fn wipe(v: Value) {
    match v {
        Value::String(s) => drop(SecretString::from(s)),
        Value::Array(a) => a.into_iter().for_each(wipe),
        Value::Object(o) => o.into_iter().for_each(|(_, v)| wipe(v)),
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

/// A part of the answer whose remaining strings are wiped when it drops, on every path out of [`parse`].
struct Wiped(Map<String, Value>);

impl Drop for Wiped {
    fn drop(&mut self) {
        for (_, v) in std::mem::take(&mut self.0) {
            wipe(v);
        }
    }
}

/// Takes the object `key` out of `answer`; absent or null is `None`.
fn take_kind(answer: &mut Map<String, Value>, key: &str) -> Result<Option<Wiped>, UnityError> {
    match answer.remove(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(o)) => Ok(Some(Wiped(o))),
        Some(other) => {
            wipe(other);
            Err(protocol("a credential that is not an object"))
        }
    }
}

/// The endpoint `external_location_settings.s3_compatible` names (v0.8.0 `ExternalLocationSettings`).
fn store_endpoint(answer: &Map<String, Value>) -> Result<Option<UcStoreEndpoint>, UnityError> {
    let Some(settings) = answer
        .get("external_location_settings")
        .and_then(|s| s.get("s3_compatible"))
        .filter(|s| !s.is_null())
    else {
        return Ok(None);
    };
    endpoint_text(settings.get("endpoint"))
        .map(|e| Some(UcStoreEndpoint::Compatible(e.unwrap_or_default())))
}

/// An endpoint value as text; absent or null is `None`.
fn endpoint_text(value: Option<&Value>) -> Result<Option<String>, UnityError> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(protocol("a storage endpoint that is not a string")),
    }
}

fn required(v: Option<SecretString>) -> Result<SecretString, UnityError> {
    v.ok_or_else(|| protocol("a credential without its key"))
}

/// Parses a `TemporaryCredentials` answer, consuming it. More than one credential kind is a fault; a kind present
/// with every value empty counts as absent (UC's empty `TemporaryCredentials()` may serialize its members).
pub(crate) fn parse(answer: Value) -> Result<UcTemporaryCredentials, UnityError> {
    let mut answer = match answer {
        Value::Object(o) => Wiped(o),
        other => {
            wipe(other);
            return Err(protocol("credentials that are not an object"));
        }
    };
    let answer = &mut answer.0;
    let mut kinds = Vec::new();
    if let Some(mut aws) = take_kind(answer, "aws_temp_credentials")? {
        let access_key_id = take_secret(&mut aws.0, "access_key_id")?;
        let secret_access_key = take_secret(&mut aws.0, "secret_access_key")?;
        let session_token = take_secret(&mut aws.0, "session_token")?;
        if access_key_id.is_some() || secret_access_key.is_some() || session_token.is_some() {
            kinds.push(UcCredential::Aws {
                access_key_id: required(access_key_id)?,
                secret_access_key: required(secret_access_key)?,
                session_token,
            });
        }
    }
    if let Some(mut azure) = take_kind(answer, "azure_user_delegation_sas")?
        && let Some(sas_token) = take_secret(&mut azure.0, "sas_token")?
    {
        kinds.push(UcCredential::AzureSas { sas_token });
    }
    if let Some(mut gcp) = take_kind(answer, "gcp_oauth_token")?
        && let Some(oauth_token) = take_secret(&mut gcp.0, "oauth_token")?
    {
        kinds.push(UcCredential::GcpOauth { oauth_token });
    }
    if kinds.len() > 1 {
        return Err(protocol("credentials of more than one kind"));
    }
    let credential = kinds.pop().unwrap_or(UcCredential::None);
    let expiration_time_ms = match answer.get("expiration_time") {
        None | Some(Value::Null) => None,
        Some(v) => Some(
            v.as_i64()
                .ok_or_else(|| protocol("an expiration_time that is not an integer"))?,
        ),
    };
    let url = match answer.remove("url") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if s.is_empty() => None,
        Some(Value::String(s)) => Some(s),
        Some(other) => {
            wipe(other);
            return Err(protocol("a url that is not a string"));
        }
    };
    Ok(UcTemporaryCredentials {
        credential,
        expiration_time_ms,
        url,
        store_endpoint: store_endpoint(answer)?,
    })
}

/// Parses a Delta REST API `DeltaCredentialsResponse` (`GET /delta/v1/catalogs/{c}/schemas/{s}/tables/{t}/credentials`,
/// v0.7.0 `delta.yaml`, `DeltaCredentialsMapper`), consuming it, into the same answer as [`parse`]: the server sends one
/// `storage-credentials` entry built from the same `TemporaryCredentials` (`prefix` = its `url`, `config` the
/// `s3.*`/`azure.sas-token`/`gcs.oauth-token` keys, `expiration-time-ms`). No entry, more than one, or an entry for
/// another operation than `op` is a protocol fault: Krishiv maps one answer to one credential (§4.2).
pub(crate) fn parse_delta(
    answer: Value,
    op: UcOperation,
) -> Result<UcTemporaryCredentials, UnityError> {
    let mut answer = match answer {
        Value::Object(o) => Wiped(o),
        other => {
            wipe(other);
            return Err(protocol("credentials that are not an object"));
        }
    };
    let mut entries = match answer.0.remove("storage-credentials") {
        Some(Value::Array(a)) => a,
        Some(other) => {
            wipe(other);
            return Err(protocol("storage-credentials that are not a list"));
        }
        None => return Err(protocol("an answer without storage-credentials")),
    };
    if entries.len() != 1 {
        entries.into_iter().for_each(wipe);
        return Err(protocol("not exactly one storage credential"));
    }
    let mut entry = match entries.pop() {
        Some(Value::Object(o)) => Wiped(o),
        Some(other) => {
            wipe(other);
            return Err(protocol("a storage credential that is not an object"));
        }
        None => return Err(protocol("not exactly one storage credential")),
    };
    let entry = &mut entry.0;
    if entry.get("operation").and_then(Value::as_str) != Some(op.as_str()) {
        return Err(protocol("a storage credential for another operation"));
    }
    let mut kinds = Vec::new();
    let mut store_endpoint = None;
    if let Some(mut config) = take_kind(entry, "config")? {
        let config = &mut config.0;
        store_endpoint = endpoint_text(config.get("s3.endpoint"))?.map(UcStoreEndpoint::Named);
        let access_key_id = take_secret(config, "s3.access-key-id")?;
        let secret_access_key = take_secret(config, "s3.secret-access-key")?;
        let session_token = take_secret(config, "s3.session-token")?;
        if access_key_id.is_some() || secret_access_key.is_some() || session_token.is_some() {
            kinds.push(UcCredential::Aws {
                access_key_id: required(access_key_id)?,
                secret_access_key: required(secret_access_key)?,
                session_token,
            });
        }
        if let Some(sas_token) = take_secret(config, "azure.sas-token")? {
            kinds.push(UcCredential::AzureSas { sas_token });
        }
        if let Some(oauth_token) = take_secret(config, "gcs.oauth-token")? {
            kinds.push(UcCredential::GcpOauth { oauth_token });
        }
    }
    if kinds.len() > 1 {
        return Err(protocol("credentials of more than one kind"));
    }
    let credential = kinds.pop().unwrap_or(UcCredential::None);
    let expiration_time_ms = match entry.get("expiration-time-ms") {
        None | Some(Value::Null) => None,
        Some(v) => Some(
            v.as_i64()
                .ok_or_else(|| protocol("an expiration-time-ms that is not an integer"))?,
        ),
    };
    let url = match entry.remove("prefix") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if s.is_empty() => None,
        Some(Value::String(s)) => Some(s),
        Some(other) => {
            wipe(other);
            return Err(protocol("a prefix that is not a string"));
        }
    };
    Ok(UcTemporaryCredentials {
        credential,
        expiration_time_ms,
        url,
        store_endpoint,
    })
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use serde_json::json;

    fn secret(s: &SecretString) -> &str {
        s.expose_secret()
    }

    #[test]
    fn each_kind_parses_and_debug_shows_no_secret() {
        let aws = parse(json!({
            "aws_temp_credentials": {"access_key_id": "AKID", "secret_access_key": "SAK-secret", "session_token": "ST-secret"},
            "expiration_time": 1_700_000_000_000_i64,
            "url": "s3://bucket/t",
        }))
        .unwrap();
        let UcCredential::Aws {
            access_key_id,
            secret_access_key,
            session_token,
        } = &aws.credential
        else {
            panic!("{aws:?}");
        };
        assert_eq!(secret(access_key_id), "AKID");
        assert_eq!(secret(secret_access_key), "SAK-secret");
        assert_eq!(session_token.as_ref().map(secret), Some("ST-secret"));
        assert_eq!(aws.expiration_time_ms, Some(1_700_000_000_000));
        assert_eq!(aws.url.as_deref(), Some("s3://bucket/t"));
        let shown = format!("{aws:?}");
        assert!(
            !shown.contains("SAK-secret")
                && !shown.contains("ST-secret")
                && !shown.contains("AKID"),
            "{shown}"
        );

        let azure = parse(json!({"azure_user_delegation_sas": {"sas_token": "sv=1&sig=x"}, "url": "abfss://c@a.dfs.core.windows.net/t"})).unwrap();
        assert!(
            matches!(&azure.credential, UcCredential::AzureSas { sas_token } if secret(sas_token) == "sv=1&sig=x")
        );
        assert!(!format!("{azure:?}").contains("sig=x"));
        assert_eq!(azure.expiration_time_ms, None);

        let gcp = parse(json!({"gcp_oauth_token": {"oauth_token": "ya29.tok"}, "url": "gs://b/t"}))
            .unwrap();
        assert!(
            matches!(&gcp.credential, UcCredential::GcpOauth { oauth_token } if secret(oauth_token) == "ya29.tok")
        );
        assert!(!format!("{gcp:?}").contains("ya29"));
    }

    #[test]
    fn an_empty_answer_is_no_credential() {
        for empty in [
            json!({}),
            json!({"aws_temp_credentials": null, "url": ""}),
            json!({"aws_temp_credentials": {}, "azure_user_delegation_sas": {"sas_token": ""}, "gcp_oauth_token": {}}),
        ] {
            let parsed = parse(empty.clone()).unwrap();
            assert!(matches!(parsed.credential, UcCredential::None), "{empty}");
            assert_eq!(parsed.url, None);
        }
        let no_session = parse(
            json!({"aws_temp_credentials": {"access_key_id": "a", "secret_access_key": "b"}}),
        )
        .unwrap();
        assert!(matches!(
            no_session.credential,
            UcCredential::Aws {
                session_token: None,
                ..
            }
        ));
    }

    #[test]
    fn malformed_answers_are_protocol_faults() {
        for bad in [
            json!([]),
            json!({"aws_temp_credentials": "x"}),
            json!({"aws_temp_credentials": {"access_key_id": 1, "secret_access_key": "b"}}),
            json!({"aws_temp_credentials": {"access_key_id": "a"}}),
            json!({"aws_temp_credentials": {"session_token": "t"}}),
            json!({"aws_temp_credentials": {"access_key_id": "a", "secret_access_key": "b"}, "gcp_oauth_token": {"oauth_token": "t"}}),
            json!({"expiration_time": "soon"}),
            json!({"expiration_time": 1.5}),
            json!({"url": 3}),
        ] {
            assert!(
                matches!(parse(bad.clone()), Err(UnityError::Protocol(_))),
                "{bad}"
            );
        }
    }

    #[test]
    fn request_body_and_table_ids() {
        let body: Value =
            serde_json::from_slice(&request_body("1a2b", UcOperation::ReadWrite)).unwrap();
        assert_eq!(body, json!({"table_id": "1a2b", "operation": "READ_WRITE"}));
        assert_eq!(UcOperation::Read.as_str(), "READ");
        assert!(is_table_id("8f0c1a3e-0000-4000-8000-000000000000"));
        for bad in ["", "a\nb", &"x".repeat(257)] {
            assert!(!is_table_id(bad), "{bad:?}");
        }
    }

    /// The Delta REST API's answer (`DeltaCredentialsMapper` at v0.7.0): one entry, the same credential kinds under
    /// the Iceberg-style keys, `prefix` as the url; a `file:` table's entry has an empty config.
    #[test]
    fn a_delta_api_answer_parses_as_a_temporary_credential() {
        let entry = |config: Value, op: &str| {
            json!({"storage-credentials": [{"prefix": "s3://bucket/t", "operation": op, "config": config,
                "expiration-time-ms": 1_700_000_000_000_i64}]})
        };
        let aws = parse_delta(
            entry(
                json!({"s3.access-key-id": "AKID", "s3.secret-access-key": "SAK-secret",
                    "s3.session-token": "ST-secret", "azure.sas-token": null, "gcs.oauth-token": null}),
                "READ",
            ),
            UcOperation::Read,
        )
        .unwrap();
        let UcCredential::Aws {
            access_key_id,
            secret_access_key,
            session_token,
        } = &aws.credential
        else {
            panic!("{aws:?}");
        };
        assert_eq!(secret(access_key_id), "AKID");
        assert_eq!(secret(secret_access_key), "SAK-secret");
        assert_eq!(session_token.as_ref().map(secret), Some("ST-secret"));
        assert_eq!(aws.expiration_time_ms, Some(1_700_000_000_000));
        assert_eq!(aws.url.as_deref(), Some("s3://bucket/t"));
        let shown = format!("{aws:?}");
        assert!(
            !shown.contains("SAK-secret")
                && !shown.contains("ST-secret")
                && !shown.contains("AKID"),
            "{shown}"
        );

        let azure = parse_delta(
            entry(json!({"azure.sas-token": "sv=1&sig=x"}), "READ_WRITE"),
            UcOperation::ReadWrite,
        )
        .unwrap();
        assert!(
            matches!(&azure.credential, UcCredential::AzureSas { sas_token } if secret(sas_token) == "sv=1&sig=x")
        );
        let gcp = parse_delta(
            entry(json!({"gcs.oauth-token": "ya29.tok"}), "READ"),
            UcOperation::Read,
        )
        .unwrap();
        assert!(
            matches!(&gcp.credential, UcCredential::GcpOauth { oauth_token } if secret(oauth_token) == "ya29.tok")
        );
        let file = parse_delta(
            json!({"storage-credentials": [{"prefix": "file:///tmp/t", "operation": "READ", "config": {},
                "expiration-time-ms": null}]}),
            UcOperation::Read,
        )
        .unwrap();
        assert!(matches!(file.credential, UcCredential::None));
        assert_eq!(file.expiration_time_ms, None);
        assert_eq!(file.url.as_deref(), Some("file:///tmp/t"));
    }

    #[test]
    fn malformed_delta_api_answers_are_protocol_faults() {
        let one = |e: Value| json!({"storage-credentials": [e]});
        let aws = json!({"s3.access-key-id": "a", "s3.secret-access-key": "b"});
        for bad in [
            json!([]),
            json!({}),
            json!({"storage-credentials": {}}),
            json!({"storage-credentials": []}),
            json!({"storage-credentials": [
                {"prefix": "s3://b/t", "operation": "READ", "config": aws},
                {"prefix": "s3://b/t", "operation": "READ", "config": aws}]}),
            one(json!("x")),
            // A credential for another operation never serves this one.
            one(json!({"prefix": "s3://b/t", "operation": "READ_WRITE", "config": aws})),
            one(json!({"prefix": "s3://b/t", "config": aws})),
            one(json!({"prefix": "s3://b/t", "operation": "READ", "config": "x"})),
            one(
                json!({"prefix": "s3://b/t", "operation": "READ", "config": {"s3.access-key-id": "a"}}),
            ),
            one(json!({"prefix": "s3://b/t", "operation": "READ",
                "config": {"s3.access-key-id": "a", "s3.secret-access-key": "b", "gcs.oauth-token": "t"}})),
            one(
                json!({"prefix": "s3://b/t", "operation": "READ", "config": aws, "expiration-time-ms": "soon"}),
            ),
            one(json!({"prefix": 3, "operation": "READ", "config": aws})),
        ] {
            assert!(
                matches!(
                    parse_delta(bad.clone(), UcOperation::Read),
                    Err(UnityError::Protocol(_))
                ),
                "{bad}"
            );
        }
    }

    /// Both routes of v0.8.0 name the endpoint of S3-compatible storage; a cloud's own storage names none.
    #[test]
    fn the_endpoint_of_s3_compatible_storage_is_kept() {
        let keys = json!({"access_key_id": "AKID", "secret_access_key": "SAK"});
        let of = |settings: Value| {
            parse(json!({"aws_temp_credentials": keys, "url": "s3://b/t", "external_location_settings": settings}))
                .map(|a| a.store_endpoint)
        };
        let minio = || "http://minio:9000".to_owned();
        assert_eq!(
            of(json!({"s3_compatible": {"endpoint": "http://minio:9000", "path_style_access": true}})).unwrap(),
            Some(UcStoreEndpoint::Compatible(minio()))
        );
        assert_eq!(
            of(json!({"s3_compatible": {}})).unwrap(),
            Some(UcStoreEndpoint::Compatible(String::new()))
        );
        assert_eq!(of(json!({"s3_compatible": null})).unwrap(), None);
        assert_eq!(of(Value::Null).unwrap(), None);
        assert!(of(json!({"s3_compatible": {"endpoint": 3}})).is_err());

        let delta = |endpoint: Value| {
            let config = json!({"s3.access-key-id": "AKID", "s3.secret-access-key": "SAK", "s3.endpoint": endpoint,
                "client.region": "us-east-1", "s3.path-style-access": true});
            parse_delta(
                json!({"storage-credentials": [{"prefix": "s3://b/t", "operation": "READ", "config": config}]}),
                UcOperation::Read,
            )
            .map(|a| a.store_endpoint)
        };
        assert_eq!(
            delta(json!("http://minio:9000")).unwrap(),
            Some(UcStoreEndpoint::Named(minio()))
        );
        assert_eq!(delta(Value::Null).unwrap(), None);
        assert!(delta(json!(3)).is_err());
    }
}
