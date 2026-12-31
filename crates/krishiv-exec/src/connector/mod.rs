// SPDX-License-Identifier: Apache-2.0
//! Connectors written against `krishiv-connector-sdk` (IE-11d, experimental): the registry a
//! session keeps, the conversion of read options, the mapping of a connector's failure to a
//! Krishiv error, and the analyzer's [`ConnectorResolver`] over them.
//!
//! Local only in 0.4: a plan that reads through a connector is refused by the plan codec.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use krishiv_common::error::{
    DataSourceAlreadyExists, DataSourceNotFound, KrishivConnectorCancelled,
    KrishivConnectorInvalidOption, KrishivConnectorIo, KrishivConnectorNotFound, KrishivError,
    KrishivExperimentalFeatureDisabled, KrishivUnsupportedFeature,
};
use krishiv_common::secret::{OptionValue, SecretUrl, SecretValue, UrlPart};
use krishiv_connector_sdk::{
    Connector, ConnectorError, ConnectorErrorKind, OpenRequest, OptionValue as SdkValue, Options,
    Secret,
};
use krishiv_plan::analyzer::{BoxFuture, ConnectorResolver, TableColumn};
use krishiv_types::{DataType, StructType};

/// The config key that turns the connector SDK on.
pub const SDK_KEY: &str = "krishiv.experimental.connectorSdk";

/// The connectors a session knows by name (case-insensitive).
#[derive(Default)]
pub struct ConnectorRegistry {
    connectors: RwLock<BTreeMap<String, Arc<dyn Connector>>>,
}

impl std::fmt::Debug for ConnectorRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectorRegistry")
            .field("names", &self.names())
            .finish()
    }
}

impl ConnectorRegistry {
    /// An empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers `connector` under its name.
    ///
    /// # Errors
    /// `DATA_SOURCE_ALREADY_EXISTS` when the name is taken.
    pub fn register(&self, connector: Arc<dyn Connector>) -> Result<(), KrishivError> {
        let name = connector.name().to_lowercase();
        let mut map = self
            .connectors
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if map.contains_key(&name) {
            return Err(DataSourceAlreadyExists { provider: name }.into());
        }
        map.insert(name, connector);
        Ok(())
    }

    /// The connector named `name`.
    ///
    /// # Errors
    /// `DATA_SOURCE_NOT_FOUND` when nobody registered it.
    pub fn get(&self, name: &str) -> Result<Arc<dyn Connector>, KrishivError> {
        let map = self
            .connectors
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.get(&name.to_lowercase()).cloned().ok_or_else(|| {
            DataSourceNotFound {
                provider: name.to_owned(),
            }
            .into()
        })
    }

    /// A new registry holding the same connectors (a cloned session's): registering into either
    /// later does not change the other.
    #[must_use]
    pub fn copy(&self) -> Self {
        let map = self
            .connectors
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self {
            connectors: RwLock::new(map.clone()),
        }
    }

    /// The registered names, sorted.
    #[must_use]
    pub fn names(&self) -> Vec<String> {
        let map = self
            .connectors
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.keys().cloned().collect()
    }
}

/// The plan's read options as the SDK's.
///
/// # Errors
/// `KRISHIV_CONNECTOR_INVALID_OPTION` for a `secret('scope', 'key')` reference: 0.4 has no
/// secret provider to resolve it.
pub fn sdk_options(
    connector: &str,
    options: &BTreeMap<String, OptionValue>,
) -> Result<Options, KrishivError> {
    let mut out = Options::new();
    for (key, value) in options {
        let v = match value {
            OptionValue::Plain(s) => SdkValue::Plain(s.clone()),
            OptionValue::Secret(SecretValue::Inline(s)) => {
                SdkValue::Secret(Secret::new(s.expose_secret()))
            }
            OptionValue::Url(u) => SdkValue::Secret(Secret::new(u.expose_secret().expose_secret())),
            OptionValue::Secret(SecretValue::Reference { .. }) => {
                return Err(KrishivConnectorInvalidOption {
                    connector: connector.to_owned(),
                    message: format!("option `{key}`: secret references are not resolved in 0.4"),
                }
                .into());
            }
        };
        out.insert(key, v);
    }
    Ok(out)
}

/// The options and paths of an `open` request. The `path` and `paths` options, which is how a read's
/// `load(paths)` names them (`paths` is a JSON array), reach the connector as `OpenRequest::paths`, after
/// `paths`, the arguments of a write's `save`. Only one of the three may name the paths, as in Spark.
///
/// # Errors
/// `KRISHIV_CONNECTOR_INVALID_OPTION` for a secret reference, a `paths` value that is not a JSON array
/// of strings, or paths named twice.
pub fn open_arguments(
    connector: &str,
    options: &BTreeMap<String, OptionValue>,
    mut paths: Vec<String>,
) -> Result<(Options, Vec<String>), KrishivError> {
    let is_path = |key: &str| key.eq_ignore_ascii_case("path") || key.eq_ignore_ascii_case("paths");
    let mut rest = options.clone();
    rest.retain(|key, _| !is_path(key));
    let all = sdk_options(connector, options)?;
    let named = usize::from(!paths.is_empty())
        + ["path", "paths"]
            .iter()
            .filter(|key| all.get(key).is_some())
            .count();
    if named > 1 {
        return Err(KrishivConnectorInvalidOption {
            connector: connector.to_owned(),
            message: "the paths are named twice: use one of `path`, `paths` or the argument of \
                      `load` or `save`"
                .to_owned(),
        }
        .into());
    }
    for key in ["path", "paths"] {
        let value = match all.get(key) {
            None => continue,
            Some(SdkValue::Plain(v)) => v.clone(),
            Some(SdkValue::Secret(v)) => v.expose().to_owned(),
            Some(_) => {
                return Err(KrishivConnectorInvalidOption {
                    connector: connector.to_owned(),
                    message: format!("option `{key}`: an unknown kind of value"),
                }
                .into());
            }
        };
        if key == "path" {
            paths.push(value);
        } else {
            let many: Vec<String> =
                serde_json::from_str(&value).map_err(|_| KrishivConnectorInvalidOption {
                    connector: connector.to_owned(),
                    message: "option `paths` is not a JSON array of strings".to_owned(),
                })?;
            paths.extend(many);
        }
    }
    Ok((sdk_options(connector, &rest)?, paths))
}

/// A connector's failure as a Krishiv error. The message is the connector's own text with
/// every secret value of `options` removed (a connector may echo what it was given). An error the
/// connector gave a registered class of its own, with exactly that class's parameters, keeps the
/// class; its parameter values are scrubbed the same way.
#[must_use]
pub fn krishiv_error(connector: &str, options: &Options, error: &ConnectorError) -> KrishivError {
    let message = scrub(&error.message, options);
    let connector = connector.to_owned();
    match error.kind {
        ConnectorErrorKind::Unsupported => KrishivUnsupportedFeature {
            feature: format!("{message} (connector `{connector}`)"),
        }
        .into(),
        ConnectorErrorKind::InvalidOption => {
            KrishivConnectorInvalidOption { connector, message }.into()
        }
        ConnectorErrorKind::NotFound => KrishivConnectorNotFound { connector, message }.into(),
        ConnectorErrorKind::Cancelled => KrishivConnectorCancelled { connector }.into(),
        // `Io` too: a source's own store failure is `Io` so that the source can tell it from a file
        // it cannot decode, and it keeps the class it came with.
        ConnectorErrorKind::Other | ConnectorErrorKind::Io => {
            let parameters: Vec<(String, String)> = error
                .parameters
                .iter()
                .map(|(name, value)| (name.clone(), scrub(value, options)))
                .collect();
            KrishivError::from_exact_class_name(&error.class, &parameters)
                // A class the registry does not have: the text carries the detail.
                .unwrap_or_else(|| KrishivConnectorIo { connector, message }.into())
        }
        // Any kind the SDK adds later.
        _ => KrishivConnectorIo { connector, message }.into(),
    }
}

/// `options` as error text hides them: every value of a connector without an option schema is
/// sensitive (ADR 0065), and so is each one its schema flags.
#[must_use]
pub fn error_redactions(connector: &dyn Connector, mut options: Options) -> Options {
    let specs = connector.options();
    let plain: Vec<(String, String)> = options
        .keys()
        .filter_map(|key| match options.get(key) {
            Some(SdkValue::Plain(value))
                if specs.as_deref().is_none_or(|specs| {
                    specs
                        .iter()
                        .any(|spec| spec.sensitive && spec.name.eq_ignore_ascii_case(key))
                }) =>
            {
                Some((key.to_owned(), value.clone()))
            }
            _ => None,
        })
        .collect();
    for (key, value) in plain {
        options.insert(&key, SdkValue::Secret(Secret::new(value)));
    }
    options
}

/// `text` with each non-empty secret option value replaced by `***` (a short secret may also hide
/// matching text that is not the secret: over-redaction is the safe side). An empty value is
/// skipped: replacing it would put `***` between every character.
pub(super) fn scrub(text: &str, options: &Options) -> String {
    let mut out = text.to_owned();
    for key in options.keys() {
        if let Some(secret) = options.secret(key) {
            let s = secret.expose();
            if !s.is_empty() {
                out = out.replace(s, "***");
            }
            // A secret that is a URL also hides its own secret parts when one is quoted alone.
            for part in url_secret_parts(s) {
                out = out.replace(&part, "***");
            }
        }
    }
    out
}

/// The password of a URL's userinfo and the values of its query, which a message may quote
/// without the rest of the URL.
fn url_secret_parts(url: &str) -> Vec<String> {
    // What `SecretUrl` marks: it reads a password that holds `/`, which the split below does not.
    let marked: Vec<String> = SecretUrl::parse(url)
        .iter()
        .flat_map(SecretUrl::parts)
        .filter_map(|part| match part {
            UrlPart::Secret(s) if !s.expose_secret().is_empty() => {
                Some(s.expose_secret().to_owned())
            }
            _ => None,
        })
        .collect();
    let mut parts: Vec<&str> = Vec::new();
    let Some((_, rest)) = url.split_once("://") else {
        return marked;
    };
    let (authority_and_path, query) = match rest.split_once('?') {
        Some((a, q)) => (a, q.split('#').next().unwrap_or("")),
        None => (rest, ""),
    };
    let authority = authority_and_path.split('/').next().unwrap_or("");
    if let Some((userinfo, _)) = authority.rsplit_once('@') {
        // `user:password@`, or a token alone as the user info (`token@`).
        let secret = userinfo.split_once(':').map_or(userinfo, |(_, p)| p);
        if !secret.is_empty() {
            parts.push(secret);
        }
    }
    for pair in query.split('&') {
        if let Some((_, value)) = pair.split_once('=')
            && !value.is_empty()
        {
            parts.push(value);
        }
    }
    let mut all = marked;
    all.extend(parts.into_iter().map(str::to_owned));
    all
}

/// The analyzer's view of the registry: the key is checked first, then the connector is opened
/// for analysis and its schema taken.
#[derive(Debug)]
pub struct ConnectorSchemas {
    registry: Arc<ConnectorRegistry>,
    enabled: bool,
}

impl ConnectorSchemas {
    /// A resolver over `registry`; `enabled` is the value of [`SDK_KEY`] for this query.
    #[must_use]
    pub fn new(registry: Arc<ConnectorRegistry>, enabled: bool) -> Self {
        Self { registry, enabled }
    }
}

impl ConnectorResolver for ConnectorSchemas {
    fn schema<'a>(
        &'a self,
        name: &'a str,
        options: &'a BTreeMap<String, OptionValue>,
        schema: Option<&'a StructType>,
    ) -> BoxFuture<'a, Result<Vec<TableColumn>, KrishivError>> {
        Box::pin(async move {
            if !self.enabled {
                return Err(KrishivExperimentalFeatureDisabled {
                    feature: "the connector SDK".to_owned(),
                    key: SDK_KEY.to_owned(),
                }
                .into());
            }
            let connector = self.registry.get(name)?;
            let opts = error_redactions(&*connector, sdk_options(name, options)?);
            let user_schema = schema.map(|s| {
                let fields: Vec<_> = s
                    .fields()
                    .iter()
                    .map(|f| f.data_type().to_arrow_field(f.name(), f.nullable()))
                    .collect();
                Arc::new(arrow_schema::Schema::new(fields))
            });
            let (request_options, paths) = open_arguments(name, options, Vec::new())?;
            let req = OpenRequest::analyze(request_options, paths, user_schema);
            let table = connector
                .open(&req)
                .await
                .map_err(|e| krishiv_error(name, &opts, &e))?;
            table
                .schema()
                .fields()
                .iter()
                .map(|f| {
                    Ok(TableColumn::new(
                        f.name().clone(),
                        DataType::from_arrow(f.data_type())?,
                        f.is_nullable(),
                    ))
                })
                .collect()
        })
    }
}

/// The services a context gives connector code that runs outside a scan, such as a streaming
/// source: the cancellation of `query`, the blocking pool of `executor` and memory charged to
/// `consumer`. Metrics are not kept: a stream reports its own progress.
#[must_use]
pub fn context_host(
    query: Arc<crate::context::QueryContext>,
    executor: Arc<dyn crate::executor::Executor>,
    consumer: Arc<krishiv_memory::ConsumerHandle>,
) -> Arc<dyn krishiv_connector_sdk::ContextHost> {
    Arc::new(scan::ReadHost {
        query,
        executor,
        consumer,
        rows: Arc::default(),
    })
}

/// An engine error as the SDK's, for a service the engine offers a connector: [`krishiv_error`]
/// gives the same class and parameters back when the connector returns it.
#[must_use]
pub fn sdk_error(error: &KrishivError) -> ConnectorError {
    let class = error.error_class().name();
    error.message_parameters().iter().fold(
        ConnectorError::other(class, error.sql_state().unwrap_or("XX000"), error.message()),
        |e, (name, value)| e.with_parameter(name, value.clone()),
    )
}

mod check;
mod pushdown;
mod scan;
mod sink;
pub use check::{check_connector, discover_connector};
pub use scan::ConnectorTable;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod sink_tests;
