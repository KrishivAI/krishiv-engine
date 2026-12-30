// SPDX-License-Identifier: Apache-2.0
//! The streaming sources a connector crate adds to `readStream` (design 0.4-S9).
//!
//! The binary that compiles a connector in registers its [`StreamSourceFactory`] on the
//! [`EngineRuntimeBuilder`](crate::EngineRuntimeBuilder). `readStream.format(name).load()` asks the
//! factory for the schema; starting the query asks it for the source. Neither connects.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use krishiv_common::error::{
    KrishivConnectorDuplicate, KrishivConnectorInvalidOption, KrishivError,
};
use krishiv_common::secret::{OptionValue, SecretValue};
use krishiv_io::egress::EgressPolicy;
use krishiv_stream::StreamSource;
use krishiv_types::StructType;
use krishiv_types::stream::SourceId;

use crate::catalog_decl::DeclMode;
use crate::streaming::TaskHost;

/// Builds the streaming source of one `format` name. Implemented by the connector crates.
pub trait StreamSourceFactory: fmt::Debug + Send + Sync {
    /// The name `readStream.format` finds it under, in lower case.
    fn name(&self) -> &str;

    /// The source's columns, asked by `load()`. It checks the options and refuses a `user_schema`
    /// the source cannot take, and never connects. An option may hold a secret reference, which
    /// is not resolved here.
    ///
    /// # Errors
    /// A missing, unknown or malformed option; a refused user schema. No error shows a secret.
    fn schema(
        &self,
        options: &BTreeMap<String, OptionValue>,
        user_schema: Option<&StructType>,
    ) -> Result<StructType, KrishivError>;

    /// The source of a query that starts. It must not connect: the first request the query makes
    /// does, and fails the query when it cannot.
    ///
    /// # Errors
    /// An option [`Self::schema`] refuses, or one `deps` does not allow (a file on the server, a
    /// client that cannot follow the egress policy).
    fn build(
        &self,
        id: SourceId,
        options: &BTreeMap<String, OptionValue>,
        deps: &StreamSourceDeps,
    ) -> Result<BuiltStreamSource, KrishivError>;

    /// [`Self::build`] for a read with a user schema: the source must produce the columns
    /// [`Self::schema`] returned for it. The default ignores it, for a factory that refuses one.
    ///
    /// # Errors
    /// As [`Self::build`].
    fn build_with_schema(
        &self,
        id: SourceId,
        options: &BTreeMap<String, OptionValue>,
        user_schema: Option<&StructType>,
        deps: &StreamSourceDeps,
    ) -> Result<BuiltStreamSource, KrishivError> {
        let _ = user_schema;
        self.build(id, options, deps)
    }
}

/// A source with what the query's progress says about it.
#[derive(Debug)]
#[non_exhaustive]
pub struct BuiltStreamSource {
    /// The source.
    pub source: Arc<dyn StreamSource>,
    /// Its text in the progress (Spark's `toString` of the source).
    pub description: String,
    /// Its default read limit as Spark prints it; `None` reads everything available.
    pub read_limit: Option<String>,
    /// Where the query's services go, for a source whose connector may use them.
    pub(crate) task: Option<Arc<TaskHost>>,
}

impl BuiltStreamSource {
    /// `source`, shown as `description`, reading everything available.
    #[must_use]
    pub fn new(source: Arc<dyn StreamSource>, description: impl Into<String>) -> Self {
        Self {
            source,
            description: description.into(),
            read_limit: None,
            task: None,
        }
    }

    /// The same with a default read limit, as Spark prints it.
    #[must_use]
    pub fn with_read_limit(mut self, limit: impl Into<String>) -> Self {
        self.read_limit = Some(limit.into());
        self
    }
}

/// What a factory builds a source with. `Debug` never shows the proxy URL.
#[derive(Clone)]
#[non_exhaustive]
pub struct StreamSourceDeps {
    /// Server or embedded. A server refuses options that name its own local files.
    pub mode: DeclMode,
    /// The runtime's egress policy. A client that cannot dial through it must be refused while it
    /// is enforced.
    pub egress: Arc<EgressPolicy>,
    /// `krishiv.io.egress.proxy`, when the admin set one.
    pub proxy: Option<String>,
}

impl StreamSourceDeps {
    /// Dependencies without a proxy.
    #[must_use]
    pub fn new(mode: DeclMode, egress: Arc<EgressPolicy>) -> Self {
        Self {
            mode,
            egress,
            proxy: None,
        }
    }
}

impl fmt::Debug for StreamSourceDeps {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamSourceDeps")
            .field("mode", &self.mode)
            .field("egress_enforced", &self.egress.enforced())
            .field("proxy", &self.proxy.is_some())
            .finish()
    }
}

/// The options as text for a connector's client, inline secrets exposed.
///
/// # Errors
/// `KRISHIV_CONNECTOR_INVALID_OPTION` for a `secret('scope', 'key')` reference, naming the option.
pub fn exposed_options(
    connector: &str,
    options: &BTreeMap<String, OptionValue>,
) -> Result<BTreeMap<String, String>, KrishivError> {
    options
        .iter()
        .map(|(key, value)| {
            let text = match value {
                OptionValue::Plain(s) => s.clone(),
                OptionValue::Secret(SecretValue::Inline(s)) => s.expose_secret().to_owned(),
                OptionValue::Url(u) => u.expose_secret().expose_secret().to_owned(),
                OptionValue::Secret(SecretValue::Reference { .. }) => {
                    return Err(KrishivConnectorInvalidOption {
                        connector: connector.to_owned(),
                        message: format!("option `{key}`: secret references are not resolved yet"),
                    }
                    .into());
                }
            };
            Ok((key.clone(), text))
        })
        .collect()
}

/// The registered factories of a runtime, by name.
#[derive(Debug)]
pub(crate) struct StreamSources {
    factories: BTreeMap<String, Arc<dyn StreamSourceFactory>>,
    deps: StreamSourceDeps,
}

impl StreamSources {
    /// # Errors
    /// `KRISHIV_CONNECTOR_DUPLICATE` for a name registered twice, or one the engine reads itself.
    pub(crate) fn build(
        factories: Vec<Arc<dyn StreamSourceFactory>>,
        deps: StreamSourceDeps,
    ) -> Result<Self, KrishivError> {
        let mut by_name = BTreeMap::new();
        for factory in factories {
            let name = factory.name().to_ascii_lowercase();
            if crate::streaming::is_built_in(&name) || by_name.contains_key(&name) {
                return Err(KrishivConnectorDuplicate {
                    connector: name,
                    role: "stream source".to_owned(),
                }
                .into());
            }
            by_name.insert(name, factory);
        }
        Ok(Self {
            factories: by_name,
            deps,
        })
    }

    /// The factory of `name` (lower case).
    pub(crate) fn get(&self, name: &str) -> Option<&Arc<dyn StreamSourceFactory>> {
        self.factories.get(name)
    }

    pub(crate) fn deps(&self) -> &StreamSourceDeps {
        &self.deps
    }
}
