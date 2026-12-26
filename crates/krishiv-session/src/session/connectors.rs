// SPDX-License-Identifier: Apache-2.0
//! Registering a connector written against `krishiv-connector-sdk` (IE-11d, experimental).

use std::time::Duration;

use krishiv_common::error::KrishivExperimentalFeatureDisabled;
use krishiv_connector_sdk::{
    CheckRequest, CheckResult, DiscoverRequest, DiscoveredObject, Manifest,
};
use krishiv_exec::connector::{SDK_KEY, check_connector, discover_connector, open_arguments};

use super::*;

impl Session {
    /// Registers a connector written against `krishiv-connector-sdk` under its name (IE-11d, experimental).
    /// Reading through it needs `krishiv.experimental.connectorSdk`.
    ///
    /// # Errors
    /// `DATA_SOURCE_ALREADY_EXISTS` when the name is taken; `KRISHIV_MCP_STATEMENT_NOT_ALLOWED` in a read-only session.
    pub fn with_connector(
        &self,
        connector: impl krishiv_connector_sdk::Connector,
    ) -> Result<(), krishiv_common::error::KrishivError> {
        if self.is_read_only() {
            return Err(self.refuse_read_only(krishiv_sql::StatementClass::Session));
        }
        // Built-in and compiled-in short names come first (D5): a connector may not shadow one.
        let name = connector.name().into_owned();
        if self.state.runtime.formats.contains(&name)
            || crate::table_commands::is_reserved_source(&name)
        {
            return Err(krishiv_common::error::DataSourceAlreadyExists { provider: name }.into());
        }
        self.state.connectors.register(Arc::new(connector))
    }
    /// The manifest of the registered connector `name` (experimental): its options, the data type of
    /// each, what it can do, how it authenticates and the network it reaches. It runs no connector
    /// check and opens nothing.
    ///
    /// # Errors
    /// `DATA_SOURCE_NOT_FOUND` when no connector has the name; `KRISHIV_EXPERIMENTAL_FEATURE_DISABLED`
    /// without `krishiv.experimental.connectorSdk`.
    pub fn connector_manifest(&self, name: &str) -> Result<Manifest, KrishivError> {
        self.require_connector_sdk()?;
        Ok(Manifest::of(self.state.connectors.get(name)?.as_ref()))
    }

    /// Tests the registered connector `name` with `options` (experimental): the options it needs, then
    /// each check it declares, as one result per step with a fix for a step that failed. The whole test
    /// ends after `limit`. No result holds a secret option value.
    ///
    /// A failed step is a result, not an error.
    ///
    /// # Errors
    /// Those of [`Self::connector_manifest`], and `KRISHIV_MCP_STATEMENT_NOT_ALLOWED` in a read-only session.
    pub async fn test_connector(
        &self,
        name: &str,
        options: &[(&str, &str)],
        limit: Duration,
    ) -> Result<Vec<CheckResult>, KrishivError> {
        let (connector, request) = self.connector_call(name, options)?;
        let executor = Arc::clone(&self.state.runtime.executor);
        check_connector(executor, connector, request, limit).await
    }

    /// Lists at most `max` objects the registered connector `name` can read with `options`, under the
    /// namespace `under` (the top level when it is empty), within `limit` (experimental).
    ///
    /// # Errors
    /// Those of [`Self::test_connector`]; `KRISHIV_CONNECTOR_INVALID_OPTION` for a bad option; the
    /// connector's own error, which for a connector that cannot list its objects says so.
    pub async fn discover_connector(
        &self,
        name: &str,
        options: &[(&str, &str)],
        under: &[&str],
        max: usize,
        limit: Duration,
    ) -> Result<Vec<DiscoveredObject>, KrishivError> {
        let (connector, source) = self.connector_call(name, options)?;
        let under = under
            .iter()
            .map(|&part| part.to_owned())
            .collect::<Vec<_>>();
        let request = DiscoverRequest::new(source, max).under(under);
        let executor = Arc::clone(&self.state.runtime.executor);
        discover_connector(executor, connector, request, limit).await
    }

    fn require_connector_sdk(&self) -> Result<(), KrishivError> {
        if krishiv_common::experimental::is_enabled(&self.query_env().config, "connectorSdk") {
            return Ok(());
        }
        Err(KrishivExperimentalFeatureDisabled {
            feature: "the connector SDK".to_owned(),
            key: SDK_KEY.to_owned(),
        }
        .into())
    }

    /// The connector and the request of a test or a discovery: running a connector's code is refused
    /// where registering one is.
    fn connector_call(
        &self,
        name: &str,
        options: &[(&str, &str)],
    ) -> Result<(Arc<dyn krishiv_connector_sdk::Connector>, CheckRequest), KrishivError> {
        if self.is_read_only() {
            return Err(self.refuse_read_only(krishiv_sql::StatementClass::Session));
        }
        self.require_connector_sdk()?;
        let connector = self.state.connectors.get(name)?;
        let mut classified = BTreeMap::new();
        for &(key, value) in options {
            // As a reader's `option`: the last of two keys that differ only in case wins.
            classified.retain(|k: &String, _| !k.eq_ignore_ascii_case(key));
            classified.insert(key.to_owned(), OptionValue::from_user(key, value));
        }
        let (options, paths) = open_arguments(name, &classified, Vec::new())?;
        Ok((connector, CheckRequest::new(options, paths)))
    }
}
